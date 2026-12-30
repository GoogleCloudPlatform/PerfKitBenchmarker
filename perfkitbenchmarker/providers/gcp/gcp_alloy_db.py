"""Managed relational database provisioning for AlloyDb.

AlloyDb is currently a postgres engine GCP supporting to achieve better
performance with postgres.
"""

import datetime
import json
import logging
from typing import Any, Dict, List, Tuple

from absl import flags
from perfkitbenchmarker import errors
from perfkitbenchmarker import provider_info
from perfkitbenchmarker import regex_util
from perfkitbenchmarker import relational_db
from perfkitbenchmarker import relational_db_spec
from perfkitbenchmarker import sample
from perfkitbenchmarker import sql_engine_utils
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.configs import option_decoders
from perfkitbenchmarker.providers.gcp import util
import requests

FLAGS = flags.FLAGS

# https://cloud.google.com/alloydb/docs/columnar-engine/enable
_COLUMNAR_ENGINE = flags.DEFINE_bool(
    'alloydb_columnar_engine', False, 'Set to true to enable columnar engine.'
)

_COLUMNAR_ENGINE_SIZE = flags.DEFINE_integer(
    'alloydb_columnar_engine_size_mb',
    None,
    'Columnar engine size in MB. If None, PKB will omit setting '
    'google_columnar_engine.memory_size_in_mb, allowing the database '
    'instance to natively allocate its default (30% of instance memory). '
    'If specified, PKB sets it to the integer value.',
)

_ENABLE_AUTO_COLUMNARIZATION = flags.DEFINE_bool(
    'alloydb_enable_auto_columnarization',
    None,
    'Set google_columnar_engine.enable_auto_columnarization. '
    'If None, PKB will omit setting this flag, allowing the database '
    'instance to natively use its default (on). '
    'If specified, PKB sets it to on/off based on the boolean value.',
)

_ENABLE_COLUMNAR_RECOMMENDATION = flags.DEFINE_bool(
    'alloydb_enable_columnar_recommendation',
    None,
    'Set google_columnar_engine.enable_columnar_recommendation. '
    'If None, PKB will omit setting this flag, allowing the database '
    'instance to natively use its default (on). '
    'If specified, PKB sets it to on/off based on the boolean value.',
)

_ENABLE_INDEX_CACHING = flags.DEFINE_bool(
    'alloydb_enable_index_caching',
    None,
    'Set google_columnar_engine.enable_index_caching. '
    'If None, PKB will omit setting this flag, allowing the database '
    'instance to natively use its default (off). '
    'If specified, PKB sets it to on/off based on the boolean value.',
)

_READ_POOL_NODE_COUNT = flags.DEFINE_integer(
    'alloydb_read_pool_node_count',
    0,
    'Create read replica for alloydb.',
    upper_bound=20,
)

_EXPRESS_CONFIGURATION = flags.DEFINE_bool(
    'alloydb_express_configuration',
    False,
    'Set to true to enable AlloyDB Express configuration.',
)

_BACKUP_ID = flags.DEFINE_string(
    'alloydb_backup_id',
    None,
    'AlloyDB backup ID or full resource name '
    '(projects/<project>/locations/<region>/backups/<backup_id>) to restore '
    'the cluster from. If set, the cluster is restored from this backup '
    'instead of created empty.',
)

ALLOYDB_DATABASE_VERSION_MAPPING = {
    '14': 'POSTGRES_14',
    '15': 'POSTGRES_15',
    '16': 'POSTGRES_16',
    '17': 'POSTGRES_17',
    '18': 'POSTGRES_18',
}

DEFAULT_ENGINE_VERSION = '18'
CREATION_TIMEOUT = 30 * 60
RESTORE_TIMEOUT = 2 * 60 * 60
IS_READY_TIMEOUT = 10 * 60
UPDATE_TIMEOUT = 60 * 60
_USER_UPDATE_HTTP_TIMEOUT = 60


class GcpAlloyDbSpec(relational_db_spec.RelationalDbSpec):
  """Configurable options of an AlloyDB service."""

  CLOUD = provider_info.GCP
  ENGINE = [sql_engine_utils.ALLOYDB]

  alloydb_backup_id: str | None

  @classmethod
  def _GetOptionDecoderConstructions(cls) -> dict[str, Any]:
    """Gets decoder classes and constructor args for each configurable option."""
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'alloydb_backup_id': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
    })
    return result

  @classmethod
  def _ApplyFlags(
      cls, config_values: dict[str, Any], flag_values: flags.FlagValues
  ) -> None:
    """Modifies config options based on runtime flag values."""
    super()._ApplyFlags(config_values, flag_values)
    if flag_values[_BACKUP_ID.name].present:
      config_values['alloydb_backup_id'] = flag_values[_BACKUP_ID.name].value


class GCPAlloyRelationalDb(relational_db.BaseRelationalDb):
  """A GCP AlloyDB database resource.

  This class contains logic required to provision and teardown the database.
  """

  CLOUD = 'GCP'
  DEPLOYMENT_TYPE = relational_db.DeploymentType.MANAGED_DB
  ENGINE = 'alloydb-postgresql'
  REQUIRED_ATTRS = ['CLOUD', 'DEPLOYMENT_TYPE', 'ENGINE']

  def __init__(self, db_spec: GcpAlloyDbSpec):
    super().__init__(db_spec)
    self.cluster_id = self.instance_id + '-cluster'
    self.zone = self.spec.db_spec.zone
    self.replica_instance_id = None
    self.spec.database_username = 'postgres'
    self.region = util.GetRegionFromZone(self.zone)
    self.project = FLAGS.project or util.GetDefaultProject()
    self.enable_columnar_engine = _COLUMNAR_ENGINE.value
    self.enable_columnar_engine_recommendation = (
        _ENABLE_COLUMNAR_RECOMMENDATION.value
    )
    self.enable_index_caching = _ENABLE_INDEX_CACHING.value
    if db_spec.alloydb_backup_id is not None:
      backup_id = db_spec.alloydb_backup_id.strip()
      if not backup_id:
        raise errors.Config.InvalidValue(
            'alloydb_backup_id must not be empty or whitespace-only.'
        )
      self.backup_id: str | None = backup_id
    else:
      self.backup_id = None
    self.express_configuration = _EXPRESS_CONFIGURATION.value
    if self.express_configuration:
      if FLAGS['db_machine_type'].present:
        raise errors.Config.InvalidValue(
            'Machine type cannot be specified when using AlloyDB express '
            'configuration.'
        )
      if self.spec.high_availability:
        raise errors.Config.InvalidValue(
            'High availability is not supported when using AlloyDB express '
            'configuration.'
        )
      if _READ_POOL_NODE_COUNT.value:
        raise errors.Config.InvalidValue(
            'Read pool instances are not supported when using AlloyDB express '
            'configuration.'
        )
      if self.backup_id:
        raise errors.Config.InvalidValue(
            'Restoring from backup is not supported when using AlloyDB express '
            'configuration.'
        )
      self.spec.db_spec.machine_type = 'alloydb_express'
    self._start_snap_id = None

  @staticmethod
  def GetDefaultEngineVersion(engine: str) -> str:
    """Returns the default version of a given database engine.

    Args:
      engine (string): type of database (my_sql or postgres).

    Returns:
      (string): Default version for the given database engine.
    """
    if engine not in ALLOYDB_DATABASE_VERSION_MAPPING:
      raise NotImplementedError(
          'Default engine not specified for engine {}'.format(engine)
      )
    return DEFAULT_ENGINE_VERSION

  def _GetMetricsToCollect(self) -> list[relational_db.MetricSpec]:
    return [
        util.GcpMetricSpec(
            provider_name='alloydb.googleapis.com/cluster/storage/usage',
            sample_name='disk_bytes_used',
            unit='GB',
            conversion_func=lambda x: x / (1024 * 1024 * 1024),
            project=self.project,
            resource_filter=(
                'resource.type="alloydb.googleapis.com/Cluster" AND'
                f' resource.labels.cluster_id="{self.cluster_id}"'
                f' AND resource.labels.resource_container="{self.project}"'
                f' AND resource.labels.location="{self.region}"'
            ),
        )
    ]

  def _CollectProviderMetric(
      self,
      metric: relational_db.MetricSpec,
      start_time: datetime.datetime,
      end_time: datetime.datetime,
      collect_percentiles: bool = False,
  ) -> list[sample.Sample]:
    assert isinstance(metric, util.GcpMetricSpec)
    points = util.GetTimeSeries(
        metric,
        start_time,
        end_time,
    )
    return self._CreateSamples(
        points, metric.sample_name, metric.unit, collect_percentiles
    )

  def _TakePerfSnap(self) -> int | None:
    """Takes a perfsnap snapshot and returns the snapshot ID, or None if failed."""
    stdout, _ = self.client_vm_query_tools.IssueSqlCommand(
        'SELECT perfsnap.snap();', ignore_failure=True
    )
    if not stdout:
      return None
    try:
      return regex_util.ExtractInt(r'(\d+)', stdout)
    except (regex_util.NoMatchError, ValueError):
      return None

  def QueryPerfSnapReport(self) -> tuple[str, str]:
    """Queries perfsnap and generates a report between pre-run and post-run."""
    snap_id = self._TakePerfSnap()
    if snap_id is None:
      self._start_snap_id = None
      return ('', '')

    if self._start_snap_id is None:
      self._start_snap_id = snap_id
      return (f'Start snapshot taken: {snap_id}', '')
    report, _ = self.client_vm_query_tools.IssueSqlCommand(
        f'SELECT perfsnap.report({self._start_snap_id}, {snap_id});',
        ignore_failure=True,
    )
    self._start_snap_id = None
    return (report, '')

  def GetResourceMetadata(self) -> Dict[str, Any]:
    metadata = super().GetResourceMetadata()
    metadata.update({
        'alloydb_columnar_engine': _COLUMNAR_ENGINE.value,
        'alloydb_columnar_engine_size': _COLUMNAR_ENGINE_SIZE.value,
        'alloydb_enable_columnar_recommendation': (
            _ENABLE_COLUMNAR_RECOMMENDATION.value
        ),
        'alloydb_enable_auto_columnarization': (
            _ENABLE_AUTO_COLUMNARIZATION.value
        ),
    })
    if self.express_configuration:
      metadata['alloydb_express_configuration'] = True
    if self.backup_id:
      metadata['alloydb_backup_id'] = self.backup_id
    return metadata

  def _CreateDependencies(self):
    if self.express_configuration:
      return
    util.SetupPrivateServicesAccess(
        self.client_vm.network.network_resource.name, self.project
    )

  def _Create(self) -> None:
    """See base class."""

    # Create or restore a database cluster
    if self.express_configuration:
      database_version_string = self._GetEngineVersionString(
          self.spec.engine_version
      )
      cmd_string = [
          'clusters',
          'create',
          self.cluster_id,
          f'--password={self.spec.database_password}',
          f'--database-version={database_version_string}',
          '--enable-express',
      ]
      self._IssueAlloyDbCreateCommand(cmd_string)

      machine_shape_param = '--cpu-count=1'
      cmd_string = [
          'instances',
          'create',
          self.instance_id,
          f'--cluster={self.cluster_id}',
          machine_shape_param,
          '--instance-type=PRIMARY',
          '--availability-type=ZONAL',
          '--enable-public-dns',
      ]
      self._IssueAlloyDbCreateCommand(cmd_string)
    else:
      if self.backup_id:
        cmd_string = [
            'clusters',
            'restore',
            self.cluster_id,
            f'--backup={self.backup_id}',
            f'--network={self.client_vm.network.network_resource.name}',
            '--allocated-ip-range-name=google-service-range',
        ]
        self._IssueAlloyDbCreateCommand(cmd_string, timeout=RESTORE_TIMEOUT)
      else:
        database_version_string = self._GetEngineVersionString(
            self.spec.engine_version
        )
        cmd_string = [
            'clusters',
            'create',
            self.cluster_id,
            f'--password={self.spec.database_password}',
            f'--network={self.client_vm.network.network_resource.name}',
            '--allocated-ip-range-name=google-service-range',
            f'--database-version={database_version_string}',
        ]

        # Continuous backup is not enabled by default when using gcloud
        if self.spec.backup_enabled:
          cmd_string.append('--enable-continuous-backup')
          cmd_string.append('--continuous-backup-recovery-window-days=1')
        else:
          cmd_string.append('--no-enable-continuous-backup')

        self._IssueAlloyDbCreateCommand(cmd_string)

      if self.spec.db_spec.machine_type is not None:
        machine_shape_param = f'--machine-type={self.spec.db_spec.machine_type}'
      else:
        # Default machine family is n2 if only CPU count is specified.
        machine_shape_param = f'--cpu-count={self.spec.db_spec.cpus}'

      # Create a primary instance
      cmd_string = [
          'instances',
          'create',
          self.instance_id,
          '--cluster=%s' % self.cluster_id,
          machine_shape_param,
          '--instance-type=PRIMARY',
      ]
      if self.spec.high_availability:
        cmd_string.append('--availability-type=REGIONAL')
      else:
        cmd_string.append('--availability-type=ZONAL')
      self._IssueAlloyDbCreateCommand(cmd_string)

    cmd_string = [
        'instances',
        'describe',
        self.instance_id,
        '--cluster=%s' % self.cluster_id,
    ]

    # Assign the endpoint from the describe command
    cmd = self._GetAlloyDbCommand(cmd_string)
    stdout, _, _ = cmd.Issue()
    json_output = json.loads(stdout)
    if self.express_configuration:
      self.endpoint = json_output.get('networkInfo', {}).get(
          'publicDnsName', ''
      ) or json_output.get('ipAddress', '')
      return
    self.endpoint = json_output['ipAddress']

    if _READ_POOL_NODE_COUNT.value:
      self.replica_instance_id = self.instance_id + '-read-replica'
      # Create read replica
      cmd_string = [
          'instances',
          'create',
          self.replica_instance_id,
          f'--cluster={self.cluster_id}',
          machine_shape_param,
          f'--read-pool-node-count={_READ_POOL_NODE_COUNT.value}',
          '--instance-type=READ_POOL',
      ]
      self._IssueAlloyDbCreateCommand(cmd_string)

      # Assign the endpoint for the read replica
      cmd_string = [
          'instances',
          'describe',
          self.replica_instance_id,
          f'--cluster={self.cluster_id}',
      ]
      cmd = self._GetAlloyDbCommand(cmd_string)
      stdout, _, _ = cmd.Issue()
      json_output = json.loads(stdout)
      self.replica_endpoint = json_output['ipAddress']

  def _PostCreate(self) -> None:
    """Sets user password (for restores), applies flags, and updates labels."""
    super()._PostCreate()
    if self.backup_id:
      self._SetUserPassword()
    updated = self.UpdateAlloyDBFlags(
        columnar_engine_size=_COLUMNAR_ENGINE_SIZE.value,
        enable_columnar_recommendation=_ENABLE_COLUMNAR_RECOMMENDATION.value,
        enable_auto_columnarization=_ENABLE_AUTO_COLUMNARIZATION.value,
        enable_index_caching=self.enable_index_caching,
    )
    if updated:
      self.RestartInstance()
    self._UpdateLabels(util.GetDefaultTags())

  @vm_util.Retry(
      timeout=UPDATE_TIMEOUT,
      retryable_exceptions=(
          requests.RequestException,
          errors.Resource.RetryableCreationError,
      ),
  )
  def _SetUserPassword(self) -> None:
    """Updates the cluster database user password via the AlloyDB v1 API."""
    header = {'Authorization': f'Bearer {util.GetAccessToken()}'}
    url = (
        'https://alloydb.googleapis.com/v1/'
        f'projects/{self.project}/locations/{self.region}'
        f'/clusters/{self.cluster_id}/users/{self.spec.database_username}'
    )
    response = requests.patch(
        url,
        headers=header,
        params={'updateMask': 'password'},
        json={'password': self.spec.database_password},
        timeout=_USER_UPDATE_HTTP_TIMEOUT,
    )
    if response.status_code == 200:
      return
    message = (
        'Unable to update AlloyDB user password: '
        f'status code {response.status_code}'
    )
    if response.status_code == 429 or response.status_code >= 500:
      raise errors.Resource.RetryableCreationError(message)
    raise errors.Resource.UpdateError(message)

  def _DescribeCluster(self) -> Dict[str, Any]:
    cmd = util.GcloudCommand(
        self,
        'alloydb',
        'clusters',
        'describe',
        self.cluster_id,
    )
    cmd.flags['project'] = self.project
    cmd.flags['zone'] = []
    cmd.flags['region'] = self.region
    stdout, _, _ = cmd.Issue()
    return json.loads(stdout)

  def _GetLabels(self) -> Dict[str, Any]:
    """Gets labels from the current instance."""
    return self._DescribeCluster().get('labels', {})

  def _UpdateLabels(self, labels: Dict[str, Any]) -> None:
    """Updates the labels of the current instance."""
    header = {'Authorization': f'Bearer {util.GetAccessToken()}'}
    url = (
        'https://alloydb.googleapis.com/v1/'
        f'projects/{self.project}/locations/{self.region}/clusters/{self.cluster_id}'
    )
    # Keep any existing labels
    tags = self._GetLabels()
    tags.update(labels)
    response = requests.patch(
        url,
        headers=header,
        params={'updateMask': 'labels'},
        json={'labels': tags},
    )
    logging.info(
        'Update labels: status code %s, %s', response.status_code, response.text
    )
    if response.status_code != 200:
      raise errors.Resource.UpdateError(
          f'Unable to update AlloyDB cluster: {response.text}'
      )

  def AddTableToColumnarEngine(self, table: str, database_name: str) -> None:
    self.client_vm_query_tools.IssueSqlCommand(
        f"SELECT google_columnar_engine_add('{table}');",
        database_name=database_name,
    )

  def CreateColumnarEngineExtension(self, database_name: str) -> None:
    self.client_vm_query_tools.IssueSqlCommand(
        'CREATE EXTENSION IF NOT EXISTS google_columnar_engine;',
        database_name=database_name,
    )

  def RunColumnarEngineRecommendation(self, database_name: str) -> None:
    self.client_vm_query_tools.IssueSqlCommand(
        'SELECT '
        'google_columnar_engine_run_recommendation'
        "(0, 'FIXED_SIZE', true)",
        database_name=database_name,
    )

  def WaitColumnarEnginePopulates(self, database_name: str):
    self.client_vm_query_tools.IssueSqlCommand(
        'SELECT google_columnar_engine_jobs_wait(14400000)', database_name
    )

  @vm_util.Retry(timeout=UPDATE_TIMEOUT)
  def UpdateAlloyDBFlags(
      self,
      columnar_engine_size: int | None = None,
      enable_columnar_recommendation: bool | None = None,
      enable_auto_columnarization: bool | None = None,
      enable_index_caching: bool | None = None,
      relation: str | None = None,
  ) -> bool:
    """Update flags on an existing AlloyDB instance.

    See https://docs.cloud.google.com/alloydb/docs/reference/database-flags for
    information on individual flags.

    Args:
      columnar_engine_size: Set google_columnar_engine.memory_size_in_mb.
      enable_columnar_recommendation: Set
        google_columnar_engine.enable_columnar_recommendation.
      enable_auto_columnarization: Set
        google_columnar_engine.enable_auto_columnarization.
      enable_index_caching: Set google_columnar_engine.enable_index_caching.
      relation: Set google_columnar_engine.relations.

    Returns:
      True if flags were updated, False otherwise.
    """

    database_flags = []
    flags_updated = False
    if FLAGS.db_flags:
      database_flags += [':'.join(FLAGS.db_flags)]

    if self.enable_columnar_engine:
      database_flags += [
          'google_columnar_engine.enabled=on',
      ]
      if enable_auto_columnarization is not None:
        database_flags += [
            'google_columnar_engine.enable_auto_columnarization='
            f'{"on" if enable_auto_columnarization else "off"}'
        ]
      if columnar_engine_size is not None:
        database_flags += [
            f'google_columnar_engine.memory_size_in_mb={columnar_engine_size}',
        ]
      if enable_columnar_recommendation is not None:
        database_flags += [
            'google_columnar_engine.enable_columnar_recommendation='
            f'{"on" if enable_columnar_recommendation else "off"}'
        ]
      if enable_index_caching is not None:
        database_flags += [
            'google_columnar_engine.enable_index_caching='
            f'{"on" if enable_index_caching else "off"}'
        ]
      if relation:
        database_flags += [f'google_columnar_engine.relations={relation}']
    if database_flags:
      database_flags_str = ':'.join(database_flags)
      cmd_string = [
          'instances',
          'update',
          self.instance_id,
          f'--database-flags=^:^{database_flags_str}',
          f'--cluster={self.cluster_id}',
          '--no-async',
      ]
      cmd = self._GetAlloyDbCommand(cmd_string)
      cmd.Issue(timeout=CREATION_TIMEOUT)
      flags_updated = True
    return flags_updated

  @vm_util.Retry(timeout=UPDATE_TIMEOUT)
  def RestartInstance(self):
    cmd_string = [
        'instances',
        'restart',
        self.instance_id,
        f'--cluster={self.cluster_id}',
        '--no-async',
    ]
    cmd = self._GetAlloyDbCommand(cmd_string)
    cmd.Issue(timeout=CREATION_TIMEOUT)

  def GetColumnarEngineRecommendation(
      self, database_name: str
  ) -> Tuple[int, str]:
    result, _ = self.client_vm_query_tools.IssueSqlCommand(
        'SELECT google_columnar_engine_run_recommendation'
        "(65536, 'PERFORMANCE_OPTIMAL');",
        database_name,
    )
    regex = r'\((\d*),"(.*)"\)'
    return (
        regex_util.ExtractInt(regex, result),
        regex_util.ExtractGroup(regex, result, group=2),
    )

  def _GetAlloyDbCommand(
      self,
      cmd_string: List[str],
  ) -> util.GcloudCommand:
    """Used to issue alloydb command."""
    cmd_string = [self, 'alpha', 'alloydb'] + cmd_string  # pyrefly: ignore[bad-assignment]
    cmd = util.GcloudCommand(*cmd_string)  # pyrefly: ignore[bad-argument-type]
    cmd.flags['project'] = self.project
    cmd.flags['zone'] = []
    cmd.flags['region'] = self.region
    return cmd

  def _IssueAlloyDbCreateCommand(
      self, cmd_string: List[str], timeout: int = CREATION_TIMEOUT
  ) -> Tuple[str, str, int]:
    """Issues an AlloyDB command, handling errors and retries.

    Args:
       cmd_string: The command string to issue.
       timeout: Timeout in seconds for issuing the command.

    Returns:
       A tuple of stdout, stderr, and retcode.
    """
    cmd = self._GetAlloyDbCommand(cmd_string)
    stdout, stderr, retcode = cmd.Issue(
        timeout=timeout, raise_on_failure=False
    )

    if retcode:
      # If the cluster/instance already exists, we can proceed.
      if 'already exists' in stderr:
        return stdout, stderr, retcode
      if 'an internal error has occurred' in stderr:
        raise errors.Resource.RetryableCreationError(
            f'Creation failed due to internal error: {stderr}'
        )
      util.CheckGcloudResponseKnownFailures(stderr, retcode)
      raise errors.VmUtil.IssueCommandError(
          f'Command failed: {cmd_string}\n{stderr}'
      )

    return stdout, stderr, retcode

  def _IsReady(self) -> bool:
    """Return true if the underlying resource is ready."""
    cluster = self._DescribeCluster()
    return cluster['state'] == 'READY'

  def _ApplyDbFlags(self):
    # Database flags is applied during creation.
    pass

  def _Delete(self) -> None:
    """Deletes the underlying resource.

    Implementations of this method should be idempotent since it may
    be called multiple times, even if the resource has already been
    deleted.
    """
    cmd_string = ['clusters', 'delete', self.cluster_id, '--force', '--async']
    cmd = self._GetAlloyDbCommand(cmd_string)
    cmd.Issue()

  def _GetEngineVersionString(self, version: str) -> str:
    """Returns AlloyDB-specific version string for a given database engine.

    Args:
      version: engine version

    Returns:
      (string): AlloyDB-specific name for the requested engine and version.

    Raises:
      NotImplementedError on invalid engine / version combination.
    """
    if version not in ALLOYDB_DATABASE_VERSION_MAPPING:
      valid_versions = ', '.join(ALLOYDB_DATABASE_VERSION_MAPPING.keys())
      raise NotImplementedError(
          f'Version {version} is not supported, supported versions include'
          f' {valid_versions}'
      )

    return ALLOYDB_DATABASE_VERSION_MAPPING[version]
