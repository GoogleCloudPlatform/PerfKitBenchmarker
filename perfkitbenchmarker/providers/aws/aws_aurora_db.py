# Copyright 2022 PerfKitBenchmarker Authors. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Managed relational database provisioning and teardown for AWS Aurora."""

import datetime
import json
import time
from typing import Any

from absl import flags
from absl import logging
from perfkitbenchmarker import errors
from perfkitbenchmarker import relational_db
from perfkitbenchmarker import sample
from perfkitbenchmarker import sql_engine_utils
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.providers.aws import aws_relational_db
from perfkitbenchmarker.providers.aws import flags as aws_flags
from perfkitbenchmarker.providers.aws import util

FLAGS = flags.FLAGS

DEFAULT_MYSQL_AURORA_VERSION = '8.0'
DEFAULT_POSTGRES_AURORA_VERSION = '17'

_MAP_ENGINE_TO_DEFAULT_VERSION = {
    sql_engine_utils.AURORA_MYSQL: DEFAULT_MYSQL_AURORA_VERSION,
    sql_engine_utils.AURORA_POSTGRES: DEFAULT_POSTGRES_AURORA_VERSION,
}

_AURORA_ENGINES = [
    sql_engine_utils.AURORA_MYSQL,
    sql_engine_utils.AURORA_POSTGRES,
]

_STATUS_WAIT_TIMEOUT_SECONDS = 30 * 60


class AuroraStatusChangeError(Exception):
  """Error raised when the Aurora cluster status is not the expected one."""


class AwsAuroraRelationalDb(aws_relational_db.BaseAwsRelationalDb):
  """Implements the aurora database for AWS."""

  CLOUD = 'AWS'
  DEPLOYMENT_TYPE = relational_db.DeploymentType.MANAGED_DB
  ENGINE = _AURORA_ENGINES

  def __init__(self, relational_db_spec):
    super().__init__(relational_db_spec)
    self.cluster_id = 'pkb-db-cluster-' + FLAGS.run_uri
    self.storage_type = aws_flags.AURORA_STORAGE_TYPE.value
    self.snapshot_id = self.spec.aws_aurora_snapshot_identifier
    self._load_machine_type = self.spec.db_spec.machine_type
    if self.spec.load_machine_type is not None:
      self._load_machine_type = self.spec.load_machine_type
    self.serverless_scaling_configuration = {}
    self._cluster_created = False

  def _ShouldResolveEngineVersion(self) -> bool:
    # Skip for snapshot restores (which must match the snapshot's version) and
    # express configuration (which omits --engine-version).
    return (
        not self.snapshot_id and not self.spec.aws_aurora_express_configuration
    )

  def _Create(self):
    """Creates the AWS RDS instance.

    Raises:
      Exception: if unknown how to create self.spec.engine.
    """
    zones_needed_for_high_availability = len(self.zones) > 1
    if zones_needed_for_high_availability != self.spec.high_availability:
      raise Exception(
          'When db_high_availability is true, multiple '
          'zones must be specified.  When '
          'db_high_availability is false, one zone '
          'should be specified.   '
          'db_high_availability: {}  '
          'zone count: {} '.format(self.spec.high_availability, len(self.zones))
      )

    engine_version = self.resolved_engine_version

    shared_args = [
        '--db-cluster-identifier=%s' % self.cluster_id,
        '--engine=%s' % self.spec.engine,
        '--region=%s' % self.region,
    ]
    subcommand = (
        'restore-db-cluster-from-snapshot'
        if self.snapshot_id
        else 'create-db-cluster'
    )
    cmd = util.AWS_PREFIX + ['rds', subcommand] + shared_args
    if self.snapshot_id:
      cmd.extend([
          '--snapshot-identifier=%s' % self.snapshot_id,
          '--engine-version=%s' % engine_version,
          '--db-subnet-group-name=%s' % self.db_subnet_group_name,
          '--vpc-security-group-ids=%s' % self.security_group_id,
          '--availability-zones=%s' % self.spec.zones[0],
          '--storage-type=%s' % self.storage_type,
      ])
    else:
      cmd.append('--backup-retention-period=1')  # backups cannot be disabled
      if self.spec.aws_aurora_express_configuration:
        cmd.append('--with-express-configuration')
      else:
        cmd.extend([
            '--engine-version=%s' % engine_version,
            '--master-username=%s' % self.spec.database_username,
            '--master-user-password=%s' % self.spec.database_password,
            '--db-subnet-group-name=%s' % self.db_subnet_group_name,
            '--vpc-security-group-ids=%s' % self.security_group_id,
            '--availability-zones=%s' % self.spec.zones[0],
            '--storage-type=%s' % self.storage_type,
        ])
    cmd.extend(['--tags'] + util.MakeFormattedDefaultTags())

    stdout, _, _ = vm_util.IssueCommand(cmd)
    self._cluster_created = True
    json_output = json.loads(stdout)
    if self.snapshot_id:
      master_username = json_output.get('DBCluster', {}).get('MasterUsername')
      if master_username:
        self.spec.database_username = master_username
    for member in json_output.get('DBCluster', {}).get('DBClusterMembers', []):
      self.all_instance_ids.append(member['DBInstanceIdentifier'])

    if self.spec.aws_aurora_express_configuration:
      self.spec.db_spec.machine_type = 'aurora_serverless'
      scaling_config = json_output.get('DBCluster', {}).get(
          'ServerlessV2ScalingConfiguration', {}
      )
      if scaling_config:
        self.serverless_scaling_configuration = scaling_config
      return

    for zone in self.zones:
      # The first instance is assumed to be writer -
      # and so use the instance_id  for that id.
      if zone == self.zones[0]:
        instance_identifier = self.instance_id
      else:
        instance_identifier = self.instance_id + '-' + zone

      self.all_instance_ids.append(instance_identifier)

      cmd = (
          util.AWS_PREFIX
          + [
              'rds',
              'create-db-instance',
              '--db-instance-identifier=%s' % instance_identifier,
              '--db-cluster-identifier=%s' % self.cluster_id,
              '--engine=%s' % self.spec.engine,
              '--engine-version=%s' % engine_version,
              '--no-auto-minor-version-upgrade',
              '--db-instance-class=%s' % self.spec.db_spec.machine_type,
              '--region=%s' % self.region,
              '--availability-zone=%s' % zone,
              '--tags',
          ]
          + util.MakeFormattedDefaultTags()
      )
      vm_util.IssueCommand(cmd)

  def _PostCreate(self):
    """Perform general post create operations on the cluster.

    Raises:
       Exception:  If could not ready the instance after modification to
                   multi-az.
    """
    if self.snapshot_id:
      self._WaitForStatus('available')
      cmd = util.AWS_PREFIX + [
          'rds',
          'modify-db-cluster',
          '--db-cluster-identifier=%s' % self.cluster_id,
          '--master-user-password=%s' % self.spec.database_password,
          '--apply-immediately',
          '--region=%s' % self.region,
      ]
      vm_util.IssueCommand(cmd)
      self._WaitForStatus('available')
    super()._PostCreate()
    self._SetPrimaryAndSecondaryZones()

  def _WaitUntilReady(self) -> None:
    """Waits & retries until the resource is ready."""
    # Poll with a shorter interval for express configuration.
    if self.spec.aws_aurora_express_configuration:

      @vm_util.Retry(
          poll_interval=1,
          fuzz=0,
          timeout=self.READY_TIMEOUT,
          retryable_exceptions=(errors.Resource.RetryableCreationError,),
      )
      def _InnerWaitUntilReady() -> None:
        if not self._IsReady(poll_interval=1):
          raise errors.Resource.RetryableCreationError('Not yet ready')

      _InnerWaitUntilReady()
    else:
      super()._WaitUntilReady()

  def _UpdateClusterClass(self, instance_class: str) -> None:
    """Updates DBInstanceClass for all instances in the cluster."""
    for db_instance in self.all_instance_ids:
      self._UpdateInstanceClass(db_instance, instance_class)

  def _UpdateInstanceClass(self, instance_id: str, instance_class: str) -> None:
    """Updates DBInstanceClass for the writer instance."""
    current_instance_class = self._DescribeInstance(instance_id)['DBInstances'][
        0
    ]['DBInstanceClass']
    if current_instance_class != instance_class:
      logging.info(
          'Updating capacity from %s to %s',
          current_instance_class,
          instance_class,
      )
      cmd = util.AWS_PREFIX + [
          'rds',
          'modify-db-instance',
          '--db-instance-identifier=%s' % instance_id,
          '--region=%s' % self.region,
          '--db-instance-class=%s' % instance_class,
          '--apply-immediately',
      ]
      vm_util.IssueCommand(cmd, raise_on_failure=True)
      while not self._IsInstanceReady(instance_id=instance_id):
        time.sleep(5)

  def UpdateCapacityForLoad(self) -> None:
    """See base class."""
    self._UpdateClusterClass(self._load_machine_type)

  def UpdateCapacityForRun(self) -> None:
    """See base class."""
    self._UpdateClusterClass(self.spec.db_spec.machine_type)

  def _DescribeCluster(self):
    cmd = util.AWS_PREFIX + [
        'rds',
        'describe-db-clusters',
        '--db-cluster-identifier=%s' % self.cluster_id,
        '--region=%s' % self.region,
    ]
    stdout, _, retcode = vm_util.IssueCommand(cmd, raise_on_failure=False)
    if retcode != 0:
      return None
    json_output = json.loads(stdout)
    return json_output

  def _ClusterExists(self):
    """Returns true if the underlying cluster exists."""
    json_output = self._DescribeCluster()
    if json_output:
      return True
    return False

  def _Exists(self):
    """Returns true if the underlying cluster and instances exist."""
    if not self._ClusterExists():
      return False
    return super()._Exists()

  def _SetEndpoint(self):
    """Assigns the ports and endpoints from the cluster_id to self.

    These will be used to communicate with the data base.
    """
    json_output = self._DescribeCluster()
    self.endpoint = json_output['DBClusters'][0]['Endpoint']
    if 'ReaderEndpoint' in json_output['DBClusters'][0]:
      self.replica_endpoint = json_output['DBClusters'][0]['ReaderEndpoint']

  def _FailoverHA(self):
    """Fail over from master to replica."""
    new_primary_id = self.all_instance_ids[1]
    cmd = util.AWS_PREFIX + [
        'rds',
        'failover-db-cluster',
        '--db-cluster-identifier=%s' % self.cluster_id,
        '--target-db-instance-identifier=%s' % new_primary_id,
        '--region=%s' % self.region,
    ]
    vm_util.IssueCommand(cmd)

  @vm_util.Retry(
      timeout=_STATUS_WAIT_TIMEOUT_SECONDS,
      poll_interval=10,
      retryable_exceptions=(AuroraStatusChangeError,),
  )
  def _WaitForStatus(self, target_status: str) -> None:
    """Waits for the Aurora cluster to reach a target status."""
    json_output = self._DescribeCluster()
    cluster = json_output['DBClusters'][0]
    status = cluster['Status']
    pending_values = cluster.get('PendingModifiedValues')
    if status != target_status or pending_values:
      raise AuroraStatusChangeError(
          f'Cluster {self.cluster_id} is {status} (pending: {pending_values}).'
          f' Waiting for {target_status}.'
      )

  def Stop(self):
    """Stops the Aurora cluster."""
    if not self.cluster_id:
      return
    logging.info('Stopping Aurora cluster %s', self.cluster_id)
    cmd = util.AWS_PREFIX + [
        'rds',
        'stop-db-cluster',
        '--db-cluster-identifier=%s' % self.cluster_id,
        '--region=%s' % self.region,
    ]
    vm_util.IssueCommand(cmd, raise_on_failure=False)
    self._WaitForStatus('stopped')

  def Start(self):
    """Starts the Aurora cluster."""
    if not self.cluster_id:
      return
    logging.info('Starting Aurora cluster %s', self.cluster_id)
    cmd = util.AWS_PREFIX + [
        'rds',
        'start-db-cluster',
        '--db-cluster-identifier=%s' % self.cluster_id,
        '--region=%s' % self.region,
    ]
    vm_util.IssueCommand(cmd, raise_on_failure=False)
    self._WaitForStatus('available')

  def _DeleteResource(self):
    """Deletes the Aurora resource, including partially created clusters."""
    if not self.created and self._cluster_created:
      self.created = True
    super()._DeleteResource()

  def _Delete(self):
    """Deletes the aurora cluster."""
    super()._Delete()

    cmd = util.AWS_PREFIX + [
        'rds',
        'delete-db-cluster',
        '--db-cluster-identifier=%s' % self.cluster_id,
        '--skip-final-snapshot',
        '--region',
        self.region,
    ]
    vm_util.IssueCommand(cmd, raise_on_failure=False)

    @vm_util.Retry(
        poll_interval=60,
        fuzz=0,
        timeout=3600,
        retryable_exceptions=(errors.Resource.RetryableDeletionError,),
    )
    def WaitUntilClusterDeleted():
      if self._ClusterExists():
        raise errors.Resource.RetryableDeletionError('Not yet deleted')

    WaitUntilClusterDeleted()

  @staticmethod
  def GetDefaultEngineVersion(engine):
    """Returns the default version of a given database engine.

    Args:
      engine (string): type of database (my_sql or postgres).

    Returns:
      (string): Default engine version.
    Raises:
      Exception: If unrecognized engine is specified.
    """
    if engine not in _MAP_ENGINE_TO_DEFAULT_VERSION:
      # pylint: disable-next=broad-exception-raised
      raise Exception('Unspecified default version for {}'.format(engine))
    return _MAP_ENGINE_TO_DEFAULT_VERSION[engine]

  def GetResourceMetadata(self) -> dict[str, Any]:
    metadata = super().GetResourceMetadata()
    metadata['aurora_storage_type'] = self.storage_type
    if self.snapshot_id:
      metadata['aws_aurora_snapshot_identifier'] = self.snapshot_id
    if self.spec.aws_aurora_express_configuration:
      metadata['aws_aurora_express_configuration'] = True
    if self.serverless_scaling_configuration:
      metadata['aurora_serverless_min_capacity'] = (
          self.serverless_scaling_configuration.get('MinCapacity')
      )
      metadata['aurora_serverless_max_capacity'] = (
          self.serverless_scaling_configuration.get('MaxCapacity')
      )
    return metadata

  def _GetMetricsToCollect(self) -> list[relational_db.MetricSpec]:
    """Returns a list of metrics to collect."""
    metrics = aws_relational_db.RDS_COMMON_METRICS
    for metric in metrics:
      if 'DBClusterIdentifier' in metric.dimensions:
        metric.dimensions['DBClusterIdentifier'] = self.cluster_id
      elif 'DBInstanceIdentifier' in metric.dimensions:
        metric.dimensions['DBInstanceIdentifier'] = self.instance_id
    return metrics  # pyrefly: ignore[bad-return]

  def CollectMetrics(
      self, start_time: datetime.datetime, end_time: datetime.datetime
  ) -> list[sample.Sample]:
    """Collects and returns performance metrics after a run phase."""
    results = super().CollectMetrics(start_time, end_time)
    results.extend(
        self._CreateSamples(
            [
                (start_time, self.simulated_dataset_size_gb),
                (end_time, self.simulated_dataset_size_gb),
            ],
            'disk_bytes_used',
            'GB',
        )
    )

    return results
