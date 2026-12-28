# Copyright 2017 PerfKitBenchmarker Authors. All rights reserved.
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

"""Relational DB class.

This is the base implementation of all relational db.
"""

import abc
import dataclasses
import datetime
import logging
import statistics
import time
from typing import Any

from absl import flags
import numpy as np
from perfkitbenchmarker import background_tasks
from perfkitbenchmarker import data
from perfkitbenchmarker import errors
from perfkitbenchmarker import log_util
from perfkitbenchmarker import os_types
from perfkitbenchmarker import relational_db_spec as rdb_spec
from perfkitbenchmarker import resource
from perfkitbenchmarker import sample
from perfkitbenchmarker import sql_engine_utils

# TODO(chunla): Move IAAS flag to file
flags.DEFINE_string(
    'db_engine', None, 'Managed database flavor to use (mysql, postgres)'
)
flags.DEFINE_string(
    'db_engine_version',
    None,
    'Version of the database flavor selected, e.g. 5.7',
)
flags.DEFINE_string(
    'database_name',
    None,
    'Name of the database to create. Defaults to pkb-db-[run-uri]',
)
flags.DEFINE_string(
    'database_username',
    None,
    'Database username. Defaults to pkb-db-user-[run-uri]',
)
flags.DEFINE_string(
    'database_password',
    None,
    'Database password. Defaults to a random 10-character alpha-numeric string',
)
flags.DEFINE_boolean(
    'db_high_availability',
    False,
    'Specifies if the database should be high availability',
)
flags.DEFINE_string(
    'db_high_availability_type',
    None,
    'Specifies high availableity type. (AOAG, FCIS2D, FCIMW)',
)
flags.DEFINE_boolean(
    'db_backup_enabled', True, 'Whether or not to enable automated backups'
)
flags.DEFINE_list(
    'db_zone',
    None,
    'zone or region to launch the database in. '
    "Defaults to the client vm's zone.",
)
flags.DEFINE_list(
    'db_replica_zones',
    [],
    'zones to launch the database replicas in. ',
)
flags.DEFINE_string(
    'client_vm_zone', None, 'zone or region to launch the client in. '
)

flags.DEFINE_integer(
    'client_vm_count', None, 'Number of client vms to provision '
)
flags.DEFINE_string('db_machine_type', None, 'Machine type of the database.')
flags.DEFINE_integer('db_cpus', None, 'Number of Cpus in the database.')
flags.DEFINE_string(
    'db_memory',
    None,
    'Amount of Memory in the database.  Uses the same format '
    'string as custom machine memory type.',
)
flags.DEFINE_integer('db_disk_size', None, 'Size of the database disk in GB.')
flags.DEFINE_integer(
    'db_num_striped_disks',
    None,
    'The number of data disks to stripe together to form one.',
)
flags.DEFINE_string('db_disk_type', None, 'Disk type of the database.')
flags.DEFINE_integer(
    'db_disk_iops',
    None,
    'Disk IOPs to provision for database disks, if provisioning is applicable'
    ' or required. IOPs applies to each disk.',
)
flags.DEFINE_integer(
    'db_disk_throughput',
    None,
    'Disk throughput to provision for database disks, if provisioning is'
    'applicable or required. Throughput applies to each disk.',
)

flags.DEFINE_integer(
    'managed_db_azure_compute_units', None, 'Number of Dtus in the database.'
)
flags.DEFINE_string(
    'managed_db_tier', None, 'Tier in azure. (Basic, Standard, Premium).'
)
flags.DEFINE_string('db_family', None, 'The database family to use.')
flags.DEFINE_string('server_vm_os_type', None, 'OS type of the client vm.')
flags.DEFINE_string('client_vm_os_type', None, 'OS type of the client vm.')
flags.DEFINE_string(
    'server_gcp_min_cpu_platform', None, 'Cpu platform of the server vm.'
)
flags.DEFINE_string(
    'client_gcp_min_cpu_platform', None, 'CPU platform of the client vm.'
)
flags.DEFINE_string(
    'client_vm_machine_type', None, 'Machine type of the client vm.'
)
flags.DEFINE_integer('client_vm_cpus', None, 'Number of Cpus in the client vm.')
flags.DEFINE_string(
    'client_vm_memory',
    None,
    'Amount of Memory in the vm.  Uses the same format '
    'string as custom machine memory type.',
)
flags.DEFINE_integer(
    'client_vm_disk_size', None, 'Size of the client vm disk in GB.'
)
flags.DEFINE_string('client_vm_disk_type', None, 'Disk type of the client vm.')
flags.DEFINE_integer(
    'client_vm_disk_iops',
    None,
    'Disk iops of the database on AWS for client vm.',
)
flags.DEFINE_boolean(
    'use_managed_db',
    True,
    'If true, uses the managed MySql '
    'service for the requested cloud provider. If false, uses '
    'MySql installed on a VM.',
)
flags.DEFINE_list(
    'db_flags',
    '',
    'Flags to apply to the managed relational database '
    "on the cloud that's being used. Example: "
    'binlog_cache_size=4096,innodb_log_buffer_size=4294967295',
)
flags.DEFINE_integer(
    'innodb_buffer_pool_size',
    None,
    'Size of the innodb buffer pool size in GB. '
    'If unset, innodb_buffer_pool_ratio is used.',
)

flags.DEFINE_float(
    'innodb_buffer_pool_ratio',
    0.25,
    'Ratio of the innodb buffer pool size to VM memory. '
    'Ignored if innodb_buffer_pool_size is set.',
    lower_bound=0,
    upper_bound=1,
)

flags.DEFINE_bool(
    'mysql_bin_log', False, 'Flag to turn binary logging on. Defaults to False'
)
flags.DEFINE_integer(
    'innodb_log_file_size',
    1000,
    'Size of the log file in MB. Defaults to 1000M.',
)
flags.DEFINE_integer(
    'postgres_shared_buffer_size',
    None,
    'Size of the shared buffer size in GB. '
    'If unset, postgres_shared_buffer_ratio is used.',
)

flags.DEFINE_float(
    'postgres_shared_buffer_ratio',
    0.25,
    'Ratio of the shared buffer size to VM memory. '
    'Ignored if postgres_shared_buffer_size is set.',
    lower_bound=0,
    upper_bound=1,
)

OPTIMIZE_DB_SYSCTL_CONFIG = flags.DEFINE_bool(
    'optimize_db_sysctl_config',
    True,
    'Flag to run sysctl optimization for IAAS relational database.',
)

SERVER_GCE_NUM_LOCAL_SSDS = flags.DEFINE_integer(
    'server_gce_num_local_ssds',
    0,
    'The number of ssds that should be added to the Server. Note '
    'that the flag only applies for vms that can have a variable '
    'number of local SSDs.',
)
SERVER_GCE_SSD_INTERFACE = flags.DEFINE_enum(
    'server_gce_ssd_interface',
    'SCSI',
    ['SCSI', 'NVME'],
    'The ssd interface for GCE local SSD.',
)

ENABLE_DATA_CACHE = flags.DEFINE_bool(
    'gcp_db_enable_data_cache', False, 'Whether to enable data cache.'
)
DISABLE_SMT = flags.DEFINE_bool(
    'db_disable_smt',
    False,
    'Whether to disable SMT (Simultaneous Multithreading) on the database'
    ' instance.',
)
METRICS_TIME_FORMAT = '%Y-%m-%dT%H:%M:%SZ'


FLAGS = flags.FLAGS


DEFAULT_MYSQL_PORT = 3306
DEFAULT_POSTGRES_PORT = 5432
DEFAULT_SQLSERVER_PORT = 1433

DEFAULT_PORTS = {
    sql_engine_utils.MYSQL: DEFAULT_MYSQL_PORT,
    sql_engine_utils.POSTGRES: DEFAULT_POSTGRES_PORT,
    sql_engine_utils.SQLSERVER: DEFAULT_SQLSERVER_PORT,
}

CLEAR_WAIT_STATS_SQL = "DBCC SQLPERF ('sys.dm_os_wait_stats', CLEAR);"
CAPTURE_IO_STATS_SQL = (
    'select DB_NAME(database_id) as DBName,* from '
    'sys.dm_io_virtual_file_stats(NULL,NULL)'
)

CAPTURE_TRACE_STATUS_SQL = 'DBCC TRACESTATUS(-1)'
CAPTURE_SERVER_EVENT_SESSIONS_SQL = 'SELECT * FROM sys.server_event_sessions'
CAPTURE_SYS_CONFIGURATIONS_SQL = 'SELECT * FROM sys.configurations'
CAPTURE_SYS_INFO_SQL = (
    'SELECT cpu_count,hyperthread_ratio,physical_memory_kb,virtual_memory_kb,'
    'max_workers_count,virtual_machine_type_desc,softnuma_configuration_desc,'
    'sql_memory_model_desc,socket_count,cores_per_socket,numa_node_count,'
    'container_type_desc FROM sys.dm_os_sys_info'
)
CAPTURE_PERFORMANCE_COUNTERS_SQL = (
    'SELECT SYSDATETIME() AS CURRENTTIME,'
    '[cntr_value] AS countervalue,counter_name '
    'FROM sys.dm_os_performance_counters '
    "WHERE ([object_name] LIKE '%Manager%' OR [object_name] LIKE"
    " '%SQL Statistics%') AND [counter_name] IN ('Page life expectancy',"
    "'Buffer cache hit ratio','Buffer cache hit ratio base',"
    "'Lazy writes/sec','Memory Grants Pending','Free list stalls/sec',"
    "'Target Server Memory (KB)','Total Server Memory (KB)',"
    "'Batch Requests/sec')"
)
SELECT_VERSION_SQL = 'SELECT @@VERSION'


class RelationalDbPropertyNotSetError(Exception):
  pass


class RelationalDbEngineNotFoundError(Exception):
  pass


class UnsupportedError(Exception):
  pass


DeploymentType = rdb_spec.DeploymentType


def GetRelationalDbClass(cloud, deployment_type: DeploymentType, engine):
  """Get the RelationalDb class corresponding to 'cloud'.

  Args:
    cloud: name of cloud to get the class for.
    deployment_type: deployment plane (`DeploymentType`).
    engine: database engine type.

  Returns:
    BaseRelationalDb class with the matching cloud and deployment type.
  """
  try:
    return resource.GetResourceClass(
        BaseRelationalDb,
        CLOUD=cloud,
        DEPLOYMENT_TYPE=deployment_type,
        ENGINE=engine,
    )
  except errors.Resource.SubclassNotFoundError:
    pass

  return resource.GetResourceClass(
      BaseRelationalDb, CLOUD=cloud, DEPLOYMENT_TYPE=deployment_type
  )


def VmsToBoot(
    vm_groups: dict[str, Any],
    deployment_type: DeploymentType,
) -> dict[str, Any]:
  """Returns the subset of `vm_groups` to boot for the given deployment plane.

  Only `DeploymentType.IAAS` boots `controller`, `servers`, and
  `servers_replicas` groups; `MANAGED_DB` and `KUBERNETES` only boot client
  groups.

  Args:
    vm_groups: Mapping of VM group name to group spec.
    deployment_type: Deployment plane (`DeploymentType`).

  Returns:
    Filtered mapping of VM groups to boot.
  """
  # TODO(user): Enable replications.
  boot_server_vms = deployment_type == DeploymentType.IAAS
  return {
      name: spec  # pylint: disable=g-complex-comprehension
      for name, spec in vm_groups.items()
      if name == 'clients'
      or name == 'default'
      or (boot_server_vms and name == 'controller')
      or (boot_server_vms and name == 'servers')
      or (boot_server_vms and name == 'servers_replicas')
  }


def FormatMetricsTime(dt: datetime.datetime) -> str:
  """Converts a datetime to UTC and formats it with METRICS_TIME_FORMAT."""
  return dt.astimezone(datetime.timezone.utc).strftime(METRICS_TIME_FORMAT)


@dataclasses.dataclass
class MetricSpec:
  provider_name: str
  sample_name: str
  unit: str
  conversion_func: Any


class BaseRelationalDb(resource.BaseResource):
  """Object representing a relational database Service."""

  DEPLOYMENT_TYPE = DeploymentType.MANAGED_DB
  RESOURCE_TYPE = 'BaseRelationalDb'
  REQUIRED_ATTRS = ['CLOUD', 'DEPLOYMENT_TYPE']
  METRICS_COLLECTION_DELAY_SECONDS = 0

  def __init__(self, relational_db_spec):
    """Initialize the managed relational database object.

    Args:
      relational_db_spec: spec of the managed database.
    """
    super().__init__(
        enable_freeze_restore=relational_db_spec.enable_freeze_restore,
        create_on_restore_error=relational_db_spec.create_on_restore_error,
        delete_on_freeze_error=relational_db_spec.delete_on_freeze_error,
    )
    self.spec = relational_db_spec
    self.engine = self.spec.engine
    self.engine_type = sql_engine_utils.GetDbEngineType(self.engine)
    self.instance_id = 'pkb-db-instance-' + FLAGS.run_uri
    self.port = self.GetDefaultPort()
    self.deployment_type = self.DEPLOYMENT_TYPE
    self.is_managed_db = self.DEPLOYMENT_TYPE == DeploymentType.MANAGED_DB
    self.endpoint = ''
    self.replica_endpoint = ''
    self.client_vms = []
    self.simulated_dataset_size_gb = 0.0
    self.threads_per_core: int | None = None

  @property
  def client_vm(self):
    """Client VM which will drive the database test.

    This is required by subclasses to perform client-vm
    network-specific tasks, such as getting information about
    the VPC, IP address, etc.

    Raises:
      RelationalDbPropertyNotSetError: if the client_vm is missing.

    Returns:
      The client_vm.
    """
    if not hasattr(self, '_client_vm'):
      raise RelationalDbPropertyNotSetError('client_vm is not set')
    return self._client_vm

  # TODO(user): add support for multiple client VMs
  @client_vm.setter
  def client_vm(self, client_vm):
    self._client_vm = client_vm

  def RefreshConnection(self) -> None:
    """Refreshes client-side connection state after heavy prepare operations.

    Subclasses (such as Kubernetes-hosted databases whose pods may reschedule
    during data loading or `ANALYZE`) can override this to re-resolve endpoints
    and restart local proxies like PGAdapter. Default is a no-op.
    """

  def GetNativeClientEnv(self) -> dict[str, str]:
    """Returns environment variables for native (non-proxy) DB clients."""
    return {}

  def GetNativeClientConnectionArgs(self) -> dict[str, str]:
    """Returns connection kwargs for native (non-proxy) DB clients."""
    return {}

  def _GetDbConnectionProperties(
      self,
  ) -> sql_engine_utils.DbConnectionProperties:
    return sql_engine_utils.DbConnectionProperties(
        self.spec.engine,
        self.spec.engine_version,
        self.endpoint,
        self.port,
        self.spec.database_username,
        self.spec.database_password,
        high_availability=self.spec.high_availability,
    )

  # TODO(user): Deprecate in favor of client_vms_query_tools
  @property
  def client_vm_query_tools(self):
    return self.client_vms_query_tools[0]

  @property
  def client_vms_query_tools(self) -> list[sql_engine_utils.ISQLQueryTools]:
    connection_properties = self._GetDbConnectionProperties()
    tools = [
        sql_engine_utils.GetQueryToolsByEngine(vm, connection_properties)
        for vm in self.client_vms
    ]
    return [t for t in tools if t is not None]

  @property
  def client_vm_query_tools_for_replica(
      self,
  ) -> sql_engine_utils.ISQLQueryTools:
    """Query tools to make custom queries on replica."""
    if not self.replica_endpoint:
      raise ValueError('Database does not have replica.')
    connection_properties = sql_engine_utils.DbConnectionProperties(
        self.spec.engine,
        self.spec.engine_version,
        self.replica_endpoint,
        self.port,
        self.spec.database_username,
        self.spec.database_password,
    )
    return sql_engine_utils.GetQueryToolsByEngine(
        self.client_vm, connection_properties
    )

  def SetVms(self, vm_groups):
    self.client_vms = vm_groups[
        'clients' if 'clients' in vm_groups else 'default'
    ]
    # TODO(user): Remove this after moving to multiple client VMs.
    self.client_vm = self.client_vms[0]

  def ClearWaitStats(self) -> None:
    if self.engine_type == sql_engine_utils.SQLSERVER:
      logging.info('Clearing wait stats')
      self.client_vm_query_tools.IssueSqlCommand(CLEAR_WAIT_STATS_SQL)

  def QueryIOStats(self) -> tuple[str, str]:
    if self.engine_type == sql_engine_utils.SQLSERVER:
      logging.info('Querying IO stats')
      return self.client_vm_query_tools.IssueSqlCommand(CAPTURE_IO_STATS_SQL)
    return ('', '')

  def QueryWaitStats(self) -> tuple[str, str]:
    if self.engine_type == sql_engine_utils.SQLSERVER:
      logging.info('Querying wait stats')
      with open(data.ResourcePath('capture_wait_stats.sql'), 'r') as f:
        return self.client_vm_query_tools.IssueSqlCommand(f.read())
    return ('', '')

  def QueryServerVersion(self) -> tuple[str, str]:
    if self.engine_type != sql_engine_utils.SQLSERVER:
      return ('', '')
    logging.info('Querying server version')
    return self.client_vm_query_tools.IssueSqlCommand(SELECT_VERSION_SQL)

  def QueryDatabaseScopedConfigurations(self) -> tuple[str, str]:
    if self.engine_type != sql_engine_utils.SQLSERVER:
      return ('', '')
    logging.info('Querying database scoped configurations')
    with open(
        data.ResourcePath('capture_db_scoped_configurations.sql'), 'r'
    ) as f:
      return self.client_vm_query_tools.IssueSqlCommand(f.read())

  def QueryTraceStatus(self) -> tuple[str, str]:
    if self.engine_type != sql_engine_utils.SQLSERVER:
      return ('', '')
    logging.info('Querying trace status')
    return self.client_vm_query_tools.IssueSqlCommand(CAPTURE_TRACE_STATUS_SQL)

  def QueryServerEventSessions(self) -> tuple[str, str]:
    if self.engine_type != sql_engine_utils.SQLSERVER:
      return ('', '')
    logging.info('Querying server event sessions')
    return self.client_vm_query_tools.IssueSqlCommand(
        CAPTURE_SERVER_EVENT_SESSIONS_SQL
    )

  def QuerySysConfigurations(self) -> tuple[str, str]:
    if self.engine_type != sql_engine_utils.SQLSERVER:
      return ('', '')
    logging.info('Querying sys configurations')
    return self.client_vm_query_tools.IssueSqlCommand(
        CAPTURE_SYS_CONFIGURATIONS_SQL
    )

  def QuerySysInfo(self) -> tuple[str, str]:
    if self.engine_type != sql_engine_utils.SQLSERVER:
      return ('', '')
    logging.info('Querying sys info')
    return self.client_vm_query_tools.IssueSqlCommand(CAPTURE_SYS_INFO_SQL)

  def QueryPerfSnapReport(self) -> tuple[str, str]:
    """Queries PerfSnap report if supported by the engine."""
    return ('', '')

  def LogDatabaseDebugInfo(self) -> None:
    """Logs database debug information."""
    queries = [
        (self.QueryWaitStats, 'Wait Stats'),
        (self.QueryIOStats, 'IO Stats'),
        (self.QueryServerVersion, 'DB Version'),
        (self.QueryDatabaseScopedConfigurations, 'DB Configuration'),
        (self.QueryTraceStatus, 'Trace Status'),
        (self.QueryServerEventSessions, 'Server Event Sessions'),
        (self.QuerySysConfigurations, 'Sys Configurations'),
        (self.QuerySysInfo, 'Sys Info'),
        (self.QueryPerfSnapReport, 'PerfSnap Report'),
    ]

    for query_method, name in queries:
      stdout, _ = query_method()
      if stdout:
        logging.info('%s:\n%s', name, stdout)

  def QueryPerformanceCounters(self) -> tuple[str, str]:
    """Queries and logs performance counters.

    Returns:
      A tuple of stdout and stderr from the command execution.
    """
    if self.engine_type != sql_engine_utils.SQLSERVER:
      return ('', '')
    logging.info('Querying performance counters')
    return self.client_vm_query_tools.IssueSqlCommand(
        CAPTURE_PERFORMANCE_COUNTERS_SQL
    )

  @property
  def port(self):
    """Port (int) on which the database server is listening."""
    if not hasattr(self, '_port'):
      raise RelationalDbPropertyNotSetError('port not set')
    return self._port

  @port.setter
  def port(self, port):
    self._port = int(port)

  def GetResourceMetadata(self):
    """Returns a dictionary of metadata.

    Child classes can extend this if needed.

    Raises:
       RelationalDbPropertyNotSetError: if any expected metadata is missing.
    """
    clients_vm_group = self.spec.vm_groups.get('clients')
    client_vm_spec = getattr(clients_vm_group, 'vm_spec', None)
    client_disk_spec = getattr(clients_vm_group, 'disk_spec', None)

    metadata = {
        'zone': getattr(self.spec.db_spec, 'zone', None),
        'disk_type': getattr(self.spec.db_disk_spec, 'disk_type', None),
        'disk_size': getattr(self.spec.db_disk_spec, 'disk_size', None),
        'engine': self.spec.engine,
        'high_availability': self.spec.high_availability,
        'backup_enabled': self.spec.backup_enabled,
        'engine_version': self.spec.engine_version,
        'client_vm_zone': getattr(client_vm_spec, 'zone', None),
        'deployment_type': str(self.deployment_type),
        'use_managed_db': self.is_managed_db,
        'instance_id': self.instance_id,
        'client_vm_disk_type': getattr(client_disk_spec, 'disk_type', None),
        'client_vm_disk_size': getattr(client_disk_spec, 'disk_size', None),
    }

    if (
        hasattr(self.spec.db_spec, 'machine_type')
        and self.spec.db_spec.machine_type
    ):
      metadata.update({
          'machine_type': self.spec.db_spec.machine_type,
      })
    elif hasattr(self.spec.db_spec, 'cpus') and (
        hasattr(self.spec.db_spec, 'memory')
    ):
      metadata.update({
          'cpus': self.spec.db_spec.cpus,
      })
      metadata.update({
          'memory': self.spec.db_spec.memory,
      })
    elif hasattr(self.spec.db_spec, 'tier') and (
        hasattr(self.spec.db_spec, 'compute_units')
    ):
      metadata.update({
          'tier': self.spec.db_spec.tier,
      })
      metadata.update({
          'compute_units': self.spec.db_spec.compute_units,
      })
    elif self.spec.db_spec is not None:
      raise RelationalDbPropertyNotSetError(
          'Machine type of the database must be set.'
      )

    if hasattr(client_vm_spec, 'machine_type') and client_vm_spec.machine_type:
      metadata.update({
          'client_vm_machine_type': client_vm_spec.machine_type,
      })
    elif hasattr(client_vm_spec, 'cpus') and (
        hasattr(client_vm_spec, 'memory')
    ):
      metadata.update({
          'client_vm_cpus': client_vm_spec.cpus,
      })
      metadata.update({
          'client_vm_memory': client_vm_spec.memory,
      })
    elif client_vm_spec is not None:
      raise RelationalDbPropertyNotSetError(
          'Machine type of the client VM must be set.'
      )

    if FLAGS.db_flags:
      metadata.update({
          'db_flags': FLAGS.db_flags,
      })

    if hasattr(self.spec, 'db_tier'):
      metadata.update({
          'db_tier': self.spec.db_tier,
      })

    if hasattr(self.spec.db_disk_spec, 'provisioned_iops'):
      metadata.update({'disk_iops': self.spec.db_disk_spec.provisioned_iops})
    if hasattr(self.spec.db_disk_spec, 'provisioned_throughput'):
      metadata.update(
          {'disk_throughput_mb': self.spec.db_disk_spec.provisioned_throughput}
      )

    if self.threads_per_core is not None:
      metadata['threads_per_core'] = self.threads_per_core
      if self.threads_per_core == 1:
        metadata['disable_smt'] = True

    return metadata

  @staticmethod
  @abc.abstractmethod
  def GetDefaultEngineVersion(engine: str) -> str:
    """Return the default version (for PKB) for the given database engine.

    Args:
      engine: name of the database engine

    Returns: default version as a string for the given engine.
    """
    raise NotImplementedError('GetDefaultEngineVersion is not implemented.')

  def _SetEndpoint(self):
    """Set the DB endpoint for this instance during _PostCreate."""
    pass

  def _PostCreate(self):
    if self.spec.db_flags:
      self._ApplyDbFlags()
    self._SetEndpoint()
    background_tasks.RunThreaded(
        lambda client_query_tools: client_query_tools.InstallPackages(),
        self.client_vms_query_tools,
    )

    # Add a traceroute command to the client VM to ensure that the database is
    # accessible. This also informs the baseline latency of the network.
    if self.client_vm.OS_TYPE in os_types.LINUX_OS_TYPES and self.endpoint:
      self.client_vm.RemoteCommand(
          'sudo apt-get install -y tcptraceroute', ignore_failure=True
      )
      self.client_vm.RemoteCommand(
          f'tcptraceroute {self.endpoint} {self.port}', ignore_failure=True
      )

  def UpdateCapacityForLoad(self) -> None:
    """Updates infrastructure to the correct capacity for loading."""
    pass

  def UpdateCapacityForRun(self) -> None:
    """Updates infrastructure to the correct capacity for running."""
    pass

  def _ApplyDbFlags(self):
    """Apply Flags on the database."""
    raise NotImplementedError(
        'Managed Db flags is not supported for %s' % type(self).__name__
    )

  def GetDefaultPort(self):
    """Returns default port for the db engine from the spec."""
    engine = sql_engine_utils.GetDbEngineType(self.spec.engine)
    if engine not in DEFAULT_PORTS:
      raise NotImplementedError(
          'Default port not specified for engine {}'.format(engine)
      )
    return DEFAULT_PORTS[engine]

  def CreateDatabase(self, database_name: str) -> tuple[str, str]:
    """Creates the database."""
    return self.client_vms_query_tools[0].CreateDatabase(database_name)

  def DeleteDatabase(self, database_name: str) -> tuple[str, str]:
    """Deletes the database."""
    return self.client_vms_query_tools[0].DeleteDatabase(database_name)

  def Failover(self):
    """Fail over the database.  Throws exception if not high available."""
    if not self.spec.high_availability:
      raise RuntimeError(
          "Attempt to fail over a database that isn't marked as high available"
      )
    self._FailoverHA()

  def _FailoverHA(self):
    """Fail over from master to replica."""
    raise NotImplementedError('Failover is not implemented.')

  def RestartDatabase(self):
    """Restarts all the database services in the benchmark.

    Args: None

    Returns: none
    """
    raise NotImplementedError('Restart database is not implemented.')

  def _GetMetricsToCollect(self) -> list[MetricSpec]:
    """Returns a list of metrics to collect.

    Each element in the list is a tuple containing:
      - metric_name: The name of the metric in the provider's monitoring system.
      - metric_sample_name: The name to use for the metric in the samples.
      - unit: The unit of the metric.
      - conversion_func: A function to apply to the metric value (or None).
    """
    return []

  def _CollectProviderMetric(
      self,
      metric: MetricSpec,
      start_time: datetime.datetime,
      end_time: datetime.datetime,
      collect_percentiles: bool = False,
  ) -> list[sample.Sample]:
    """Collects a single metric from the provider's monitoring system.

    Args:
      metric: The metric to collect.
      start_time: The start time of the query interval.
      end_time: The end time of the query interval.
      collect_percentiles: Whether to collect percentiles for the metric.

    Returns:
      A list of sample.Sample objects.
    """
    del self, metric, start_time, end_time, collect_percentiles
    return []

  def _CreateSamples(
      self,
      points: list[tuple[datetime.datetime, float]],
      metric_sample_name: str,
      unit: str,
      collect_percentiles: bool = False,
  ) -> list[sample.Sample]:
    """Creates a list of samples from a list of (timestamp, value) points."""
    if not points:
      logging.warning('No values found for metric %s', metric_sample_name)
      return []
    points.sort(key=lambda x: x[0])
    timestamps = [p[0] for p in points]
    values = [p[1] for p in points]
    avg_val = statistics.mean(values)
    min_val = min(values)
    max_val = max(values)
    samples = []
    samples.append(
        sample.Sample(f'{metric_sample_name}_min', min_val, unit, metadata={})
    )
    samples.append(
        sample.Sample(f'{metric_sample_name}_max', max_val, unit, metadata={})
    )
    samples.append(
        sample.Sample(
            f'{metric_sample_name}_average', avg_val, unit, metadata={}
        )
    )
    if collect_percentiles:
      percentiles_to_collect = [10, 20, 30, 40, 50, 60, 70, 80, 90]
      # Note that this uses linear interpolation to calculate the percentiles.
      percentile_values = np.percentile(values, percentiles_to_collect)
      for percentile, value in zip(percentiles_to_collect, percentile_values):
        name = f'p{percentile}'
        samples.append(
            sample.Sample(
                f'{metric_sample_name}_{name}', value, unit, metadata={}
            )
        )
    samples.append(
        sample.CreateTimeSeriesSample(
            values,
            [t.timestamp() for t in timestamps],
            f'{metric_sample_name}_time_series',
            unit,
            60,
        )
    )
    log_util.LogToShortLogAndRoot(
        f'{metric_sample_name}: average={avg_val:.2f}, min={min_val:.2f}, '
        f'max={max_val:.2f}, count={len(values)}'
    )
    human_readable_ts = [f'{t}: {v:.2f} {unit}' for t, v in reversed(points)]
    log_util.LogToShortLogAndRoot(
        f'{metric_sample_name}_time_series:\n' + '\n'.join(human_readable_ts)
    )
    return samples

  def CollectMetrics(
      self, start_time: datetime.datetime, end_time: datetime.datetime
  ) -> list[sample.Sample]:
    """Collects and returns performance metrics after the run phase.

    Args:
      start_time: The start time of the run phase.
      end_time: The end time of the run phase.

    Returns:
      A list of sample.Sample instances containing the collected metrics.
    """
    logging.info(
        'Collecting metrics for time range: %s to %s',
        start_time.strftime(METRICS_TIME_FORMAT),
        end_time.strftime(METRICS_TIME_FORMAT),
    )

    time_to_wait = (
        end_time
        - datetime.datetime.now()
        + datetime.timedelta(seconds=self.METRICS_COLLECTION_DELAY_SECONDS)
    )
    if time_to_wait.total_seconds() > 0:
      logging.info(
          'Waiting %s seconds for metrics to be available.',
          int(time_to_wait.total_seconds()),
      )
      time.sleep(time_to_wait.total_seconds())

    metrics_to_collect = self._GetMetricsToCollect()
    all_samples = []
    for metric in metrics_to_collect:
      all_samples.extend(
          self._CollectProviderMetric(metric, start_time, end_time)
      )
    return all_samples
