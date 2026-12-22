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

"""Benchmarking SQLServer with the Hammerdb benchmark.

This benchmark uses Windows as the OS for both the database server and the
HammerDB client(s).
"""

import datetime
import logging
import threading
import time
from typing import Any

from absl import flags
from perfkitbenchmarker import configs
from perfkitbenchmarker import errors
from perfkitbenchmarker import relational_db
from perfkitbenchmarker import sample
from perfkitbenchmarker import sql_engine_utils
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.linux_benchmarks import hammerdbcli_benchmark as linux_hammerdb_benchmark
from perfkitbenchmarker.linux_packages import hammerdb as linux_hammerdb
from perfkitbenchmarker.windows_packages import hammerdb

FLAGS = flags.FLAGS

BENCHMARK_NAME = linux_hammerdb_benchmark.BENCHMARK_NAME
BENCHMARK_CONFIG = """
hammerdbcli:
  description: Runs hammerdb against specified databases.
  relational_db:
    engine: sqlserver
    db_spec:
      GCP:
        machine_type:
          cpus: 4
          memory: 7680MiB
        zone: us-central1-c
      AWS:
        machine_type: db.m5.xlarge
        zone: us-west-1a
      Azure:
        machine_type:
          compute_units: 500
        zone: eastus
    db_disk_spec:
        GCP:
          disk_size: 500
          disk_type: pd-ssd
          num_striped_disks: 1
          mount_point: /scratch
        AWS:
          disk_size: 500
          disk_type: gp2
          num_striped_disks: 1
          mount_point: /scratch
        Azure:
          disk_size: 500
          disk_type: Premium_LRS
          num_striped_disks: 1
          mount_point: /scratch
    vm_groups:
      controller:
        os_type: windows2022_desktop
        vm_spec:
          GCP:
            machine_type: n2-standard-4
            zone: us-central1-b
          AWS:
            machine_type: m7i.large
            zone: us-east-1a
          Azure:
            machine_type: Standard_D2s_v6
            zone: eastus
        disk_spec:
          GCP:
            disk_type: pd-ssd
            disk_size: 500
            mount_point: /scratch
          AWS:
            disk_type: gp3
            disk_size: 500
            mount_point: /scratch
          Azure:
            disk_type: PremiumV2_LRS
            disk_size: 500
            mount_point: /scratch
      servers_replicas:
        os_type: windows2022_desktop_sqlserver_2019_standard
        vm_spec: *default_dual_core
        disk_spec: *default_500_gb
      servers:
        os_type: windows2022_desktop_sqlserver_2019_standard
        vm_spec: *default_dual_core
        disk_spec: *default_500_gb
      clients:
        os_type: windows2022_desktop
        vm_spec: *default_dual_core
        disk_spec: *default_500_gb
"""


def GetConfig(user_config):
  """Load and return benchmark config.

  Args:
    user_config: user supplied configuration (flags and config file)

  Returns:
    loaded benchmark configuration
  """
  config = configs.LoadConfig(BENCHMARK_CONFIG, user_config, BENCHMARK_NAME)
  config['relational_db']['vm_groups']['controller']['vm_count'] = 0
  config['relational_db']['vm_groups']['servers_replicas']['vm_count'] = 0
  if FLAGS.db_high_availability and not FLAGS.use_managed_db:
    # We need two additional vms for sql ha deployment.
    # First vm to act as the second node in sql cluster
    # and additional vm to act as a domain controller.
    config['relational_db']['vm_groups']['servers_replicas']['vm_count'] = 1
    config['relational_db']['vm_groups']['servers']['vm_count'] = 1
    config['relational_db']['vm_groups']['controller']['vm_count'] = 1

    if FLAGS.db_high_availability_type == 'FCIMW':
      config['relational_db']['vm_groups']['servers']['disk_spec'][FLAGS.cloud][
          'multi_writer_mode'
      ] = True
      config['relational_db']['vm_groups']['servers']['disk_spec'][FLAGS.cloud][
          'multi_writer_group_name'
      ] = 'sqlsrv'

  return config


def CheckPrerequisites(benchmark_config):
  """Verifies that benchmark flags and configuration are valid."""
  linux_hammerdb.CheckPrerequisites(benchmark_config)
  if (
      hammerdb.HAMMERDB_OPTIMIZED_SERVER_CONFIGURATION.value
      != hammerdb.NON_OPTIMIZED
  ):
    raise errors.Setup.InvalidFlagConfigurationError(
        'Non-optimized hammerdbcli_optimized_server_configuration'
        ' is not implemented.'
    )


_AOAG_SEEDING_TIMEOUT_SEC = 120
_AOAG_SEEDING_POLL_INTERVAL_SEC = 5
_AOAG_REPLICA_STATE_PREFIX = 'AOAG_REPLICA_STATE|'
_AOAG_SEEDING_STATE_PREFIX = 'AOAG_SEEDING_STATE|'


def _IsSqlServerAoag(db: relational_db.BaseRelationalDb) -> bool:
  """Returns True if the database is configured with SQL Server AOAG."""
  return bool(
      db.spec.high_availability and db.spec.high_availability_type == 'AOAG'
  )


def _GetAoagVms(db: Any) -> list[Any]:
  """Returns the server and replica VMs for an AOAG database."""
  assert db.replica_vms, 'AOAG deployment requires at least one replica VM.'
  return [db.server_vm, *db.replica_vms]


def _DropDatabase(db: Any, db_name: str) -> None:
  """Drops an existing HammerDB database, handling AOAG cleanup if needed."""
  if _IsSqlServerAoag(db):
    aoag_name = sql_engine_utils.SQLSERVER_AOAG_NAME
    # Remove from the availability group in a separate batch before dropping
    # so SQL Server clears AG metadata before ALTER/DROP DATABASE runs.
    remove_from_aoag_sql = (
        'IF EXISTS ('
        'SELECT 1 FROM sys.availability_databases_cluster adc '
        'JOIN sys.availability_groups ag ON adc.group_id = ag.group_id '
        f"WHERE ag.name = N'{aoag_name}' AND adc.database_name = N'{db_name}'"
        ') '
        f'BEGIN ALTER AVAILABILITY GROUP [{aoag_name}] '
        f'REMOVE DATABASE [{db_name}]; END;'
    )
    db.client_vm_query_tools.IssueSqlCommand(
        remove_from_aoag_sql, timeout=60 * 20, fail_on_error=True
    )
    drop_primary_sql = (
        f"IF EXISTS (SELECT name FROM sys.databases WHERE name = N'{db_name}') "
        'BEGIN '
        f"IF EXISTS (SELECT 1 FROM sys.databases WHERE name = N'{db_name}' "
        "AND state_desc = N'ONLINE') "
        f'BEGIN ALTER DATABASE [{db_name}] SET SINGLE_USER '
        'WITH ROLLBACK IMMEDIATE; END; '
        f'DROP DATABASE [{db_name}]; '
        'END;'
    )
    db.client_vm_query_tools.IssueSqlCommand(
        drop_primary_sql, timeout=60 * 20, fail_on_error=True
    )
    # Removing a database from an AG leaves it in RESTORING state on the
    # secondary replica, which blocks automatic seeding on retry. Clean up any
    # leftover database on all AG nodes (primary is a no-op).
    replica_drop_sql = (
        f"IF EXISTS (SELECT 1 FROM sys.databases WHERE name = N'{db_name}' "
        'AND replica_id IS NOT NULL) '
        f'BEGIN ALTER DATABASE [{db_name}] SET HADR OFF; END;\n'
        'GO\n'
        f"IF EXISTS (SELECT 1 FROM sys.databases WHERE name = N'{db_name}') "
        'BEGIN '
        f"IF EXISTS (SELECT 1 FROM sys.databases WHERE name = N'{db_name}' "
        "AND state_desc = N'ONLINE') "
        f'BEGIN ALTER DATABASE [{db_name}] SET SINGLE_USER '
        'WITH ROLLBACK IMMEDIATE; END; '
        f'DROP DATABASE [{db_name}]; '
        'END;'
    )
    for aoag_vm in _GetAoagVms(db):
      aoag_vm.RemoteCommand(
          f'sqlcmd -C -b -Q "{replica_drop_sql}"', timeout=60 * 20
      )
    return

  drop_sql = (
      f"IF EXISTS (SELECT name from sys.databases WHERE (name = N'{db_name}'))"
      '\n          BEGIN\n'
      f'              ALTER DATABASE [{db_name}] SET SINGLE_USER'
      ' WITH ROLLBACK IMMEDIATE;\n'
      f'              DROP DATABASE [{db_name}];\n'
      '          END;'
  )
  db.client_vm_query_tools.IssueSqlCommand(drop_sql, timeout=60 * 20)


def _ParseAoagReplicaStates(stdout: str) -> list[tuple[str, str, str]]:
  """Parses AOAG_REPLICA_STATE|server|sync_state|sync_health rows."""
  states = []
  for raw_line in stdout.splitlines():
    line = raw_line.strip()
    if not line.startswith(_AOAG_REPLICA_STATE_PREFIX):
      continue
    parts = line.split('|')
    if len(parts) == 4:
      states.append((parts[1].strip(), parts[2].strip(), parts[3].strip()))
  return states


def _WaitForAoagDatabaseSynchronized(
    db: Any,
    db_name: str,
    timeout_sec: int = _AOAG_SEEDING_TIMEOUT_SEC,
    poll_interval_sec: int = _AOAG_SEEDING_POLL_INTERVAL_SEC,
) -> None:
  """Waits until an AOAG database is joined and SYNCHRONIZED on all replicas."""
  aoag_name = sql_engine_utils.SQLSERVER_AOAG_NAME
  expected_replicas = max(len(_GetAoagVms(db)), 2)
  status_sql = (
      'SET NOCOUNT ON; '
      "SELECT '" + _AOAG_REPLICA_STATE_PREFIX + "' + "
      "ISNULL(ar.replica_server_name, N'UNKNOWN') + '|' + "
      "ISNULL(drs.synchronization_state_desc, N'NOT_JOINED') + '|' + "
      "ISNULL(drs.synchronization_health_desc, N'UNKNOWN') "
      'FROM sys.availability_replicas ar '
      'JOIN sys.availability_groups ag ON ar.group_id = ag.group_id '
      'LEFT JOIN sys.availability_databases_cluster adc '
      'ON adc.group_id = ag.group_id '
      f"AND adc.database_name = N'{db_name}' "
      'LEFT JOIN sys.dm_hadr_database_replica_states drs '
      'ON drs.group_id = ag.group_id '
      'AND drs.replica_id = ar.replica_id '
      'AND drs.group_database_id = adc.group_database_id '
      f"WHERE ag.name = N'{aoag_name}';"
  )
  last_states: list[tuple[str, str, str]] = []

  @vm_util.Retry(
      poll_interval=poll_interval_sec,
      max_retries=-1,
      timeout=timeout_sec,
      fuzz=0,
      retryable_exceptions=(errors.Resource.RetryableGetError,),
  )
  def _PollReplicaStates() -> None:
    nonlocal last_states
    stdout, _ = db.client_vm_query_tools.IssueSqlCommand(
        status_sql, timeout=60 * 5, fail_on_error=True
    )
    last_states = _ParseAoagReplicaStates(stdout)
    if len(last_states) >= expected_replicas and all(
        sync_state == 'SYNCHRONIZED' for _, sync_state, _ in last_states
    ):
      logging.info(
          'AOAG database [%s] synchronized across replicas: %s',
          db_name,
          last_states,
      )
      return
    raise errors.Resource.RetryableGetError(
        f'AOAG database [{db_name}] not yet synchronized: {last_states}'
    )

  try:
    _PollReplicaStates()
    return
  except vm_util.TimeoutExceededRetryError:
    pass

  seeding_sql = (
      'SET NOCOUNT ON; '
      'SELECT TOP 5 '
      "'" + _AOAG_SEEDING_STATE_PREFIX + "' + "
      "ISNULL(s.current_state, N'UNKNOWN') + '|' + "
      "ISNULL(s.failure_state_desc, N'') "
      'FROM sys.dm_hadr_automatic_seeding s '
      'JOIN sys.availability_groups ag ON s.ag_id = ag.group_id '
      'JOIN sys.availability_databases_cluster adc '
      'ON s.ag_id = adc.group_id AND s.ag_db_id = adc.group_database_id '
      f"WHERE ag.name = N'{aoag_name}' AND adc.database_name = N'{db_name}' "
      'ORDER BY s.start_time DESC;'
  )
  seeding_stdout, _ = db.client_vm_query_tools.IssueSqlCommand(
      seeding_sql, timeout=60 * 5, ignore_failure=True
  )
  seeding_states = [
      line.strip()
      for line in (seeding_stdout or '').splitlines()
      if line.strip().startswith(_AOAG_SEEDING_STATE_PREFIX)
  ]
  raise errors.Benchmarks.PrepareException(
      f'AOAG database [{db_name}] in [{aoag_name}] did not reach '
      f'SYNCHRONIZED across at least {expected_replicas} replicas within '
      f'{timeout_sec}s. Replica states: {last_states}. '
      f'Automatic seeding states: {seeding_states}'
  )


def _CreateAoagDatabase(db: Any, db_name: str) -> None:
  """Creates a HammerDB database on AOAG and verifies replica seeding."""
  aoag_name = sql_engine_utils.SQLSERVER_AOAG_NAME
  # Ensure every AG node grants CREATE ANY DATABASE so automatic seeding
  # succeeds regardless of which replica is currently primary after a failover.
  grant_sql = (
      f'ALTER AVAILABILITY GROUP [{aoag_name}] GRANT CREATE ANY DATABASE;'
  )
  for aoag_vm in _GetAoagVms(db):
    aoag_vm.RemoteCommand(f'sqlcmd -C -b -Q "{grant_sql}"', timeout=60 * 5)

  db.client_vm_query_tools.IssueSqlCommand(
      """CREATE DATABASE [{0}];
              BACKUP DATABASE [{0}] TO DISK = 'F:\\Backup\\{0}.bak' WITH INIT;
              ALTER AVAILABILITY GROUP [{1}] ADD DATABASE [{0}];
              """.format(db_name, aoag_name),
      fail_on_error=True,
  )
  _WaitForAoagDatabaseSynchronized(db, db_name)


def Prepare(benchmark_spec):
  """Prepare the benchmark by installing dependencies.

  Args:
    benchmark_spec: The benchmark specification. Contains all data that is
      required to run the benchmark.
  """
  db = benchmark_spec.relational_db
  assert db is not None
  vm = db.client_vm
  num_cpus = linux_hammerdb_benchmark.GetNumCpus(db)
  linux_hammerdb.SetDefaultConfig(
      num_cpus,
      is_iaas=db.deployment_type == relational_db.DeploymentType.IAAS,
  )
  vm.Install('hammerdb')

  retryable_exceptions = Exception
  max_retries = 3
  for tries in range(max_retries):
    try:
      # Close all existing connections to tpcc or tpch database, roll back their
      # transactions and drop database if it exists for retry
      db_name = linux_hammerdb.MAP_SCRIPT_TO_DATABASE_NAME[
          linux_hammerdb.HAMMERDB_SCRIPT.value
      ]
      _DropDatabase(db, db_name)
      if db.engine_type == sql_engine_utils.SQLSERVER and (
          '2025' in (db.spec.engine_version or '')
          or (
              hasattr(db, 'server_vm')
              and db.GetSQLServerVersion(db.server_vm) == '2025'
          )
      ):
        # Enable trace flag 4671 to disable PBKDF2 hashing for SQL Server 2025.
        # Reset password to use SQL 2022 hashing algorithm.
        db.client_vm_query_tools.IssueSqlCommand(
            'DBCC TRACEON (4671, -1);', timeout=60 * 20
        )
        db.client_vm_query_tools.IssueSqlCommand(
            f'ALTER LOGIN {db.spec.database_username} WITH PASSWORD ='
            f" '{db.spec.database_password}' ;",
            timeout=60 * 20,
        )

      use_db_backup = False

      is_azure = FLAGS.cloud == 'Azure' and db.is_managed_db
      if not use_db_backup:
        if _IsSqlServerAoag(db):
          _CreateAoagDatabase(db, db_name)
        elif is_azure and (
            hammerdb.HAMMERDB_SCRIPT.value in ('tpc_c', 'tpc_h')
        ):
          # Create the database first only Azure requires creating the database.
          db.client_vm_query_tools.IssueSqlCommand(
              f'CREATE DATABASE [{db_name}];'
          )

      hammerdb.SetupConfig(
          vm,
          sql_engine_utils.SQLSERVER,
          hammerdb.HAMMERDB_SCRIPT.value,
          db.endpoint,
          db.port,
          db.spec.database_password,
          db.spec.database_username,
          is_azure,
          skip_build=use_db_backup,
      )

      # SQL Server exhibits better performance when restarted after prepare step
      if FLAGS.hammerdbcli_restart_before_run:
        db.RestartDatabase()
      break
    except retryable_exceptions as e:  # pylint: disable=broad-exception-caught
      if isinstance(
          e,
          (
              errors.Config.MissingOption,
              errors.Setup.InvalidConfigurationError,
              errors.Setup.InvalidFlagConfigurationError,
          ),
      ):
        raise
      if tries >= max_retries - 1:
        raise e
      else:
        logging.warning(
            'Prepare attempt %d/%d failed: %s. '
            'Wait 60 seconds before retrying prepare step.',
            tries + 1,
            max_retries,
            e,
            exc_info=True,
        )
        time.sleep(60)


def Run(benchmark_spec):
  """Run the benchmark.

  Args:
    benchmark_spec: The benchmark specification. Contains all data that is
      required to run the benchmark.

  Returns:
    A list of sample.Sample instances.
  """
  client_vms = benchmark_spec.vm_groups['clients']
  db = benchmark_spec.relational_db
  assert db is not None

  script = hammerdb.HAMMERDB_SCRIPT.value
  metadata = GetMetadata(
      is_iaas=db.deployment_type == relational_db.DeploymentType.IAAS
  )
  virtual_users_list = linux_hammerdb.GetNumVirtualUsersList()
  metadata['hammerdbcli_virtual_users_list'] = virtual_users_list

  collector = sample.SampleGroupCollector()
  for num_virtual_users in virtual_users_list:
    # The schema is built once during Prepare with the first virtual user
    # count. Reconfigure the run script when sweeping additional counts.
    if len(virtual_users_list) > 1:
      hammerdb.ConfigureRunScript(
          client_vms[0],
          sql_engine_utils.SQLSERVER,
          script,
          num_virtual_users,
          db.endpoint,
          db.port,
          db.spec.database_password,
          db.spec.database_username,
          FLAGS.cloud == 'Azure' and db.is_managed_db,
      )

    linux_hammerdb_benchmark.PreRun(db)
    start_time = datetime.datetime.now()

    stop_event = threading.Event()
    collection_thread = None
    if db.engine_type == sql_engine_utils.SQLSERVER and db.is_managed_db:
      collection_thread = threading.Thread(
          target=hammerdb.CollectDbPerformanceCounters, args=(db, stop_event)
      )
      collection_thread.start()

    try:
      current_samples = hammerdb.Run(
          client_vms[0],
          sql_engine_utils.SQLSERVER,
          script,
          timeout=linux_hammerdb.HAMMERDB_RUN_TIMEOUT.value,
      )
    finally:
      if collection_thread:
        stop_event.set()
        collection_thread.join()

    end_time = datetime.datetime.now()
    linux_hammerdb_benchmark.PostRun(db)

    current_samples.extend(db.CollectMetrics(start_time, end_time))
    run_metadata = dict(metadata)
    run_metadata['hammerdbcli_vu'] = num_virtual_users
    for s in current_samples:
      s.metadata.update(run_metadata)
    collector.Add(num_virtual_users, current_samples)

  results = list(collector.all_samples)
  if len(virtual_users_list) > 1:
    results.extend(
        collector.GetBestSamples(
            linux_hammerdb.TPM, 'max_tpm', sample.Aggregation.MAX
        )
    )
  return results


def GetMetadata(is_iaas: bool) -> dict[str, Any]:
  """Returns HammerDB metadata for Windows SQL Server runs.

  Args:
    is_iaas: Whether the target database runs on bare-VM IaaS.

  Returns:
    Dictionary of `hammerdbcli_*` metadata keys for SQL Server.
  """
  metadata = linux_hammerdb.GetMetadata(
      sql_engine_utils.SQLSERVER, is_iaas=is_iaas
  )
  # columnar engine not applicable to sqlserver.
  metadata.pop('hammerdbcli_load_tpch_tables_to_columnar_engine', None)
  return metadata


def Cleanup(_):
  """No custom cleanup as the VMs are destroyed after the test."""
  pass
