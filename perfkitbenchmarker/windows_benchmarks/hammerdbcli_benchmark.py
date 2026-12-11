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
from absl import flags
from perfkitbenchmarker import configs
from perfkitbenchmarker import errors
from perfkitbenchmarker import sample
from perfkitbenchmarker import sql_engine_utils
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
  linux_hammerdb.SetDefaultConfig(num_cpus)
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
      drop_sql = f"""IF EXISTS (SELECT name from sys.databases WHERE (name = N'{db_name}'))
          BEGIN
              ALTER DATABASE [{db_name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
              DROP DATABASE [{db_name}];
          END;"""
      db.client_vm_query_tools.IssueSqlCommand(drop_sql, timeout=60 * 20)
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

      is_azure = FLAGS.cloud == 'Azure' and FLAGS.use_managed_db
      if not use_db_backup:
        if (
            benchmark_spec.relational_db.spec.high_availability
            and benchmark_spec.relational_db.spec.high_availability_type
            == 'AOAG'
        ):
          db.client_vm_query_tools.IssueSqlCommand("""CREATE DATABASE [{0}];
              BACKUP DATABASE [{0}] TO DISK = 'F:\\Backup\\{0}.bak';
              ALTER AVAILABILITY GROUP [{1}] ADD DATABASE [{0}];
              """.format(db_name, sql_engine_utils.SQLSERVER_AOAG_NAME))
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
        logging.info('Wait 60 seconds before retrying prepare step.')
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
  metadata = GetMetadata()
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
          FLAGS.cloud == 'Azure' and FLAGS.use_managed_db,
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


def GetMetadata():
  metadata = linux_hammerdb.GetMetadata(sql_engine_utils.SQLSERVER)
  # columnar engine not applicable to sqlserver.
  metadata.pop('hammerdbcli_load_tpch_tables_to_columnar_engine', None)
  return metadata


def Cleanup(_):
  """No custom cleanup as the VMs are destroyed after the test."""
  pass
