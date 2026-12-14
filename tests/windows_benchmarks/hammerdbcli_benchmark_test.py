# Copyright 2026 PerfKitBenchmarker Authors. All rights reserved.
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

import logging
import textwrap
import time
import unittest
from unittest import mock

from absl import flags
from perfkitbenchmarker import errors
from perfkitbenchmarker import sample
from perfkitbenchmarker.linux_benchmarks import hammerdbcli_benchmark as linux_hammerdb_benchmark
from perfkitbenchmarker.linux_packages import hammerdb as linux_hammerdb
from tests import pkb_common_test_case
from perfkitbenchmarker.windows_benchmarks import hammerdbcli_benchmark
from perfkitbenchmarker.windows_packages import hammerdb

FLAGS = flags.FLAGS

_WINDOWS_HAMMERDB_CONFIG = textwrap.dedent("""
hammerdbcli:
  relational_db:
    engine: sqlserver
    db_spec: *default_dual_core
    db_disk_spec: *default_500_gb
  vm_groups:
    clients:
      vm_spec: *default_dual_core
""")


def _MakeHammerdbRunSamples(tpm, nopm, num_virtual_users):
  """Builds a (TPM, NOPM) sample pair for one HammerDB run."""
  metadata = {'hammerdbcli_vu': num_virtual_users}
  return [
      sample.Sample(
          linux_hammerdb.TPM, tpm, linux_hammerdb.TPM, dict(metadata)
      ),
      sample.Sample(
          linux_hammerdb.NOPM, nopm, linux_hammerdb.NOPM, dict(metadata)
      ),
  ]


class HammerdbcliBenchmarkTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    FLAGS.run_uri = 'test_uri'
    self.enter_context(mock.patch.object(linux_hammerdb_benchmark, 'PreRun'))
    self.enter_context(mock.patch.object(linux_hammerdb_benchmark, 'PostRun'))

  def testRunCallPerformanceCounters(self):
    benchmark_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        _WINDOWS_HAMMERDB_CONFIG, 'hammerdbcli'
    )
    benchmark_spec.ConstructRelationalDb()
    benchmark_spec.ConstructVirtualMachines()
    assert benchmark_spec.relational_db is not None
    benchmark_spec.relational_db.is_managed_db = True

    self.enter_context(
        mock.patch.object(
            benchmark_spec.relational_db, 'CollectMetrics', return_value=[]
        )
    )
    mock_query_perf = self.enter_context(
        mock.patch.object(
            benchmark_spec.relational_db, 'QueryPerformanceCounters'
        )
    )

    def MockHammerDbRun(*args, **kwargs):
      del args, kwargs
      time.sleep(2)
      return []

    mock_run = self.enter_context(
        mock.patch.object(hammerdb, 'Run', side_effect=MockHammerDbRun)
    )
    self.enter_context(
        mock.patch.object(hammerdb, '_COUNTER_QUERY_TIMEOUT', 0.5)
    )

    hammerdbcli_benchmark.Run(benchmark_spec)

    self.assertGreaterEqual(mock_query_perf.call_count, 2)
    mock_run.assert_called_once()

  def testRunSweepOutputsMaxTpmSamples(self):
    benchmark_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        _WINDOWS_HAMMERDB_CONFIG, 'hammerdbcli'
    )
    benchmark_spec.ConstructRelationalDb()
    benchmark_spec.ConstructVirtualMachines()
    assert benchmark_spec.relational_db is not None

    self.enter_context(
        mock.patch.object(
            benchmark_spec.relational_db, 'CollectMetrics', return_value=[]
        )
    )
    self.enter_context(mock.patch.object(hammerdb, 'ConfigureRunScript'))
    self.enter_context(
        mock.patch.object(
            linux_hammerdb, 'GetNumVirtualUsersList', return_value=[8, 16]
        )
    )

    run_8 = _MakeHammerdbRunSamples(
        tpm=50000.0, nopm=20000.0, num_virtual_users=8
    )
    run_16 = _MakeHammerdbRunSamples(
        tpm=80000.0, nopm=32000.0, num_virtual_users=16
    )
    self.enter_context(
        mock.patch.object(hammerdb, 'Run', side_effect=[run_8, run_16])
    )

    results = hammerdbcli_benchmark.Run(benchmark_spec)

    # Should contain 4 raw samples + 2 max_tpm duplicates from the 16 virtual
    # user run.
    metrics = sorted(s.metric for s in results)
    self.assertEqual(
        metrics,
        [
            'NOPM',
            'NOPM',
            'TPM',
            'TPM',
            'max_tpm_NOPM',
            'max_tpm_TPM',
        ],
    )
    max_tpm_sample = [s for s in results if s.metric == 'max_tpm_TPM'][0]
    self.assertEqual(max_tpm_sample.value, 80000.0)
    self.assertEqual(max_tpm_sample.metadata['hammerdbcli_vu'], 16)
    self.assertNotIn('max_tpm', max_tpm_sample.metadata)

  def testCollectDbPerformanceCountersWaitsBeforeFirstQuery(self):
    self.enter_context(mock.patch.object(hammerdb, '_COUNTER_QUERY_TIMEOUT', 5))
    manager = mock.Mock()
    # The first wait times out, triggering one query. The second wait returns
    # True because stop_event is set, ending the loop.
    manager.stop_event.wait.side_effect = [False, True]

    hammerdb.CollectDbPerformanceCounters(manager.db, manager.stop_event)

    self.assertEqual(
        manager.mock_calls,
        [
            mock.call.stop_event.wait(5),
            mock.call.db.QueryPerformanceCounters(),
            mock.call.stop_event.wait(5),
        ],
    )

  def testGetConfigHighAvailabilityManagedDbDisablesControllerVm(self):
    FLAGS.db_high_availability = True
    FLAGS.use_managed_db = True

    config = hammerdbcli_benchmark.GetConfig({})
    vm_groups = config['relational_db']['vm_groups']

    self.assertEqual(vm_groups['controller']['vm_count'], 0)
    self.assertEqual(vm_groups['servers_replicas']['vm_count'], 0)

    benchmark_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        _WINDOWS_HAMMERDB_CONFIG, 'hammerdbcli'
    )
    self.assertNotIn('controller', benchmark_spec.vms_to_boot)

  def testGetConfigHighAvailabilityUnmanagedDbEnablesControllerVm(self):
    FLAGS.db_high_availability = True
    FLAGS.use_managed_db = False

    config = hammerdbcli_benchmark.GetConfig({})
    vm_groups = config['relational_db']['vm_groups']

    self.assertEqual(vm_groups['controller']['vm_count'], 1)
    self.assertEqual(vm_groups['servers_replicas']['vm_count'], 1)
    self.assertEqual(vm_groups['servers']['vm_count'], 1)

  def testPrepareAzureSqlServerCreatesDatabase(self):
    FLAGS.cloud = 'Azure'
    FLAGS.use_managed_db = True
    FLAGS.hammerdbcli_script = 'tpc_h'

    benchmark_spec = mock.Mock()
    db = mock.Mock()
    benchmark_spec.relational_db = db
    db.spec.high_availability = False
    db.client_vm = mock.Mock()
    db.client_vm_query_tools = mock.Mock()

    self.enter_context(
        mock.patch.object(
            linux_hammerdb_benchmark, 'GetNumCpus', return_value=4
        )
    )
    self.enter_context(mock.patch.object(linux_hammerdb, 'SetDefaultConfig'))
    self.enter_context(mock.patch.object(hammerdb, 'SetupConfig'))

    hammerdbcli_benchmark.Prepare(benchmark_spec)

    db.client_vm_query_tools.IssueSqlCommand.assert_has_calls([
        mock.call(
            """IF EXISTS (SELECT name from sys.databases WHERE (name = N'tpch'))
          BEGIN
              ALTER DATABASE [tpch] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
              DROP DATABASE [tpch];
          END;""",
            timeout=1200,
        ),
        mock.call('CREATE DATABASE [tpch];'),
    ])

  def testSetupConfigSkipBuildInstallsRunScriptWithoutRunningBuild(self):
    vm = mock.Mock()
    mock_install = self.enter_context(
        mock.patch.object(hammerdb.WindowsHammerDbTclScript, 'Install')
    )
    mock_run = self.enter_context(
        mock.patch.object(hammerdb.WindowsHammerDbTclScript, 'Run')
    )

    hammerdb.SetupConfig(
        vm,
        'sqlserver',
        'tpc_c',
        '10.0.0.2',
        1433,
        'dummy_val',
        'sa',
        False,
        skip_build=True,
    )

    self.assertGreaterEqual(mock_install.call_count, 2)
    mock_run.assert_not_called()

  def testPrepareAoagCleansUpAvailabilityGroupAndReplicasAndCreatesDb(self):
    FLAGS.hammerdbcli_script = 'tpc_c'

    benchmark_spec = mock.Mock()
    db = mock.Mock()
    benchmark_spec.relational_db = db
    db.engine_type = 'sqlserver'
    db.spec.engine_version = 'sqlserver_2022_enterprise'
    db.spec.high_availability = True
    db.spec.high_availability_type = 'AOAG'
    db.GetSQLServerVersion.return_value = '2022'
    db.client_vm = mock.Mock()
    db.client_vm_query_tools = mock.Mock()
    db.client_vm_query_tools.IssueSqlCommand.return_value = (
        'AOAG_REPLICA_STATE|pkb-server|SYNCHRONIZED|HEALTHY\n'
        + 'AOAG_REPLICA_STATE|pkb-replica|SYNCHRONIZED|HEALTHY\n',
        '',
    )
    db.server_vm = mock.Mock()
    replica_vm = mock.Mock()
    db.replica_vms = [replica_vm]
    db.endpoint = 'fcidnn.perf123456.local'
    db.port = 1533

    self.enter_context(
        mock.patch.object(
            linux_hammerdb_benchmark, 'GetNumCpus', return_value=16
        )
    )
    self.enter_context(mock.patch.object(linux_hammerdb, 'SetDefaultConfig'))
    self.enter_context(mock.patch.object(hammerdb, 'SetupConfig'))

    hammerdbcli_benchmark.Prepare(benchmark_spec)

    issue_calls = db.client_vm_query_tools.IssueSqlCommand.call_args_list
    self.assertLen(issue_calls, 4)

    remove_sql, remove_kwargs = issue_calls[0].args[0], issue_calls[0].kwargs
    self.assertIn('sys.availability_databases_cluster', remove_sql)
    self.assertIn(
        'ALTER AVAILABILITY GROUP [pkb-aoag] REMOVE DATABASE [tpcc];',
        remove_sql,
    )
    self.assertEqual(remove_kwargs, {'timeout': 1200, 'fail_on_error': True})

    drop_sql, drop_kwargs = issue_calls[1].args[0], issue_calls[1].kwargs
    self.assertIn("state_desc = N'ONLINE'", drop_sql)
    self.assertIn(
        'ALTER DATABASE [tpcc] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;',
        drop_sql,
    )
    self.assertIn('DROP DATABASE [tpcc];', drop_sql)
    self.assertEqual(drop_kwargs, {'timeout': 1200, 'fail_on_error': True})

    create_sql, create_kwargs = issue_calls[2].args[0], issue_calls[2].kwargs
    self.assertIn('CREATE DATABASE [tpcc];', create_sql)
    self.assertIn(
        "BACKUP DATABASE [tpcc] TO DISK = 'F:\\Backup\\tpcc.bak' WITH INIT;",
        create_sql,
    )
    self.assertIn(
        'ALTER AVAILABILITY GROUP [pkb-aoag] ADD DATABASE [tpcc];',
        create_sql,
    )
    self.assertEqual(create_kwargs, {'fail_on_error': True})

    sync_sql, sync_kwargs = issue_calls[3].args[0], issue_calls[3].kwargs
    self.assertIn('sys.availability_replicas', sync_sql)
    self.assertIn('sys.availability_databases_cluster', sync_sql)
    self.assertIn('sys.dm_hadr_database_replica_states', sync_sql)
    self.assertIn("adc.database_name = N'tpcc'", sync_sql)
    self.assertEqual(sync_kwargs, {'timeout': 300, 'fail_on_error': True})

    for vm in (db.server_vm, replica_vm):
      self.assertLen(vm.RemoteCommand.call_args_list, 2)
      drop_cmd = vm.RemoteCommand.call_args_list[0].args[0]
      self.assertTrue(drop_cmd.startswith('sqlcmd -C -b -Q "'))
      self.assertIn('ALTER DATABASE [tpcc] SET HADR OFF;', drop_cmd)
      self.assertIn('\nGO\n', drop_cmd)
      self.assertIn('DROP DATABASE [tpcc];', drop_cmd)
      self.assertEqual(
          vm.RemoteCommand.call_args_list[0].kwargs, {'timeout': 1200}
      )
      grant_cmd = vm.RemoteCommand.call_args_list[1].args[0]
      self.assertEqual(
          grant_cmd,
          'sqlcmd -C -b -Q '
          '"ALTER AVAILABILITY GROUP [pkb-aoag] GRANT CREATE ANY DATABASE;"',
      )
      self.assertEqual(
          vm.RemoteCommand.call_args_list[1].kwargs, {'timeout': 300}
      )

  def testPrepareAoagRetryLogsExceptionAndRepeatsCleanup(self):
    FLAGS.hammerdbcli_script = 'tpc_c'

    benchmark_spec = mock.Mock()
    db = mock.Mock()
    benchmark_spec.relational_db = db
    db.engine_type = 'sqlserver'
    db.spec.engine_version = 'sqlserver_2022_enterprise'
    db.spec.high_availability = True
    db.spec.high_availability_type = 'AOAG'
    db.GetSQLServerVersion.return_value = '2022'
    db.client_vm = mock.Mock()
    db.client_vm_query_tools = mock.Mock()
    db.client_vm_query_tools.IssueSqlCommand.return_value = (
        'AOAG_REPLICA_STATE|pkb-server|SYNCHRONIZED|HEALTHY\n'
        + 'AOAG_REPLICA_STATE|pkb-replica|SYNCHRONIZED|HEALTHY\n',
        '',
    )
    db.server_vm = mock.Mock()
    replica_vm = mock.Mock()
    db.replica_vms = [replica_vm]
    db.endpoint = 'fcidnn.perf123456.local'
    db.port = 1533

    self.enter_context(
        mock.patch.object(
            linux_hammerdb_benchmark, 'GetNumCpus', return_value=16
        )
    )
    self.enter_context(mock.patch.object(linux_hammerdb, 'SetDefaultConfig'))
    mock_setup_config = self.enter_context(
        mock.patch.object(
            hammerdb,
            'SetupConfig',
            side_effect=[RuntimeError('simulated mid-build failure'), None],
        )
    )
    mock_sleep = self.enter_context(mock.patch.object(time, 'sleep'))
    mock_warning = self.enter_context(mock.patch.object(logging, 'warning'))

    hammerdbcli_benchmark.Prepare(benchmark_spec)

    self.assertEqual(mock_setup_config.call_count, 2)
    mock_sleep.assert_called_once_with(60)
    self.assertEqual(db.client_vm_query_tools.IssueSqlCommand.call_count, 8)
    self.assertEqual(db.server_vm.RemoteCommand.call_count, 4)
    self.assertEqual(replica_vm.RemoteCommand.call_count, 4)
    mock_warning.assert_called_once()
    self.assertIn(
        'Prepare attempt %d/%d failed', mock_warning.call_args.args[0]
    )
    self.assertEqual(mock_warning.call_args.args[1:3], (1, 3))
    self.assertIsInstance(mock_warning.call_args.args[3], RuntimeError)
    self.assertTrue(mock_warning.call_args.kwargs.get('exc_info'))

  def testWaitForAoagDatabaseSynchronizedPollsUntilAllReplicasSynchronized(
      self,
  ):
    db = mock.Mock()
    db.server_vm = mock.Mock()
    db.replica_vms = [mock.Mock()]
    db.client_vm_query_tools.IssueSqlCommand.side_effect = [
        (
            '----\n'
            + 'AOAG_REPLICA_STATE|pkb-replica|SYNCHRONIZED|HEALTHY\n'
            + 'AOAG_REPLICA_STATE|pkb-server|NOT_JOINED|UNKNOWN\n',
            '',
        ),
        (
            '----\n'
            + 'AOAG_REPLICA_STATE|pkb-replica|SYNCHRONIZED|HEALTHY\n'
            + 'AOAG_REPLICA_STATE|pkb-server|SYNCHRONIZED|HEALTHY\n',
            '',
        ),
    ]
    self.enter_context(
        mock.patch.object(time, 'time', side_effect=[0.0, 5.0, 10.0])
    )
    mock_sleep = self.enter_context(mock.patch.object(time, 'sleep'))

    hammerdbcli_benchmark._WaitForAoagDatabaseSynchronized(
        db, 'tpcc', timeout_sec=60, poll_interval_sec=5
    )

    self.assertEqual(db.client_vm_query_tools.IssueSqlCommand.call_count, 2)
    mock_sleep.assert_called_once_with(5)

  def testWaitForAoagDatabaseSynchronizedRaisesWithSeedingDiagnosticsOnTimeout(
      self,
  ):
    db = mock.Mock()
    db.server_vm = mock.Mock()
    db.replica_vms = [mock.Mock()]
    db.client_vm_query_tools.IssueSqlCommand.side_effect = [
        (
            'AOAG_REPLICA_STATE|pkb-replica|SYNCHRONIZED|HEALTHY\n'
            + 'AOAG_REPLICA_STATE|pkb-server|NOT_JOINED|UNKNOWN\n',
            '',
        ),
        ('AOAG_SEEDING_STATE|FAILED|Request Denied\n', ''),
    ]
    self.enter_context(
        mock.patch.object(time, 'time', side_effect=[0.0, 120.0])
    )
    mock_sleep = self.enter_context(mock.patch.object(time, 'sleep'))

    with self.assertRaisesRegex(
        errors.Benchmarks.PrepareException,
        r'NOT_JOINED.*AOAG_SEEDING_STATE\|FAILED\|Request Denied',
    ):
      hammerdbcli_benchmark._WaitForAoagDatabaseSynchronized(
          db, 'tpcc', timeout_sec=120, poll_interval_sec=5
      )

    mock_sleep.assert_not_called()
    diag_call = db.client_vm_query_tools.IssueSqlCommand.call_args_list[1]
    self.assertIn('sys.dm_hadr_automatic_seeding', diag_call.args[0])
    self.assertTrue(diag_call.kwargs.get('ignore_failure'))

  def testWaitForAoagDatabaseSynchronizedRejectsSingleReplicaResponse(self):
    db = mock.Mock()
    db.server_vm = mock.Mock()
    db.replica_vms = [mock.Mock()]
    db.client_vm_query_tools.IssueSqlCommand.side_effect = [
        ('AOAG_REPLICA_STATE|pkb-replica|SYNCHRONIZED|HEALTHY\n', ''),
        ('', ''),
    ]
    self.enter_context(
        mock.patch.object(time, 'time', side_effect=[0.0, 120.0])
    )

    with self.assertRaisesRegex(
        errors.Benchmarks.PrepareException, 'at least 2 replicas'
    ):
      hammerdbcli_benchmark._WaitForAoagDatabaseSynchronized(
          db, 'tpcc', timeout_sec=120, poll_interval_sec=5
      )


if __name__ == '__main__':
  unittest.main()
