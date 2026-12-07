import datetime
import inspect
import json
import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import configs
from perfkitbenchmarker import errors
from perfkitbenchmarker import provider_info
from perfkitbenchmarker import vm_util
from perfkitbenchmarker import windows_benchmarks
from perfkitbenchmarker.configs import benchmark_config_spec
from perfkitbenchmarker.providers.azure import azure_network
from perfkitbenchmarker.providers.azure import azure_sql_managed_instance
from perfkitbenchmarker.providers.azure import util
from tests import pkb_common_test_case

FLAGS = flags.FLAGS


def _CreateBenchmarkSpecFromYaml(yaml_string, benchmark_name):
  config = configs.LoadConfig(yaml_string, {}, benchmark_name)
  config_spec = benchmark_config_spec.BenchmarkConfigSpec(
      benchmark_name, flag_values=FLAGS, **config
  )
  benchmark_module = next(
      b
      for b in windows_benchmarks.BENCHMARKS
      if b.BENCHMARK_NAME == benchmark_name
  )
  return benchmark_spec.BenchmarkSpec(benchmark_module, config_spec, 'name0')


class AzureSqlManagedInstanceInitTestCase(
    pkb_common_test_case.PkbCommonTestCase
):

  def setUp(self):
    super().setUp()
    FLAGS.cloud = provider_info.AZURE
    FLAGS.use_managed_db = True
    mock_resource_group = mock.Mock()
    self.resource_group_patch = self.enter_context(
        mock.patch.object(azure_network, 'GetResourceGroup')
    )
    self.resource_group_patch.return_value = mock_resource_group
    mock_resource_group.name = 'az_resource'
    self.enter_context(
        mock.patch.object(util, 'GetSubscriptionId', return_value='test-sub')
    )

  @flagsaver.flagsaver(run_uri='test_uri')
  def testInitializationFromSpec(self):
    test_spec = inspect.cleandoc("""
    hammerdbcli:
      relational_db:
        engine: sqlserver
        db_tier: BusinessCritical
        family: Gen5
        high_availability: True
        db_spec:
          Azure:
            machine_type:
              cpus: 8
            zone: eastus
        db_disk_spec:
          Azure:
            disk_size: 1024
            provisioned_iops: 2000
        vm_groups:
          clients:
            vm_spec: *default_dual_core
            disk_spec: *default_500_gb
    """)
    self.test_bm_spec = _CreateBenchmarkSpecFromYaml(
        yaml_string=test_spec, benchmark_name='hammerdbcli'
    )
    self.test_bm_spec.ConstructRelationalDb()
    instance = self.test_bm_spec.relational_db
    with self.subTest(name='instance_type'):
      self.assertIsInstance(
          instance, azure_sql_managed_instance.AzureSqlManagedInstance
      )
    with self.subTest(name='instance_id'):
      self.assertEqual(instance.instance_id, 'pkb-db-instance-test_uri')
    with self.subTest(name='tier'):
      self.assertEqual(instance.tier, 'BusinessCritical')
    with self.subTest(name='family'):
      self.assertEqual(instance.family, 'Gen5')
    with self.subTest(name='cpus'):
      self.assertEqual(instance.cpus, 8)
    with self.subTest(name='disk_size'):
      self.assertEqual(instance.disk_size, 1024)
    with self.subTest(name='disk_iops'):
      self.assertEqual(instance.disk_iops, 2000)
    with self.subTest(name='high_availability'):
      self.assertTrue(instance.high_availability)
    with self.subTest(name='version'):
      self.assertEqual(instance.version, 'AlwaysUpToDate')

  @flagsaver.flagsaver(run_uri='test_uri')
  def testInitializationFromFlags(self):
    test_spec = inspect.cleandoc("""
    hammerdbcli:
      relational_db:
        engine: sqlserver
        db_spec:
          Azure:
            machine_type:
              compute_units: 500
            zone: eastus
        db_disk_spec:
          Azure:
            disk_size: 500
            disk_type: Premium_LRS
        vm_groups:
          clients:
            vm_spec: *default_dual_core
            disk_spec: *default_500_gb
    """)
    FLAGS['zone'].parse('westus')
    FLAGS['db_zone'].parse('westus')
    FLAGS['db_high_availability'].parse(True)
    FLAGS['managed_db_tier'].parse('BusinessCritical')
    FLAGS['db_family'].parse('Gen8IM')
    FLAGS['db_cpus'].parse(8)
    FLAGS['db_memory'].parse('64GiB')
    FLAGS['db_disk_size'].parse(1024)
    FLAGS['db_disk_iops'].parse(10000)
    FLAGS['db_engine_version'].parse('SQLServer2022')
    self.test_bm_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_string=test_spec, benchmark_name='hammerdbcli'
    )
    self.test_bm_spec.ConstructRelationalDb()
    instance = self.test_bm_spec.relational_db
    with self.subTest(name='instance_type'):
      self.assertIsInstance(
          instance, azure_sql_managed_instance.AzureSqlManagedInstance
      )
    with self.subTest(name='instance_id'):
      self.assertEqual(instance.instance_id, 'pkb-db-instance-test_uri')
    with self.subTest(name='tier'):
      self.assertEqual(instance.tier, 'BusinessCritical')
    with self.subTest(name='family'):
      self.assertEqual(instance.family, 'Gen8IM')
    with self.subTest(name='cpus'):
      self.assertEqual(instance.cpus, 8)
    with self.subTest(name='memory'):
      self.assertEqual(instance.memory, 65536)
    with self.subTest(name='disk_size'):
      self.assertEqual(instance.disk_size, 1024)
    with self.subTest(name='disk_iops'):
      self.assertEqual(instance.disk_iops, 10000)
    with self.subTest(name='high_availability'):
      self.assertTrue(instance.high_availability)
    with self.subTest(name='region'):
      self.assertEqual(instance.region, 'westus')
    with self.subTest(name='version'):
      self.assertEqual(instance.version, 'SQLServer2022')

  @flagsaver.flagsaver(run_uri='test_uri')
  def testInitializationFromFlagsInvalid(self):
    test_spec = inspect.cleandoc("""
    hammerdbcli:
      relational_db:
        engine: sqlserver
        db_spec:
          Azure:
            machine_type:
              compute_units: 500
            zone: eastus
        db_disk_spec:
          Azure:
            disk_size: 500
            disk_type: Premium_LRS
        vm_groups:
          clients:
            vm_spec: *default_dual_core
            disk_spec: *default_500_gb
    """)
    FLAGS['managed_db_tier'].parse('InvalidTier')
    FLAGS['db_cpus'].parse(8)
    with self.assertRaises(errors.Config.InvalidValue):
      self.test_bm_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
          yaml_string=test_spec, benchmark_name='hammerdbcli'
      )
      self.test_bm_spec.ConstructRelationalDb()


class AzureSqlManagedInstanceTestCase(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    FLAGS.cloud = provider_info.AZURE
    FLAGS.use_managed_db = True
    FLAGS.run_uri = 'test_uri'
    mock_resource_group = mock.Mock()
    self.resource_group_patch = self.enter_context(
        mock.patch.object(azure_network, 'GetResourceGroup')
    )
    self.resource_group_patch.return_value = mock_resource_group
    mock_resource_group.name = 'az_resource'
    self.enter_context(
        mock.patch.object(util, 'GetSubscriptionId', return_value='test-sub')
    )
    test_spec = inspect.cleandoc("""
    hammerdbcli:
      relational_db:
        engine: sqlserver
        db_tier: GeneralPurpose
        family: Gen5
        high_availability: True
        db_spec:
          Azure:
            machine_type:
              cpus: 8
              memory: 32GiB
            zone: eastus
        db_disk_spec:
          Azure:
            disk_size: 1024
            provisioned_iops: 2000
        vm_groups:
          clients:
            vm_spec: *default_dual_core
            disk_spec: *default_500_gb
    """)
    self.test_bm_spec = _CreateBenchmarkSpecFromYaml(
        yaml_string=test_spec, benchmark_name='hammerdbcli'
    )
    self.test_bm_spec.ConstructRelationalDb()
    self.instance = self.test_bm_spec.relational_db

  @flagsaver.flagsaver(run_uri='test_uri')
  def testGetResourceMetadata(self):
    metadata = self.instance.GetResourceMetadata()

    with self.subTest(name='tier'):
      self.assertEqual(metadata['tier'], 'GeneralPurpose')
    with self.subTest(name='family'):
      self.assertEqual(metadata['family'], 'Gen5')
    with self.subTest(name='zone'):
      self.assertEqual(metadata['zone'], 'eastus')
    with self.subTest(name='engine'):
      self.assertEqual(metadata['engine'], 'sqlserver')
    with self.subTest(name='high_availability'):
      self.assertEqual(metadata['high_availability'], True)
    with self.subTest(name='cpus'):
      self.assertEqual(metadata['cpus'], 8)
    with self.subTest(name='memory'):
      self.assertEqual(metadata['memory'], 32768)
    with self.subTest(name='disk_size'):
      self.assertEqual(metadata['disk_size'], 1024)
    with self.subTest(name='iops'):
      self.assertEqual(metadata['disk_iops'], 2000)
    with self.subTest(name='version'):
      self.assertEqual(metadata['engine_version'], 'AlwaysUpToDate')

  @flagsaver.flagsaver(run_uri='test_uri')
  def testThreadsPerCoreAlwaysTwo(self):
    self.assertEqual(self.instance.threads_per_core, 2)
    metadata = self.instance.GetResourceMetadata()
    self.assertEqual(metadata['threads_per_core'], 2)
    self.assertNotIn('disable_smt', metadata)

  @flagsaver.flagsaver(run_uri='test_uri')
  def testCreate(self):
    self.instance.subnet = mock.Mock()
    self.instance.subnet.name = 'subnet-name'
    self.instance.client_vm = mock.Mock()
    self.instance.client_vm.network.vnet.name = 'vnet-name'
    self.enter_context(mock.patch.object(self.instance, '_WaitUntilRunning'))
    mock_issue_command = self.enter_context(
        mock.patch.object(vm_util, 'IssueCommand')
    )

    self.instance._Create()

    cmd = mock_issue_command.call_args_list[0][0][0]
    cmd_str = ' '.join(cmd)
    with self.subTest(name='resource_group'):
      self.assertIn('--resource-group az_resource', cmd_str)
    with self.subTest(name='location'):
      self.assertIn('--location eastus', cmd_str)
    with self.subTest(name='subnet'):
      self.assertIn('--subnet subnet-name', cmd_str)
    with self.subTest(name='vnet_name'):
      self.assertIn('--vnet-name vnet-name', cmd_str)
    with self.subTest(name='database_format'):
      self.assertIn('--database-format AlwaysUpToDate', cmd_str)
    with self.subTest(name='edition'):
      self.assertIn('--edition GeneralPurpose', cmd_str)
    with self.subTest(name='family'):
      self.assertIn('--family Gen5', cmd_str)
    with self.subTest(name='capacity'):
      self.assertIn('--capacity 8', cmd_str)
    with self.subTest(name='storage'):
      self.assertIn('--storage 1024', cmd_str)
    with self.subTest(name='iops'):
      self.assertIn('--iops 2000', cmd_str)
    with self.subTest(name='zone_redundant'):
      self.assertIn('--zone-redundant true', cmd_str)
    with self.subTest(name='gpv2'):
      self.assertIn('--gpv2 true', cmd_str)
    with self.subTest(name='memory'):
      self.assertIn('--memory 32', cmd_str)

  @flagsaver.flagsaver(run_uri='test_uri')
  def testDelete(self):
    mock_show = self.enter_context(
        mock.patch.object(
            self.instance, '_AzServerShow', return_value={'state': 'Ready'}
        )
    )
    self.assertTrue(self.instance._Exists())
    self.instance._Delete()
    self.assertFalse(self.instance._Exists())
    mock_show.assert_called_once()

  def testGetResourceId(self):
    self.assertEqual(
        self.instance._GetResourceId(),
        '/subscriptions/test-sub/resourceGroups/az_resource/providers/'
        'Microsoft.Sql/managedInstances/pkb-db-instance-test_uri',
    )

  def testCollectMetrics(self):
    mock_response = {
        'value': [{
            'timeseries': [{
                'data': [
                    {
                        'timeStamp': '2025-11-26T10:00:00Z',
                        'average': 1024.0 * 10.0,
                    },
                    {
                        'timeStamp': '2025-11-26T10:01:00Z',
                        'average': 1024.0 * 20.0,
                    },
                ]
            }]
        }]
    }
    mock_issue_cmd = self.enter_context(
        mock.patch.object(
            vm_util,
            'IssueRetryableCommand',
            return_value=(json.dumps(mock_response), ''),
        )
    )
    dmv_stdout = '\n'.join([
        '---',
        (
            'IO_ROW,2025-11-26T10:00:00Z,1.000000000000000e+003,'
            '1.000000000000000e+001,2.000000000000000e+001   '
        ),
        (
            'IO_ROW,2025-11-26T10:01:00Z,3.000000000000000e+003,'
            '2.000000000000000e+001,4.000000000000000e+001   '
        ),
        '',
    ])
    mock_query_tools = mock.Mock()
    mock_query_tools.IssueSqlCommand.return_value = (dmv_stdout, '')
    self.enter_context(
        mock.patch.object(
            type(self.instance),
            'client_vms_query_tools',
            new_callable=mock.PropertyMock,
            return_value=[mock_query_tools],
        )
    )
    self.enter_context(
        mock.patch.object(self.instance, 'METRICS_COLLECTION_DELAY_SECONDS', 0)
    )
    start_time = datetime.datetime(2025, 11, 26, 10, 0, 0)
    end_time = datetime.datetime(2025, 11, 26, 10, 1, 0)

    samples = self.instance.CollectMetrics(start_time, end_time)

    # 4 samples (min, max, average, time_series) per metric * 5 metrics.
    self.assertLen(samples, 20)
    sample_names = {s.metric for s in samples}
    with self.subTest(name='metric_names'):
      self.assertContainsSubset(
          [
              'cpu_utilization_average',
              'disk_iops_average',
              'disk_read_throughput_average',
              'disk_write_throughput_average',
              'disk_bytes_used_average',
          ],
          sample_names,
      )
    with self.subTest(name='azure_monitor_only_gauges'):
      self.assertEqual(mock_issue_cmd.call_count, 2)
      called_metrics = [
          call.args[0][call.args[0].index('--metric') + 1]
          for call in mock_issue_cmd.call_args_list
      ]
      self.assertEqual(
          called_metrics, ['avg_cpu_percent', 'storage_space_used_mb']
      )
    with self.subTest(name='dmv_query'):
      mock_query_tools.IssueSqlCommand.assert_called_once()
      sql_query = mock_query_tools.IssueSqlCommand.call_args.args[0]
      expected_start_utc = start_time.astimezone(
          datetime.timezone.utc
      ).strftime('%Y-%m-%dT%H:%M:%S')
      expected_end_utc = end_time.astimezone(datetime.timezone.utc).strftime(
          '%Y-%m-%dT%H:%M:%S'
      )
      self.assertIn('sys.server_resource_stats', sql_query)
      self.assertIn(f"end_time >= '{expected_start_utc}'", sql_query)
      self.assertIn(f"end_time <= '{expected_end_utc}'", sql_query)
      self.assertEqual(
          mock_query_tools.IssueSqlCommand.call_args.kwargs['database_name'],
          'master',
      )
    with self.subTest(name='io_values_and_metadata'):
      iops = next(s for s in samples if s.metric == 'disk_iops_max')
      read_tp = next(
          s for s in samples if s.metric == 'disk_read_throughput_average'
      )
      write_tp = next(
          s for s in samples if s.metric == 'disk_write_throughput_average'
      )
      self.assertEqual(iops.value, 3000.0)
      self.assertEqual(iops.unit, 'iops')
      self.assertEqual(read_tp.value, 15.0)
      self.assertEqual(read_tp.unit, 'MB/s')
      self.assertEqual(write_tp.value, 30.0)
      self.assertEqual(write_tp.unit, 'MB/s')
      io_samples = [
          s
          for s in samples
          if s.metric.startswith(
              ('disk_iops', 'disk_read_throughput', 'disk_write_throughput')
          )
      ]
      self.assertLen(io_samples, 12)
      for s in io_samples:
        self.assertEqual(
            s.metadata.get('io_metrics_source'), 'server_resource_stats'
        )
    with self.subTest(name='gauge_values_and_metadata'):
      cpu = next(s for s in samples if s.metric == 'cpu_utilization_average')
      storage = next(
          s for s in samples if s.metric == 'disk_bytes_used_average'
      )
      self.assertEqual(cpu.value, 1024.0 * 15.0)
      self.assertEqual(cpu.unit, '%')
      self.assertEqual(storage.value, 15.0)
      self.assertEqual(storage.unit, 'GB')
      self.assertNotIn('io_metrics_source', cpu.metadata)
      self.assertNotIn('io_metrics_source', storage.metadata)
    with self.subTest(name='resource_id'):
      call_args = mock_issue_cmd.call_args[0][0]
      self.assertIn(self.instance._GetResourceId(), call_args)
      self.assertIn('Microsoft.Sql/managedInstances', ' '.join(call_args))


if __name__ == '__main__':
  unittest.main()
