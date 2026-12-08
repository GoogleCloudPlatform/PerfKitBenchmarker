"""Tests for perfkitbenchmarker.dpb_service module."""

import datetime
from typing import Any
import unittest
from unittest import mock

from absl.testing import flagsaver
from absl.testing import parameterized
import freezegun
from perfkitbenchmarker import dpb_service
from perfkitbenchmarker import errors
from perfkitbenchmarker import resource
from perfkitbenchmarker import sample
from perfkitbenchmarker import virtual_machine
from tests import pkb_common_test_case

CLUSTER_SPEC = mock.Mock(
    static_dpb_service_instance=None,
    worker_count=2,
    version='fake-version',
    applications=['foo-component', 'bar-component'],
    worker_group=mock.Mock(
        vm_spec=mock.Mock(machine_type='fake-machine-type', num_local_ssds=2),
        disk_spec=mock.Mock(disk_type='pd-ssd', disk_size=42),
    ),
)
TEST_RUN_URI = 'fakeru'
FAKE_DATETIME_NOW = datetime.datetime(2010, 1, 1)
JOB_RUN_TIME = 1
JOB_STDOUT = 'stdout'
JOB_STDERR = 'stderr'


class MockDpbService(dpb_service.BaseDpbService):

  @property
  def persistent_fs_prefix(self) -> str | None:
    return 'gs://'

  def __init__(
      self,
      dpb_service_spec: Any,
      cluster_create_time: float | None = None,
      cluster_duration: float | None = None,
  ):
    super().__init__(dpb_service_spec)
    self.cluster_duration = cluster_duration
    self.metadata = {'foo': 42}
    self.create_start_time = None  # pyrefly: ignore[bad-assignment]
    self.create_end_time = None  # pyrefly: ignore[bad-assignment]
    self.resource_ready_time = None  # pyrefly: ignore[bad-assignment]
    self.delete_start_time = None
    self.delete_end_time = None
    if cluster_create_time is not None:
      self.create_start_time = 1.0
      self.create_end_time = 1.0 + cluster_create_time
      self.resource_ready_time = 1.0 + cluster_create_time

  def SubmitJob(self, *args, **kwargs) -> dpb_service.JobResult:
    return dpb_service.JobResult(
        run_time=JOB_RUN_TIME, stdout=JOB_STDOUT, stderr=JOB_STDERR
    )


class NoDynallocSupportingMockDpbService(MockDpbService):
  SUPPORTS_NO_DYNALLOC = True


class DpbServiceTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    self.enter_context(flagsaver.flagsaver(run_uri=TEST_RUN_URI))
    self.enter_context(
        mock.patch.object(resource.BaseResource, '__init__', return_value=None)
    )
    self.dpb_service = MockDpbService(CLUSTER_SPEC, cluster_duration=1800)

  @parameterized.named_parameters(
      dict(testcase_name='FlagUnset', flag_value=None, hardware_cost=None),
      dict(testcase_name='FlagSet', flag_value=3.14, hardware_cost=1.57),
  )
  def testGetClusterHardwareCost(self, flag_value, hardware_cost):
    with flagsaver.flagsaver((dpb_service._HARDWARE_HOURLY_COST, flag_value)):
      self.assertEqual(self.dpb_service.GetClusterHardwareCost(), hardware_cost)

  @parameterized.named_parameters(
      dict(testcase_name='FlagUnset', flag_value=None, premium_cost=None),
      dict(testcase_name='FlagSet', flag_value=4.2, premium_cost=2.1),
  )
  def testGetClusterPremiumCost(self, flag_value, premium_cost):
    with flagsaver.flagsaver(
        (dpb_service._SERVICE_PREMIUM_HOURLY_COST, flag_value)
    ):
      self.assertEqual(self.dpb_service.GetClusterPremiumCost(), premium_cost)

  @parameterized.named_parameters(
      dict(
          testcase_name='BothCostFlagsUnset',
          hardware_hourly_cost=None,
          premium_hourly_cost=None,
          expected_cluster_cost=None,
      ),
      dict(
          testcase_name='HardwareCostFlagUnset',
          hardware_hourly_cost=10.0,
          premium_hourly_cost=None,
          expected_cluster_cost=None,
      ),
      dict(
          testcase_name='PremiumCostFlagUnset',
          hardware_hourly_cost=None,
          premium_hourly_cost=1.5,
          expected_cluster_cost=None,
      ),
      dict(
          testcase_name='BothCostFlagsSet',
          hardware_hourly_cost=8.1,
          premium_hourly_cost=1.9,
          expected_cluster_cost=5.0,
      ),
  )
  def testGetClusterCost(
      self, hardware_hourly_cost, premium_hourly_cost, expected_cluster_cost
  ):
    with flagsaver.flagsaver(
        (dpb_service._HARDWARE_HOURLY_COST, hardware_hourly_cost),
        (dpb_service._SERVICE_PREMIUM_HOURLY_COST, premium_hourly_cost),
    ):
      self.assertEqual(self.dpb_service.GetClusterCost(), expected_cluster_cost)

  @parameterized.named_parameters(
      dict(
          testcase_name='NoClusterCreateTime',
          cluster_create_time=None,
          cluster_duration=900,
          hardware_hourly_cost=6.0,
          premium_hourly_cost=4.0,
          expected_datapoints=[
              ('dpb_cluster_duration', 900.0),
              ('dpb_cluster_hardware_cost', 1.5),
              ('dpb_cluster_premium_cost', 1.0),
              ('dpb_cluster_total_cost', 2.5),
              ('dpb_cluster_hardware_hourly_cost', 6.0),
              ('dpb_cluster_premium_hourly_cost', 4.0),
          ],
          unexpected_metrics=[
              'Time to Ready',
          ],
      ),
      dict(
          testcase_name='NoClusterDuration',
          cluster_create_time=42,
          cluster_duration=None,
          hardware_hourly_cost=6.0,
          premium_hourly_cost=4.0,
          expected_datapoints=[
              ('Time to Ready', 42),
              ('dpb_cluster_hardware_hourly_cost', 6.0),
              ('dpb_cluster_premium_hourly_cost', 4.0),
          ],
          unexpected_metrics=[
              'dpb_cluster_duration',
              'dpb_cluster_hardware_cost',
              'dpb_cluster_premium_cost',
              'dpb_cluster_total_cost',
          ],
      ),
      dict(
          testcase_name='NoHardwareHourlyCost',
          cluster_create_time=42,
          cluster_duration=900,
          hardware_hourly_cost=None,
          premium_hourly_cost=4.0,
          expected_datapoints=[
              ('Time to Ready', 42.0),
              ('dpb_cluster_duration', 900.0),
              ('dpb_cluster_premium_cost', 1.0),
              ('dpb_cluster_premium_hourly_cost', 4.0),
          ],
          unexpected_metrics=[
              'dpb_cluster_hardware_cost',
              'dpb_cluster_total_cost',
              'dpb_cluster_hardware_hourly_cost',
          ],
      ),
      dict(
          testcase_name='NoPremiumHourlyCost',
          cluster_create_time=42,
          cluster_duration=900,
          hardware_hourly_cost=6.0,
          premium_hourly_cost=None,
          expected_datapoints=[
              ('Time to Ready', 42.0),
              ('dpb_cluster_duration', 900.0),
              ('dpb_cluster_hardware_cost', 1.5),
              ('dpb_cluster_hardware_hourly_cost', 6.0),
          ],
          unexpected_metrics=[
              'dpb_cluster_total_cost',
              'dpb_cluster_premium_cost',
              'dpb_cluster_premium_hourly_cost',
          ],
      ),
      dict(
          testcase_name='AllSet',
          cluster_create_time=42,
          cluster_duration=900,
          hardware_hourly_cost=6.0,
          premium_hourly_cost=4.0,
          expected_datapoints=[
              ('Time to Ready', 42.0),
              ('dpb_cluster_duration', 900.0),
              ('dpb_cluster_hardware_cost', 1.5),
              ('dpb_cluster_premium_cost', 1.0),
              ('dpb_cluster_total_cost', 2.5),
              ('dpb_cluster_hardware_hourly_cost', 6.0),
              ('dpb_cluster_premium_hourly_cost', 4.0),
          ],
          unexpected_metrics=[],
      ),
  )
  def testGetSamples(
      self,
      cluster_create_time: float,
      cluster_duration: float,
      hardware_hourly_cost: float,
      premium_hourly_cost: float,
      expected_datapoints: list[tuple[str, float]],
      unexpected_metrics: list[str],
  ):
    self.enter_context(
        flagsaver.flagsaver(
            (dpb_service._HARDWARE_HOURLY_COST, hardware_hourly_cost),
            (dpb_service._SERVICE_PREMIUM_HOURLY_COST, premium_hourly_cost),
        ),
    )
    mock_dpb_service = MockDpbService(
        CLUSTER_SPEC,
        cluster_create_time=cluster_create_time,
        cluster_duration=cluster_duration,
    )
    samples = mock_dpb_service.GetSamples()
    for s in samples:
      self.assertEqual(s.metadata['foo'], 42)
    actual_datapoints = [(s.metric, s.value) for s in samples]
    actual_metrics = [s.metric for s in samples]
    self.assertContainsSubset(expected_datapoints, actual_datapoints)
    self.assertNoCommonElements(unexpected_metrics, actual_metrics)

  @flagsaver.flagsaver((dpb_service._DYNAMIC_ALLOCATION, False))
  def testDynamicAllocationNotSupported(self):
    with self.assertRaises(errors.Setup.InvalidFlagConfigurationError):
      MockDpbService(CLUSTER_SPEC)

  @parameterized.named_parameters(
      dict(testcase_name='DynallocOn', dynalloc=True, expected=[]),
      dict(
          testcase_name='DynallocOff',
          dynalloc=False,
          expected=[
              'spark:spark.executor.instances=9999',
              'spark:spark.dynamicAllocation.enabled=false',
          ],
      ),
  )
  def testGetClusterProperties(self, dynalloc, expected):
    mock_dpb_service = NoDynallocSupportingMockDpbService(CLUSTER_SPEC)
    with flagsaver.flagsaver((dpb_service._DYNAMIC_ALLOCATION, dynalloc)):
      self.assertEqual(mock_dpb_service.GetClusterProperties(), expected)

  @parameterized.named_parameters(
      dict(
          testcase_name='Empty',
          job_costs=dpb_service.JobCosts(),
          get_sample_kwargs={},
          expected_samples=[],
      ),
      dict(
          testcase_name='ComputeOnlyWithMetadata',
          job_costs=dpb_service.JobCosts(
              total_cost=42,
              compute_units_used=21,
              compute_unit_cost=2,
              compute_unit_name='CU',
          ),
          get_sample_kwargs={'metadata': {'foo': 'bar'}},
          expected_samples=[
              sample.Sample(
                  metric='total_cost',
                  value=42.0,
                  unit='$',
                  metadata={'foo': 'bar'},
                  timestamp=1262304000.0,
              ),
              sample.Sample(
                  metric='compute_units_used',
                  value=21.0,
                  unit='CU',
                  metadata={'foo': 'bar'},
                  timestamp=1262304000.0,
              ),
              sample.Sample(
                  metric='compute_unit_cost',
                  value=2.0,
                  unit='$/(CU)',
                  metadata={'foo': 'bar'},
                  timestamp=1262304000.0,
              ),
          ],
      ),
      dict(
          testcase_name='ComputeOnlyPrefixAndRename',
          job_costs=dpb_service.JobCosts(
              total_cost=42,
              compute_units_used=21,
              compute_unit_cost=2,
              compute_unit_name='CU',
          ),
          get_sample_kwargs={
              'prefix': 'sparksql_',
              'renames': {'total_cost': 'run_cost'},
          },
          expected_samples=[
              sample.Sample(
                  metric='sparksql_run_cost',
                  value=42.0,
                  unit='$',
                  metadata={},
                  timestamp=1262304000.0,
              ),
              sample.Sample(
                  metric='sparksql_compute_units_used',
                  value=21.0,
                  unit='CU',
                  metadata={},
                  timestamp=1262304000.0,
              ),
              sample.Sample(
                  metric='sparksql_compute_unit_cost',
                  value=2.0,
                  unit='$/(CU)',
                  metadata={},
                  timestamp=1262304000.0,
              ),
          ],
      ),
      dict(
          testcase_name='AllMetrics',
          job_costs=dpb_service.JobCosts(
              total_cost=33,
              compute_units_used=22,
              compute_unit_cost=0.5,
              compute_unit_name='CU',
              memory_units_used=11,
              memory_unit_cost=1,
              memory_unit_name='MU',
              storage_units_used=5.5,
              storage_unit_cost=2,
              storage_unit_name='SU',
          ),
          get_sample_kwargs={},
          expected_samples=[
              sample.Sample(
                  metric='total_cost',
                  value=33.0,
                  unit='$',
                  metadata={},
                  timestamp=1262304000.0,
              ),
              sample.Sample(
                  metric='compute_units_used',
                  value=22.0,
                  unit='CU',
                  metadata={},
                  timestamp=1262304000.0,
              ),
              sample.Sample(
                  metric='memory_units_used',
                  value=11.0,
                  unit='MU',
                  metadata={},
                  timestamp=1262304000.0,
              ),
              sample.Sample(
                  metric='storage_units_used',
                  value=5.5,
                  unit='SU',
                  metadata={},
                  timestamp=1262304000.0,
              ),
              sample.Sample(
                  metric='compute_unit_cost',
                  value=0.5,
                  unit='$/(CU)',
                  metadata={},
                  timestamp=1262304000.0,
              ),
              sample.Sample(
                  metric='memory_unit_cost',
                  value=1.0,
                  unit='$/(MU)',
                  metadata={},
                  timestamp=1262304000.0,
              ),
              sample.Sample(
                  metric='storage_unit_cost',
                  value=2.0,
                  unit='$/(SU)',
                  metadata={},
                  timestamp=1262304000.0,
              ),
          ],
      ),
  )
  @freezegun.freeze_time(FAKE_DATETIME_NOW)
  def testJobCostsGetSamples(
      self, job_costs, get_sample_kwargs, expected_samples
  ):
    actual_samples = job_costs.GetSamples(**get_sample_kwargs)
    self.assertListEqual(actual_samples, expected_samples)

  def testSubmitJob(self):
    mock_dpb_service = MockDpbService(CLUSTER_SPEC)
    mock_job = mock.Mock()
    job_result = mock_dpb_service.SubmitJob(mock_job)
    self.assertEqual(job_result.run_time, JOB_RUN_TIME)
    self.assertEqual(job_result.stdout, JOB_STDOUT)
    self.assertEqual(job_result.stderr, JOB_STDERR)


class UnmanagedDpbServiceCreateTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    dpb_service.hadoop.HadoopVersion.cache_clear()
    dpb_service.spark.SparkVersion.cache_clear()
    self.enter_context(
        mock.patch.object(resource.BaseResource, '__init__', return_value=None)
    )
    self.enter_context(
        mock.patch.object(
            dpb_service.gcs, 'GoogleCloudStorageService', autospec=True
        )
    )
    self.enter_context(
        mock.patch.object(dpb_service.s3, 'S3Service', autospec=True)
    )
    self.mock_install_gcs = self.enter_context(
        mock.patch.object(
            dpb_service.hadoop, 'InstallGcsConnector', autospec=True
        )
    )
    self.mock_install_aws_sdk = self.enter_context(
        mock.patch.object(
            dpb_service.hadoop, 'InstallAwsSdkBundle', autospec=True
        )
    )
    self.mock_hadoop_configure = self.enter_context(
        mock.patch.object(
            dpb_service.hadoop, 'ConfigureAndStart', autospec=True
        )
    )
    self.mock_spark_configure = self.enter_context(
        mock.patch.object(dpb_service.spark, 'ConfigureAndStart', autospec=True)
    )

  def _CreateSpec(self, cloud: str) -> Any:
    return mock.Mock(
        static_dpb_service_instance=None,
        worker_count=1,
        version='fake-version',
        applications=[],
        worker_group=mock.Mock(
            cloud=cloud,
            vm_spec=mock.Mock(
                machine_type='fake-machine-type', num_local_ssds=0
            ),
            disk_spec=mock.Mock(disk_type='pd-ssd', disk_size=42),
        ),
    )

  @parameterized.named_parameters(
      dict(
          testcase_name='YarnAws',
          cluster_cls=dpb_service.UnmanagedDpbServiceYarnCluster,
          cloud='AWS',
          zone='us-east-1a',
          expected_package='hadoop',
      ),
      dict(
          testcase_name='YarnGcp',
          cluster_cls=dpb_service.UnmanagedDpbServiceYarnCluster,
          cloud='GCP',
          zone='us-central1-a',
          expected_package='hadoop',
      ),
      dict(
          testcase_name='SparkAws',
          cluster_cls=dpb_service.UnmanagedDpbSparkCluster,
          cloud='AWS',
          zone='us-east-1a',
          expected_package='spark',
      ),
      dict(
          testcase_name='SparkGcp',
          cluster_cls=dpb_service.UnmanagedDpbSparkCluster,
          cloud='GCP',
          zone='us-central1-a',
          expected_package='spark',
      ),
  )
  def testCreateInstallsCloudStorageDependencies(
      self, cluster_cls, cloud, zone, expected_package
  ):
    with flagsaver.flagsaver(
        run_uri=TEST_RUN_URI,
        dpb_service_zone=zone,
        hadoop_version='3.4.3',
        spark_version='3.5.9',
    ):
      cluster = cluster_cls(self._CreateSpec(cloud))
      master_vm = mock.create_autospec(
          virtual_machine.BaseVirtualMachine, instance=True, spec_set=True
      )
      worker_vm = mock.create_autospec(
          virtual_machine.BaseVirtualMachine, instance=True, spec_set=True
      )
      cluster.vms = {'master_group': [master_vm], 'worker_group': [worker_vm]}
      cluster._Create()

    master_vm.Install.assert_called_once_with(expected_package)
    worker_vm.Install.assert_called_once_with(expected_package)
    expected_vm_calls = [mock.call(worker_vm), mock.call(master_vm)]
    if cloud == 'AWS':
      self.mock_install_aws_sdk.assert_has_calls(
          expected_vm_calls, any_order=True
      )
      self.assertEqual(self.mock_install_aws_sdk.call_count, 2)
      self.mock_install_gcs.assert_not_called()
    else:
      self.mock_install_gcs.assert_has_calls(expected_vm_calls, any_order=True)
      self.assertEqual(self.mock_install_gcs.call_count, 2)
      self.mock_install_aws_sdk.assert_not_called()

    if expected_package == 'hadoop':
      self.mock_hadoop_configure.assert_called_once_with(
          master_vm, [worker_vm], configure_s3=cloud == 'AWS'
      )
      self.mock_spark_configure.assert_not_called()
    else:
      self.mock_spark_configure.assert_called_once_with(
          master_vm, [worker_vm], configure_s3=cloud == 'AWS'
      )
      self.mock_hadoop_configure.assert_not_called()

  def testUnmanagedSparkSubmitJobReturnsStdoutAndStderr(self):
    with flagsaver.flagsaver(
        run_uri=TEST_RUN_URI,
        dpb_service_zone='us-central1-a',
        spark_version='3.5.9',
    ):
      cluster = dpb_service.UnmanagedDpbSparkCluster(self._CreateSpec('GCP'))
      leader_vm = mock.create_autospec(
          virtual_machine.BaseVirtualMachine, instance=True
      )
      leader_vm.internal_ip = '10.0.0.1'
      leader_vm.RobustRemoteCommand.return_value = (
          'spark stdout output',
          'spark stderr output',
      )
      cluster.leader = leader_vm
      result = cluster.SubmitJob(
          jarfile='/opt/pkb/tpcx_hs/TPCx-HS-master_Spark3.jar',
          classname='HSSort',
          job_arguments=['/in', '/out'],
          properties={'spark.default.parallelism': '96'},
          job_type=dpb_service.dpb_constants.SPARK_JOB_TYPE,
      )

    leader_vm.RobustRemoteCommand.assert_called_once()
    cmd = leader_vm.RobustRemoteCommand.call_args.args[0]
    self.assertIn('--class HSSort', cmd)
    self.assertIn('--conf spark.default.parallelism=96', cmd)
    self.assertEqual(result.stdout, 'spark stdout output')
    self.assertEqual(result.stderr, 'spark stderr output')


if __name__ == '__main__':
  unittest.main()
