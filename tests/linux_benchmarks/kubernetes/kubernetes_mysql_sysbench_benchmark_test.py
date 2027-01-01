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

"""Unit tests for running sysbench against MySQL on a Kubernetes cluster."""

import unittest
from unittest import mock
from absl import flags
from perfkitbenchmarker import errors
from perfkitbenchmarker.linux_benchmarks.kubernetes import kubernetes_mysql_sysbench_benchmark
from perfkitbenchmarker.resources.container_service import kubectl
from perfkitbenchmarker.resources.container_service import kubernetes_commands
from tests import pkb_common_test_case
import yaml

FLAGS = flags.FLAGS


class KubernetesMysqlSysbenchBenchmarkTest(
    pkb_common_test_case.PkbCommonTestCase
):

  def testGetConfig(self):
    config = kubernetes_mysql_sysbench_benchmark.GetConfig({})
    self.assertIn('container_cluster', config)

  def testCheckPrerequisites(self):
    # Verifies that it doesn't raise an error
    kubernetes_mysql_sysbench_benchmark.CheckPrerequisites({})

  @mock.patch(
      'perfkitbenchmarker.resources.container_service.'
      'kubernetes_commands.ApplyManifest'
  )
  @mock.patch(
      'perfkitbenchmarker.resources.container_service.'
      'kubernetes_commands.WaitForRollout'
  )
  def testPrepare(self, mock_wait_rollout, mock_apply_manifest):
    mock_bm_spec = mock.MagicMock()
    mock_bm_spec.container_cluster.CLOUD = 'GCP'
    mock_nodepool = mock.MagicMock()
    mock_nodepool.disk_type = 'hyperdisk-balanced'
    mock_bm_spec.container_cluster.nodepools = {'servers': mock_nodepool}
    mock_bm_spec.container_cluster.default_nodepool = mock_nodepool

    kubernetes_mysql_sysbench_benchmark.Prepare(mock_bm_spec)

    mock_apply_manifest.assert_called_once()
    self.assertEqual(
        mock_apply_manifest.call_args.args[0],
        'container/kubernetes_mysql_sysbench/kubernetes_mysql_sysbench.yaml.j2',
    )
    kwargs = mock_apply_manifest.call_args.kwargs
    self.assertEqual(kwargs['storage_provisioner'], 'pd.csi.storage.gke.io')
    self.assertEqual(kwargs['storage_type'], 'hyperdisk-balanced')

  @mock.patch(
      'perfkitbenchmarker.resources.container_service.'
      'kubernetes_commands.ApplyManifest'
  )
  @mock.patch(
      'perfkitbenchmarker.resources.container_service.'
      'kubernetes_commands.WaitForRollout'
  )
  def testPrepare_CustomTemplatePath(
      self, mock_wait_rollout, mock_apply_manifest
  ):
    FLAGS.kubernetes_mysql_sysbench_template_path = (
        'mysql-pd/kubernetes_mysql_sysbench.yaml.j2'
    )

    mock_bm_spec = mock.MagicMock()
    mock_bm_spec.container_cluster.CLOUD = 'GCP'
    mock_nodepool = mock.MagicMock()
    mock_nodepool.disk_type = 'hyperdisk-balanced'
    mock_bm_spec.container_cluster.nodepools = {'servers': mock_nodepool}
    mock_bm_spec.container_cluster.default_nodepool = mock_nodepool

    kubernetes_mysql_sysbench_benchmark.Prepare(mock_bm_spec)

    mock_apply_manifest.assert_called_once()
    self.assertEqual(
        mock_apply_manifest.call_args.args[0],
        'mysql-pd/kubernetes_mysql_sysbench.yaml.j2',
    )

  @mock.patch(
      'perfkitbenchmarker.resources.container_service.'
      'kubernetes_commands._WriteAndApplyManifest'
  )
  @mock.patch(
      'perfkitbenchmarker.resources.container_service.'
      'kubernetes_commands.WaitForRollout'
  )
  def testPrepare_DefaultTemplateRendering(
      self, mock_wait_rollout, mock_write_apply_manifest
  ):
    mock_bm_spec = mock.MagicMock()
    mock_bm_spec.container_cluster.CLOUD = 'GCP'
    mock_nodepool = mock.MagicMock()
    mock_nodepool.disk_type = 'hyperdisk-balanced'
    mock_bm_spec.container_cluster.nodepools = {'servers': mock_nodepool}
    mock_bm_spec.container_cluster.default_nodepool = mock_nodepool

    mock_write_apply_manifest.return_value = ['statefulset/mysql']

    kubernetes_mysql_sysbench_benchmark.Prepare(mock_bm_spec)

    mock_write_apply_manifest.assert_called_once()
    rendered_manifest = mock_write_apply_manifest.call_args.args[0]

    self.assertIn('performance_schema                  = 1', rendered_manifest)
    self.assertIn(
        'innodb_buffer_pool_size             = 100G',
        rendered_manifest,
    )
    self.assertIn(
        'innodb_redo_log_capacity            = 120G',
        rendered_manifest,
    )
    self.assertIn(
        'innodb_io_capacity                  = 80000',
        rendered_manifest,
    )
    self.assertIn(
        'innodb_io_capacity_max              = 1600000',
        rendered_manifest,
    )
    self.assertIn('innodb_flush_log_at_trx_commit      = 1', rendered_manifest)
    self.assertNotIn('skip_log_bin', rendered_manifest)
    self.assertNotIn('innodb_log_buffer_size', rendered_manifest)

  @mock.patch(
      'perfkitbenchmarker.resources.container_service.kubectl.RunKubectlCommand'
  )
  def testRun(self, mock_run_kubectl):
    FLAGS.kubernetes_mysql_sysbench_image = 'dummy_image'
    FLAGS.sysbench_tables = 1
    FLAGS.sysbench_table_size = 10000
    FLAGS.sysbench_run_threads = [1]
    FLAGS.sysbench_run_seconds = 10

    # Setup mock logs
    mock_logs = """
Starting Sysbench Prepare
...
Starting Sysbench Run
SQL statistics:
    queries performed:
        read:                            100
        write:                           50
        other:                           10
        total:                           160
    transactions:                        10 (1.0 per sec.)
    queries:                             160 (16.0 per sec.)
    ignored errors:                      0 (0.00 per sec.)
    reconnects:                          0 (0.00 per sec.)

General statistics:
    total time:                          10.0s
    total number of events:              10

Latency (ms):
         min:                                  1.00
         avg:                                  5.00
         max:                                 10.00
         95th percentile:                      9.00
         sum:                                 50.00

Threads fairness:
    events (avg/stddev):           10.00/0.00
    execution time (avg/stddev):   0.05/0.00
"""
    mock_run_kubectl.return_value = (mock_logs, '', 0)

    # Mock benchmark spec
    mock_bm_spec = mock.MagicMock()

    # Mock ApplyManifest and WaitForResourceForMultiConditions
    with (
        mock.patch(
            'perfkitbenchmarker.resources.container_service.kubernetes_commands.ApplyManifest'
        ) as mock_apply_manifest,
        mock.patch(
            'perfkitbenchmarker.resources.container_service.kubernetes_commands.WaitForResourceForMultiConditions'
        ) as mock_wait_condition,
    ):

      mock_apply_manifest.return_value = {'job/sysbench'}
      mock_wait_condition.return_value = 'condition=Complete'

      samples = kubernetes_mysql_sysbench_benchmark.Run(mock_bm_spec)

      # Verify samples
      self.assertLen(samples, 5)  # 2 from transactions, 3 from latency

      # Check specific samples
      tps_sample = next(s for s in samples if s.metric == 'tps')
      self.assertEqual(tps_sample.value, 1.0)
      self.assertEqual(
          tps_sample.metadata['kubernetes_mysql_sysbench_template_path'],
          'container/kubernetes_mysql_sysbench/kubernetes_mysql_sysbench.yaml.j2',
      )
      self.assertEqual(
          tps_sample.metadata['sysbench_testname'], 'oltp_read_write'
      )
      self.assertEqual(tps_sample.metadata['sysbench_threads'], 1)
      self.assertEqual(
          tps_sample.metadata['kubernetes_mysql_sysbench_image'],
          'dummy_image',
      )
      self.assertEqual(tps_sample.metadata['kubernetes_mysql_version'], '8.0')

      avg_lat_sample = next(s for s in samples if s.metric == 'average_latency')
      self.assertEqual(avg_lat_sample.value, 5.0)

  _MOCK_LOGS = """
Starting Sysbench Prepare
...
Starting Sysbench Run
SQL statistics:
    queries performed:
        read:                            100
        write:                           50
        other:                           10
        total:                           160
    transactions:                        10 (1.0 per sec.)
    queries:                             160 (16.0 per sec.)
    ignored errors:                      0 (0.00 per sec.)
    reconnects:                          0 (0.00 per sec.)

General statistics:
    total time:                          10.0s
    total number of events:              10

Latency (ms):
         min:                                  1.00
         avg:                                  5.00
         max:                                 10.00
         95th percentile:                      9.00
         sum:                                 50.00

Threads fairness:
    events (avg/stddev):           10.00/0.00
    execution time (avg/stddev):   0.05/0.00
"""

  @mock.patch(
      'perfkitbenchmarker.resources.container_service.kubectl.RunKubectlCommand'
  )
  @mock.patch(
      'perfkitbenchmarker.resources.container_service.kubernetes_commands.ApplyManifest'
  )
  @mock.patch(
      'perfkitbenchmarker.resources.container_service.kubernetes_commands.WaitForResourceForMultiConditions'
  )
  def testRun_DefaultSSL(
      self, mock_wait_condition, mock_apply_manifest, mock_run_kubectl
  ):
    FLAGS.kubernetes_mysql_sysbench_image = 'dummy_image'
    FLAGS.sysbench_tables = 1
    FLAGS.sysbench_table_size = 10000
    FLAGS.sysbench_run_threads = [1]
    FLAGS.sysbench_run_seconds = 10

    mock_run_kubectl.return_value = (self._MOCK_LOGS, '', 0)
    mock_apply_manifest.return_value = {'job/sysbench'}
    mock_wait_condition.return_value = 'condition=Complete'

    mock_bm_spec = mock.MagicMock()
    kubernetes_mysql_sysbench_benchmark.Run(mock_bm_spec)

    mock_apply_manifest.assert_called_once()
    kwargs = mock_apply_manifest.call_args.kwargs
    self.assertTrue(kwargs['use_legacy_ssl'])

  @mock.patch(
      'perfkitbenchmarker.resources.container_service.kubectl.RunKubectlCommand'
  )
  @mock.patch(
      'perfkitbenchmarker.resources.container_service.kubernetes_commands.ApplyManifest'
  )
  @mock.patch(
      'perfkitbenchmarker.resources.container_service.kubernetes_commands.WaitForResourceForMultiConditions'
  )
  def testRun_LegacySSL(
      self, mock_wait_condition, mock_apply_manifest, mock_run_kubectl
  ):
    FLAGS.kubernetes_mysql_sysbench_image = 'dummy_image'
    FLAGS.sysbench_tables = 1
    FLAGS.sysbench_table_size = 10000
    FLAGS.sysbench_run_threads = [1]
    FLAGS.sysbench_run_seconds = 10
    FLAGS.sysbench_version = '1.0.20'  # Explicit legacy

    mock_run_kubectl.return_value = (self._MOCK_LOGS, '', 0)
    mock_apply_manifest.return_value = {'job/sysbench'}
    mock_wait_condition.return_value = 'condition=Complete'

    mock_bm_spec = mock.MagicMock()
    kubernetes_mysql_sysbench_benchmark.Run(mock_bm_spec)

    mock_apply_manifest.assert_called_once()
    kwargs = mock_apply_manifest.call_args.kwargs
    self.assertTrue(kwargs['use_legacy_ssl'])

  @mock.patch.object(kubectl, 'RunKubectlCommand')
  @mock.patch.object(kubernetes_commands, '_WriteAndApplyManifest')
  @mock.patch.object(kubernetes_commands, 'WaitForResourceForMultiConditions')
  def testRun_OptionalSysbenchParityFlagsRendered(
      self, mock_wait_condition, mock_write_apply_manifest, mock_run_kubectl
  ):
    FLAGS.kubernetes_mysql_sysbench_image = 'dummy_image'
    FLAGS.sysbench_tables = 8
    FLAGS.sysbench_table_size = 50000000
    FLAGS.sysbench_run_threads = [64]
    FLAGS.sysbench_run_seconds = 300
    FLAGS.kubernetes_mysql_sysbench_db_ps_mode = 'disable'
    FLAGS.kubernetes_mysql_sysbench_skip_trx = True
    FLAGS.kubernetes_mysql_sysbench_rand_type = 'uniform'
    FLAGS.kubernetes_mysql_sysbench_mysql_ignore_errors = 'all'

    mock_run_kubectl.return_value = (self._MOCK_LOGS, '', 0)
    mock_write_apply_manifest.return_value = {'job/sysbench'}
    mock_wait_condition.return_value = 'condition=Complete'

    samples = kubernetes_mysql_sysbench_benchmark.Run(mock.MagicMock())

    mock_write_apply_manifest.assert_called_once()
    rendered_manifest = mock_write_apply_manifest.call_args.args[0]
    self.assertNotEmpty(list(yaml.safe_load_all(rendered_manifest)))
    self.assertIn('--db-ps-mode=disable', rendered_manifest)
    self.assertIn('--skip-trx=on', rendered_manifest)
    self.assertEqual(rendered_manifest.count('--rand-type=uniform'), 2)
    self.assertIn('--mysql-ignore-errors=all', rendered_manifest)

    tps_sample = next(s for s in samples if s.metric == 'tps')
    self.assertEqual(tps_sample.metadata['sysbench_ps_mode'], 'disable')
    self.assertTrue(tps_sample.metadata['sysbench_skip_trx'])
    self.assertEqual(tps_sample.metadata['sysbench_rand_type'], 'uniform')
    self.assertEqual(tps_sample.metadata['sysbench_mysql_ignore_errors'], 'all')

  @mock.patch.object(kubectl, 'RunKubectlCommand')
  @mock.patch.object(kubernetes_commands, '_WriteAndApplyManifest')
  @mock.patch.object(kubernetes_commands, 'WaitForResourceForMultiConditions')
  def testRun_DefaultOmitsOptionalSysbenchParityFlags(
      self, mock_wait_condition, mock_write_apply_manifest, mock_run_kubectl
  ):
    FLAGS.kubernetes_mysql_sysbench_image = 'dummy_image'
    FLAGS.sysbench_tables = 1
    FLAGS.sysbench_table_size = 10000
    FLAGS.sysbench_run_threads = [1]
    FLAGS.sysbench_run_seconds = 10

    mock_run_kubectl.return_value = (self._MOCK_LOGS, '', 0)
    mock_write_apply_manifest.return_value = {'job/sysbench'}
    mock_wait_condition.return_value = 'condition=Complete'

    samples = kubernetes_mysql_sysbench_benchmark.Run(mock.MagicMock())

    rendered_manifest = mock_write_apply_manifest.call_args.args[0]
    self.assertNotEmpty(list(yaml.safe_load_all(rendered_manifest)))
    self.assertNotIn('--db-ps-mode', rendered_manifest)
    self.assertNotIn('--skip-trx', rendered_manifest)
    self.assertNotIn('--rand-type', rendered_manifest)
    self.assertNotIn('--mysql-ignore-errors', rendered_manifest)
    tps_sample = next(s for s in samples if s.metric == 'tps')
    self.assertNotIn('sysbench_rand_type', tps_sample.metadata)

  @mock.patch.object(kubectl, 'RunKubectlCommand')
  @mock.patch.object(kubernetes_commands, '_WriteAndApplyManifest')
  @mock.patch.object(kubernetes_commands, 'WaitForResourceForMultiConditions')
  def testRun_MultiThreadSweepJobNamingAndSinglePrepare(
      self, mock_wait_condition, mock_write_apply_manifest, mock_run_kubectl
  ):
    FLAGS.kubernetes_mysql_sysbench_image = 'dummy_image'
    FLAGS.sysbench_tables = 8
    FLAGS.sysbench_table_size = 50000000
    FLAGS.sysbench_run_threads = [64, 128]
    FLAGS.sysbench_run_seconds = 300

    mock_run_kubectl.return_value = (self._MOCK_LOGS, '', 0)
    mock_write_apply_manifest.side_effect = [
        {'job/sysbench-t64'},
        {'job/sysbench-t128'},
    ]
    mock_wait_condition.return_value = 'condition=Complete'

    kubernetes_mysql_sysbench_benchmark.Run(mock.MagicMock())

    self.assertEqual(mock_write_apply_manifest.call_count, 2)
    first_manifest = mock_write_apply_manifest.call_args_list[0].args[0]
    second_manifest = mock_write_apply_manifest.call_args_list[1].args[0]
    self.assertNotEmpty(list(yaml.safe_load_all(first_manifest)))
    self.assertNotEmpty(list(yaml.safe_load_all(second_manifest)))
    self.assertIn('name: sysbench-t64', first_manifest)
    self.assertIn('sysbench-prepare', first_manifest)
    self.assertIn('name: sysbench-t128', second_manifest)
    self.assertNotIn('sysbench-prepare', second_manifest)

  @mock.patch.object(kubectl, 'RunKubectlCommand')
  @mock.patch.object(kubernetes_commands, '_WriteAndApplyManifest')
  @mock.patch.object(kubernetes_commands, 'WaitForResourceForMultiConditions')
  def testRun_MultiThreadSweepEmitsMaxMetrics(
      self, mock_wait_condition, mock_write_apply_manifest, mock_run_kubectl
  ):
    FLAGS.kubernetes_mysql_sysbench_image = 'dummy_image'
    FLAGS.sysbench_tables = 8
    FLAGS.sysbench_table_size = 50000000
    FLAGS.sysbench_run_threads = [64, 128]
    FLAGS.sysbench_run_seconds = 300

    logs_t64 = self._MOCK_LOGS
    logs_t128 = self._MOCK_LOGS.replace(
        '10 (1.0 per sec.)', '50 (5.0 per sec.)'
    ).replace('160 (16.0 per sec.)', '800 (80.0 per sec.)')
    mock_run_kubectl.side_effect = [
        (logs_t64, '', 0),
        (logs_t128, '', 0),
    ]
    mock_write_apply_manifest.side_effect = [
        {'job/sysbench-t64'},
        {'job/sysbench-t128'},
    ]
    mock_wait_condition.return_value = 'condition=Complete'

    samples = kubernetes_mysql_sysbench_benchmark.Run(mock.MagicMock())

    max_tps = next(s for s in samples if s.metric == 'max_tps')
    max_qps = next(s for s in samples if s.metric == 'max_qps')
    self.assertEqual(max_tps.value, 5.0)
    self.assertEqual(max_qps.value, 80.0)
    self.assertEqual(max_qps.metadata['sysbench_threads'], 128)
    self.assertEqual(max_qps.metadata['searched_thread_counts'], [64, 128])

  @mock.patch.object(kubectl, 'RunKubectlCommand')
  @mock.patch.object(kubernetes_commands, '_WriteAndApplyManifest')
  @mock.patch.object(kubernetes_commands, 'WaitForResourceForMultiConditions')
  def testRun_LogsJobDebugInfoWhenJobWaitFails(
      self, mock_wait_condition, mock_write_apply_manifest, mock_run_kubectl
  ):
    FLAGS.kubernetes_mysql_sysbench_image = 'dummy_image'
    FLAGS.sysbench_tables = 1
    FLAGS.sysbench_table_size = 10000
    FLAGS.sysbench_run_threads = [1]
    FLAGS.sysbench_run_seconds = 10

    mock_run_kubectl.return_value = ('', '', 0)
    mock_write_apply_manifest.return_value = {'job/sysbench'}
    mock_wait_condition.side_effect = errors.VmUtil.IssueCommandTimeoutError(
        'kubectl wait timed out'
    )

    with self.assertRaises(errors.VmUtil.IssueCommandTimeoutError):
      kubernetes_mysql_sysbench_benchmark.Run(mock.MagicMock())

    kubectl_commands = [
        call.args[0] for call in mock_run_kubectl.call_args_list
    ]
    self.assertTrue(
        any('job-name=sysbench' in command for command in kubectl_commands)
    )
    self.assertFalse(
        any('app=sysbench' in command for command in kubectl_commands)
    )

  def testCheckPrerequisites_RejectsInvalidThreadCounts(self):
    for invalid_threads in ([], [0], [-1], [64, 64]):
      FLAGS.sysbench_run_threads = invalid_threads
      with self.assertRaises(errors.Setup.InvalidFlagConfigurationError):
        kubernetes_mysql_sysbench_benchmark.CheckPrerequisites({})

  @mock.patch.object(kubernetes_commands, '_WriteAndApplyManifest')
  @mock.patch.object(kubernetes_commands, 'WaitForRollout')
  def testPrepare_StorageProvisionedIopsAndThroughputRendered(
      self, mock_wait_rollout, mock_write_apply_manifest
  ):
    FLAGS.kubernetes_mysql_sysbench_storage_provisioned_iops = 160000
    FLAGS.kubernetes_mysql_sysbench_storage_provisioned_throughput = '2400Mi'

    mock_bm_spec = mock.MagicMock()
    mock_bm_spec.container_cluster.CLOUD = 'GCP'
    mock_nodepool = mock.MagicMock()
    mock_nodepool.disk_type = 'hyperdisk-balanced'
    mock_bm_spec.container_cluster.nodepools = {'servers': mock_nodepool}
    mock_bm_spec.container_cluster.default_nodepool = mock_nodepool
    mock_write_apply_manifest.return_value = ['statefulset/mysql']

    kubernetes_mysql_sysbench_benchmark.Prepare(mock_bm_spec)

    rendered_manifest = mock_write_apply_manifest.call_args.args[0]
    docs = [d for d in yaml.safe_load_all(rendered_manifest) if d]
    self.assertNotEmpty(docs)
    self.assertEqual(
        docs[0]['parameters']['provisioned-iops-on-create'], '160000'
    )
    self.assertEqual(
        docs[0]['parameters']['provisioned-throughput-on-create'], '2400Mi'
    )

  @mock.patch.object(kubernetes_commands, '_WriteAndApplyManifest')
  @mock.patch.object(kubernetes_commands, 'WaitForRollout')
  def testPrepare_DefaultOmitsStorageProvisionedIopsAndThroughput(
      self, mock_wait_rollout, mock_write_apply_manifest
  ):
    mock_bm_spec = mock.MagicMock()
    mock_bm_spec.container_cluster.CLOUD = 'GCP'
    mock_nodepool = mock.MagicMock()
    mock_nodepool.disk_type = 'hyperdisk-balanced'
    mock_bm_spec.container_cluster.nodepools = {'servers': mock_nodepool}
    mock_bm_spec.container_cluster.default_nodepool = mock_nodepool
    mock_write_apply_manifest.return_value = ['statefulset/mysql']

    kubernetes_mysql_sysbench_benchmark.Prepare(mock_bm_spec)

    rendered_manifest = mock_write_apply_manifest.call_args.args[0]
    docs = [d for d in yaml.safe_load_all(rendered_manifest) if d]
    self.assertNotEmpty(docs)
    self.assertNotIn('provisioned-iops-on-create', docs[0]['parameters'])
    self.assertNotIn('provisioned-throughput-on-create', docs[0]['parameters'])

  def testPrepare_RejectsStorageProvisioningOnNonGcpCloud(self):
    FLAGS.kubernetes_mysql_sysbench_storage_provisioned_iops = 160000
    mock_bm_spec = mock.MagicMock()
    mock_bm_spec.container_cluster.CLOUD = 'AWS'
    with self.assertRaises(errors.Config.InvalidValue):
      kubernetes_mysql_sysbench_benchmark.Prepare(mock_bm_spec)

  def testCheckPrerequisites_RejectsStorageProvisioningOnNonGcpCloud(self):
    FLAGS.sysbench_run_threads = [64]
    FLAGS.kubernetes_mysql_sysbench_storage_provisioned_iops = 160000
    mock_config = mock.MagicMock()
    mock_config.container_cluster.cloud = 'AWS'
    with self.assertRaises(errors.Config.InvalidValue):
      kubernetes_mysql_sysbench_benchmark.CheckPrerequisites(mock_config)

  def testCheckPrerequisites_RejectsIncompatibleBootDiskType(self):
    FLAGS.sysbench_run_threads = [64]
    mock_server_pool = mock.MagicMock()
    mock_config = mock.MagicMock()
    mock_config.container_cluster.cloud = 'GCP'
    mock_config.container_cluster.nodepools = {'servers': mock_server_pool}

    with self.subTest('iops_on_pd_ssd'):
      mock_server_pool.vm_spec.boot_disk_type = 'pd-ssd'
      FLAGS.kubernetes_mysql_sysbench_storage_provisioned_iops = 160000
      FLAGS.kubernetes_mysql_sysbench_storage_provisioned_throughput = None
      with self.assertRaises(errors.Config.InvalidValue):
        kubernetes_mysql_sysbench_benchmark.CheckPrerequisites(mock_config)

    with self.subTest('throughput_on_hyperdisk_extreme'):
      mock_server_pool.vm_spec.boot_disk_type = 'hyperdisk-extreme'
      FLAGS.kubernetes_mysql_sysbench_storage_provisioned_iops = None
      FLAGS.kubernetes_mysql_sysbench_storage_provisioned_throughput = '2400Mi'
      with self.assertRaises(errors.Config.InvalidValue):
        kubernetes_mysql_sysbench_benchmark.CheckPrerequisites(mock_config)

  def testRuntimeValidation_RejectsInvalidStorageProvisioningOverrides(self):
    FLAGS.sysbench_run_threads = [64]
    mock_bm_spec = mock.MagicMock()
    mock_bm_spec.container_cluster.CLOUD = 'GCP'
    mock_nodepool = mock.MagicMock()
    mock_nodepool.disk_type = 'hyperdisk-balanced'
    mock_bm_spec.container_cluster.nodepools = {'servers': mock_nodepool}
    mock_bm_spec.container_cluster.default_nodepool = mock_nodepool

    with self.subTest('non_positive_iops'):
      FLAGS['kubernetes_mysql_sysbench_storage_provisioned_iops'].value = 0
      FLAGS.kubernetes_mysql_sysbench_storage_provisioned_throughput = None
      with self.assertRaises(errors.Config.InvalidValue):
        kubernetes_mysql_sysbench_benchmark.CheckPrerequisites({})
      with self.assertRaises(errors.Config.InvalidValue):
        kubernetes_mysql_sysbench_benchmark.Prepare(mock_bm_spec)

    with self.subTest('yaml_injection_throughput'):
      FLAGS.kubernetes_mysql_sysbench_storage_provisioned_iops = None
      FLAGS['kubernetes_mysql_sysbench_storage_provisioned_throughput'].parse(
          '2400Mi"\n  evil: "val'
      )
      with self.assertRaises(errors.Config.InvalidValue):
        kubernetes_mysql_sysbench_benchmark.CheckPrerequisites({})
      with self.assertRaises(errors.Config.InvalidValue):
        kubernetes_mysql_sysbench_benchmark.Prepare(mock_bm_spec)

    with self.subTest('unicode_digits_throughput'):
      FLAGS.kubernetes_mysql_sysbench_storage_provisioned_iops = None
      FLAGS['kubernetes_mysql_sysbench_storage_provisioned_throughput'].parse(
          '2٤00Mi'
      )
      with self.assertRaises(errors.Config.InvalidValue):
        kubernetes_mysql_sysbench_benchmark.CheckPrerequisites({})
      with self.assertRaises(errors.Config.InvalidValue):
        kubernetes_mysql_sysbench_benchmark.Prepare(mock_bm_spec)

    with self.subTest('bare_integer_throughput_missing_mi_suffix'):
      FLAGS.kubernetes_mysql_sysbench_storage_provisioned_iops = None
      FLAGS['kubernetes_mysql_sysbench_storage_provisioned_throughput'].parse(
          '2400'
      )
      with self.assertRaises(errors.Config.InvalidValue):
        kubernetes_mysql_sysbench_benchmark.CheckPrerequisites({})
      with self.assertRaises(errors.Config.InvalidValue):
        kubernetes_mysql_sysbench_benchmark.Prepare(mock_bm_spec)

  def testPrepare_RejectsIncompatibleStorageTypeForProvisioning(self):
    mock_bm_spec = mock.MagicMock()
    mock_bm_spec.container_cluster.CLOUD = 'GCP'
    mock_nodepool = mock.MagicMock()
    mock_bm_spec.container_cluster.nodepools = {'servers': mock_nodepool}
    mock_bm_spec.container_cluster.default_nodepool = mock_nodepool

    with self.subTest('iops_on_pd_ssd'):
      mock_nodepool.disk_type = 'pd-ssd'
      FLAGS.kubernetes_mysql_sysbench_storage_provisioned_iops = 160000
      FLAGS.kubernetes_mysql_sysbench_storage_provisioned_throughput = None
      with self.assertRaises(errors.Config.InvalidValue):
        kubernetes_mysql_sysbench_benchmark.Prepare(mock_bm_spec)

    with self.subTest('throughput_on_hyperdisk_extreme'):
      mock_nodepool.disk_type = 'hyperdisk-extreme'
      FLAGS.kubernetes_mysql_sysbench_storage_provisioned_iops = None
      FLAGS.kubernetes_mysql_sysbench_storage_provisioned_throughput = '2400Mi'
      with self.assertRaises(errors.Config.InvalidValue):
        kubernetes_mysql_sysbench_benchmark.Prepare(mock_bm_spec)

  @mock.patch.object(kubectl, 'RunKubectlCommand')
  @mock.patch.object(kubernetes_commands, '_WriteAndApplyManifest')
  @mock.patch.object(kubernetes_commands, 'WaitForResourceForMultiConditions')
  def testRun_RecordsStorageProvisioningMetadata(
      self, mock_wait_condition, mock_write_apply_manifest, mock_run_kubectl
  ):
    FLAGS.kubernetes_mysql_sysbench_image = 'dummy_image'
    FLAGS.sysbench_tables = 1
    FLAGS.sysbench_table_size = 10000
    FLAGS.sysbench_run_threads = [1]
    FLAGS.sysbench_run_seconds = 10
    FLAGS.kubernetes_mysql_sysbench_storage_provisioned_iops = 160000
    FLAGS.kubernetes_mysql_sysbench_storage_provisioned_throughput = '2400Mi'

    mock_run_kubectl.return_value = (self._MOCK_LOGS, '', 0)
    mock_write_apply_manifest.return_value = {'job/sysbench'}
    mock_wait_condition.return_value = 'condition=Complete'

    samples = kubernetes_mysql_sysbench_benchmark.Run(mock.MagicMock())
    tps_sample = next(s for s in samples if s.metric == 'tps')
    self.assertEqual(tps_sample.metadata['storage_provisioned_iops'], 160000)
    self.assertEqual(
        tps_sample.metadata['storage_provisioned_throughput'], '2400Mi'
    )

  @mock.patch.object(kubectl, 'RunKubectlCommand')
  @mock.patch.object(kubernetes_commands, '_WriteAndApplyManifest')
  @mock.patch.object(kubernetes_commands, 'WaitForResourceForMultiConditions')
  def testRun_OmitsStorageProvisioningMetadataByDefault(
      self, mock_wait_condition, mock_write_apply_manifest, mock_run_kubectl
  ):
    FLAGS.kubernetes_mysql_sysbench_image = 'dummy_image'
    FLAGS.sysbench_tables = 1
    FLAGS.sysbench_table_size = 10000
    FLAGS.sysbench_run_threads = [1]
    FLAGS.sysbench_run_seconds = 10

    mock_run_kubectl.return_value = (self._MOCK_LOGS, '', 0)
    mock_write_apply_manifest.return_value = {'job/sysbench'}
    mock_wait_condition.return_value = 'condition=Complete'

    samples = kubernetes_mysql_sysbench_benchmark.Run(mock.MagicMock())
    tps_sample = next(s for s in samples if s.metric == 'tps')
    self.assertNotIn('storage_provisioned_iops', tps_sample.metadata)
    self.assertNotIn('storage_provisioned_throughput', tps_sample.metadata)

  @mock.patch.object(kubectl, 'RunKubectlCommand')
  @mock.patch.object(kubernetes_commands, '_WriteAndApplyManifest')
  @mock.patch.object(kubernetes_commands, 'WaitForResourceForMultiConditions')
  def testRun_ModernSSLForSysbench11Commit(
      self, mock_wait_condition, mock_write_apply_manifest, mock_run_kubectl
  ):
    FLAGS.kubernetes_mysql_sysbench_image = 'dummy_image'
    FLAGS.sysbench_tables = 1
    FLAGS.sysbench_table_size = 10000
    FLAGS.sysbench_run_threads = [1]
    FLAGS.sysbench_run_seconds = 10
    FLAGS.sysbench_version = 'df89d34c410a2277e19f77e47e535d0890b2029b'

    mock_run_kubectl.return_value = (self._MOCK_LOGS, '', 0)
    mock_write_apply_manifest.return_value = {'job/sysbench'}
    mock_wait_condition.return_value = 'condition=Complete'

    samples = kubernetes_mysql_sysbench_benchmark.Run(mock.MagicMock())

    rendered_manifest = mock_write_apply_manifest.call_args.args[0]
    self.assertNotEmpty(list(yaml.safe_load_all(rendered_manifest)))
    self.assertIn('--mysql-ssl=REQUIRED', rendered_manifest)
    self.assertIn('--mysql-ssl-ca=/etc/mysql/ssl/ca.pem', rendered_manifest)
    self.assertNotIn('--mysql-ssl=on', rendered_manifest)
    tps_sample = next(s for s in samples if s.metric == 'tps')
    self.assertEqual(
        tps_sample.metadata['sysbench_version'],
        'df89d34c410a2277e19f77e47e535d0890b2029b',
    )

  def testCheckPrerequisites_NonDefaultSysbenchVersionRequiresStaticImage(self):
    FLAGS.sysbench_run_threads = [64]
    for version in ('1.0.19', 'df89d34c410a2277e19f77e47e535d0890b2029b'):
      FLAGS.sysbench_version = version
      with self.subTest(version=version, case='default_image_non_static'):
        FLAGS.static_container_image = False
        FLAGS.kubernetes_mysql_sysbench_image = 'sysbench'
        with self.assertRaises(errors.Setup.InvalidFlagConfigurationError):
          kubernetes_mysql_sysbench_benchmark.CheckPrerequisites({})

      with self.subTest(version=version, case='default_image_static'):
        FLAGS.static_container_image = True
        FLAGS.kubernetes_mysql_sysbench_image = 'sysbench'
        with self.assertRaises(errors.Setup.InvalidFlagConfigurationError):
          kubernetes_mysql_sysbench_benchmark.CheckPrerequisites({})

      with self.subTest(version=version, case='custom_image_non_static'):
        FLAGS.static_container_image = False
        FLAGS.kubernetes_mysql_sysbench_image = 'gcr.io/project/sysbench:1.1'
        with self.assertRaises(errors.Setup.InvalidFlagConfigurationError):
          kubernetes_mysql_sysbench_benchmark.CheckPrerequisites({})

      with self.subTest(version=version, case='custom_image_static'):
        FLAGS.static_container_image = True
        FLAGS.kubernetes_mysql_sysbench_image = 'gcr.io/project/sysbench:1.1'
        kubernetes_mysql_sysbench_benchmark.CheckPrerequisites({})


if __name__ == '__main__':
  unittest.main()
