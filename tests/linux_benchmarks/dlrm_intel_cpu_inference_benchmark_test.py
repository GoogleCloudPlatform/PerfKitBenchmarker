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
"""Tests for dlrm_intel_cpu_inference_benchmark and shared dlrm flags."""

import unittest
from unittest import mock

from absl.testing import flagsaver
from absl.testing import parameterized
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import errors
from perfkitbenchmarker import linux_virtual_machine
from perfkitbenchmarker.linux_benchmarks import dlrm_intel_cpu_inference_benchmark
from perfkitbenchmarker.linux_packages import dlrm
from tests import pkb_common_test_case


_SAMPLE_ACCURACY_OUTPUT = 'roc_auc=80.30%, samples=89137319'
_SAMPLE_SUMMARY_OUTPUT = """
================================================
MLPerf Results Summary
================================================
SUT name : PyTorch_SUT
Scenario : Offline
Mode     : PerformanceOnly
Samples per second: 18542.50
Result is : VALID
50.00 percentile latency (ns)   : 123456
90.00 percentile latency (ns)   : 234567
95.00 percentile latency (ns)   : 345678
97.00 percentile latency (ns)   : 456789
99.00 percentile latency (ns)   : 567890
99.90 percentile latency (ns)   : 678901
"""
_EXPECTED_LATENCY_METADATA = {
    'valid': True,
    'p50.00': 123456.0,
    'p90.00': 234567.0,
    'p95.00': 345678.0,
    'p97.00': 456789.0,
    'p99.00': 567890.0,
    'p99.90': 678901.0,
}


def _MakeMockSpec(
    socket_count: int, cores_per_socket: int
) -> tuple[mock.MagicMock, mock.MagicMock]:
  vm = mock.create_autospec(
      linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
  )
  vm.CheckLsCpu.return_value = mock.MagicMock(
      socket_count=socket_count, cores_per_socket=cores_per_socket
  )
  spec = mock.create_autospec(benchmark_spec.BenchmarkSpec, instance=True)
  spec.vms = [vm]
  return spec, vm


class DlrmIntelCpuInferenceBenchmarkTest(
    pkb_common_test_case.PkbCommonTestCase
):

  def testResolveRuntimeConfigDefaults(self):
    cfg = dlrm.ResolveRuntimeConfig(
        cpus_per_socket=48, default_cpus_per_instance=2
    )
    self.assertEqual(
        cfg,
        dlrm.RuntimeConfig(
            cpus_per_process=48,
            cpus_per_instance=2,
            cpus_for_loadgen=1,
            batch_size=400,
            processes_per_socket=1,
        ),
    )

  @parameterized.named_parameters(
      dict(
          testcase_name='processes_not_dividing_socket',
          flag_overrides={'dlrm_processes_per_socket': 5},
          expected_msg=r'dlrm_processes_per_socket \(5\) must divide',
      ),
      dict(
          testcase_name='cpus_per_instance_not_dividing_process',
          flag_overrides={
              'dlrm_processes_per_socket': 2,
              'dlrm_cpus_per_instance': 5,
          },
          expected_msg=r'dlrm_cpus_per_instance \(5\) must divide',
      ),
      dict(
          testcase_name='loadgen_ge_cpus_per_process',
          flag_overrides={
              'dlrm_processes_per_socket': 12,
              'dlrm_cpus_for_loadgen': 4,
          },
          expected_msg=r'dlrm_cpus_for_loadgen \(4\) must be less than',
      ),
  )
  def testResolveRuntimeConfigRejectsInvalidTopology(
      self, flag_overrides, expected_msg
  ):
    with flagsaver.flagsaver(**flag_overrides):
      with self.assertRaisesRegex(errors.Config.InvalidValue, expected_msg):
        dlrm.ResolveRuntimeConfig(
            cpus_per_socket=48, default_cpus_per_instance=2
        )

  def testBuildDockerEnvArgsFormatsValidatedEnv(self):
    cfg = dlrm.RuntimeConfig(
        cpus_per_process=24,
        cpus_per_instance=4,
        cpus_for_loadgen=2,
        batch_size=1024,
        processes_per_socket=2,
        primitive_cache_capacity=20971520,
    )
    env = dlrm.BuildRuntimeEnv(
        num_sockets=2,
        cpus_per_socket=48,
        runtime_cfg=cfg,
        cache_env_var='DNNL_PRIMITIVE_CACHE_CAPACITY',
    )
    env['number_cores'] = 96
    self.assertEqual(
        dlrm.BuildDockerEnvArgs(env),
        '-e NUM_SOCKETS=2 -e CPUS_PER_SOCKET=48 -e CPUS_PER_PROCESS=24 '
        '-e CPUS_PER_INSTANCE=4 -e CPUS_FOR_LOADGEN=2 -e BATCH_SIZE=1024 '
        '-e DNNL_PRIMITIVE_CACHE_CAPACITY=20971520 -e number_cores=96',
    )

  def testBuildDockerEnvArgsRejectsInvalidEnvKey(self):
    with self.assertRaisesRegex(ValueError, 'Invalid environment variable'):
      dlrm.BuildDockerEnvArgs({'BAD;KEY': 1})

  def testRunDefaultMetadata(self):
    spec, vm = _MakeMockSpec(socket_count=2, cores_per_socket=48)
    vm.RemoteCommand.side_effect = [
        ('', ''),
        (_SAMPLE_ACCURACY_OUTPUT, ''),
        (_SAMPLE_SUMMARY_OUTPUT, ''),
    ]

    samples = dlrm_intel_cpu_inference_benchmark.Run(spec)

    self.assertLen(samples, 1)
    self.assertEqual(samples[0].value, 18542.50)
    self.assertEqual(
        samples[0].metadata,
        {
            'scenario': 'offline',
            'num_sockets': 2,
            'cpus_per_socket': 48,
            'cpus_per_process': 48,
            'processes_per_socket': 1,
            'cpus_for_loadgen': 1,
            'batch_size': 400,
            'cpus_per_instance': 2,
            'offline_target_qps': 16000.0,
            'server_target_qps': 9750.0,
            'accuracy_checked': True,
            'target': '99.9',
            'version': '4.0',
            **_EXPECTED_LATENCY_METADATA,
        },
    )

  @flagsaver.flagsaver(
      dlrm_batch_size=1024,
      dlrm_cpus_per_instance=4,
      dlrm_cpus_for_loadgen=2,
      dlrm_processes_per_socket=2,
      dlrm_skip_accuracy_check=True,
      dlrm_intel_cpu_offline_target_qps=24000.0,
      dlrm_primitive_cache_capacity=20971520,
      dlrm_kmp_blocktime=1,
  )
  def testRunCustomFlagsMetadata(self):
    spec, vm = _MakeMockSpec(socket_count=2, cores_per_socket=48)
    vm.RemoteCommand.side_effect = [
        ('', ''),
        (_SAMPLE_SUMMARY_OUTPUT, ''),
    ]

    samples = dlrm_intel_cpu_inference_benchmark.Run(spec)

    self.assertEqual(
        samples[0].metadata,
        {
            'scenario': 'offline',
            'num_sockets': 2,
            'cpus_per_socket': 48,
            'cpus_per_process': 24,
            'processes_per_socket': 2,
            'cpus_for_loadgen': 2,
            'batch_size': 1024,
            'cpus_per_instance': 4,
            'offline_target_qps': 24000.0,
            'server_target_qps': 9750.0,
            'accuracy_checked': False,
            'target': '99.9',
            'version': '4.0',
            'primitive_cache_capacity': 20971520,
            'kmp_blocktime': 1,
            **_EXPECTED_LATENCY_METADATA,
        },
    )

  def testRunDefaultPassesDockerEnvAndChecksAccuracy(self):
    spec, vm = _MakeMockSpec(socket_count=2, cores_per_socket=48)
    vm.RemoteCommand.side_effect = [
        ('', ''),
        (_SAMPLE_ACCURACY_OUTPUT, ''),
        (_SAMPLE_SUMMARY_OUTPUT, ''),
    ]

    dlrm_intel_cpu_inference_benchmark.Run(spec)

    self.assertEqual(vm.RemoteCommand.call_count, 3)
    perf_cmd = vm.RemoteCommand.call_args_list[2].args[0]
    self.assertIn(
        'docker exec -e NUM_SOCKETS=2 -e CPUS_PER_SOCKET=48 '
        '-e CPUS_PER_PROCESS=48 -e CPUS_PER_INSTANCE=2 -e CPUS_FOR_LOADGEN=1 '
        '-e BATCH_SIZE=400 -e number_cores=96 pkb-dlrm',
        perf_cmd,
    )
    self.assertIn(
        'rm -f output/pytorch-cpu/dlrm/Offline/performance/run_1/'
        'mlperf_log_summary.txt && bash run_main.sh offline int8 && cat ',
        perf_cmd,
    )

  @flagsaver.flagsaver(
      dlrm_skip_accuracy_check=True,
      dlrm_intel_cpu_offline_target_qps=24000.0,
      dlrm_primitive_cache_capacity=20971520,
      dlrm_kmp_blocktime=1,
  )
  def testRunUpdatesUserConfAndSkipsAccuracyCheck(self):
    spec, vm = _MakeMockSpec(socket_count=2, cores_per_socket=48)
    vm.RemoteCommand.side_effect = [
        ('', ''),
        (_SAMPLE_SUMMARY_OUTPUT, ''),
    ]

    dlrm_intel_cpu_inference_benchmark.Run(spec)

    self.assertEqual(vm.RemoteCommand.call_count, 2)
    sed_cmd = vm.RemoteCommand.call_args_list[0].args[0]
    self.assertIn('dlrm.Offline.target_qps = 24000.0', sed_cmd)
    perf_cmd = vm.RemoteCommand.call_args_list[1].args[0]
    self.assertIn(
        '-e DNNL_PRIMITIVE_CACHE_CAPACITY=20971520 -e KMP_BLOCKTIME=1 '
        '-e number_cores=96 pkb-dlrm',
        perf_cmd,
    )

  @flagsaver.flagsaver(dlrm_processes_per_socket=5)
  def testPrepareFailsFastOnInvalidTopology(self):
    spec, vm = _MakeMockSpec(socket_count=2, cores_per_socket=48)
    with self.assertRaisesRegex(
        errors.Config.InvalidValue,
        r'dlrm_processes_per_socket \(5\) must divide',
    ):
      dlrm_intel_cpu_inference_benchmark.Prepare(spec)
    vm.Install.assert_not_called()

  @flagsaver.flagsaver(dlrm_intel_cpu_offline_target_qps=float('inf'))
  def testPrepareRejectsNonFiniteTargetQps(self):
    spec, vm = _MakeMockSpec(socket_count=2, cores_per_socket=48)
    with self.assertRaisesRegex(errors.Config.InvalidValue, 'must be finite'):
      dlrm_intel_cpu_inference_benchmark.Prepare(spec)
    vm.Install.assert_not_called()


if __name__ == '__main__':
  unittest.main()
