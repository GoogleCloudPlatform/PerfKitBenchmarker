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
"""Unit tests for runtime flag handling in dlrm_amd_cpu_inference_benchmark."""

import unittest
from unittest import mock

from absl.testing import flagsaver
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import errors
from perfkitbenchmarker import linux_virtual_machine
from perfkitbenchmarker.linux_benchmarks import dlrm_amd_cpu_inference_benchmark
from tests import pkb_common_test_case


_SAMPLE_ACCURACY_OUTPUT = 'roc_auc=80.30%, samples=89137319'
_SAMPLE_SUMMARY_OUTPUT = """
================================================
MLPerf Results Summary
================================================
SUT name : PyTorch_SUT
Scenario : Offline
Mode     : PerformanceOnly
Samples per second: 22105.75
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
  vm.user_name = 'perfkit'
  vm.CheckLsCpu.return_value = mock.MagicMock(
      socket_count=socket_count, cores_per_socket=cores_per_socket
  )
  spec = mock.create_autospec(benchmark_spec.BenchmarkSpec, instance=True)
  spec.vms = [vm]
  return spec, vm


class DlrmAmdCpuInferenceBenchmarkTest(
    pkb_common_test_case.PkbCommonTestCase
):

  def testRunDefaultMetadata(self):
    spec, vm = _MakeMockSpec(socket_count=2, cores_per_socket=96)
    vm.RemoteCommand.side_effect = [
        (_SAMPLE_ACCURACY_OUTPUT, ''),
        (_SAMPLE_SUMMARY_OUTPUT, ''),
    ]

    samples = dlrm_amd_cpu_inference_benchmark.Run(spec)

    self.assertLen(samples, 1)
    self.assertEqual(samples[0].value, 22105.75)
    self.assertEqual(
        samples[0].metadata,
        {
            'scenario': 'offline',
            'num_sockets': 2,
            'cpus_per_socket': 96,
            'cpus_per_process': 96,
            'processes_per_socket': 1,
            'cpus_for_loadgen': 1,
            'batch_size': 400,
            'cpus_per_instance': 2,
            'accuracy_checked': True,
            'target': '99.9',
            **_EXPECTED_LATENCY_METADATA,
        },
    )

  @flagsaver.flagsaver(
      dlrm_batch_size=800,
      dlrm_cpus_per_instance=4,
      dlrm_cpus_for_loadgen=2,
      dlrm_processes_per_socket=2,
      dlrm_skip_accuracy_check=True,
      dlrm_primitive_cache_capacity=20971520,
      dlrm_kmp_blocktime=1,
  )
  def testRunCustomFlagsMetadata(self):
    spec, vm = _MakeMockSpec(socket_count=2, cores_per_socket=96)
    vm.RemoteCommand.side_effect = [
        (_SAMPLE_SUMMARY_OUTPUT, ''),
    ]

    samples = dlrm_amd_cpu_inference_benchmark.Run(spec)

    self.assertEqual(
        samples[0].metadata,
        {
            'scenario': 'offline',
            'num_sockets': 2,
            'cpus_per_socket': 96,
            'cpus_per_process': 48,
            'processes_per_socket': 2,
            'cpus_for_loadgen': 2,
            'batch_size': 800,
            'cpus_per_instance': 4,
            'accuracy_checked': False,
            'target': '99.9',
            'primitive_cache_capacity': 20971520,
            'kmp_blocktime': 1,
            **_EXPECTED_LATENCY_METADATA,
        },
    )

  def testRunDefaultExportsAndChecksAccuracy(self):
    spec, vm = _MakeMockSpec(socket_count=2, cores_per_socket=96)
    vm.RemoteCommand.side_effect = [
        (_SAMPLE_ACCURACY_OUTPUT, ''),
        (_SAMPLE_SUMMARY_OUTPUT, ''),
    ]

    dlrm_amd_cpu_inference_benchmark.Run(spec)

    self.assertEqual(vm.RemoteCommand.call_count, 2)
    perf_cmd = vm.RemoteCommand.call_args_list[1].args[0]
    self.assertIn(
        'export NUM_SOCKETS=2; export CPUS_PER_SOCKET=96; '
        'export CPUS_PER_PROCESS=96; export CPUS_PER_INSTANCE=2; '
        'export CPUS_FOR_LOADGEN=1; export BATCH_SIZE=400;',
        perf_cmd,
    )
    self.assertIn(
        'rm -f output/pytorch-cpu/dlrm/Offline/performance/run_1/'
        'mlperf_log_summary.txt && ./run_main.sh offline int8 && cat ',
        perf_cmd,
    )

  @flagsaver.flagsaver(
      dlrm_batch_size=800,
      dlrm_cpus_per_instance=4,
      dlrm_cpus_for_loadgen=2,
      dlrm_processes_per_socket=2,
      dlrm_skip_accuracy_check=True,
      dlrm_primitive_cache_capacity=20971520,
      dlrm_kmp_blocktime=1,
  )
  def testRunCustomExportsAndSkipsAccuracyCheck(self):
    spec, vm = _MakeMockSpec(socket_count=2, cores_per_socket=96)
    vm.RemoteCommand.side_effect = [
        (_SAMPLE_SUMMARY_OUTPUT, ''),
    ]

    dlrm_amd_cpu_inference_benchmark.Run(spec)

    self.assertEqual(vm.RemoteCommand.call_count, 1)
    perf_cmd = vm.RemoteCommand.call_args_list[0].args[0]
    self.assertIn(
        'export NUM_SOCKETS=2; export CPUS_PER_SOCKET=96; '
        'export CPUS_PER_PROCESS=48; export CPUS_PER_INSTANCE=4; '
        'export CPUS_FOR_LOADGEN=2; export BATCH_SIZE=800; '
        'export ZENDNN_PRIMITIVE_CACHE_CAPACITY=20971520; '
        'export KMP_BLOCKTIME=1;',
        perf_cmd,
    )

  @flagsaver.flagsaver(dlrm_processes_per_socket=5)
  def testPrepareFailsFastOnInvalidTopology(self):
    spec, vm = _MakeMockSpec(socket_count=2, cores_per_socket=96)
    with self.assertRaisesRegex(
        errors.Config.InvalidValue,
        r'dlrm_processes_per_socket \(5\) must divide',
    ):
      dlrm_amd_cpu_inference_benchmark.Prepare(spec)
    vm.Install.assert_not_called()


if __name__ == '__main__':
  unittest.main()
