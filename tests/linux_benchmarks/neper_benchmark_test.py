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

import time
import unittest
from unittest import mock
from absl import flags
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import errors
from perfkitbenchmarker.linux_benchmarks import neper_benchmark
from perfkitbenchmarker.linux_packages import neper

FLAGS = flags.FLAGS
FLAGS.mark_as_parsed()

_SAMPLE_NEPER_STDOUT = """\
invalid_secret_count=0
time_start=293662.376796386
utime_start=0.000913
utime_end=0.408014
stime_start=0.004548
stime_end=1.337265
num_transactions=312781
latency_min=0.0001
latency_max=0.0010
latency_mean=0.0005
latency_stddev=0.0001
latency_p50=0.0004
latency_p90=0.0008
latency_p99=0.0009
num_samples=10
time_end=293672.377112099
correlation_coefficient=1.00
throughput=34773.90
local_throughput=34773
remote_throughput=34775
"""


class NeperBenchmarkTestCase(unittest.TestCase):

  def setUp(self):
    super().setUp()
    self.spec = mock.MagicMock(spec=benchmark_spec.BenchmarkSpec)
    self.client_vm = mock.MagicMock()
    self.server_vm = mock.MagicMock()
    self.spec.vms = [self.client_vm, self.server_vm]
    self.client_vm.name = 'client'
    self.server_vm.name = 'server'
    self.server_vm.internal_ip = '10.0.0.2'
    self.client_vm.total_memory_kb = 16 * 1024 * 1024
    self.server_vm.total_memory_kb = 16 * 1024 * 1024
    self.client_vm.NumCpusForBenchmark.return_value = 4
    self.server_vm.NumCpusForBenchmark.return_value = 4

  def _SetFlag(self, name, value):
    original_value = getattr(FLAGS, name)
    setattr(FLAGS, name, value)
    self.addCleanup(setattr, FLAGS, name, original_value)

  def testParseNeperOutput(self):
    metadata = {'numa_node': -1, 'num_flows': 10000, 'payload_size': 1024}

    samples = neper_benchmark.ParseNeperOutput(_SAMPLE_NEPER_STDOUT, metadata)

    actual = [(s.metric, s.value, s.unit, s.metadata) for s in samples]
    expected = [
        ('latency_max', 0.0010, 's', metadata),
        ('latency_p50', 0.0004, 's', metadata),
        ('latency_p99', 0.0009, 's', metadata),
        ('throughput', 34773.90, 'Transactions/s', metadata),
    ]
    self.assertEqual(actual, expected)

  @mock.patch.object(time, 'sleep')
  @mock.patch.object(neper_benchmark, 'GetProcStat')
  @mock.patch.object(neper, 'GetPath')
  def testRun(self, mock_get_path, mock_get_proc_stat, unused_mock_sleep):
    mock_get_path.return_value = '/usr/local/bin/tcp_rr'
    mock_get_proc_stat.side_effect = [
        {'softirq': 100, 'total': 1000, 'active': 500},  # client T0
        {'softirq': 200, 'total': 2000, 'active': 800},  # server T0
        {'softirq': 150, 'total': 2000, 'active': 1000},  # client Tend
        {'softirq': 300, 'total': 3000, 'active': 1300},  # server Tend
    ]
    self.client_vm.RemoteCommand.return_value = (_SAMPLE_NEPER_STDOUT, '')

    samples = neper_benchmark.Run(self.spec)

    sample_map = {s.metric: s.value for s in samples}
    expected_map = {
        'client_cpu_utilization': 50.0,
        'client_softirq_utilization': 5.0,
        'server_cpu_utilization': 50.0,
        'server_softirq_utilization': 10.0,
        'throughput': 34773.90,
        'latency_p50': 0.0004,
        'latency_p99': 0.0009,
        'latency_max': 0.0010,
    }
    self.assertEqual(sample_map, expected_map)

  @mock.patch.object(neper_benchmark, 'PrepareVM')
  def testPrepareAllowsNeperPorts(self, unused_mock_prepare_vm):
    neper_benchmark.Prepare(self.spec)

    self.assertEqual(
        self.server_vm.AllowPort.call_args_list,
        [mock.call(12866), mock.call(12867)],
    )

  @mock.patch.object(neper_benchmark, 'GetPrimaryNIC', return_value='ens4')
  def testPrepareVmRaisesOnNumaMismatch(self, unused_mock_get_nic):
    self._SetFlag('neper_numa_node', 1)
    self.client_vm.RemoteCommand.return_value = ('0\n', '')

    with self.assertRaises(errors.Benchmarks.PrepareException):
      neper_benchmark.PrepareVM(self.client_vm)

  def testPrepareVmSkipsRfsTuningByDefault(self):
    neper_benchmark.PrepareVM(self.client_vm)

    self.client_vm.Install.assert_called_once_with('neper')
    self.client_vm.RemoteCommand.assert_not_called()

  @mock.patch.object(neper_benchmark, 'GetPrimaryNIC', return_value='ens4')
  def testPrepareVmAppliesRfsTuningWhenSet(self, unused_mock_get_nic):
    self._SetFlag('neper_rps_sock_flow_entries', 1048576)
    self._SetFlag('neper_rps_flow_cnt', 65536)
    self.client_vm.RemoteCommand.return_value = ('0\n', '')

    neper_benchmark.PrepareVM(self.client_vm)

    commands = [
        call.args[0] for call in self.client_vm.RemoteCommand.call_args_list
    ]
    self.assertIn(
        'sudo sysctl -w net.core.rps_sock_flow_entries=1048576', commands
    )
    self.assertIn(
        'echo 65536 | sudo tee /sys/class/net/ens4/queues/rx-*/rps_flow_cnt',
        commands,
    )


if __name__ == '__main__':
  unittest.main()
