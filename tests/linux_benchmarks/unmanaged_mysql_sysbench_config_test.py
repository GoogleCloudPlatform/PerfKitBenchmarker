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

"""Tests for unmanaged_mysql_sysbench_benchmark flag and metadata wiring."""

import unittest
from unittest import mock

from absl.testing import flagsaver
from perfkitbenchmarker import benchmark_spec as bm_spec
from perfkitbenchmarker import linux_virtual_machine
from perfkitbenchmarker.linux_benchmarks import unmanaged_mysql_sysbench_benchmark
from tests import pkb_common_test_case


_SYSBENCH_P99_OUTPUT = """\
[ 1s ] thds: 64 tps: 500.00 qps: 10000.00 (r/w/o: 7000.00/2000.00/1000.00) lat (ms,99%): 12.50 err/s: 0.00 reconn/s: 0.00
SQL statistics:
    transactions: 500 (500.00 per sec.)
    queries: 10000 (10000.00 per sec.)
Latency (ms):
    min: 1.00
    avg: 4.00
    max: 20.00
    99th percentile: 12.50
"""


class UnmanagedMysqlSysbenchConfigTest(pkb_common_test_case.PkbCommonTestCase):

  @flagsaver.flagsaver(
      run_uri='abcd1234',
      sysbench_testname='oltp_read_only',
      sysbench_run_threads=[64],
      sysbench_run_seconds=10,
  )
  def testRunDefaultOmitsPercentileFlagAndMetadata(self):
    server = mock.create_autospec(
        linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
    )
    server.internal_ip = '10.0.0.1'
    client = mock.create_autospec(
        linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
    )
    client.RemoteCommand.return_value = (_SYSBENCH_P99_OUTPUT, '')
    spec = mock.create_autospec(bm_spec.BenchmarkSpec, instance=True)
    spec.vm_groups = {'server': [server], 'client': [client]}

    samples = unmanaged_mysql_sysbench_benchmark.Run(spec)

    run_cmd = client.RemoteCommand.call_args.args[0]
    self.assertNotIn('--percentile=', run_cmd)
    qps_sample = next(s for s in samples if s.metric == 'qps')
    self.assertNotIn('sysbench_latency_percentile', qps_sample.metadata)

  @flagsaver.flagsaver(
      run_uri='abcd1234',
      sysbench_testname='oltp_read_only',
      sysbench_run_threads=[64],
      sysbench_run_seconds=10,
      innodb_buffer_pool_size=400,
      mysql_innodb_buffer_pool_instances=32,
      mysql_innodb_redo_log_capacity='64G',
      mysql_innodb_numa_interleave=False,
      mysql_max_connections=5000,
  )
  @flagsaver.as_parsed(sysbench_latency_percentile='99')
  def testRunEmitsMysqlConfigAndPercentileMetadata(self):
    server = mock.create_autospec(
        linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
    )
    server.internal_ip = '10.0.0.1'
    client = mock.create_autospec(
        linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
    )
    client.RemoteCommand.return_value = (_SYSBENCH_P99_OUTPUT, '')
    spec = mock.create_autospec(bm_spec.BenchmarkSpec, instance=True)
    spec.vm_groups = {'server': [server], 'client': [client]}

    samples = unmanaged_mysql_sysbench_benchmark.Run(spec)

    run_cmd = client.RemoteCommand.call_args.args[0]
    self.assertIn('--percentile=99 run', run_cmd)
    qps_sample = next(s for s in samples if s.metric == 'qps')
    self.assertEqual(qps_sample.metadata['buffer_pool_size'], '400G')
    self.assertEqual(qps_sample.metadata['innodb_buffer_pool_instances'], '32')
    self.assertEqual(qps_sample.metadata['innodb_redo_log_capacity'], '64G')
    self.assertEqual(qps_sample.metadata['innodb_numa_interleave'], '0')
    self.assertEqual(qps_sample.metadata['max_connections'], '5000')
    self.assertEqual(qps_sample.metadata['sysbench_latency_percentile'], '99')
    self.assertEqual(qps_sample.metadata['percentile_99_latency'], 12.5)


if __name__ == '__main__':
  unittest.main()
