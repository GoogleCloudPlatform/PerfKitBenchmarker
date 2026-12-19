"""Tests for sysbench."""

import os
import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from perfkitbenchmarker import sample
from perfkitbenchmarker import test_util
from perfkitbenchmarker.linux_benchmarks import sysbench_benchmark as _  # pylint: disable=unused-import
from perfkitbenchmarker.linux_packages import sysbench
from tests import pkb_common_test_case


FLAGS = flags.FLAGS
FLAGS.mark_as_parsed()


class SysbenchTest(pkb_common_test_case.PkbCommonTestCase):

  @flagsaver.flagsaver(sysbench_ignore_concurrent_modification=True)
  def testInstallIgnoresConcurrentMods(self):
    vm = mock.Mock()
    sysbench._Install(vm)
    self.assertIn('P0001', vm.RemoteCommand.call_args_list[2][0][0])

  @flagsaver.flagsaver(sysbench_run_seconds=60)
  def testBuildRunCommandWithoutPercentile(self):
    params = sysbench.SysbenchInputParameters(
        db_driver='mysql',
        test='oltp_read_only.lua',
        db_user='sysbench',
        db_password='pw',
        db_name='sysbench',
        host_ip='10.0.0.1',
    )
    run_cmd = sysbench.BuildRunCommand(params)
    self.assertNotIn('--percentile=', run_cmd)
    self.assertNotIn(
        'sysbench_latency_percentile', sysbench.GetMetadata(params)
    )

  @flagsaver.as_parsed(
      sysbench_run_seconds='60', sysbench_latency_percentile='99'
  )
  def testBuildRunCommandWithPercentile(self):
    params = sysbench.SysbenchInputParameters(
        db_driver='mysql',
        test='oltp_read_only.lua',
        db_user='sysbench',
        db_password='pw',
        db_name='sysbench',
        host_ip='10.0.0.1',
    )
    run_cmd = sysbench.BuildRunCommand(params)
    load_cmd = sysbench.BuildLoadCommand(params)
    self.assertIn('--percentile=99 run', run_cmd)
    self.assertNotIn('--percentile=', load_cmd)
    self.assertNotIn(
        'sysbench_latency_percentile', sysbench.GetMetadata(params)
    )

  @flagsaver.as_parsed(
      sysbench_run_seconds='60', sysbench_latency_percentile='100'
  )
  def testBuildRunCommandWithExplicitDefaultPercentile(self):
    params = sysbench.SysbenchInputParameters(
        db_driver='mysql',
        test='oltp_read_only.lua',
        db_user='sysbench',
        db_password='pw',
        db_name='sysbench',
        host_ip='10.0.0.1',
    )
    run_cmd = sysbench.BuildRunCommand(params)
    self.assertIn('--percentile=100 run', run_cmd)
    self.assertNotIn(
        'sysbench_latency_percentile', sysbench.GetMetadata(params)
    )

  def testParseSysbenchTransactionsPercentiles(self):
    template = (
        'SQL statistics:\n'
        '    transactions: 100 (10.00 per sec.)\n'
        '    queries: 200 (20.00 per sec.)\n'
        'Latency (ms):\n'
        '    min: 1.00\n'
        '    avg: 2.00\n'
        '    max: 5.00\n'
        '{pct_line}'
    )
    samples_95 = sysbench.ParseSysbenchTransactions(
        template.format(pct_line='    95th percentile: 3.50\n'), {}
    )
    self.assertEqual(samples_95[0].metadata['percentile_95_latency'], 3.5)
    self.assertEqual(samples_95[1].metadata['percentile_95_latency'], 3.5)

    samples_99 = sysbench.ParseSysbenchTransactions(
        template.format(pct_line='    99th percentile: 4.75\n'), {}
    )
    self.assertEqual(samples_99[0].metadata['percentile_99_latency'], 4.75)
    self.assertNotIn('percentile_95_latency', samples_99[0].metadata)

    samples_91_zero = sysbench.ParseSysbenchTransactions(
        template.format(pct_line='    91st percentile: 0.00\n'), {}
    )
    self.assertEqual(samples_91_zero[0].metadata['percentile_91_latency'], 0.0)

    samples_none = sysbench.ParseSysbenchTransactions(
        template.format(pct_line=''), {}
    )
    self.assertNotIn('percentile_95_latency', samples_none[0].metadata)


class MySQLServiceBenchmarkTestCase(
    unittest.TestCase, test_util.SamplesTestMixin
):

  def setUp(self):
    super().setUp()
    path = os.path.join(
        os.path.dirname(__file__), '..', 'data', 'sysbench-output-sample.txt'
    )
    with open(path) as fp:
      self.contents = fp.read()
    self.expected_results = [
        sample.Sample(
            'tps_array',
            -1,
            'tps',
            {
                'tps': [
                    1012.86,
                    1006.64,
                    1022.3,
                    1016.16,
                    1009.03,
                    1016.99,
                    1010.0,
                    1018.0,
                    1002.01,
                    998.49,
                    959.52,
                    913.49,
                    936.98,
                    916.01,
                    957.96,
                ]
            },
        ),
        sample.Sample(
            'latency_array',
            -1,
            'ms',
            {
                'latency': [
                    28.67,
                    64.47,
                    38.94,
                    44.98,
                    89.16,
                    29.72,
                    106.75,
                    46.63,
                    116.8,
                    41.85,
                    27.17,
                    104.84,
                    58.92,
                    75.82,
                    73.13,
                ]
            },
        ),
        sample.Sample(
            'qps_array',
            -1,
            'qps',
            {
                'qps': [
                    20333.18,
                    20156.38,
                    20448.49,
                    20334.15,
                    20194.07,
                    20331.31,
                    20207.00,
                    20348.96,
                    20047.11,
                    19972.86,
                    19203.97,
                    18221.83,
                    18689.14,
                    18409.68,
                    19155.63,
                ]
            },
        ),
    ]

  @flagsaver.flagsaver(sysbench_qps_time_series=False)
  def testParseSysbenchResult(self):
    metadata = {}
    results = sysbench.ParseSysbenchTimeSeries(
        self.contents, metadata
    )
    self.assertSampleListsEqualUpToTimestamp(results, self.expected_results)

  @mock.patch('time.time', mock.MagicMock(return_value=28.0))
  @flagsaver.flagsaver(sysbench_qps_time_series=True)
  def testParseSysbenchResultWithTimeSeries(self):
    metadata = {}
    results = sysbench.ParseSysbenchTimeSeries(self.contents, metadata)
    expected_results_with_time_series = self.expected_results + [
        sample.Sample(
            metric='QPS_time_series',
            value=0.0,
            unit='qps',
            metadata={
                'values': [
                    20333.18,
                    20156.38,
                    20448.49,
                    20334.15,
                    20194.07,
                    20331.31,
                    20207.00,
                    20348.96,
                    20047.11,
                    19972.86,
                    19203.97,
                    18221.83,
                    18689.14,
                    18409.68,
                    19155.63,
                ],
                'timestamps': [
                    0.0,
                    2000.0,
                    4000.0,
                    6000.0,
                    8000.0,
                    10000.0,
                    12000.0,
                    14000.0,
                    16000.0,
                    18000.0,
                    20000.0,
                    22000.0,
                    24000.0,
                    26000.0,
                    28000.0,
                ],
                'qps': [
                    20333.18,
                    20156.38,
                    20448.49,
                    20334.15,
                    20194.07,
                    20331.31,
                    20207.00,
                    20348.96,
                    20047.11,
                    19972.86,
                    19203.97,
                    18221.83,
                    18689.14,
                    18409.68,
                    19155.63,
                ],
                'interval': 1,
            },
            timestamp=0,
        ),
    ]
    self.assertSampleListsEqualUpToTimestamp(
        results, expected_results_with_time_series
    )


if __name__ == '__main__':
  unittest.main()
