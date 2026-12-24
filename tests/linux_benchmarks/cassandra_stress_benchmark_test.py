import os
import posixpath
import tempfile
import unittest
from unittest import mock

from absl.testing import flagsaver
from perfkitbenchmarker import sample
from perfkitbenchmarker import test_util
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.linux_benchmarks import cassandra_stress_benchmark
from tests import pkb_common_test_case


class CassandraStressBenchmarkTest(
    pkb_common_test_case.PkbCommonTestCase, test_util.SamplesTestMixin
):

  def testSarRequestCount(self):
    count = cassandra_stress_benchmark.CalculateNumberOfSarRequestsFromDuration(
        '10m', 10
    )
    self.assertEqual(count, 60)
    count = cassandra_stress_benchmark.CalculateNumberOfSarRequestsFromDuration(
        '10s', 10
    )
    self.assertEqual(count, 1)
    count = cassandra_stress_benchmark.CalculateNumberOfSarRequestsFromDuration(
        '10h', 10
    )
    self.assertEqual(count, 3600)
    count = cassandra_stress_benchmark.CalculateNumberOfSarRequestsFromDuration(
        None, 10
    )
    self.assertEqual(count, 0)

  def testCassandraStressResponseParsing(self):
    sample_results = """
      Results:
      Op rate                   :  255,886 op/s  [WRITE: 255,886 op/s]
      Partition rate            :  255,886 pk/s  [WRITE: 255,886 pk/s]
      Row rate                  :  255,886 row/s [WRITE: 255,886 row/s]
      Latency mean              :    0.6 ms [WRITE: 0.6 ms]
      Latency median            :    0.4 ms [WRITE: 0.4 ms]
      Latency 95th percentile   :    0.6 ms [WRITE: 0.6 ms]
      Latency 99th percentile   :    0.9 ms [WRITE: 0.9 ms]
      Latency 99.9th percentile :   68.4 ms [WRITE: 68.4 ms]
      Latency max               :  258.7 ms [WRITE: 258.7 ms]
      Total partitions          : 200,000,000 [WRITE: 200,000,000]
      Total errors              :          0 [WRITE: 0]
      Total GC count            : 0
      Total GC memory           : 0 B
      Total GC time             :    0.0 seconds
      Avg GC time               :    NaN ms
      StdDev GC time            :    0.0 ms
      Total operation time      : 00:13:01"""
    expected_response = {
        'op rate': 255886.0,
        'partition rate': 255886.0,
        'row rate': 255886.0,
        'latency mean': 0.6,
        'latency median': 0.4,
        'latency 95th percentile': 0.6,
        'latency 99th percentile': 0.9,
        'latency 99.9th percentile': 68.4,
        'latency max': 258.7,
        'total partitions': 200000000.0,
        'total errors': 0.0,
        'total operation time': 781,
    }
    response = cassandra_stress_benchmark.ParseResp(sample_results)
    self.assertEqual(response, expected_response)

  def testParseOpTypeRespMixed(self):
    mixed_results = """
      Results:
      Op rate                   :  24,155 op/s  [READ: 18,116 op/s, WRITE: 6,039 op/s]
      Latency mean              :     2.1 ms    [READ: 1.8 ms, WRITE: 3.2 ms]
      Latency median            :     1.2 ms    [READ: 0.9 ms, WRITE: 2.1 ms]
      Latency 95th percentile   :     6.4 ms    [READ: 5.1 ms, WRITE: 10.2 ms]
      Latency 99th percentile   :    18.5 ms    [READ: 14.2 ms, WRITE: 31.0 ms]
      Latency 99.9th percentile :    68.4 ms    [READ: 52.0 ms, WRITE: 68.4 ms]
      Latency max               :   112.4 ms    [READ: 85.0 ms, WRITE: 112.4 ms]
      Total partitions          : 100,000       [READ: 75,000, WRITE: 25,000]
      Total errors              :       2       [READ: 1, WRITE: 1]
      Total operation time      : 00:00:04"""
    parsed = cassandra_stress_benchmark.ParseOpTypeResp(mixed_results)
    self.assertEqual(parsed['read']['op rate'], 18116.0)
    self.assertEqual(parsed['write']['op rate'], 6039.0)
    self.assertEqual(parsed['read']['latency 99th percentile'], 14.2)
    self.assertEqual(parsed['write']['latency 99th percentile'], 31.0)
    self.assertEqual(parsed['read']['total errors'], 1.0)
    self.assertEqual(parsed['write']['total errors'], 1.0)

  def testParseTimeSeriesAndBuildSamples(self):
    log_text = """
      Warming up mixed with 50000 iterations...
      type, total ops, op/s, pk/s, row/s, mean, med, .95, .99, .999, max, time, stderr, errors
      total, 100000, 100000, 100000, 100000, 1.5, 1.0, 2.5, 4.2, 12.0, 25.0, 1.0, 0.01, 0
      total, 210000, 110000, 110000, 110000, 1.4, 0.9, 2.2, 3.8, 10.5, 20.0, 2.0, 0.01, 1
      READ,  157500,  82500,  82500,  82500, 1.2, 0.8, 2.0, 3.4,  9.0, 18.0, 2.0, 0.01, 0
      WRITE,  52500,  27500,  27500,  27500, 1.9, 1.3, 3.1, 5.2, 14.0, 20.0, 2.0, 0.02, 1
      Results:
      Op rate : 105,000 op/s [READ: 78,750 op/s, WRITE: 26,250 op/s]
    """
    ts = cassandra_stress_benchmark.ParseTimeSeries(log_text)
    self.assertEqual(ts['total']['time'], [1.0, 2.0])
    self.assertEqual(ts['total']['op/s'], [100000.0, 110000.0])
    self.assertEqual(ts['total']['.99'], [4.2, 3.8])
    self.assertEqual(ts['total']['errors'], [0.0, 1.0])
    self.assertEqual(ts['read']['op/s'], [82500.0])
    self.assertEqual(ts['write']['.99'], [5.2])

    samples = cassandra_stress_benchmark._BuildTimeSeriesSamples(
        ts, end_timestamp=1700000010.0, client_index=0, metadata={'k': 'v'}
    )
    by_metric = {s.metric: s for s in samples}
    op_sample = by_metric['client_total_op_rate_time_series']
    self.assertEqual(op_sample.metadata[sample.VALUES], [100000.0, 110000.0])
    self.assertEqual(
        op_sample.metadata[sample.TIMESTAMPS], [1700000009.0, 1700000010.0]
    )
    self.assertEqual(op_sample.metadata[sample.INTERVAL], 1.0)
    self.assertEqual(op_sample.metadata['role'], 'client_0')
    self.assertEqual(op_sample.metadata['op_type'], 'total')
    self.assertIn('client_read_op_rate_time_series', by_metric)
    self.assertIn('client_write_latency_p99_time_series', by_metric)

  @flagsaver.flagsaver(
      cassandra_stress_publish_time_series=True,
      cassandra_stress_publish_op_type_metrics=True,
  )
  def testCollectResultsWithOpTypeAndTimeSeries(self):
    summary = """Results:
      Op rate                   :  24,155 op/s  [READ: 18,116 op/s, WRITE: 6,039 op/s]
      Partition rate            :  24,155 pk/s  [READ: 18,116 pk/s, WRITE: 6,039 pk/s]
      Row rate                  :  24,155 row/s [READ: 18,116 row/s, WRITE: 6,039 row/s]
      Latency mean              :     2.1 ms    [READ: 1.8 ms, WRITE: 3.2 ms]
      Latency median            :     1.2 ms    [READ: 0.9 ms, WRITE: 2.1 ms]
      Latency 95th percentile   :     6.4 ms    [READ: 5.1 ms, WRITE: 10.2 ms]
      Latency 99th percentile   :    18.5 ms    [READ: 14.2 ms, WRITE: 31.0 ms]
      Latency 99.9th percentile :    68.4 ms    [READ: 52.0 ms, WRITE: 68.4 ms]
      Latency max               :   112.4 ms    [READ: 85.0 ms, WRITE: 112.4 ms]
      Total partitions          : 100,000       [READ: 75,000, WRITE: 25,000]
      Total errors              :       0       [READ: 0, WRITE: 0]
      Total operation time      : 00:00:04"""
    full_log = (
        'type, total ops, op/s, pk/s, row/s, mean, med, .95, .99, .999, max,'
        ' time, stderr, errors\n'
        'total, 24155, 24155, 24155, 24155, 2.1, 1.2, 6.4, 18.5, 68.4, 112.4,'
        ' 1.0, 0.01, 0\n'
        + summary
    )
    vm = mock.Mock()
    vm.name = 'pkb-test-client-0'
    vm.hostname = 'pkb-test-client-0'
    vm.RemoteCommand.return_value = (summary, '')
    with tempfile.TemporaryDirectory() as tmpdir:
      def _fake_pull(dest_dir, remote_path):
        local = os.path.join(dest_dir, posixpath.basename(remote_path))
        with open(local, 'w', encoding='utf-8') as f:
          f.write(full_log)

      vm.PullFile.side_effect = _fake_pull
      with mock.patch.object(vm_util, 'GetTempDir', return_value=tmpdir):
        samples = cassandra_stress_benchmark.CollectResults([vm], {'run': 1})
    by_metric = {s.metric: s for s in samples}
    self.assertEqual(by_metric['op rate'].value, 24155.0)
    self.assertEqual(by_metric['read op rate'].value, 18116.0)
    self.assertEqual(by_metric['write op rate'].value, 6039.0)
    self.assertEqual(by_metric['read latency 99th percentile'].value, 14.2)
    self.assertEqual(by_metric['write latency 99th percentile'].value, 31.0)
    self.assertIn('client_total_op_rate_time_series', by_metric)


if __name__ == '__main__':
  unittest.main()
