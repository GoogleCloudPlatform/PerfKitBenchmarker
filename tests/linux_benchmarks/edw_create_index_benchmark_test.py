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

from absl.testing import flagsaver
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.linux_benchmarks import edw_create_index_benchmark
from tests import pkb_common_test_case


class EdwCreateIndexBenchmarkTest(pkb_common_test_case.PkbCommonTestCase):

  @mock.patch.object(time, 'sleep')
  def testWaitForIndexCompletionPollsUntil100(self, mock_sleep):
    mock_service = mock.MagicMock()
    mock_service.GetSearchIndexCompletionPercentage.side_effect = [
        (0, {'job': '1'}),
        (50, {'job': '2'}),
        (100, {'job': '3'}),
    ]

    elapsed, meta = edw_create_index_benchmark.WaitForIndexCompletion(
        mock_service, 'my_table', 'my_index', timeout=600, poll_interval=15
    )

    self.assertGreaterEqual(elapsed, 0.0)
    self.assertEqual(meta, {'job': '3'})
    self.assertEqual(
        mock_service.GetSearchIndexCompletionPercentage.call_args_list,
        [
            mock.call('my_table', 'my_index'),
            mock.call('my_table', 'my_index'),
            mock.call('my_table', 'my_index'),
        ],
    )
    self.assertEqual(mock_sleep.call_args_list, [mock.call(15), mock.call(15)])

  def testWaitForIndexCompletionRaisesOnTimeout(self):
    mock_service = mock.MagicMock()
    mock_service.GetSearchIndexCompletionPercentage.return_value = (0, {})

    with self.assertRaises(vm_util.TimeoutExceededRetryError):
      edw_create_index_benchmark.WaitForIndexCompletion(
          mock_service, 'my_table', 'my_index', timeout=0, poll_interval=1
      )

  @flagsaver.flagsaver(
      edw_search_table_name='my_table',
      edw_search_index_name='my_index',
  )
  @mock.patch.object(time, 'sleep')
  def testRunMeasuresIndexCreation(self, mock_sleep):
    del mock_sleep
    mock_spec = mock.MagicMock()
    mock_service = mock.MagicMock()
    mock_service.GetMetadata.return_value = {'service': 'bq'}
    mock_service.GetSearchIndexCompletionPercentage.side_effect = [
        (0, {'job': '1'}),
        (100, {'job': '2'}),
    ]
    mock_spec.edw_service = mock_service

    samples = edw_create_index_benchmark.Run(mock_spec)

    mock_service.DropSearchIndex.assert_called_once_with('my_table', 'my_index')
    mock_service.CreateSearchIndex.assert_called_once_with(
        'my_table', 'my_index'
    )
    self.assertLen(samples, 1)
    self.assertEqual(samples[0].metric, 'search_index_available_time')
    self.assertEqual(samples[0].unit, 'seconds')
    self.assertEqual(samples[0].metadata, {'service': 'bq', 'job': '2'})


if __name__ == '__main__':
  unittest.main()
