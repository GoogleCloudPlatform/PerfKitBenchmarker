# Copyright 2016 PerfKitBenchmarker Authors. All rights reserved.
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

"""Tests for perfkitbenchmarker.linux_benchmarks.multichase_benchmark."""

import functools
import unittest
from unittest import mock

from absl.testing import flagsaver
from absl.testing import parameterized
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import errors
from perfkitbenchmarker import linux_virtual_machine
from perfkitbenchmarker import units
from perfkitbenchmarker.linux_benchmarks import multichase_benchmark
from perfkitbenchmarker.linux_packages import numactl
from tests import pkb_common_test_case


class MemorySizeParserTestCase(unittest.TestCase):

  def setUp(self):
    self._parser = multichase_benchmark._MEMORY_SIZE_PARSER

  def testParseNoUnits(self):
    with self.assertRaises(ValueError):
      self._parser.parse('10')

  def testParseInvalidUnits(self):
    with self.assertRaises(ValueError):
      self._parser.parse('20 seconds')

  def testParseExplicitMemory(self):
    q = self._parser.parse('30 GiB')
    self.assertEqual(q.magnitude, 30)
    self.assertEqual(q.units, units.Unit('gibibyte'))

  def testParsePercent(self):
    q = self._parser.parse('40%')
    self.assertEqual(q.magnitude, 40)
    self.assertEqual(q.units, units.percent)


class TranslateMemorySizeTestCase(unittest.TestCase):

  def setUp(self):
    self._func = multichase_benchmark._TranslateMemorySize

  def testExplicitSize(self):
    result = self._func(lambda: 1024, units.Quantity('1 GiB'))
    self.assertEqual(result, 1073741824)

  def testPercent(self):
    result = self._func(lambda: 1024, units.Quantity('25%'))
    self.assertEqual(result, 256)


class IterMemorySizesTestCase(unittest.TestCase):

  def setUp(self):
    self._func = functools.partial(
        multichase_benchmark._IterMemorySizes, lambda: 1024
    )

  def testHitsUpperBound(self):
    result = list(self._func(1 * units.byte, 32 * units.byte))
    self.assertEqual(result, [1, 2, 4, 8, 16, 32])

  def testSurpassesUpperBound(self):
    result = list(self._func(1 * units.byte, 20 * units.byte))
    self.assertEqual(result, [1, 2, 4, 8, 16])

  def testPercent(self):
    result = list(self._func(1 * units.percent, 10 * units.percent))
    self.assertEqual(result, [10, 20, 40, 80])

  def testEqual(self):
    result = list(self._func(32 * units.byte, 32 * units.byte))
    self.assertEqual(result, [32])

  def testMaxLessThanMin(self):
    result = list(self._func(64 * units.byte, 32 * units.byte))
    self.assertEqual(result, [])


class ResolveNumactlOptionsTestCase(pkb_common_test_case.PkbCommonTestCase):
  """Tests for turning --multichase_numa_bind_mode into numactl options."""

  # Two sockets, two NUMA nodes each: 0-1 on socket 0, 2-3 on socket 1.
  _DISTANCES = {
      0: {0: 10, 1: 12, 2: 32, 3: 32},
      1: {0: 12, 1: 10, 2: 32, 3: 32},
      2: {0: 32, 1: 32, 2: 10, 3: 12},
      3: {0: 32, 1: 32, 2: 12, 3: 10},
  }
  _CPUS = {0: 4, 1: 4, 2: 4, 3: 4}
  _MEMORY = {0: 120889, 1: 120889, 2: 120889, 3: 120889}

  def setUp(self):
    super().setUp()
    self.enterContext(
        mock.patch.object(numactl, 'GetNuma', return_value=self._CPUS)
    )
    self.enterContext(
        mock.patch.object(
            numactl, 'GetNumaDistances', return_value=self._DISTANCES
        )
    )
    self.enterContext(
        mock.patch.object(numactl, 'GetNumaMemory', return_value=self._MEMORY)
    )

  @flagsaver.flagsaver(multichase_numactl_options='--localalloc')
  def testUnsetModePassesFlagThrough(self):
    self.assertEqual(
        '--localalloc',
        multichase_benchmark._ResolveNumactlOptions(mock.Mock()),
    )

  @flagsaver.flagsaver(multichase_numa_bind_mode='local')
  def testLocalBindsToTheCpuNode(self):
    self.assertEqual(
        '--cpunodebind=0 --membind=0',
        multichase_benchmark._ResolveNumactlOptions(mock.Mock()),
    )

  @flagsaver.flagsaver(multichase_numa_bind_mode='max_distance')
  def testMaxDistanceBreaksTiesOnTheHighestNode(self):
    # Nodes 2 and 3 are equidistant from node 0; the higher index wins.
    self.assertEqual(
        '--cpunodebind=0 --membind=3',
        multichase_benchmark._ResolveNumactlOptions(mock.Mock()),
    )

  @flagsaver.flagsaver(multichase_numa_bind_mode='max_distance')
  def testMaxDistanceSkipsMemorylessNodes(self):
    with mock.patch.object(
        numactl, 'GetNumaMemory', return_value={0: 120889, 1: 120889, 2: 0}
    ):
      self.assertEqual(
          '--cpunodebind=0 --membind=1',
          multichase_benchmark._ResolveNumactlOptions(mock.Mock()),
      )

  @flagsaver.flagsaver(multichase_numa_bind_mode='max_distance')
  def testMaxDistanceWithoutDistanceMatrixRaises(self):
    with mock.patch.object(numactl, 'GetNumaDistances', return_value={}):
      with self.assertRaises(errors.Benchmarks.RunError):
        multichase_benchmark._ResolveNumactlOptions(mock.Mock())


class RunMultiloadTestCase(pkb_common_test_case.PkbCommonTestCase):

  _MULTILOAD_STDOUT = (
      'Samples, Byte/thd, ChaseThds, ChaseNS, ChaseMibs, ChDeviate, '
      'LoadThds, LdMaxMibs, LdAvgMibs, LdDeviate, ChaseArg, MemLdArg\n'
      '50, 1073741824, 0, 0.000, 0, 0.000, 32, 185000, 180000, 0.010, '
      '--------, stream-triad\n'
  )
  _DISTANCES = {
      0: {0: 10, 1: 32},
      1: {0: 32, 1: 10},
  }
  _CPUS = {0: 32, 1: 32}
  _MEMORY = {0: 262144, 1: 262144}

  def setUp(self):
    super().setUp()
    self._vm = mock.create_autospec(
        linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
    )
    vm_state = multichase_benchmark._MultichaseSpecificState()
    vm_state.dir = 'pkb_test'
    vm_state.multichase_dir = 'pkb_test/multichase'
    setattr(
        self._vm,
        multichase_benchmark._BENCHMARK_SPECIFIC_VM_STATE_ATTR,
        vm_state,
    )
    self._vm.NumCpusForBenchmark.return_value = 64
    self._vm.RemoteCommand.return_value = (self._MULTILOAD_STDOUT, '')
    self._spec = mock.create_autospec(
        benchmark_spec.BenchmarkSpec, instance=True
    )
    self._spec.vms = [self._vm]

    self._mock_get_numa = self.enterContext(
        mock.patch.object(
            numactl, 'GetNuma', autospec=True, return_value=self._CPUS
        )
    )
    self._mock_get_numa_distances = self.enterContext(
        mock.patch.object(
            numactl,
            'GetNumaDistances',
            autospec=True,
            return_value=self._DISTANCES,
        )
    )
    self.enterContext(
        mock.patch.object(
            numactl, 'GetNumaMemory', autospec=True, return_value=self._MEMORY
        )
    )

  @parameterized.named_parameters(
      dict(
          testcase_name='default_ignores_multichase_numactl_flags',
          flag_overrides=dict(
              multichase_numactl_options='--cpunodebind=0',
              multichase_numa_bind_mode='max_distance',
          ),
          expected_cmd=(
              'pkb_test/multichase/multiload -t 64 -n 50 -m 1G -d 1'
              ' -l stream-triad'
          ),
          expected_numactl_metadata=None,
      ),
      dict(
          testcase_name='explicit_multiload_numactl_options',
          flag_overrides=dict(multiload_numactl_options='--localalloc'),
          expected_cmd=(
              'numactl --localalloc pkb_test/multichase/multiload -t 64'
              ' -n 50 -m 1G -d 1 -l stream-triad'
          ),
          expected_numactl_metadata='--localalloc',
      ),
      dict(
          testcase_name='space_separated_multiload_numactl_options',
          flag_overrides=dict(
              multiload_numactl_options='-N 0 -m 1',
              multiload_thread_count=16,
          ),
          expected_cmd=(
              'numactl -N 0 -m 1 pkb_test/multichase/multiload -t 16'
              ' -n 50 -m 1G -d 1 -l stream-triad'
          ),
          expected_numactl_metadata='-N 0 -m 1',
      ),
      dict(
          testcase_name='whitespace_numactl_options_treated_as_unset',
          flag_overrides=dict(multiload_numactl_options='   '),
          expected_cmd=(
              'pkb_test/multichase/multiload -t 64 -n 50 -m 1G -d 1'
              ' -l stream-triad'
          ),
          expected_numactl_metadata=None,
      ),
      dict(
          testcase_name='bind_mode_local_defaults_threads_to_bound_node',
          flag_overrides=dict(
              multiload_numactl_options='--localalloc',
              multiload_numa_bind_mode='local',
          ),
          expected_cmd=(
              'numactl --cpunodebind=0 --membind=0'
              ' pkb_test/multichase/multiload -t 32 -n 50 -m 1G -d 1'
              ' -l stream-triad'
          ),
          expected_numactl_metadata='--cpunodebind=0 --membind=0',
      ),
      dict(
          testcase_name='bind_mode_max_distance_defaults_threads_to_bound_node',
          flag_overrides=dict(multiload_numa_bind_mode='max_distance'),
          expected_cmd=(
              'numactl --cpunodebind=0 --membind=1'
              ' pkb_test/multichase/multiload -t 32 -n 50 -m 1G -d 1'
              ' -l stream-triad'
          ),
          expected_numactl_metadata='--cpunodebind=0 --membind=1',
      ),
      dict(
          testcase_name='bind_mode_respects_explicit_thread_count',
          flag_overrides=dict(
              multiload_numa_bind_mode='max_distance',
              multiload_thread_count=16,
          ),
          expected_cmd=(
              'numactl --cpunodebind=0 --membind=1'
              ' pkb_test/multichase/multiload -t 16 -n 50 -m 1G -d 1'
              ' -l stream-triad'
          ),
          expected_numactl_metadata='--cpunodebind=0 --membind=1',
      ),
  )
  def testRunMultiloadCommandAndMetadata(
      self,
      flag_overrides,
      expected_cmd,
      expected_numactl_metadata,
  ):
    with flagsaver.flagsaver(**flag_overrides):
      samples = multichase_benchmark.RunMultiload(
          self._spec,
          num_samples=50,
          buffer_size='1G',
          delay=1,
          traffic_pattern='stream-triad',
      )

    self._vm.RemoteCommand.assert_called_once_with(expected_cmd)
    self.assertLen(samples, 2)
    for result_sample in samples:
      self.assertEqual(
          '10:[0], 32:[1]', result_sample.metadata['numa_node0_distances']
      )
      self.assertEqual(
          expected_numactl_metadata,
          result_sample.metadata['numactl_options'],
      )

  @flagsaver.flagsaver(multiload_numa_bind_mode='local')
  def testRunMultiloadRaisesWhenNoCpuNumaNodes(self):
    self._mock_get_numa.return_value = {0: 0}
    with self.assertRaisesRegex(
        errors.Benchmarks.RunError,
        r'--multiload_numa_bind_mode=local.*no NUMA nodes with available CPUs',
    ):
      multichase_benchmark.RunMultiload(self._spec)

  @flagsaver.flagsaver(multiload_numa_bind_mode='max_distance')
  def testRunMultiloadRaisesWhenMaxDistanceMissingMatrix(self):
    self._mock_get_numa_distances.return_value = {}
    with self.assertRaisesRegex(
        errors.Benchmarks.RunError,
        r'--multiload_numa_bind_mode=max_distance',
    ):
      multichase_benchmark.RunMultiload(self._spec)

  @flagsaver.flagsaver(
      multichase_benchmarks=['multiload'],
      multiload_thread_count=16,
      multiload_buffer_size='256M',
      multiload_warmup_iterations=10,
      skip_default_multiload_run=False,
      multiload_numactl_options='--cpunodebind=0 --membind=1',
  )
  def testRunForwardsThreadCountBufferSizeAndNumactlToWarmupAndDefaultRuns(
      self,
  ):
    samples = multichase_benchmark.Run(self._spec)

    self.assertLen(samples, 4)
    expected_calls = [
        mock.call(
            'numactl --cpunodebind=0 --membind=1 pkb_test/multichase/multiload'
            ' -t 16 -n 10 -m 256M -d 0'
            ' -l stream-triad-nontemporal-injection-delay'
        ),
        mock.call(
            'numactl --cpunodebind=0 --membind=1 pkb_test/multichase/multiload'
            ' -t 16 -n 50 -m 256M -d 1 -l stream-triad'
        ),
        mock.call(
            'numactl --cpunodebind=0 --membind=1 pkb_test/multichase/multiload'
            ' -t 16 -n 50 -m 256M -d 0'
            ' -l stream-triad-nontemporal-injection-delay'
        ),
    ]
    self.assertEqual(expected_calls, self._vm.RemoteCommand.call_args_list)


if __name__ == '__main__':
  unittest.main()
