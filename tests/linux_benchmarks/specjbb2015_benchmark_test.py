# Copyright 2021 PerfKitBenchmarker Authors. All rights reserved.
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
"""Tests for the specjbb2015_benchmark."""

import unittest
from unittest import mock

from absl.testing import flagsaver
from absl.testing import parameterized
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import errors
from perfkitbenchmarker import linux_virtual_machine
from perfkitbenchmarker.linux_benchmarks import specjbb2015_benchmark
from perfkitbenchmarker.linux_packages import numactl
from tests import pkb_common_test_case


SAMPLE_OUTPUT = (
    'Random Text\n\nRUN RESULT: hbIR (max attempted) = 20138, hbIR (settled) ='
    ' 19989, max-jOPS = 19131, critical-jOPS = 6237\nOther Random Text'
)


def _MakeMockVm() -> mock.MagicMock:
  vm = mock.create_autospec(
      linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
  )
  vm.NumCpusForBenchmark.return_value = 16
  vm.total_memory_kb = 64 * 1024 * 1024
  return vm


class Specjbb2015BenchmarkTest(pkb_common_test_case.PkbCommonTestCase):

  def testParseJbbOutput(self):
    metadata = {'OpenJDK_version': '8'}

    samples = specjbb2015_benchmark.ParseJbbOutput(SAMPLE_OUTPUT, metadata)
    expected = {
        'max_jOPS': 19131,
        'critical_jOPS': 6237,
    }

    for sample in samples:
      self.assertEqual(expected[sample.metric], sample.value)
      self.assertEqual('8', sample.metadata['OpenJDK_version'])

  @parameterized.named_parameters(
      dict(
          testcase_name='backend_default',
          mode=specjbb2015_benchmark.BACKEND_MODE,
          gc_type=specjbb2015_benchmark.GC_TYPE_DEFAULT,
          always_pretouch=False,
          expected=(
              '-XX:ParallelGCThreads=16 -Xms49152m -Xmx49152m -Xmn46202m'
          ),
      ),
      dict(
          testcase_name='backend_parallel_pretouch',
          mode=specjbb2015_benchmark.BACKEND_MODE,
          gc_type=specjbb2015_benchmark.GC_TYPE_PARALLEL,
          always_pretouch=True,
          expected=(
              '-XX:ParallelGCThreads=16 -XX:+UseParallelGC'
              ' -Xms49152m -Xmx49152m -Xmn46202m -XX:+AlwaysPreTouch'
          ),
      ),
      dict(
          testcase_name='backend_g1_omits_xmn',
          mode=specjbb2015_benchmark.BACKEND_MODE,
          gc_type=specjbb2015_benchmark.GC_TYPE_G1,
          always_pretouch=True,
          expected=(
              '-XX:ParallelGCThreads=16 -XX:+UseG1GC'
              ' -Xms49152m -Xmx49152m -XX:+AlwaysPreTouch'
          ),
      ),
      dict(
          testcase_name='backend_zgc_omits_xmn',
          mode=specjbb2015_benchmark.BACKEND_MODE,
          gc_type=specjbb2015_benchmark.GC_TYPE_ZGC,
          always_pretouch=False,
          expected=(
              '-XX:ParallelGCThreads=16 -XX:+UseZGC -XX:+ZGenerational'
              ' -Xms49152m -Xmx49152m'
          ),
      ),
      dict(
          testcase_name='composite_default',
          mode=specjbb2015_benchmark.COMPOSITE_MODE,
          gc_type=specjbb2015_benchmark.GC_TYPE_DEFAULT,
          always_pretouch=False,
          expected='-Xms52428m -Xmx52428m -Xmn49282m',
      ),
      dict(
          testcase_name='composite_g1_pretouch',
          mode=specjbb2015_benchmark.COMPOSITE_MODE,
          gc_type=specjbb2015_benchmark.GC_TYPE_G1,
          always_pretouch=True,
          expected='-XX:+UseG1GC -Xms52428m -Xmx52428m -XX:+AlwaysPreTouch',
      ),
  )
  def testJvmArgs(self, mode, gc_type, always_pretouch, expected):
    vm = _MakeMockVm()
    with flagsaver.flagsaver(
        specjbb_auto_groups=False,
        specjbb_num_groups=1,
        specjbb_memory_ratio=0.75,
        specjbb_gc_type=gc_type,
        specjbb_always_pretouch=always_pretouch,
    ):
      self.assertEqual(specjbb2015_benchmark._JVMArgs(vm, mode), expected)

  def testJvmArgsControllerAndTxInjectorUnchanged(self):
    vm = _MakeMockVm()
    with flagsaver.flagsaver(
        specjbb_gc_type=specjbb2015_benchmark.GC_TYPE_G1,
        specjbb_always_pretouch=False,
    ):
      for mode in (
          specjbb2015_benchmark.TXINJECTOR_MODE,
          specjbb2015_benchmark.MULTICONTROLLER_MODE,
      ):
        self.assertEqual(
            specjbb2015_benchmark._JVMArgs(vm, mode),
            specjbb2015_benchmark._DEFAULT_JVM_CONT_TXI_ARGS,
        )

  def testJvmArgsRejectsInvalidMode(self):
    vm = _MakeMockVm()
    with self.assertRaisesRegex(errors.Benchmarks.RunError, 'Invalid specjbb'):
      specjbb2015_benchmark._JVMArgs(vm, 'unknown')

  def testJvmArgsAppendsDefaultJvmArgsWhenSet(self):
    vm = _MakeMockVm()
    self.enter_context(
        mock.patch.object(
            specjbb2015_benchmark, '_DEFAULT_JVM_ARGS', '-XX:+UseLargePages'
        )
    )
    with flagsaver.flagsaver(
        specjbb_auto_groups=False,
        specjbb_num_groups=1,
        specjbb_memory_ratio=0.75,
        specjbb_gc_type=specjbb2015_benchmark.GC_TYPE_DEFAULT,
        specjbb_always_pretouch=False,
    ):
      self.assertEqual(
          specjbb2015_benchmark._JVMArgs(
              vm, specjbb2015_benchmark.BACKEND_MODE
          ),
          '-XX:ParallelGCThreads=16 -Xms49152m -Xmx49152m -Xmn46202m'
          ' -XX:+UseLargePages',
      )

  def testRunKillsStrayProcessesBeforeAndAfterExecution(self):
    vm = _MakeMockVm()
    vm.RemoteCommand.return_value = ('', '')
    vm.RobustRemoteCommand.return_value = (SAMPLE_OUTPUT, '')
    spec = mock.create_autospec(benchmark_spec.BenchmarkSpec, instance=True)
    spec.vms = [vm]
    self.enter_context(
        mock.patch.object(
            numactl, 'GetNuma', autospec=True, return_value={0: 16}
        )
    )

    with flagsaver.flagsaver(
        specjbb_run_mode=specjbb2015_benchmark.MULTIJVM_MODE,
        specjbb_auto_groups=False,
        specjbb_num_groups=1,
        specjbb_gc_type=specjbb2015_benchmark.GC_TYPE_PARALLEL,
        specjbb_always_pretouch=True,
        openjdk_version=21,
    ):
      samples = specjbb2015_benchmark.Run(spec)

    kill_calls = [
        call
        for call in vm.RemoteCommand.call_args_list
        if "pkill -9 -f '[s]pecjbb2015.jar'" in call.args[0]
    ]
    self.assertLen(kill_calls, 2)
    self.assertEqual(vm.RemoteCommand.call_args_list[0], kill_calls[0])
    self.assertEqual(samples[0].metadata['specjbb_gc_type'], 'parallel')
    self.assertTrue(samples[0].metadata['specjbb_always_pretouch'])

  def testRunKillsStrayProcessesOnFailure(self):
    vm = _MakeMockVm()
    vm.RemoteCommand.return_value = ('', '')
    vm.RobustRemoteCommand.side_effect = (
        errors.VirtualMachine.RemoteCommandError('controller timed out')
    )
    spec = mock.create_autospec(benchmark_spec.BenchmarkSpec, instance=True)
    spec.vms = [vm]
    self.enter_context(
        mock.patch.object(
            numactl, 'GetNuma', autospec=True, return_value={0: 16}
        )
    )

    with flagsaver.flagsaver(
        specjbb_run_mode=specjbb2015_benchmark.MULTIJVM_MODE,
        specjbb_auto_groups=False,
        specjbb_num_groups=1,
    ):
      with self.assertRaisesRegex(
          errors.VirtualMachine.RemoteCommandError, 'controller timed out'
      ):
        specjbb2015_benchmark.Run(spec)

    kill_calls = [
        call
        for call in vm.RemoteCommand.call_args_list
        if "pkill -9 -f '[s]pecjbb2015.jar'" in call.args[0]
    ]
    self.assertLen(kill_calls, 2)

  def testRunMultiJvmUsesExplicitNumaNodes(self):
    vm = _MakeMockVm()
    vm.RemoteCommand.return_value = ('', '')
    vm.RobustRemoteCommand.return_value = (SAMPLE_OUTPUT, '')
    spec = mock.create_autospec(benchmark_spec.BenchmarkSpec, instance=True)
    spec.vms = [vm]
    mock_get_numa = self.enter_context(
        mock.patch.object(numactl, 'GetNuma', autospec=True)
    )

    with flagsaver.flagsaver(
        specjbb_run_mode=specjbb2015_benchmark.MULTIJVM_MODE,
        specjbb_auto_groups=False,
        specjbb_num_groups=2,
        specjbb_numa_aware=True,
        specjbb_multijvm_nodes=['2', '3'],
        openjdk_version=21,
    ):
      samples = specjbb2015_benchmark.Run(spec)

    mock_get_numa.assert_not_called()
    cmds = [call.args[0] for call in vm.RemoteCommand.call_args_list]
    self.assertTrue(
        any('--cpunodebind 2 --membind 2' in cmd for cmd in cmds)
    )
    self.assertTrue(
        any('--cpunodebind 3 --membind 3' in cmd for cmd in cmds)
    )
    self.assertEqual(samples[0].value, 19131)

  def testRunCompositeModeAppliesGcAndPretouchAndCleansUp(self):
    vm = _MakeMockVm()

    def _RemoteCommand(cmd, **_):
      if '-m COMPOSITE' in cmd:
        return (SAMPLE_OUTPUT, '')
      return ('', '')

    vm.RemoteCommand.side_effect = _RemoteCommand
    spec = mock.create_autospec(benchmark_spec.BenchmarkSpec, instance=True)
    spec.vms = [vm]

    with flagsaver.flagsaver(
        specjbb_run_mode=specjbb2015_benchmark.COMPOSITE_MODE,
        specjbb_auto_groups=False,
        specjbb_num_groups=1,
        specjbb_gc_type=specjbb2015_benchmark.GC_TYPE_G1,
        specjbb_always_pretouch=True,
        openjdk_version=21,
    ):
      samples = specjbb2015_benchmark.Run(spec)

    cmds = [call.args[0] for call in vm.RemoteCommand.call_args_list]
    kill_indices = [
        i
        for i, cmd in enumerate(cmds)
        if "pkill -9 -f '[s]pecjbb2015.jar'" in cmd
    ]
    composite_indices = [
        i for i, cmd in enumerate(cmds) if '-m COMPOSITE' in cmd
    ]
    self.assertLen(kill_indices, 2)
    self.assertLen(composite_indices, 1)
    self.assertLess(kill_indices[0], composite_indices[0])
    self.assertGreater(kill_indices[1], composite_indices[0])

    composite_cmd = cmds[composite_indices[0]]
    self.assertIn('-XX:+UseG1GC', composite_cmd)
    self.assertIn('-XX:+AlwaysPreTouch', composite_cmd)
    self.assertNotIn('-Xmn', composite_cmd)
    self.assertEqual(
        {sample.metric: sample.value for sample in samples},
        {'max_jOPS': 19131, 'critical_jOPS': 6237},
    )
    self.assertEqual(samples[0].metadata['specjbb_mode'], 'COMPOSITE')
    self.assertEqual(samples[0].metadata['specjbb_gc_type'], 'g1')
    self.assertTrue(samples[0].metadata['specjbb_always_pretouch'])


if __name__ == '__main__':
  unittest.main()
