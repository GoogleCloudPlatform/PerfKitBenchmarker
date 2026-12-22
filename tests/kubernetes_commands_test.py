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
"""Unit tests for kubernetes_commands pod discovery, readiness, and exec."""

import multiprocessing
from multiprocessing import synchronize
import os
import signal
import subprocess
import time
import unittest
from unittest import mock

from absl.testing import flagsaver
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.resources.container_service import kubectl
from perfkitbenchmarker.resources.container_service import kubernetes_commands
from tests import pkb_common_test_case


class KubectlCommandTest(pkb_common_test_case.PkbCommonTestCase):

  @flagsaver.flagsaver(kubectl='/bin/kubectl', kubeconfig='/tmp/kubeconfig')
  def testBuildKubectlCommandIncludesKubeconfigWhenSet(self):
    self.assertEqual(
        kubectl.BuildKubectlCommand(['get', 'pods']),
        ['/bin/kubectl', '--kubeconfig', '/tmp/kubeconfig', 'get', 'pods'],
    )

  @flagsaver.flagsaver(kubectl='kubectl', kubeconfig=None)
  def testBuildKubectlCommandOmitsKubeconfigWhenUnset(self):
    self.assertEqual(
        kubectl.BuildKubectlCommand(['get', 'pods']),
        ['kubectl', 'get', 'pods'],
    )

  @flagsaver.flagsaver(kubectl='kubectl', kubeconfig='/tmp/kubeconfig')
  def testRunKubectlCommandInputFileQuotesPathAndDetectsRetryableError(self):
    def _FakeIssueCommand(cmd, **kwargs):
      self.assertEqual(
          cmd,
          [
              'bash',
              '-c',
              (
                  'kubectl --kubeconfig /tmp/kubeconfig exec -i pod-0 -- sh'
                  " < '/tmp/dir with space/pw'\"'\"'s.txt'"
              ),
          ],
      )
      kwargs['suppress_failure']('', '(abnormal closure): unexpected EOF', 1)
      return ('', '', 1)

    self.enter_context(
        mock.patch.object(
            vm_util,
            'IssueCommand',
            autospec=True,
            side_effect=_FakeIssueCommand,
        )
    )

    with self.assertRaises(kubectl.RetryableKubectlError):
      kubectl.RunKubectlCommand(
          ['exec', '-i', 'pod-0', '--', 'sh'],
          input_file="/tmp/dir with space/pw's.txt",
          check_for_quota_failure=False,
      )


class FindPodByNameSubstringTest(pkb_common_test_case.PkbCommonTestCase):

  def testFindPodByNameSubstringReturnsMatchingPod(self):
    self.enter_context(
        mock.patch.object(
            kubectl,
            'RunKubectlCommand',
            return_value=(
                'dynamo-decode-0 dynamo-frontend-abc123',
                '',
                0,
            ),
        )
    )

    result = kubernetes_commands.FindPodByNameSubstring(
        'dynamo-cloud', 'frontend'
    )

    self.assertEqual(result, 'dynamo-frontend-abc123')

  def testFindPodByNameSubstringRaisesWhenNoMatch(self):
    self.enter_context(
        mock.patch.object(
            kubectl,
            'RunKubectlCommand',
            return_value=('dynamo-decode-0', '', 0),
        )
    )

    with self.assertRaises(RuntimeError):
      kubernetes_commands.FindPodByNameSubstring('dynamo-cloud', 'frontend')


class WaitForPodsReadyTest(pkb_common_test_case.PkbCommonTestCase):

  def testWaitForPodsReadyPollsThenWaitsForCondition(self):
    self.enter_context(mock.patch.object(time, 'sleep'))
    run_kubectl_command = self.enter_context(
        mock.patch.object(
            kubectl,
            'RunKubectlCommand',
            return_value=('frontend-abc123', '', 0),
        )
    )
    wait_for_resource = self.enter_context(
        mock.patch.object(kubernetes_commands, 'WaitForResource')
    )

    kubernetes_commands.WaitForPodsReady('dynamo-cloud', timeout=300)

    run_kubectl_command.assert_called_once_with(
        [
            'get',
            'pods',
            '-o',
            'jsonpath={.items[*].metadata.name}',
            '-n',
            'dynamo-cloud',
        ],
        stack_level=3,
        should_pre_log=False,
        suppress_logging=True,
    )
    wait_for_resource.assert_called_once_with(
        'pod', 'ready', namespace='dynamo-cloud', timeout=300, wait_for_all=True
    )

  def testWaitForPodsReadyRaisesIfNoPodsAppear(self):
    self.enter_context(mock.patch.object(time, 'sleep'))
    times = iter([0, 1, 301])
    self.enter_context(
        mock.patch.object(time, 'time', side_effect=lambda: next(times))
    )
    self.enter_context(
        mock.patch.object(
            kubectl, 'RunKubectlCommand', return_value=('', '', 0)
        )
    )

    with self.assertRaises(vm_util.TimeoutExceededRetryError):
      kubernetes_commands.WaitForPodsReady('dynamo-cloud', timeout=300)


class ExecAndParseResultTest(pkb_common_test_case.PkbCommonTestCase):

  def testExecAndParseResultRunsCommandAndParsesStdout(self):
    self.enter_context(
        mock.patch.object(
            kubernetes_commands,
            'FindPodByNameSubstring',
            return_value='pod/dynamo-frontend-abc123',
        )
    )
    run_kubectl_command = self.enter_context(
        mock.patch.object(
            kubectl,
            'RunKubectlCommand',
            return_value=('{"mean_ttft_ms": 123.4}\n', '', 0),
        )
    )

    result = kubernetes_commands.ExecAndParseResult(
        pod_selector='frontend',
        command=['cat', '/tmp/output.json'],
        parse_fn=lambda stdout: {'mean_ttft_ms': 123.4},
        namespace='dynamo-cloud',
    )

    self.assertEqual(result, {'mean_ttft_ms': 123.4})
    run_kubectl_command.assert_called_once_with([
        'exec',
        'pod/dynamo-frontend-abc123',
        '-n',
        'dynamo-cloud',
        '--',
        'cat',
        '/tmp/output.json',
    ])


def _IsProcessAlive(pid: int) -> bool:
  try:
    os.kill(pid, 0)
    return True
  except ProcessLookupError:
    return False


def _WaitForProcessesToExit(pids: list[int], timeout: float = 2.0) -> list[int]:
  deadline = time.monotonic() + timeout
  alive = [pid for pid in pids if _IsProcessAlive(pid)]
  while alive and time.monotonic() < deadline:
    time.sleep(0.01)
    alive = [pid for pid in alive if _IsProcessAlive(pid)]
  return alive


def _SpawnSleepingProcessTree(
    pid_file: str,
    spawned: synchronize.Event,
    ignore_sigterm: bool = False,
) -> None:
  """Spawns a shell child and sleeping grandchild, mirroring wrapper tools."""
  prefix = "trap '' TERM; " if ignore_sigterm else ''
  script = (
      f'{prefix}sleep 60 & '
      'printf "%s %s\\n" "$$" "$!" > "$1.tmp" && mv "$1.tmp" "$1"; '
      'wait'
  )
  proc = subprocess.Popen(['/bin/sh', '-c', script, 'sh', pid_file])
  deadline = time.monotonic() + 5.0
  while not os.path.exists(pid_file) and time.monotonic() < deadline:
    time.sleep(0.01)
  if os.path.exists(pid_file):
    spawned.set()
  proc.wait()


class WaitForResourceForMultiConditionsTest(
    pkb_common_test_case.PkbCommonTestCase
):

  def _NewPidFile(self, filename: str) -> str:
    pid_file = os.path.join(self.create_tempdir().full_path, filename)
    self.addCleanup(self._KillRecordedPids, pid_file)
    return pid_file

  def _ReadPids(self, pid_file: str) -> list[int]:
    if not os.path.exists(pid_file):
      return []
    with open(pid_file, encoding='utf-8') as f:
      return [int(token) for token in f.read().split()]

  def _KillRecordedPids(self, pid_file: str) -> None:
    for pid in self._ReadPids(pid_file):
      try:
        os.kill(pid, signal.SIGKILL)
      except ProcessLookupError:
        pass

  @unittest.skipIf(
      vm_util.RunningOnWindows(), 'Requires POSIX process groups.'
  )
  def testReturnsWinningConditionAndKillsLosingDescendants(self):
    pid_file = self._NewPidFile('winner_pids.txt')
    spawned = multiprocessing.Event()

    def _FakeWait(resource_name, condition_name, *args, **kwargs):
      del resource_name, args, kwargs
      if condition_name == 'condition=failed':
        _SpawnSleepingProcessTree(pid_file, spawned)
      elif not spawned.wait(timeout=5.0):
        raise RuntimeError('Losing waiter did not spawn subprocess tree.')

    self.enter_context(
        mock.patch.object(
            kubernetes_commands, 'WaitForResource', side_effect=_FakeWait
        )
    )

    result = kubernetes_commands.WaitForResourceForMultiConditions(
        'job/test', ['condition=complete', 'condition=failed'], timeout=5
    )

    pids = self._ReadPids(pid_file)
    self.assertEqual(result, 'condition=complete')
    self.assertLen(pids, 2)
    self.assertEqual([pid for pid in pids if _IsProcessAlive(pid)], [])

  @unittest.skipIf(
      vm_util.RunningOnWindows(), 'Requires POSIX process groups.'
  )
  def testTimeoutRaisesAndKillsDescendants(self):
    pid_file = self._NewPidFile('timeout_pids.txt')
    spawned = multiprocessing.Event()

    def _FakeWait(*args, **kwargs):
      del args, kwargs
      _SpawnSleepingProcessTree(pid_file, spawned)

    self.enter_context(
        mock.patch.object(
            kubernetes_commands, 'WaitForResource', side_effect=_FakeWait
        )
    )

    with self.assertRaises(vm_util.TimeoutExceededRetryError):
      kubernetes_commands.WaitForResourceForMultiConditions(
          'job/test', ['condition=complete'], timeout=1
      )

    pids = self._ReadPids(pid_file)
    self.assertTrue(spawned.is_set())
    self.assertLen(pids, 2)
    self.assertEqual([pid for pid in pids if _IsProcessAlive(pid)], [])

  @unittest.skipIf(
      vm_util.RunningOnWindows(), 'Requires POSIX process groups.'
  )
  def testResetsInheritedSigtermHandler(self):
    pid_file = self._NewPidFile('sigterm_pids.txt')
    marker_file = os.path.join(self.create_tempdir().full_path, 'handler_ran')
    spawned = multiprocessing.Event()

    def _CustomSigtermHandler(signum, frame):
      del signum, frame
      with open(marker_file, 'w', encoding='utf-8') as f:
        f.write('called')
      raise KeyboardInterrupt()

    previous_handler = signal.signal(signal.SIGTERM, _CustomSigtermHandler)
    self.addCleanup(signal.signal, signal.SIGTERM, previous_handler)

    def _FakeWait(resource_name, condition_name, *args, **kwargs):
      del resource_name, args, kwargs
      if condition_name == 'condition=failed':
        _SpawnSleepingProcessTree(pid_file, spawned)
      elif not spawned.wait(timeout=5.0):
        raise RuntimeError('Losing waiter did not spawn subprocess tree.')

    self.enter_context(
        mock.patch.object(
            kubernetes_commands, 'WaitForResource', side_effect=_FakeWait
        )
    )

    result = kubernetes_commands.WaitForResourceForMultiConditions(
        'job/test', ['condition=complete', 'condition=failed'], timeout=5
    )

    pids = self._ReadPids(pid_file)
    self.assertEqual(result, 'condition=complete')
    self.assertFalse(os.path.exists(marker_file))
    self.assertEqual([pid for pid in pids if _IsProcessAlive(pid)], [])

  @unittest.skipIf(
      vm_util.RunningOnWindows(), 'Requires POSIX process groups.'
  )
  def testEscalatesToSigkillWhenDescendantIgnoresSigterm(self):
    pid_file = self._NewPidFile('sigkill_pids.txt')
    spawned = multiprocessing.Event()
    self.enter_context(
        mock.patch.object(
            kubernetes_commands, '_MULTI_WAIT_TERMINATE_TIMEOUT_SECONDS', 0.2
        )
    )

    def _FakeWait(resource_name, condition_name, *args, **kwargs):
      del resource_name, args, kwargs
      if condition_name == 'condition=failed':
        _SpawnSleepingProcessTree(pid_file, spawned, ignore_sigterm=True)
      elif not spawned.wait(timeout=5.0):
        raise RuntimeError('Losing waiter did not spawn subprocess tree.')

    self.enter_context(
        mock.patch.object(
            kubernetes_commands, 'WaitForResource', side_effect=_FakeWait
        )
    )

    kubernetes_commands.WaitForResourceForMultiConditions(
        'job/test', ['condition=complete', 'condition=failed'], timeout=5
    )

    pids = self._ReadPids(pid_file)
    self.assertLen(pids, 2)
    self.assertEqual(_WaitForProcessesToExit(pids), [])

  def testBoundsChildWaitTimeout(self):
    timeout_file = os.path.join(self.create_tempdir().full_path, 'timeout.txt')

    def _FakeWait(resource_name, condition_name, namespace, timeout, *a, **kw):
      del resource_name, condition_name, namespace, a, kw
      with open(timeout_file, 'w', encoding='utf-8') as f:
        f.write(str(timeout))

    self.enter_context(
        mock.patch.object(
            kubernetes_commands, 'WaitForResource', side_effect=_FakeWait
        )
    )

    kubernetes_commands.WaitForResourceForMultiConditions(
        'job/test', ['condition=complete'], timeout=120
    )

    with open(timeout_file, encoding='utf-8') as f:
      self.assertEqual(int(f.read()), 3720)

  def testPropagatesWorkerException(self):
    self.enter_context(
        mock.patch.object(
            kubernetes_commands,
            'WaitForResource',
            side_effect=RuntimeError('wait failed'),
        )
    )

    with self.assertRaisesRegex(RuntimeError, 'wait failed'):
      kubernetes_commands.WaitForResourceForMultiConditions(
          'job/test', ['condition=complete'], timeout=5
      )


if __name__ == '__main__':
  unittest.main()
