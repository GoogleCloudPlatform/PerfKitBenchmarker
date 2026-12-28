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

import itertools
import subprocess
import time
from unittest import mock

from absl.testing import parameterized
from perfkitbenchmarker import errors
from perfkitbenchmarker import virtual_machine
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.linux_packages import pgadapter
from tests import pkb_common_test_case


class PgAdapterTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    self.enter_context(mock.patch.object(time, 'sleep', autospec=True))
    self.vm = mock.create_autospec(
        virtual_machine.BaseVirtualMachine, instance=True, spec_set=False
    )

  def _CaptureProbeCommand(self, port: int = 5432) -> str:
    self.vm.RemoteCommandWithReturnCode.return_value = ('', '', 1)
    pgadapter._WaitForPortFree(self.vm, port)
    self.vm.RemoteCommandWithReturnCode.assert_called_once()
    return self.vm.RemoteCommandWithReturnCode.call_args.args[0]

  def testWaitForPortFreeProbeCommandAndSuccess(self):
    cmd = self._CaptureProbeCommand(5432)

    self.assertIn('command -v fuser >/dev/null || exit 127;', cmd)
    self.assertIn('fuser 5432/tcp && exit 0;', cmd)
    self.assertIn('/proc/net/tcp', cmd)
    self.assertIn('/proc/net/tcp6', cmd)
    self.assertIn('[ -r "$f" ]', cmd)
    self.assertIn('0A', cmd)
    self.assertIn('1538', cmd)
    self.assertEqual(
        self.vm.RemoteCommandWithReturnCode.call_args.kwargs,
        {'ignore_failure': True, 'timeout': 10},
    )

  @parameterized.named_parameters(
      ('port_busy', 0),
      ('ssh_error', 255),
  )
  def testWaitForPortFreeRetriesTransientFailures(self, transient_retcode: int):
    self.vm.RemoteCommandWithReturnCode.side_effect = [
        ('', 'busy', transient_retcode),
        ('', '', 1),
    ]

    pgadapter._WaitForPortFree(self.vm, 5432)

    self.assertEqual(self.vm.RemoteCommandWithReturnCode.call_count, 2)

  @parameterized.named_parameters(
      ('missing_fuser', 127),
      ('unexpected_exit', 2),
  )
  def testWaitForPortFreeFailsImmediatelyOnFatalExit(self, fatal_retcode: int):
    self.vm.RemoteCommandWithReturnCode.return_value = (
        '',
        'probe error',
        fatal_retcode,
    )

    with self.assertRaisesRegex(
        errors.Resource.CreationError, f'exit {fatal_retcode}'
    ):
      pgadapter._WaitForPortFree(self.vm, 5432)

    self.vm.RemoteCommandWithReturnCode.assert_called_once()

  def testWaitForPortFreeTimesOutWhenPortStaysBusy(self):
    self.enter_context(
        mock.patch.object(
            time, 'time', side_effect=itertools.count(0.0, 100.0).__next__
        )
    )
    self.vm.RemoteCommandWithReturnCode.return_value = ('', '5432/tcp: 123', 0)

    with self.assertRaises(vm_util.TimeoutExceededRetryError) as ctx:
      pgadapter._WaitForPortFree(self.vm, 5432)

    self.assertIsInstance(
        ctx.exception.__cause__, errors.Resource.RetryableCreationError
    )
    self.assertRegex(str(ctx.exception.__cause__), 'not yet free')

  @parameterized.named_parameters(
      (
          'ipv4_listen_match',
          (
              '  sl  local_address rem_address   st\n'
              '   0: 00000000:1538 00000000:0000 0A 00000000:00000000\n'
          ),
          '',
          0,
      ),
      (
          'ipv6_listen_lowercase_with_missing_ipv4',
          None,
          (
              '  sl  local_address                         rem_address'
              '                        st\n'
              '   0: 00000000000000000000000000000000:1538'
              ' 00000000000000000000000000000000:0000 0a 00000000:00000000\n'
          ),
          0,
      ),
      (
          'time_wait_ignored',
          (
              '  sl  local_address rem_address   st\n'
              '   0: 00000000:1538 0100007F:9999 06 00000000:00000000\n'
          ),
          None,
          1,
      ),
      (
          'remote_port_ignored',
          (
              '  sl  local_address rem_address   st\n'
              '   0: 0100007F:9999 0100007F:1538 0A 00000000:00000000\n'
          ),
          '',
          1,
      ),
      (
          'suffix_port_ignored',
          (
              '  sl  local_address rem_address   st\n'
              '   0: 00000000:11538 00000000:0000 0A 00000000:00000000\n'
          ),
          '',
          1,
      ),
      (
          'missing_proc_files_ignored',
          None,
          None,
          1,
      ),
  )
  def testWaitForPortFreeProcFallbackMatchesOnlyListenOnPort(
      self, tcp_content: str | None, tcp6_content: str | None, expected: int
  ):
    cmd = self._CaptureProbeCommand(5432)
    temp_dir = self.create_tempdir().full_path
    tcp_path = (
        self.create_tempfile(content=tcp_content).full_path
        if tcp_content is not None
        else f'{temp_dir}/missing_tcp'
    )
    tcp6_path = (
        self.create_tempfile(content=tcp6_content).full_path
        if tcp6_content is not None
        else f'{temp_dir}/missing_tcp6'
    )
    shell_cmd = cmd.replace(
        'command -v fuser >/dev/null || exit 127; fuser 5432/tcp',
        'false',
    ).replace(
        '/proc/net/tcp /proc/net/tcp6',
        f'{tcp_path} {tcp6_path}',
    )

    result = subprocess.run(
        ['/bin/sh', '-c', shell_cmd],
        check=False,
        capture_output=True,
        text=True,
    )

    self.assertEqual(expected, result.returncode, msg=result.stderr)

  def _StartPgAdapter(self) -> None:
    pgadapter.Start(
        self.vm,
        database_name='sbtest',
        endpoint='spanner.spanner-ns.svc:15000',
        jdbc_props='type=omni',
        username='admin',
    )

  def testStartSucceedsOnFirstAttempt(self):
    self.enter_context(mock.patch.object(pgadapter, 'Stop', autospec=True))
    wait_port_free = self.enter_context(
        mock.patch.object(pgadapter, '_WaitForPortFree', autospec=True)
    )
    wait_ready = self.enter_context(
        mock.patch.object(pgadapter, '_WaitForReady', autospec=True)
    )
    self.vm.RemoteCommand.return_value = ('1234\n', '')

    self._StartPgAdapter()

    wait_port_free.assert_called_once_with(self.vm, 5432)
    wait_ready.assert_called_once_with(
        self.vm, 'sbtest', 'admin', 5432, pid='1234'
    )

  def testStartRelaunchesOnBindAddressInUseThenSucceeds(self):
    stop_mock = self.enter_context(
        mock.patch.object(pgadapter, 'Stop', autospec=True)
    )
    wait_port_free = self.enter_context(
        mock.patch.object(pgadapter, '_WaitForPortFree', autospec=True)
    )
    wait_ready = self.enter_context(
        mock.patch.object(
            pgadapter,
            '_WaitForReady',
            autospec=True,
            side_effect=[
                errors.Resource.CreationError(
                    'PGAdapter process 1001 exited before becoming ready.'
                ),
                None,
            ],
        )
    )
    self.vm.RemoteCommand.side_effect = [
        ('1001\n', ''),
        ('java.net.BindException: Address already in use\n', ''),
        ('', ''),
        ('1002\n', ''),
    ]

    self._StartPgAdapter()

    self.assertEqual(stop_mock.call_count, 2)
    self.assertEqual(wait_port_free.call_count, 2)
    self.assertEqual(wait_ready.call_count, 2)

  def testStartExhaustsBindRetriesAndRaises(self):
    stop_mock = self.enter_context(
        mock.patch.object(pgadapter, 'Stop', autospec=True)
    )
    wait_port_free = self.enter_context(
        mock.patch.object(pgadapter, '_WaitForPortFree', autospec=True)
    )
    self.enter_context(
        mock.patch.object(
            pgadapter,
            '_WaitForReady',
            autospec=True,
            side_effect=errors.Resource.CreationError(
                'PGAdapter exited before becoming ready.'
            ),
        )
    )
    self.vm.RemoteCommand.side_effect = [
        ('1001\n', ''),
        ('java.net.BindException: Address already in use\n', ''),
        ('', ''),
        ('1002\n', ''),
        ('java.net.BindException: Address already in use\n', ''),
        ('', ''),
        ('1003\n', ''),
        ('java.net.BindException: Address already in use\n', ''),
        ('', ''),
    ]

    with self.assertRaisesRegex(
        errors.Resource.CreationError, 'Address already in use'
    ):
      self._StartPgAdapter()

    self.assertEqual(wait_port_free.call_count, 3)
    self.assertEqual(stop_mock.call_count, 4)

  def testStartDoesNotRetryNonBindEarlyExit(self):
    stop_mock = self.enter_context(
        mock.patch.object(pgadapter, 'Stop', autospec=True)
    )
    wait_port_free = self.enter_context(
        mock.patch.object(pgadapter, '_WaitForPortFree', autospec=True)
    )
    self.enter_context(
        mock.patch.object(
            pgadapter,
            '_WaitForReady',
            autospec=True,
            side_effect=errors.Resource.CreationError(
                'PGAdapter process 1001 exited before becoming ready.'
            ),
        )
    )
    self.vm.RemoteCommand.side_effect = [
        ('1001\n', ''),
        ('IllegalArgumentException: invalid option\n', ''),
        ('', ''),
    ]

    with self.assertRaisesRegex(
        errors.Resource.CreationError, 'IllegalArgumentException'
    ):
      self._StartPgAdapter()

    wait_port_free.assert_called_once()
    self.assertEqual(stop_mock.call_count, 2)


if __name__ == '__main__':
  pkb_common_test_case.absltest.main()
