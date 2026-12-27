# Copyright 2022 PerfKitBenchmarker Authors. All rights reserved.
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
"""Module containing Spanner PGAdapter installation and lifecycle functions.

PGAdapter allows the VM to communicate with a PostgreSQL-enabled Spanner
database. See https://cloud.google.com/spanner/docs/pgadapter.
"""

import logging
import shlex
import time

from absl import flags
from perfkitbenchmarker import errors
from perfkitbenchmarker import virtual_machine
from perfkitbenchmarker import vm_util

DEFAULT_VERSION = '0.53.0'
PGADAPTER_URL = (
    'https://storage.googleapis.com/pgadapter-jar-releases/'
    f'pgadapter-v{DEFAULT_VERSION}.tar.gz'
)
DEFAULT_PORT = 5432
LOG_FILE = '/tmp/pgadapter.log'

PGADAPTER_JVM_ARGS = flags.DEFINE_string(
    'pgadapter_jvm_args',
    '',
    'Optional JVM heap and GC arguments passed to PGAdapter on the client VM'
    ' by callers that opt in (currently `SpannerOmniKubernetesRelationalDb`).',
)

_READY_TIMEOUT_SEC = 60
_PORT_FREE_TIMEOUT_SEC = 30
_PROBE_TIMEOUT_SEC = 10
_LOG_TAIL_LINES = 50
_MAX_START_ATTEMPTS = 3
_BIND_RETRY_DELAY_SEC = 2
_PROBE_RETRYABLE_EXCEPTIONS = (
    errors.Resource.RetryableCreationError,
    errors.VirtualMachine.RemoteCommandError,
    errors.VmUtil.IssueCommandTimeoutError,
)


def AptInstall(
    vm: virtual_machine.BaseVirtualMachine,
    version: str = DEFAULT_VERSION,
) -> None:
  """Installs the pgadapter package on the VM."""
  tarball = f'pgadapter-v{version}.tar.gz'
  url = f'https://storage.googleapis.com/pgadapter-jar-releases/{tarball}'
  # psmisc helps with restarting PGAdapter.
  vm.InstallPackages('default-jre psmisc')
  vm.RemoteCommand(f'wget -O {shlex.quote(tarball)} {shlex.quote(url)}')
  vm.RemoteCommand(f'tar -xzvf {shlex.quote(tarball)}')


def Stop(
    vm: virtual_machine.BaseVirtualMachine,
    port: int = DEFAULT_PORT,
) -> None:
  """Stops any PGAdapter process listening on `port` on `vm`."""
  vm.RemoteCommand(f'fuser -k {port}/tcp', ignore_failure=True)


@vm_util.Retry(
    poll_interval=1,
    fuzz=0,
    timeout=_PORT_FREE_TIMEOUT_SEC,
    retryable_exceptions=_PROBE_RETRYABLE_EXCEPTIONS,
)
def _WaitForPortFree(vm: virtual_machine.BaseVirtualMachine, port: int) -> None:
  """Waits until nothing listens on `port`.

  Checks `fuser` first and falls back to `/proc/net/tcp{,6}` state `0A`
  (`TCP_LISTEN`), since `fuser` can report the port free while a kernel
  listening socket is still releasing during teardown of a large JVM.

  Args:
    vm: Remote VM to probe.
    port: TCP port number expected to be free.

  Raises:
    errors.Resource.RetryableCreationError: If `port` is still bound or the
      probe failed transiently (`exit 255`).
    errors.Resource.CreationError: If `fuser` is missing (`exit 127`) or the
      probe failed unexpectedly.
  """
  port_hex = f'{port:04X}'
  probe_cmd = (
      f'command -v fuser >/dev/null || exit 127; fuser {port}/tcp && exit 0; '
      'for f in /proc/net/tcp /proc/net/tcp6; do '
      '[ -r "$f" ] || continue; '
      'awk \'toupper($4) == "0A" && toupper($2) ~ '
      f'/:{port_hex}$/ {{found=1; exit 0}} END {{exit !found}}\' "$f" '
      '&& exit 0; '
      'done; exit 1'
  )
  _, stderr, retcode = vm.RemoteCommandWithReturnCode(
      probe_cmd,
      ignore_failure=True,
      timeout=_PROBE_TIMEOUT_SEC,
  )
  if retcode in (0, 255):
    raise errors.Resource.RetryableCreationError(
        f'Port {port} not yet free (exit {retcode}): {stderr.strip()}'
    )
  if retcode != 1:
    raise errors.Resource.CreationError(
        f'Failed checking whether port {port} is free (exit {retcode}):'
        f' {stderr}'
    )


@vm_util.Retry(
    poll_interval=2,
    fuzz=0,
    timeout=_READY_TIMEOUT_SEC,
    retryable_exceptions=_PROBE_RETRYABLE_EXCEPTIONS,
)
def _WaitForReady(
    vm: virtual_machine.BaseVirtualMachine,
    database_name: str,
    username: str,
    port: int,
    pid: str = '',
) -> None:
  """Waits until PGAdapter answers `SELECT 1`, failing fast if `pid` exits."""
  psql_cmd = (
      f'psql -w -h localhost -p {port} -U {shlex.quote(username)}'
      f' -d {shlex.quote(database_name)} -c "SELECT 1"'
  )
  on_fail = (
      f'kill -0 {shlex.quote(pid)} 2>/dev/null && exit 1 || exit 2'
      if pid
      else 'exit 1'
  )
  _, stderr, retcode = vm.RemoteCommandWithReturnCode(
      f'command -v psql >/dev/null || exit 127; {psql_cmd} && exit 0;'
      f' {on_fail}',
      ignore_failure=True,
      timeout=_PROBE_TIMEOUT_SEC,
  )
  if retcode == 0:
    return
  if retcode in (1, 255):
    raise errors.Resource.RetryableCreationError(
        f'PGAdapter not ready on port {port} (exit {retcode}): {stderr.strip()}'
    )
  if pid and retcode == 2:
    raise errors.Resource.CreationError(
        f'PGAdapter process {pid} exited before becoming ready on port {port}.'
    )
  raise errors.Resource.CreationError(
      f'Failed checking PGAdapter readiness on port {port} (exit {retcode}):'
      f' {stderr}'
  )


def _IsBindAddressInUseError(log_tail: str) -> bool:
  """Returns whether `log_tail` indicates a TCP port-bind collision."""
  return 'BindException' in log_tail and 'Address already in use' in log_tail


def Start(
    vm: virtual_machine.BaseVirtualMachine,
    database_name: str,
    endpoint: str,
    jdbc_props: str,
    username: str,
    jvm_args: str = '',
    port: int = DEFAULT_PORT,
) -> None:
  """(Re)starts PGAdapter on `vm` and waits until it accepts `SELECT 1`.

  `jdbc_props` is double-quoted on the remote command line so callers may embed
  remote shell expansions (such as `password=$(cat /path/to/password.txt)`)
  without leaking secrets via SSH arguments.

  Args:
    vm: Remote VM hosting `pgadapter.jar`.
    database_name: Target database name passed to `-d` and the readiness probe.
    endpoint: Spanner endpoint (`host:port`) passed to `-e`.
    jdbc_props: Semicolon-separated JDBC properties passed to `-r`.
    username: PostgreSQL username used by the `psql` readiness probe.
    jvm_args: Extra JVM arguments inserted before `-jar pgadapter.jar`.
    port: TCP port for PGAdapter to listen on.

  Raises:
    errors.Config.InvalidValue: If `jvm_args` has unbalanced shell quoting.
    errors.Resource.CreationError: If `port` stays bound after stopping an older
      instance, the PGAdapter process exits early, or readiness checks time out.
  """
  try:
    java_cmd = shlex.join(['java', *shlex.split(jvm_args)])
  except ValueError as e:
    raise errors.Config.InvalidValue(
        f'Invalid --pgadapter_jvm_args value: {e}'
    ) from e

  start_cmd = (
      f'nohup {java_cmd} -jar pgadapter.jar -dir /tmp'
      f' -s {port} -d {shlex.quote(database_name)}'
      f' -e {shlex.quote(endpoint)} -r "{jdbc_props}"'
      f' > {LOG_FILE} 2>&1 < /dev/null & echo $!'
  )
  for attempt in range(1, _MAX_START_ATTEMPTS + 1):
    Stop(vm, port=port)
    try:
      _WaitForPortFree(vm, port)
    except vm_util.RetryError as e:
      detail = str(e) or e.__cause__ or repr(e)
      raise errors.Resource.CreationError(
          f'Port {port} did not become free after stopping PGAdapter: {detail}'
      ) from e

    stdout, _ = vm.RemoteCommand(start_cmd)
    pid = stdout.strip() if stdout and stdout.strip().isdigit() else ''
    try:
      _WaitForReady(vm, database_name, username, port, pid=pid)
      return
    except (vm_util.RetryError, errors.Resource.CreationError) as e:
      log_tail, _ = vm.RemoteCommand(
          f'tail -n {_LOG_TAIL_LINES} {LOG_FILE}',
          ignore_failure=True,
      )
      if pid:
        vm.RemoteCommand(f'kill {shlex.quote(pid)}', ignore_failure=True)
      if (
          attempt < _MAX_START_ATTEMPTS
          and isinstance(e, errors.Resource.CreationError)
          and _IsBindAddressInUseError(log_tail)
      ):
        logging.warning(
            'PGAdapter launch attempt %d/%d on port %d failed with'
            ' BindException (Address already in use); retrying.',
            attempt,
            _MAX_START_ATTEMPTS,
            port,
        )
        time.sleep(_BIND_RETRY_DELAY_SEC)
        continue
      Stop(vm, port=port)
      detail = str(e) or e.__cause__ or repr(e)
      raise errors.Resource.CreationError(
          f'PGAdapter failed to become ready on port {port}:'
          f' {detail}\n{LOG_FILE} (tail):\n{log_tail}'
      ) from e
