# Copyright 2015 PerfKitBenchmarker Authors. All rights reserved.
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

"""Installs/Configures Cassandra.

See 'perfkitbenchmarker/data/cassandra/' for configuration files used.

Cassandra homepage: http://cassandra.apache.org
"""

from collections.abc import Mapping, Sequence
import logging
import os
import posixpath
import re
import shlex
import time
import types
from typing import Any, TYPE_CHECKING
from absl import flags
from perfkitbenchmarker import background_tasks
from perfkitbenchmarker import data
from perfkitbenchmarker import errors
from perfkitbenchmarker import linux_packages
from perfkitbenchmarker import virtual_machine
from perfkitbenchmarker import vm_util

if TYPE_CHECKING:
  # pylint: disable=g-import-not-at-top
  from perfkitbenchmarker import linux_virtual_machine
  # pylint: enable=g-import-not-at-top

JNA_JAR_URL = (
    'https://maven.java.net/content/repositories/releases/'
    'net/java/dev/jna/jna/4.1.0/jna-4.1.0.jar'
)
CASSANDRA_GIT_REPRO = 'https://github.com/apache/cassandra.git'
CASSANDRA_RACKDC_TEMPLATE = 'cassandra/cassandra-rackdc.properties.j2'
CASSANDRA_YAML_TEMPLATE_PATH = flags.DEFINE_string(
    'cassandra_yaml_template_path',
    'cassandra/cassandra.yaml.j2',
    'Path to the cassandra.yaml Jinja2 template resource.',
)
CASSANDRA_ROW_CACHE_SIZE = flags.DEFINE_string(
    'cassandra_row_cache_size',
    '0MiB',
    'Row cache size in cassandra.yaml (e.g. 0MiB, 1024MiB, 4GiB).',
)
CASSANDRA_KEY_CACHE_SIZE = flags.DEFINE_string(
    'cassandra_key_cache_size',
    '0MiB',
    'Key cache size in cassandra.yaml (default is 0MiB, which disables key'
    ' cache; e.g. 0MiB, 100MiB).',
)
CASSANDRA_DISK_ACCESS_MODE = flags.DEFINE_enum(
    'cassandra_disk_access_mode',
    None,
    ['auto', 'mmap', 'mmap_index_only', 'standard'],
    'Disk access mode in cassandra.yaml for SSTable reads.',
)
CASSANDRA_JVM_HEAP_SIZE = flags.DEFINE_string(
    'cassandra_jvm_heap_size',
    None,
    'JVM heap size (-Xms and -Xmx) in jvm-server.options (e.g. 8G, 16G,'
    ' 4096M). When unset, Cassandra auto-calculates heap size from system RAM.',
)
CASSANDRA_COMMITLOG_SYNC = flags.DEFINE_enum(
    'cassandra_commitlog_sync',
    'periodic',
    ['periodic', 'batch', 'group'],
    'CommitLog sync mode in cassandra.yaml (periodic, batch, or group).',
)
CASSANDRA_COMMITLOG_SYNC_PERIOD = flags.DEFINE_string(
    'cassandra_commitlog_sync_period',
    '10000ms',
    'CommitLog sync period in cassandra.yaml when'
    ' --cassandra_commitlog_sync=periodic (e.g. 10000ms, 100ms).',
)
CASSANDRA_COMMITLOG_SYNC_GROUP_WINDOW = flags.DEFINE_string(
    'cassandra_commitlog_sync_group_window',
    '2ms',
    'CommitLog sync group window in cassandra.yaml when'
    ' --cassandra_commitlog_sync=group (e.g. 2ms, 10ms).',
)
CASSANDRA_TRICKLE_FSYNC_INTERVAL = flags.DEFINE_string(
    'cassandra_trickle_fsync_interval',
    '10240KiB',
    'Interval between background SSTable fsyncs in cassandra.yaml (e.g.'
    ' 10240KiB, 1024KiB).',
)
CASSANDRA_KEYSPACE_TEMPLATE = (
    'cassandra/create-keyspace-cassandra-stress.cql.j2'
)
CASSANDRA_ROW_CACHE_TEMPLATE = 'cassandra/enable-row-caching.cql.j2'
CASSANDRA_VERSION = 'apache-cassandra-5.0.0'
CASSANDRA_DIR = posixpath.join(linux_packages.INSTALL_DIR, CASSANDRA_VERSION)
CASSANDRA_PID = posixpath.join(CASSANDRA_DIR, 'cassandra.pid')
CASSANDRA_OUT = posixpath.join(CASSANDRA_DIR, 'cassandra.out')
CASSANDRA_ERR = posixpath.join(CASSANDRA_DIR, 'cassandra.err')


# Number of times to attempt to start the cluster.
CLUSTER_START_TRIES = 10
CLUSTER_START_SLEEP = 30
# Time, in seconds, to sleep between node starts.
NODE_START_SLEEP = 30
STOP_TIMEOUT_SECONDS = 60
KILL_TIMEOUT_SECONDS = 10
DAEMON_PATTERN = r'org\.apache\.cassandra\.service\.CassandraDaemon'
CLEAN_SNAPSHOT_TAG = 'pkb_clean'
DEFAULT_KEYSPACE = 'keyspace1'
HINTS_DIR = posixpath.join(CASSANDRA_DIR, 'data', 'hints')
_SAFE_SNAPSHOT_TOKEN_RE = re.compile(r'[A-Za-z0-9_][A-Za-z0-9_.-]*')
# Compaction requires free disk headroom beyond the live dataset: STCS can
# temporarily duplicate up to 1.0x dataset during major compactions, whereas
# UCS and LCS bound temporary overhead to ~0.25x. When snapshots are enabled,
# hardlinks pin the original 1.0x SSTables so peak free-space demand adds 1.0x
# (2.0x free for STCS, 1.25x free for UCS/LCS).
DEFAULT_COMPACTION_HEADROOM_MULTIPLIER = 1.0
COMPACTION_HEADROOM_MULTIPLIERS = types.MappingProxyType({
    'SizeTieredCompactionStrategy': 1.0,
    'LeveledCompactionStrategy': 0.25,
    'UnifiedCompactionStrategy': 0.25,
})
MIN_SNAPSHOT_FREE_SPACE_MULTIPLIER = 2.0
_GIB = 1024**3
_DURATION_RE = re.compile(r'[1-9]\d*(ms|s|m)')
_DATA_STORAGE_RE = re.compile(r'[1-9]\d*(KiB|MiB|GiB|B)')


class _CassandraDaemonStillRunningError(errors.Error):
  """Raised while waiting for the Cassandra daemon process to exit."""


@flags.validator('cassandra_jvm_heap_size')
def _ValidateJvmHeapSize(value):
  return value is None or bool(re.fullmatch(r'[1-9]\d*[MGmg]', value))


@flags.validator('cassandra_commitlog_sync_period')
def _ValidateCommitlogSyncPeriod(value: str) -> bool:
  return bool(_DURATION_RE.fullmatch(value))


@flags.validator('cassandra_commitlog_sync_group_window')
def _ValidateCommitlogSyncGroupWindow(value: str) -> bool:
  return bool(_DURATION_RE.fullmatch(value))


@flags.validator('cassandra_trickle_fsync_interval')
def _ValidateTrickleFsyncInterval(value: str) -> bool:
  return bool(_DATA_STORAGE_RE.fullmatch(value))


def _ClearJvmHeap(
    vm: virtual_machine.BaseVirtualMachine, cassandra_conf_path: str
) -> None:
  """Removes explicit `-Xms` and `-Xmx` lines from `jvm-server.options`."""
  jvm_options_path = posixpath.join(cassandra_conf_path, 'jvm-server.options')
  vm.RemoteCommand(f"sudo sed -i '/^-Xm[sx]/d' {jvm_options_path}")


def _ConfigureJvmHeap(
    vm: virtual_machine.BaseVirtualMachine,
    cassandra_conf_path: str,
    heap_size: str,
) -> None:
  """Sets `-Xms` and `-Xmx` in `jvm-server.options` on `vm`."""
  _ClearJvmHeap(vm, cassandra_conf_path)
  jvm_options_path = posixpath.join(cassandra_conf_path, 'jvm-server.options')
  vm.RemoteCommand(
      f"printf '\\n-Xms{heap_size}\\n-Xmx{heap_size}\\n' |"
      f' sudo tee -a {jvm_options_path} >/dev/null'
  )


def CheckPrerequisites():
  """Verifies that the required resources are present.

  Raises:
    perfkitbenchmarker.data.ResourceNotFound: On missing resource.
  """
  for resource in (
      CASSANDRA_YAML_TEMPLATE_PATH.value,
      CASSANDRA_RACKDC_TEMPLATE,
  ):
    data.ResourcePath(resource)


def _Install(vm):
  """Installs Cassandra as a debian package.

  Args:
    vm: VirtualMachine. The VM to install Cassandra on.
  """
  vm.Install('openjdk')
  vm.Install('curl')
  vm.RemoteCommand(
      'curl -o /opt/pkb/cassandra.tar.gz'
      f' https://archive.apache.org/dist/cassandra/{CASSANDRA_VERSION.split("-")[-1]}/{CASSANDRA_VERSION}-bin.tar.gz'
  )
  vm.RemoteCommand('tar xzvf /opt/pkb/cassandra.tar.gz --directory /opt/pkb')


def GetCassandraVersion(vm) -> str:
  """Returns the Cassandra version installed on the VM."""
  stdout, _ = vm.RemoteCommand(f'{GetCassandraPath()} -v')
  return stdout.strip()


def YumInstall(vm):
  """Installs Cassandra on the VM."""
  _Install(vm)


def AptInstall(vm):
  """Installs Cassandra on the VM."""
  _Install(vm)


def JujuInstall(vm, vm_group_name):
  """Installs the Cassandra charm on the VM."""
  vm.JujuDeploy('cs:trusty/cassandra', vm_group_name)

  # The charm defaults to Cassandra 2.2.x, which has deprecated
  # cassandra-cli. Specify the sources to downgrade to Cassandra 2.1.x
  # to match the cassandra benchmark(s) expectations.
  sources = [
      'deb https://www.apache.org/dist/cassandra/debian 21x main',
      'ppa:openjdk-r/ppa',
      'ppa:stub/cassandra',
  ]

  keys = ['F758CE318D77295D', 'null', 'null']

  vm.JujuSet(
      'cassandra',
      [
          # Allow authentication from all units
          'authenticator=AllowAllAuthenticator',
          'install_sources="[%s]"'
          % ', '.join(["'" + x + "'" for x in sources]),
          'install_keys="[%s]"' % ', '.join(keys),
      ],
  )

  # Wait for cassandra to be installed and configured
  vm.JujuWait()

  for unit in vm.units:
    # Make sure the cassandra/conf dir is created, since we're skipping
    # the manual installation to /opt/pkb.
    remote_path = posixpath.join(CASSANDRA_DIR, 'conf')
    unit.RemoteCommand('mkdir -p %s' % remote_path)


def _RenderConfigFiles(
    vm: virtual_machine.BaseVirtualMachine,
    seed_vms: Sequence[virtual_machine.BaseVirtualMachine],
    custom_cassandra_conf: Mapping[str, Any] | None = None,
) -> None:
  """Renders `cassandra.yaml` and `cassandra-rackdc.properties` onto `vm`."""
  if not custom_cassandra_conf:
    custom_cassandra_conf = {}
  context = {
      'ip_address': vm.internal_ip,
      'data_path': posixpath.join(vm.GetScratchDir(), 'cassandra'),
      'seeds': ','.join(f'{seed_vm.internal_ip}:7000' for seed_vm in seed_vms),
      'num_cpus': vm.NumCpusForBenchmark(),
      'cluster_name': 'Test cluster',
      'datacenter': 'datacenter',
      'rack': vm.name,
      'row_cache_size': CASSANDRA_ROW_CACHE_SIZE.value,
      'key_cache_size': CASSANDRA_KEY_CACHE_SIZE.value,
      'disk_access_mode': CASSANDRA_DISK_ACCESS_MODE.value,
      'commitlog_sync': CASSANDRA_COMMITLOG_SYNC.value,
      'commitlog_sync_period': CASSANDRA_COMMITLOG_SYNC_PERIOD.value,
      'commitlog_sync_group_window': (
          CASSANDRA_COMMITLOG_SYNC_GROUP_WINDOW.value
      ),
      'trickle_fsync_interval': CASSANDRA_TRICKLE_FSYNC_INTERVAL.value,
  }
  context.update(custom_cassandra_conf)
  logging.info('cassandra yaml context: %s', context)
  cassandra_conf_path = posixpath.join(CASSANDRA_DIR, 'conf')
  templates = (
      (CASSANDRA_YAML_TEMPLATE_PATH.value, 'cassandra.yaml'),
      (CASSANDRA_RACKDC_TEMPLATE, 'cassandra-rackdc.properties'),
  )
  for template, target_filename in templates:
    local_path = data.ResourcePath(template)
    remote_path = posixpath.join('~', target_filename)
    dest_path = posixpath.join(cassandra_conf_path, target_filename)
    vm.RenderTemplate(local_path, remote_path, context=context)
    vm.RemoteCommand(f'sudo cp {remote_path} {dest_path}')


def Configure(
    vm: virtual_machine.BaseVirtualMachine,
    seed_vms: Sequence[virtual_machine.BaseVirtualMachine],
    custom_cassandra_conf: Mapping[str, Any] | None = None,
) -> None:
  """Configure Cassandra on `vm`.

  Args:
    vm: The VM to configure.
    seed_vms: The seed virtual machine(s).
    custom_cassandra_conf: Custom configurations for Cassandra.
  """
  _RenderConfigFiles(vm, seed_vms, custom_cassandra_conf)
  cassandra_conf_path = posixpath.join(CASSANDRA_DIR, 'conf')
  if CASSANDRA_JVM_HEAP_SIZE.value:
    _ConfigureJvmHeap(vm, cassandra_conf_path, CASSANDRA_JVM_HEAP_SIZE.value)
  vm.RemoteCommand(f'mkdir {vm.GetScratchDir()}/cassandra')
  vm.RemoteCommand(f'sudo chmod -R 755 {vm.GetScratchDir()}/cassandra')
  _SetupPy311(vm)


def Reconfigure(
    vm: virtual_machine.BaseVirtualMachine,
    seed_vms: Sequence[virtual_machine.BaseVirtualMachine],
    custom_cassandra_conf: Mapping[str, Any] | None = None,
) -> None:
  """Updates Cassandra config and JVM heap files without wiping data.

  Args:
    vm: The VM to reconfigure.
    seed_vms: The seed virtual machine(s).
    custom_cassandra_conf: Custom configurations for Cassandra.
  """
  _RenderConfigFiles(vm, seed_vms, custom_cassandra_conf)
  cassandra_conf_path = posixpath.join(CASSANDRA_DIR, 'conf')
  if CASSANDRA_JVM_HEAP_SIZE.value:
    _ConfigureJvmHeap(vm, cassandra_conf_path, CASSANDRA_JVM_HEAP_SIZE.value)
  else:
    _ClearJvmHeap(vm, cassandra_conf_path)


def _SetupPy311(vm):
  """Setup Python 3.11 on a VM.

  CQL has known issues with Python 3.12. Using Python 3.11 for cassandra
  benchmark. CQL fails with error :
  "unsupported version of Python, required 3.6-3.11 but found 3.12"

  Args:
    vm: The target vm.
  """
  vm.RemoteCommand('sudo apt update')
  vm.RemoteCommand('sudo apt install software-properties-common -y')
  vm.RemoteCommand('sudo add-apt-repository ppa:deadsnakes/ppa -y')
  vm.RemoteCommand(
      'sudo apt install python3.11 python3.11-dev python3.11-venv -y'
  )
  vm.RemoteCommand('python3.11 -m venv ~/cqlsh_venv')
  vm.RemoteCommand('~/cqlsh_venv/bin/pip install cassandra-driver')


def Start(vm):
  """Start Cassandra on a VM.

  Args:
    vm: The target vm. Should already be configured via 'Configure'.
  """
  vm.RemoteCommand(f'{GetCassandraPath()} -p {CASSANDRA_PID}')


def CreateKeyspace(
    vm,
    replication_factor,
    is_row_cache_enabled,
    compaction_strategy,
):
  """Create a keyspace on a VM."""
  RunCql(
      vm,
      CASSANDRA_KEYSPACE_TEMPLATE,
      replication_factor,
      compaction_strategy,
  )
  if is_row_cache_enabled:
    RunCql(
        vm,
        CASSANDRA_ROW_CACHE_TEMPLATE,
        replication_factor,
        compaction_strategy,
    )


def RunCql(
    vm,
    template,
    replication_factor,
    compaction_strategy,
):
  """Run a CQL file on a VM."""
  cassandra_conf_path = posixpath.join(CASSANDRA_DIR, 'conf')
  template_path = data.ResourcePath(template)
  file_name = os.path.basename(os.path.splitext(template_path)[0])
  remote_path = os.path.join(
      '~',
      file_name,
  )
  vm.RenderTemplate(
      template_path,
      remote_path,
      context={
          'keyspace': 'keyspace1',
          'replication_factor': replication_factor,
          'compaction_strategy': compaction_strategy,
      },
  )
  vm.RemoteCommand(f'sudo cp {remote_path} {cassandra_conf_path}')
  vm.RemoteCommand(
      'PYTHONPATH=~/cqlsh_venv/lib/python3.11/site-packages sudo -E'
      f' ~/cqlsh_venv/bin/python {CASSANDRA_DIR}/bin/cqlsh.py -f'
      f' {cassandra_conf_path}/{file_name}'
  )


def Stop(vm):
  """Stops Cassandra on 'vm'."""
  vm.RemoteCommand('kill $(cat {})'.format(CASSANDRA_PID), ignore_failure=True)


def _CheckDaemonExited(vm: virtual_machine.BaseVirtualMachine) -> None:
  """Raises if `CassandraDaemon` is still running or `pgrep` fails."""
  stdout, stderr, retcode = vm.RemoteCommandWithReturnCode(
      f"pgrep -f '{DAEMON_PATTERN}'", ignore_failure=True
  )
  if retcode == 1:
    return
  if retcode == 0:
    pids = ' '.join(stdout.split())
    raise _CassandraDaemonStillRunningError(
        f'CassandraDaemon still running on {vm.name} (PIDs: {pids}).'
    )
  raise errors.VirtualMachine.VmStateError(
      f'Failed checking CassandraDaemon on {vm.name} (exit {retcode}): {stderr}'
  )


@vm_util.Retry(
    poll_interval=1,
    max_retries=STOP_TIMEOUT_SECONDS,
    timeout=-1,
    fuzz=0,
    log_errors=False,
    retryable_exceptions=(_CassandraDaemonStillRunningError,),
)
def _WaitForGracefulExit(vm: virtual_machine.BaseVirtualMachine) -> None:
  _CheckDaemonExited(vm)


@vm_util.Retry(
    poll_interval=1,
    max_retries=KILL_TIMEOUT_SECONDS,
    timeout=-1,
    fuzz=0,
    log_errors=False,
    retryable_exceptions=(_CassandraDaemonStillRunningError,),
)
def _WaitForForcedExit(vm: virtual_machine.BaseVirtualMachine) -> None:
  _CheckDaemonExited(vm)


def StopAndWait(vm: virtual_machine.BaseVirtualMachine) -> None:
  """Flushes memtables, stops Cassandra on `vm`, and waits for JVM exit.

  Args:
    vm: The VM running Cassandra.

  Raises:
    errors.VirtualMachine.VmStateError: If `CassandraDaemon` fails to exit.
  """
  vm.RemoteCommand(f'{GetNodetoolPath()} drain', ignore_failure=True)
  vm.RemoteCommand(
      f'if [ -f {CASSANDRA_PID} ]; then '
      f'kill "$(cat {CASSANDRA_PID})" 2>/dev/null || true; '
      'fi && '
      f"(pkill -f '{DAEMON_PATTERN}' 2>/dev/null || true)"
  )
  try:
    _WaitForGracefulExit(vm)
  except vm_util.RetryError:
    logging.warning(
        'CassandraDaemon on %s did not exit within %ds; sending SIGKILL.',
        vm.name,
        STOP_TIMEOUT_SECONDS,
    )
    vm.RemoteCommand(
        f"sudo pkill -9 -f '{DAEMON_PATTERN}'", ignore_failure=True
    )
    try:
      _WaitForForcedExit(vm)
    except vm_util.RetryError as exc:
      raise errors.VirtualMachine.VmStateError(
          f'CassandraDaemon on {vm.name} failed to exit after SIGKILL.'
      ) from exc
  vm.RemoteCommand(f'rm -f {CASSANDRA_PID}')


def IsRunning(vm):
  """Returns a boolean indicating whether Cassandra is running on 'vm'."""
  try:
    _, stderr = vm.RemoteCommand(f'{GetNodetoolPath()} status')
    if stderr:
      return False
    return True
  except errors.VirtualMachine.RemoteCommandError as ex:
    logging.warning('Exception: %s', ex)
    return False


def GetCompactionStats(vm):
  """Returns compaction stats for the given VM.

  Args:
    vm: VirtualMachine. The VM to get compaction stats from.

  Sample Output of compaction stats:
  pending tasks: 5
  - keyspace1.standard1: 5

  id  compaction type keyspace  table     completed  total      unit  progress
  c69  Compaction    keyspace1 standard1 437886277  20868111340 bytes 2.10%
  Active compaction remaining time :   0h05m33s
  """
  stdout, _ = vm.RemoteCommand(f'{GetNodetoolPath()} compactionstats')
  return stdout


def UpdateCassandraConcurrentCompactorCount(vm, concurrent_compactors_count):
  """Updates the cassandra concurrent compactor count."""
  vm.RemoteCommand(
      f'{GetNodetoolPath()} setconcurrentcompactors'
      f' {concurrent_compactors_count}'
  )


def UpdateCassandraCompactionThroughput(vm, compaction_throughput_mb_per_sec):
  """Updates the cassandra compaction throughput."""
  vm.RemoteCommand(
      f'{GetNodetoolPath()} setcompactionthroughput'
      f' {compaction_throughput_mb_per_sec}'
  )


def GetPendingTaskCountFromCompactionStats(cassandra_vms):
  """Parses the compaction stats for the given VMs and returns the pending task count.

  Args:
    cassandra_vms: List of VirtualMachine. The Cassandra VMs to get compaction
      stats from.

  Returns:
    List of int. The pending task count for each VM.
  """
  compaction_stats = background_tasks.RunThreaded(
      GetCompactionStats, cassandra_vms
  )
  pending_tasks = []
  for stats in compaction_stats:
    line = re.search(r'pending tasks:? *(\d*)', stats)
    if line:
      value = line.group(1)
      pending_tasks.append(int(value))
  return pending_tasks


def CleanNode(vm):
  """Remove Cassandra data from 'vm'.

  Args:
    vm: VirtualMachine. VM to clean.
  """
  data_path = posixpath.join(vm.GetScratchDir(), 'cassandra')
  vm.RemoteCommand('rm -rf {}'.format(data_path))


def _ValidateSnapshotToken(value: str, field_name: str) -> None:
  """Rejects snapshot tags or keyspace names with unsafe or traversal tokens."""
  if (
      not value
      or value in ('.', '..')
      or not _SAFE_SNAPSHOT_TOKEN_RE.fullmatch(value)
  ):
    raise ValueError(f'Invalid Cassandra {field_name}: {value!r}')


def GetRequiredFreeSpaceMultiplier(
    compaction_strategy: str,
    include_snapshot: bool,
) -> float:
  """Returns required free-space multiple of dataset size for compaction."""
  compaction_multiplier = COMPACTION_HEADROOM_MULTIPLIERS.get(
      compaction_strategy, DEFAULT_COMPACTION_HEADROOM_MULTIPLIER
  )
  return (
      1.0 + compaction_multiplier if include_snapshot else compaction_multiplier
  )


def FlushKeyspace(
    vm: 'linux_virtual_machine.BaseLinuxVirtualMachine',
    keyspace: str = DEFAULT_KEYSPACE,
) -> None:
  """Flushes memtables for `keyspace` to SSTables on `vm`."""
  _ValidateSnapshotToken(keyspace, 'keyspace')
  nodetool = shlex.quote(GetNodetoolPath())
  vm.RobustRemoteCommand(f'{nodetool} flush {shlex.quote(keyspace)}')


def MeasureKeyspaceAndDiskUsage(
    vm: 'linux_virtual_machine.BaseLinuxVirtualMachine',
    keyspace: str = DEFAULT_KEYSPACE,
) -> tuple[int, int, int]:
  """Returns `(dataset_bytes, used_bytes, avail_bytes)` for `keyspace` on `vm`.

  Args:
    vm: Running Cassandra server VM.
    keyspace: Keyspace directory under `<scratch>/cassandra/data/`.

  Returns:
    Tuple of `(dataset_bytes, used_bytes, avail_bytes)` in bytes.

  Raises:
    errors.Benchmarks.PrepareException: If `du`/`df` output cannot be parsed.
  """
  _ValidateSnapshotToken(keyspace, 'keyspace')
  keyspace_dir = posixpath.join(
      vm.GetScratchDir(), 'cassandra', 'data', keyspace
  )
  quoted_dir = shlex.quote(keyspace_dir)
  stdout, _ = vm.RemoteCommand(
      f'du -sb {quoted_dir} && df -B1 --output=used,avail {quoted_dir}'
  )
  lines = [line.strip() for line in stdout.splitlines() if line.strip()]
  if len(lines) < 3:
    raise errors.Benchmarks.PrepareException(
        f'Unable to determine disk usage for {keyspace_dir} on {vm.name}:'
        f' {stdout!r}'
    )
  df_fields = lines[-1].split()
  if len(df_fields) != 2:
    raise errors.Benchmarks.PrepareException(
        f'Unexpected df output for {keyspace_dir} on {vm.name}: {stdout!r}'
    )
  try:
    dataset_bytes = int(lines[0].split()[0])
    used_bytes, avail_bytes = (int(field) for field in df_fields)
  except ValueError as err:
    raise errors.Benchmarks.PrepareException(
        f'Non-integer disk usage output for {keyspace_dir} on {vm.name}:'
        f' {stdout!r}'
    ) from err
  return dataset_bytes, used_bytes, avail_bytes


def ValidateDiskHeadroom(
    vm: 'linux_virtual_machine.BaseLinuxVirtualMachine',
    dataset_bytes: int,
    used_bytes: int,
    usable_bytes: int,
    compaction_strategy: str,
    include_snapshot: bool,
    target_occupancy_percent: float | None = None,
    is_estimate: bool = False,
) -> None:
  """Verifies projected free disk space covers compaction and snapshot headroom.

  Args:
    vm: Cassandra server VM being validated.
    dataset_bytes: Live (or estimated) keyspace dataset size in bytes.
    used_bytes: Projected used filesystem bytes before any occupancy pad file.
    usable_bytes: Total non-root usable filesystem capacity (`used + avail`).
    compaction_strategy: Active Cassandra compaction strategy class name.
    include_snapshot: Whether a post-preload hardlink snapshot will be taken.
    target_occupancy_percent: Optional post-preload occupancy pad target `%`.
    is_estimate: True when `dataset_bytes` is extrapolated from a small probe.

  Raises:
    errors.Benchmarks.PrepareException: Projected free space after preload and
      optional occupancy padding is below compaction/snapshot requirements.
  """
  projected_used_bytes = used_bytes
  if target_occupancy_percent is not None:
    target_bytes = int(usable_bytes * (target_occupancy_percent / 100.0))
    projected_used_bytes = max(projected_used_bytes, target_bytes)
  projected_free_bytes = usable_bytes - projected_used_bytes
  multiplier = GetRequiredFreeSpaceMultiplier(
      compaction_strategy, include_snapshot=include_snapshot
  )
  required_free_bytes = int(multiplier * dataset_bytes)
  if projected_free_bytes < required_free_bytes:
    label = 'estimated dataset' if is_estimate else 'dataset'
    occupancy_desc = (
        f' after {target_occupancy_percent:.1f}% occupancy padding'
        if target_occupancy_percent is not None
        else ''
    )
    snapshot_desc = ' + snapshot' if include_snapshot else ''
    raise errors.Benchmarks.PrepareException(
        f'Insufficient disk headroom on {vm.name}: {label} is'
        f' {dataset_bytes / _GIB:.1f} GiB, projected free space'
        f'{occupancy_desc} is {projected_free_bytes / _GIB:.1f} GiB, but'
        f' {compaction_strategy}{snapshot_desc} requires at least'
        f' {required_free_bytes / _GIB:.1f} GiB free ({multiplier:g}x dataset).'
        ' Use UnifiedCompactionStrategy, lower'
        ' --lssd_occupancy_target_percent, disable --cassandra_create_snapshot,'
        ' or reduce --cassandra_stress_preload_num_keys.'
    )


def _CheckSnapshotDiskHeadroom(
    vm: 'linux_virtual_machine.BaseLinuxVirtualMachine',
    keyspace_dir: str,
    min_free_space_multiplier: float,
) -> None:
  """Ensures free disk space covers pinned snapshot and compaction headroom.

  Because hardlinked snapshot SSTables prevent compaction from reclaiming
  original data blocks during subsequent write-heavy `Run()` trials, peak disk
  usage reaches `1 + min_free_space_multiplier` times dataset size (e.g. `3x`
  under STCS or `2.25x` under UCS/LCS).

  Args:
    vm: Running Cassandra server VM.
    keyspace_dir: Path to the keyspace data directory on `vm`.
    min_free_space_multiplier: Required ratio of available free bytes to
      preloaded dataset bytes.

  Raises:
    errors.Benchmarks.PrepareException: Free space is below the required
      multiple of dataset size.
  """
  quoted_dir = shlex.quote(keyspace_dir)
  stdout, _ = vm.RemoteCommand(
      f'du -sb {quoted_dir} && df -B1 --output=avail {quoted_dir}'
  )
  lines = [line.strip() for line in stdout.splitlines() if line.strip()]
  if len(lines) < 2:
    raise errors.Benchmarks.PrepareException(
        f'Unable to determine disk headroom for {keyspace_dir} on {vm.name}:'
        f' {stdout!r}'
    )
  dataset_bytes = int(lines[0].split()[0])
  avail_bytes = int(lines[-1])
  required_free_bytes = int(min_free_space_multiplier * dataset_bytes)
  if avail_bytes < required_free_bytes:
    raise errors.Benchmarks.PrepareException(
        f'Insufficient disk space on {vm.name} ({keyspace_dir}) for Cassandra'
        f' snapshot: dataset is {dataset_bytes / _GIB:.1f} GiB, available free'
        f' space is {avail_bytes / _GIB:.1f} GiB, but at least'
        f' {required_free_bytes / _GIB:.1f} GiB free (>='
        f' {min_free_space_multiplier + 1:g}x dataset total capacity) is'
        ' required because snapshot hardlinks prevent compaction from'
        ' reclaiming preloaded SSTable blocks. Increase disk size or reduce'
        ' --cassandra_stress_preload_num_keys.'
    )


def CreateSnapshot(
    vm: 'linux_virtual_machine.BaseLinuxVirtualMachine',
    snapshot_tag: str = CLEAN_SNAPSHOT_TAG,
    keyspace: str = DEFAULT_KEYSPACE,
    compaction_strategy: str = 'SizeTieredCompactionStrategy',
) -> None:
  """Flushes memtables and captures a hardlink snapshot of `keyspace` on `vm`.

  Verifies free disk space headroom for `compaction_strategy` before creating
  the hardlink snapshot.

  Args:
    vm: Running Cassandra server VM.
    snapshot_tag: Snapshot directory name created under `snapshots/`.
    keyspace: Keyspace whose tables should be snapshotted.
    compaction_strategy: Cassandra compaction strategy class name used to size
      required compaction headroom.
  """
  _ValidateSnapshotToken(snapshot_tag, 'snapshot_tag')
  _ValidateSnapshotToken(keyspace, 'keyspace')
  keyspace_dir = posixpath.join(
      vm.GetScratchDir(), 'cassandra', 'data', keyspace
  )
  free_space_multiplier = GetRequiredFreeSpaceMultiplier(
      compaction_strategy, include_snapshot=True
  )
  _CheckSnapshotDiskHeadroom(
      vm, keyspace_dir, min_free_space_multiplier=free_space_multiplier
  )
  nodetool = shlex.quote(GetNodetoolPath())
  quoted_tag = shlex.quote(snapshot_tag)
  quoted_keyspace = shlex.quote(keyspace)
  vm.RemoteCommand(
      f'{nodetool} clearsnapshot -t {quoted_tag} -- {quoted_keyspace}',
      ignore_failure=True,
  )
  vm.RobustRemoteCommand(
      f'{nodetool} snapshot -t {quoted_tag} -- {quoted_keyspace}'
  )


def _GetSnapshotTableDirs(
    vm: 'linux_virtual_machine.BaseLinuxVirtualMachine',
    keyspace_dir: str,
    snapshot_tag: str,
) -> tuple[list[str], set[str]]:
  """Returns `(table_dirs, snap_dirs_present)` under `keyspace_dir` on `vm`."""
  q_keyspace = shlex.quote(keyspace_dir)
  q_snap_pattern = shlex.quote(f'*/snapshots/{snapshot_tag}')
  tables_out, _ = vm.RemoteCommand(
      f'find {q_keyspace} -mindepth 1 -maxdepth 1 -type d',
      ignore_failure=True,
  )
  table_dirs = sorted(
      line.strip() for line in tables_out.splitlines() if line.strip()
  )
  if not table_dirs:
    return [], set()
  snaps_out, _ = vm.RemoteCommand(
      f'find {q_keyspace} -mindepth 3 -maxdepth 3 -type d -path'
      f' {q_snap_pattern}',
      ignore_failure=True,
  )
  raw_snaps = {line.strip() for line in snaps_out.splitlines() if line.strip()}
  expected_snaps = {
      posixpath.join(table_dir, 'snapshots', snapshot_tag)
      for table_dir in table_dirs
  }
  return table_dirs, expected_snaps & raw_snaps


def HasSnapshot(
    vm: 'linux_virtual_machine.BaseLinuxVirtualMachine',
    snapshot_tag: str = CLEAN_SNAPSHOT_TAG,
    keyspace: str = DEFAULT_KEYSPACE,
) -> bool:
  """Returns True if every table in `keyspace` on `vm` has `snapshot_tag`.

  Args:
    vm: Cassandra server VM.
    snapshot_tag: Snapshot directory name under each table's `snapshots/` dir.
    keyspace: Keyspace to inspect.

  Returns:
    True when at least one table exists and every table has `snapshot_tag`;
    False when no table has `snapshot_tag` (or `keyspace` dir is absent).

  Raises:
    errors.VirtualMachine.VmStateError: Snapshot exists on only a subset of
      tables.
  """
  _ValidateSnapshotToken(snapshot_tag, 'snapshot_tag')
  _ValidateSnapshotToken(keyspace, 'keyspace')
  keyspace_dir = posixpath.join(
      vm.GetScratchDir(), 'cassandra', 'data', keyspace
  )
  table_dirs, present_snaps = _GetSnapshotTableDirs(
      vm, keyspace_dir, snapshot_tag
  )
  if not table_dirs or not present_snaps:
    return False
  if len(present_snaps) != len(table_dirs):
    raise errors.VirtualMachine.VmStateError(
        f'Partial snapshot {snapshot_tag!r} on {vm.name}'
        f' ({len(present_snaps)}/{len(table_dirs)} tables).'
    )
  return True


def _RestoreTableSstables(
    vm: 'linux_virtual_machine.BaseLinuxVirtualMachine',
    table_dirs: Sequence[str],
    snapshot_tag: str,
) -> None:
  """Replaces table files in `table_dirs` with `snapshot_tag` hardlinks."""
  for table_dir in table_dirs:
    q_table = shlex.quote(table_dir)
    q_snap = shlex.quote(posixpath.join(table_dir, 'snapshots', snapshot_tag))
    vm.RobustRemoteCommand(
        f'find {q_table} -maxdepth 1 -type f -delete && '
        f'find {q_snap} -maxdepth 1 -type f '
        "! -name 'manifest.json' ! -name 'schema.cql' "
        f'-exec ln -t {q_table} {{}} +'
    )


def _ClearRuntimeDirectories(
    vm: 'linux_virtual_machine.BaseLinuxVirtualMachine',
    directories: Sequence[str],
) -> None:
  """Deletes transient files inside `directories` while Cassandra is stopped."""
  for directory in directories:
    q_dir = shlex.quote(directory)
    vm.RobustRemoteCommand(
        f'test ! -d {q_dir} || find {q_dir} -mindepth 1 -delete'
    )


def RestoreSnapshot(
    vm: 'linux_virtual_machine.BaseLinuxVirtualMachine',
    snapshot_tag: str = CLEAN_SNAPSHOT_TAG,
    keyspace: str = DEFAULT_KEYSPACE,
    hints_dir: str = HINTS_DIR,
) -> None:
  """Restores `keyspace` SSTables from `snapshot_tag` while daemon is stopped.

  Verifies snapshot presence across all tables, restores SSTable hardlinks,
  clears transient runtime directories, and drops OS page caches (`DropCaches`)
  so repeated `Run()` trials start from an identical disk and cache state.
  `StopAndWait(vm)` must be called before `RestoreSnapshot(vm)`.

  Args:
    vm: Stopped Cassandra server VM.
    snapshot_tag: Snapshot directory name under each table's `snapshots/` dir.
    keyspace: Keyspace whose tables should be restored.
    hints_dir: Hinted handoff directory to clear while stopped.

  Raises:
    errors.VirtualMachine.VmStateError: `snapshot_tag` is missing on any table.
  """
  _ValidateSnapshotToken(snapshot_tag, 'snapshot_tag')
  _ValidateSnapshotToken(keyspace, 'keyspace')
  data_path = posixpath.join(vm.GetScratchDir(), 'cassandra')
  keyspace_dir = posixpath.join(data_path, 'data', keyspace)
  table_dirs, present_snaps = _GetSnapshotTableDirs(
      vm, keyspace_dir, snapshot_tag
  )
  if not table_dirs or len(present_snaps) != len(table_dirs):
    raise errors.VirtualMachine.VmStateError(
        f'Snapshot {snapshot_tag!r} missing under {keyspace_dir} on {vm.name}'
        f' ({len(present_snaps)}/{len(table_dirs)} tables).'
    )
  _RestoreTableSstables(vm, table_dirs, snapshot_tag)
  _ClearRuntimeDirectories(
      vm,
      (
          posixpath.join(data_path, 'commitlog'),
          posixpath.join(data_path, 'saved_caches'),
          hints_dir,
      ),
  )
  vm.RemoteCommand('sync')
  vm.DropCaches()


def _StartCassandraIfNotRunning(vm):
  """Starts Cassandra on 'vm' if not currently running."""
  if not IsRunning(vm):
    logging.info('Retrying starting cassandra on %s', vm)
    Start(vm)


def GetCassandraCliPath(_):
  return posixpath.join(CASSANDRA_DIR, 'bin', 'cassandra-cli')


def GetCassandraPath():
  return posixpath.join(CASSANDRA_DIR, 'bin', 'cassandra')


def GetNodetoolPath():
  return posixpath.join(CASSANDRA_DIR, 'bin', 'nodetool')


def GetCassandraStressPath(_):
  return posixpath.join(CASSANDRA_DIR, 'tools', 'bin', 'cassandra-stress')


def GetNumberOfNodesUp(vm):
  """Gets the number of VMs which are up in a Cassandra cluster.

  Args:
    vm: VirtualMachine. The VM to use to check the cluster status.

  Returns:
    int. The number of VMs which are up in a Cassandra cluster.
  """
  vms_up = vm.RemoteCommand(f'{GetNodetoolPath()} status | grep -c "^UN"')[
      0
  ].strip()
  return int(vms_up)


def GetNodetoolStatus(vms):
  for vm in vms:
    vm.RemoteCommand(f'{GetNodetoolPath()} status')


def StartCluster(seed_vm, vms):
  """Starts a Cassandra cluster.

  Starts a Cassandra cluster, first starting 'seed_vm', then remaining VMs in
  'vms'.

  Args:
    seed_vm: VirtualMachine. Machine which will function as the sole seed. It
      will be started before all other VMs.
    vms: list of VirtualMachines. VMs *other than* seed_vm which should be
      started.

  Raises:
    OSError: if cluster startup fails.
  """
  vm_count = len(vms) + 1

  # Cassandra setup
  logging.info('Starting seed VM %s', seed_vm)
  Start(seed_vm)
  logging.info('Waiting %ds for seed to start', NODE_START_SLEEP)
  time.sleep(NODE_START_SLEEP)
  for i in range(5):
    if not IsRunning(seed_vm):
      logging.warn(
          'Seed %s: Cassandra not running yet (try %d). Waiting %ds.',
          seed_vm,
          i,
          NODE_START_SLEEP,
      )
      time.sleep(NODE_START_SLEEP)
    else:
      break
  else:
    raise ValueError('Cassandra failed to start on seed.')

  if vms:
    logging.info('Starting remaining %d nodes', len(vms))
    # Start the VMs with a small pause in between each, to allow the node to
    # join.
    # Starting Cassandra nodes fails when multiple nodes attempt to join the
    # cluster concurrently.
    for i, vm in enumerate(vms):
      logging.info('Starting non-seed VM %d/%d.', i + 1, len(vms))
      Start(vm)
      time.sleep(NODE_START_SLEEP)
    logging.info('Waiting %ds for nodes to join', CLUSTER_START_SLEEP)
    time.sleep(CLUSTER_START_SLEEP)
  for i in range(CLUSTER_START_TRIES):
    vms_up = GetNumberOfNodesUp(seed_vm)
    if vms_up == vm_count:
      logging.info('All %d nodes up!', vm_count)
      break

    logging.warn(
        'Try %d: only %s of %s up. Restarting and sleeping %ds',
        i,
        vms_up,
        vm_count,
        NODE_START_SLEEP,
    )
    background_tasks.RunThreaded(_StartCassandraIfNotRunning, vms)
    time.sleep(NODE_START_SLEEP)
  else:
    raise OSError('Failed to start Cassandra cluster.')
