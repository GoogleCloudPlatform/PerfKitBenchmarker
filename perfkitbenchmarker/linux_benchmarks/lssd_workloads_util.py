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
"""Utility functions for VM local SSD (LSSD) preconditioning and setup."""

from collections.abc import Sequence
import functools
import logging
import math
import posixpath
import shlex
from absl import flags
from perfkitbenchmarker import background_tasks
from perfkitbenchmarker import errors
from perfkitbenchmarker import linux_virtual_machine

FLAGS = flags.FLAGS

OCCUPANCY_PAD_FILENAME = 'lssd_occupancy_pad.bin'
_OCCUPANCY_FIO_BLOCK_SIZE_BYTES = 1024 * 1024
_GIB = 1024**3

LSSD_WORKLOAD_PRECONDITION_DISK = flags.DEFINE_bool(
    'lssd_workload_precondition_disk',
    False,
    'Whether to precondition the LSSD disk on a VM using FIO and format it.',
)

LSSD_OCCUPANCY_TARGET_PERCENT = flags.DEFINE_float(
    'lssd_occupancy_target_percent',
    None,
    'Optional target filesystem occupancy percentage (e.g. 80.0 for 80%) on '
    'each server scratch LSSD after workload preload. When set, writes a '
    'static random FIO pad file to fill the remaining gap up to the target '
    'percentage without altering the live dataset.',
)


@flags.validator('lssd_occupancy_target_percent')
def _ValidateOccupancyTargetPercent(value: float | None) -> bool:
  return value is None or (math.isfinite(value) and 0 < value < 100)


def PreconditionDisk(
    vm: linux_virtual_machine.BaseLinuxVirtualMachine,
) -> None:
  """Preconditions the LSSD disk on a VM using FIO.

  Args:
    vm: The virtual machine instance.
  """

  disk = vm.scratch_disks[0]
  device_path = disk.GetDevicePath()

  logging.info('Prefilling disk with FIO...')

  # Unmount the disk before running blkdiscard to avoid "Device or resource
  # busy" error. When --num_striped_disks is smaller than the VM's attached
  # local SSD count (e.g. 1 on a 4-LSSD c4a VM), PKB mounts each remaining
  # local SSD on top of the same mount_point, so peel off all stacked mounts
  # before discarding blocks.
  logging.info('Unmounting disk for raw FIO prefill...')
  if disk.mount_point:
    quoted_mount_point = shlex.quote(disk.mount_point)
    while True:
      _, _, retcode = vm.RemoteCommandWithReturnCode(
          f'sudo mountpoint -q {quoted_mount_point}',
          ignore_failure=True,
      )
      if retcode != 0:
        break
      vm.RemoteCommand(f'sudo umount -l {quoted_mount_point}')
  quoted_device_path = shlex.quote(device_path)
  vm.RemoteCommand(f'sudo umount -l {quoted_device_path}', ignore_failure=True)

  logging.info('Discarding blocks on disk %s...', device_path)
  vm.RemoteCommand(f'sudo blkdiscard -f {device_path}')

  fio_cmd = (
      'sudo fio --ioengine=libaio --direct=1 --rw=write --bs=1M '
      '--iodepth=64 --size=100% --group_reporting '
      f'--name=precondition --filename={device_path}'
  )
  logging.info('Running FIO command: %s', fio_cmd)
  stdout, stderr = vm.RobustRemoteCommand(fio_cmd)
  logging.info('FIO Prefill Summary:\n%s', stdout)
  if stderr:
    logging.warning('FIO Prefill Warnings/Errors:\n%s', stderr)


def CreateFileSystemAndMount(
    vm: linux_virtual_machine.BaseLinuxVirtualMachine,
    fs_type: str = 'xfs',
) -> None:
  """Creates a filesystem on the LSSD disk and mounts it.

  Args:
    vm: The virtual machine instance.
    fs_type: The filesystem type (e.g. 'xfs' or 'ext4').
  """
  disk = vm.scratch_disks[0]
  device_path = disk.GetDevicePath()

  logging.info(
      'Formatting disk %s with filesystem type %s with nodiscard',
      device_path,
      fs_type,
  )
  if fs_type == 'xfs':
    # -K in mkfs.xfs means do not discard blocks at mkfs time
    vm.RemoteCommand(f'sudo mkfs.xfs -f -K {device_path}')
  elif fs_type == 'ext4':
    # nodiscard in mke2fs is done via -E nodiscard
    vm.RemoteCommand(
        'sudo mke2fs -F -E lazy_itable_init=0,nodiscard -O '
        f'^has_journal -t ext4 -b 4096 {device_path}'
    )
  else:
    raise ValueError(f'Unsupported filesystem type: {fs_type}')

  logging.info('Remounting disk')
  vm.MountDisk(device_path, disk.mount_point)


def _PreconditionServerDisk(
    vm: linux_virtual_machine.BaseLinuxVirtualMachine,
) -> None:
  """Preconditions and remounts the scratch disk on a server VM."""
  vm.InstallPackages('fio')
  PreconditionDisk(vm)
  CreateFileSystemAndMount(vm, fs_type=FLAGS.disk_fs_type)


def PreconditionServerDisksIfEnabled(
    vms: Sequence[linux_virtual_machine.BaseLinuxVirtualMachine],
) -> None:
  """Preconditions and remounts scratch disks on server VMs if enabled."""
  if LSSD_WORKLOAD_PRECONDITION_DISK.value:
    logging.info('Preconditioning scratch disks on server VMs.')
    background_tasks.RunThreaded(_PreconditionServerDisk, vms)


def _FillDiskToOccupancy(
    vm: linux_virtual_machine.BaseLinuxVirtualMachine,
    target_percent: float,
) -> None:
  """Writes a static random FIO pad file to reach `target_percent` occupancy.

  Removes any existing pad file first so repeated invocations are idempotent,
  measures usable non-root filesystem capacity (`used + avail`) via `df`, and
  writes the remaining gap (aligned down to 1 MiB) using direct sequential FIO
  writes so the underlying Local SSD operates at `target_percent` occupancy
  without modifying the workload's live dataset.

  Args:
    vm: The server virtual machine instance.
    target_percent: Desired usable filesystem occupancy percentage in
      `(0, 100)`.

  Raises:
    errors.Benchmarks.PrepareException: If filesystem usage cannot be parsed.
  """
  disk = vm.scratch_disks[0]
  mount_point = disk.mount_point
  assert mount_point, f'Scratch disk on {vm.name} has no mount_point.'
  pad_path = posixpath.join(mount_point, OCCUPANCY_PAD_FILENAME)
  quoted_pad_path = shlex.quote(pad_path)
  quoted_mount = shlex.quote(mount_point)

  vm.RemoteCommand(f'sudo rm -f {quoted_pad_path}')
  stdout, _ = vm.RemoteCommand(
      f'df -B1 --output=used,avail {quoted_mount}'
  )
  lines = [line.strip() for line in stdout.splitlines() if line.strip()]
  if len(lines) < 2:
    raise errors.Benchmarks.PrepareException(
        f'Unable to determine filesystem usage for {mount_point} on {vm.name}:'
        f' {stdout!r}'
    )
  fields = lines[-1].split()
  if len(fields) != 2:
    raise errors.Benchmarks.PrepareException(
        f'Unexpected df output for {mount_point} on {vm.name}: {stdout!r}'
    )
  try:
    used_bytes, avail_bytes = (int(field) for field in fields)
  except ValueError as err:
    raise errors.Benchmarks.PrepareException(
        f'Non-integer df output for {mount_point} on {vm.name}: {stdout!r}'
    ) from err

  usable_bytes = used_bytes + avail_bytes
  target_bytes = int(usable_bytes * (target_percent / 100.0))
  needed_bytes = target_bytes - used_bytes
  if needed_bytes < _OCCUPANCY_FIO_BLOCK_SIZE_BYTES:
    current_percent = (
        (used_bytes / usable_bytes * 100.0) if usable_bytes else 0.0
    )
    logging.info(
        'Scratch disk %s on %s is already at %.1f%% occupancy (target %.1f%%);'
        ' skipping occupancy pad file.',
        mount_point,
        vm.name,
        current_percent,
        target_percent,
    )
    return

  pad_bytes = (
      needed_bytes // _OCCUPANCY_FIO_BLOCK_SIZE_BYTES
  ) * _OCCUPANCY_FIO_BLOCK_SIZE_BYTES

  vm.InstallPackages('fio')
  fio_cmd = (
      'sudo fio --ioengine=libaio --direct=1 --rw=write --bs=1M '
      f'--iodepth=64 --randrepeat=0 --size={pad_bytes} --group_reporting '
      f'--name=occupancy_pad --filename={quoted_pad_path}'
  )
  logging.info(
      'Writing %.1f GiB occupancy pad file on %s (%s) to reach %.1f%%'
      ' occupancy.',
      pad_bytes / _GIB,
      vm.name,
      pad_path,
      target_percent,
  )
  stdout, stderr = vm.RobustRemoteCommand(fio_cmd)
  logging.info('FIO Occupancy Pad Summary on %s:\n%s', vm.name, stdout)
  if stderr:
    logging.warning(
        'FIO Occupancy Pad Warnings/Errors on %s:\n%s', vm.name, stderr
    )


def FillServerDisksToOccupancyIfEnabled(
    vms: Sequence[linux_virtual_machine.BaseLinuxVirtualMachine],
) -> None:
  """Fills server scratch disks to `--lssd_occupancy_target_percent`."""
  target_percent = LSSD_OCCUPANCY_TARGET_PERCENT.value
  if target_percent is not None:
    logging.info(
        'Filling scratch disks to %.1f%% occupancy across %d server VMs.',
        target_percent,
        len(vms),
    )
    background_tasks.RunThreaded(
        functools.partial(_FillDiskToOccupancy, target_percent=target_percent),
        vms,
    )


def _CleanOccupancyPad(
    vm: linux_virtual_machine.BaseLinuxVirtualMachine,
) -> None:
  """Deletes the static occupancy pad file on `vm` if present."""
  mount_point = vm.scratch_disks[0].mount_point
  if mount_point:
    pad_path = posixpath.join(mount_point, OCCUPANCY_PAD_FILENAME)
    vm.RemoteCommand(f'sudo rm -f {shlex.quote(pad_path)}', ignore_failure=True)


def CleanOccupancyPadIfEnabled(
    vms: Sequence[linux_virtual_machine.BaseLinuxVirtualMachine],
) -> None:
  """Removes static occupancy pad files on server VMs when padding is enabled."""
  if LSSD_OCCUPANCY_TARGET_PERCENT.value is not None:
    background_tasks.RunThreaded(_CleanOccupancyPad, vms)

