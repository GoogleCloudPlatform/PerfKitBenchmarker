# Copyright 2023 PerfKitBenchmarker Authors. All rights reserved.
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
"""Module containing strategies to prepare disks.

This module abstract out the disk algorithm for formatting and creating
scratch disks.
"""
import json
import logging
import threading
import time
from typing import Any
from absl import flags
from perfkitbenchmarker import background_tasks
from perfkitbenchmarker import context
from perfkitbenchmarker import disk
from perfkitbenchmarker import disk_strategies
from perfkitbenchmarker import errors
from perfkitbenchmarker import os_types
from perfkitbenchmarker.providers.gcp import gce_disk
from perfkitbenchmarker.providers.gcp import gcs
from perfkitbenchmarker.providers.gcp import util

FLAGS = flags.FLAGS

virtual_machine = Any  # pylint: disable=invalid-name


def GetCreateDiskStrategy(
    vm: 'virtual_machine.BaseVirtualMachine',  # pyrefly: ignore[missing-attribute]
    disk_spec: gce_disk.GceDiskSpec,
    disk_count: int,
) -> disk_strategies.CreateDiskStrategy:
  """Returns the correct disk strategy based on the disk spec.

  Args:
    vm: The virtual machine.
    disk_spec: The disk spec.
    disk_count: The number of disks.

  Returns:
    The correct disk strategy.
  """
  if disk_spec and disk_count > 0:
    if disk_spec.disk_type == gce_disk.HYPERDISK_ML:
      # HdML behaves more like a non-resource disk.
      return GCECreateNonResourceDiskStrategy(vm, disk_spec, disk_count)
    if disk_spec.disk_type in gce_disk.GCE_REMOTE_DISK_TYPES:
      return CreatePDDiskStrategy(vm, disk_spec, disk_count)
    elif disk_spec.disk_type == disk.LOCAL:
      return CreateLSSDDiskStrategy(vm, disk_spec, disk_count)
  return GCECreateNonResourceDiskStrategy(vm, disk_spec, disk_count)


class GCPCreateDiskStrategy(disk_strategies.CreateDiskStrategy):
  """Same as CreateDiskStrategy, but with GCP Disk spec."""

  disk_spec: gce_disk.GceDiskSpec
  disk_specs: list[gce_disk.GceDiskSpec]


class CreatePDDiskStrategy(GCPCreateDiskStrategy):
  """Contains logic to create persistence disk on GCE."""

  def __init__(self, vm: Any, disk_spec: gce_disk.GceDiskSpec, disk_count: int):
    super().__init__(vm, disk_spec, disk_count)
    self.remote_disk_groups = []
    self.setup_disk_strategy = None
    for disk_spec_id, disk_spec in enumerate(self.disk_specs):
      disks = []
      for i in range(disk_spec.num_striped_disks):
        name = _GenerateDiskNamePrefix(
            vm,
            disk_spec.multi_writer_group_name,
            disk_spec_id,
            disk_spec.multi_writer_mode,
            i,
        )
        custom_device_name = disk_spec.device_name
        if custom_device_name:
          if len(self.disk_specs) > 1 and disk_spec.num_striped_disks > 1:
            custom_device_name = f'{custom_device_name}-{disk_spec_id}-{i}'
          elif len(self.disk_specs) > 1:
            custom_device_name = f'{custom_device_name}-{disk_spec_id}'
          elif disk_spec.num_striped_disks > 1:
            custom_device_name = f'{custom_device_name}-{i}'
        data_disk = gce_disk.GceDisk(
            disk_spec,
            name,
            vm.zone,
            vm.project,
            replica_zones=disk_spec.replica_zones,
            device_name=custom_device_name,
        )
        if gce_disk.PdDriveIsNvme(vm):
          data_disk.interface = gce_disk.NVME
        else:
          data_disk.interface = gce_disk.SCSI
        vm.remote_disk_counter += 1
        disks.append(data_disk)
      self.remote_disk_groups.append(disks)

  def DiskCreatedOnVMCreation(self) -> bool:
    """Returns whether the disk is created on VM creation."""
    if (
        self.disk_spec.replica_zones
        or self.disk_spec.multi_writer_mode
        or self.disk_spec.physical_block_size
    ):
      # GCE regional disks and custom physical-block-size disks cannot use
      # create-on-create.
      return False
    return self.disk_spec.create_with_vm

  def AddMetadataToDiskResource(self):
    if not self.DiskCreatedOnVMCreation():
      return
    for disk_spec_id, disk_spec in enumerate(self.disk_specs):
      for i in range(disk_spec.num_striped_disks):
        name = _GenerateDiskNamePrefix(
            self.vm,
            disk_spec.multi_writer_group_name,
            disk_spec_id,
            disk_spec.multi_writer_mode,
            i,
        )
        cmd = util.GcloudCommand(
            self.vm, 'compute', 'disks', 'add-labels', name
        )
        cmd.flags['labels'] = util.MakeFormattedDefaultTags()
        cmd.Issue()

  def GetCreationCommand(self) -> dict[str, Any]:
    if not self.DiskCreatedOnVMCreation():
      return {}
    create_disks = []
    dic = {}
    for disk_group in self.remote_disk_groups:
      for pd_disk in disk_group:
        create_disks.append(pd_disk.GetCreateFlags())
    if create_disks:
      dic['create-disk'] = create_disks
    return dic

  def GetSetupDiskStrategy(self) -> disk_strategies.SetUpDiskStrategy:
    """Returns the SetUpDiskStrategy for the disk."""
    if self.disk_spec.multi_writer_mode:
      self.setup_disk_strategy = SetUpMultiWriterPDDiskStrategy(
          self.vm, self.disk_specs  # pyrefly: ignore[bad-argument-type]
      )
    elif self.setup_disk_strategy is None:
      self.setup_disk_strategy = SetUpPDDiskStrategy(self.vm, self.disk_specs)  # pyrefly: ignore[bad-argument-type]
    return self.setup_disk_strategy


class CreateLSSDDiskStrategy(GCPCreateDiskStrategy):
  """Contains logic to create LSSD disk on VM."""

  def DiskCreatedOnVMCreation(self) -> bool:
    """Returns whether the disk is created on VM creation."""
    return True

  def GetSetupDiskStrategy(self) -> disk_strategies.SetUpDiskStrategy:
    """Returns the SetUpDiskStrategy for the disk."""
    if self.disk_spec.num_partitions and self.disk_spec.partition_size:
      return SetUpPartitionedGceLocalDiskStrategy(self.vm, self.disk_spec)
    else:
      return SetUpGceLocalDiskStrategy(self.vm, self.disk_spec)


class GCECreateNonResourceDiskStrategy(disk_strategies.EmptyCreateDiskStrategy):
  """CreateDiskStrategy when there is no pd disks."""

  def __init__(self, vm, disk_spec, disk_count):
    super().__init__(vm, disk_spec, disk_count)
    self.disk_specs = [disk_spec]

  def DiskCreatedOnVMCreation(self) -> bool:
    # This have to be set to False due to _CreateScratchDiskFromDisks in
    # virtual_machine.py.
    return False

  def GetSetupDiskStrategy(self) -> disk_strategies.SetUpDiskStrategy:
    """Returns the SetUpDiskStrategy for the disk."""
    if not self.disk_spec:
      return disk_strategies.EmptySetupDiskStrategy(self.vm, self.disk_spec)

    if self.disk_spec.disk_type == disk.RAM:
      return disk_strategies.SetUpRamDiskStrategy(self.vm, self.disk_spec)

    elif self.disk_spec.disk_type == disk.OBJECT_STORAGE:
      return SetUpObjectStorageStrategy(self.vm, self.disk_spec)

    elif self.disk_spec.disk_type == disk.NFS:
      return GCPSetUpNFSDiskStrategy(self.vm, self.disk_spec)

    elif self.disk_spec.disk_type == disk.NETAPP_VOLUMES:
      return GCPSetUpNetAppVolumesDiskStrategy(self.vm, self.disk_spec)

    elif self.disk_spec.disk_type == disk.HYPERDISK_ML:
      return SetUpHyperdiskMLDiskStrategy(self.vm, self.disk_spec)

    elif self.disk_spec.disk_type == disk.LUSTRE:
      return GcpLustreSetupDiskStrategy(self.vm, self.disk_spec)

    return disk_strategies.EmptySetupDiskStrategy(self.vm, self.disk_spec)


class SetUpGCEResourceDiskStrategy(disk_strategies.SetUpDiskStrategy):
  """Base Strategy class to set up local ssd and pd-ssd."""

  def SetupGCELocalDisks(self):
    """Performs Linux specific setup of local disks."""
    pass


class SetUpGceLocalDiskStrategy(SetUpGCEResourceDiskStrategy):
  """Strategies to set up local disks."""

  def __init__(self, vm, disk_spec):
    super().__init__(vm, disk_spec)
    self._local_hdd_paths: list[str] | None = None

  @classmethod
  def _HasMountpoint(cls, device: dict[str, Any]) -> bool:
    """Returns True if device or any child partition/volume is mounted.

    Local HDDs have no google-local-* symlinks and appear as /dev/sd* alongside
    the boot disk, whose mountpoint is on a child partition or sub-volume rather
    than the disk itself.
    """
    if device.get('mountpoint'):
      return True
    return any(
        cls._HasMountpoint(child) for child in (device.get('children') or [])
    )

  def _GetLocalHddDevicePaths(self) -> list[str]:
    """Discovers unmounted /dev/sd* block devices on local HDD VMs."""
    stdout, _ = self.vm.RemoteCommand('lsblk -J -o NAME,TYPE,MOUNTPOINT')
    devices = json.loads(stdout).get('blockdevices', [])
    return [
        f"/dev/{dev['name']}"
        for dev in devices
        if dev.get('type') == 'disk'
        and dev['name'].startswith('sd')
        and not self._HasMountpoint(dev)
    ]

  def SetUpDisk(self):
    # disk spec is not used here.
    self.SetupGCELocalDisks()
    if (
        self.vm.machine_type
        and '-lhdd-' in self.vm.machine_type
        and self.vm.OS_TYPE not in os_types.WINDOWS_OS_TYPES
    ):
      self._local_hdd_paths = self._GetLocalHddDevicePaths()
    else:
      self._local_hdd_paths = None
    disks = []
    for _ in range(self.disk_spec.num_striped_disks):
      data_disk = self._CreateLocalDisk()
      disks.append(data_disk)
    if len(disks) == 1:
      scratch_disk = disks[0]
    else:
      scratch_disk = disk.StripedDisk(self.disk_spec, disks)
    GCEPrepareScratchDiskStrategy().PrepareScratchDisk(
        self.vm, scratch_disk, self.disk_spec
    )

    # In the event local disks are not striped together and kept as raw disks
    if self.disk_spec.num_striped_disks < self.vm.max_local_disks:
      for _ in range(
          self.vm.max_local_disks - self.disk_spec.num_striped_disks
      ):
        data_disk = self._CreateLocalDisk()
        disks.append(data_disk)
        GCEPrepareScratchDiskStrategy().PrepareScratchDisk(
            self.vm, data_disk, self.disk_spec
        )
    self.vm.SetupLocalDisks()

  def _CreateLocalDisk(self):
    device_path = None
    interface = None
    media = None
    if self._local_hdd_paths is not None:
      if self.vm.local_disk_counter >= len(self._local_hdd_paths):
        raise errors.Error('Not enough local HDD disks.')
      device_path = self._local_hdd_paths[self.vm.local_disk_counter]
      name = f'local-hdd-{self.vm.local_disk_counter}'
      interface = gce_disk.SCSI
      media = disk.HDD
    elif self.vm.ssd_interface == gce_disk.SCSI:
      name = 'local-ssd-%d' % self.vm.local_disk_counter
    elif self.vm.ssd_interface == gce_disk.NVME:
      name = f'local-nvme-ssd-{self.vm.local_disk_counter}'
    else:
      raise errors.Error('Unknown Local SSD Interface.')
    self.vm.local_disk_counter += 1
    if self.vm.local_disk_counter > self.vm.max_local_disks:
      raise errors.Error('Not enough local disks.')
    return gce_disk.GceLocalDisk(
        self.disk_spec,
        name,
        device_path=device_path,
        interface=interface,
        media=media,
    )


class SetUpPartitionedGceLocalDiskStrategy(SetUpGCEResourceDiskStrategy):
  """Strategies to set up local disks with custom partitions."""

  def SetUpDisk(self):
    self.SetupGCELocalDisks()
    while self.vm.local_disk_counter < self.vm.max_local_disks:
      if self.vm.ssd_interface == gce_disk.SCSI:
        name = 'local-ssd-%d' % self.vm.local_disk_counter
      elif self.vm.ssd_interface == gce_disk.NVME:
        name = f'local-nvme-ssd-{self.vm.local_disk_counter}'
      else:
        raise errors.Error('Unknown Local SSD Interface.')
      raw_disk = gce_disk.GceLocalDisk(self.disk_spec, name)
      self.vm.local_disk_counter += 1
      if self.vm.IsDiskFormatted(name, self.disk_spec.num_partitions):
        # Skip if already partitioned/formatted.
        continue
      partitions = self.vm.PartitionDisk(
          name,
          raw_disk.GetDevicePath(),
          raw_disk.num_partitions,
          raw_disk.partition_size,
      )
      for partition_name in partitions:
        scratch_disk = gce_disk.GceLocalDisk(self.disk_spec, partition_name)
        GCEPrepareScratchDiskStrategy().PrepareScratchDisk(
            self.vm, scratch_disk, self.disk_spec
        )


class SetUpMultiWriterPDDiskStrategy(SetUpGCEResourceDiskStrategy):
  """Strategies to Persistence disk on GCE."""

  _MULTIWRITER_DISKS = {}
  _GLOBAL_LOCK = threading.Lock()

  def __init__(self, vm, disk_specs: list[gce_disk.GceDiskSpec]):
    if vm.OS_TYPE in os_types.LINUX_OS_TYPES:
      raise errors.Error(
          'MultiWriter disk(s) configuration is currently not supported for'
          ' Linux vm.'
      )

    super().__init__(vm, disk_specs[0])
    self.disk_specs = disk_specs
    self.scratch_disks = []

  def SetUpDisk(self):
    self._GLOBAL_LOCK.acquire()
    create_and_setup_disk = False
    self.scratch_disks = self.vm.create_disk_strategy.remote_disk_groups[0]
    for scratch_disk in self.scratch_disks:
      if scratch_disk.name not in self._MULTIWRITER_DISKS:
        create_and_setup_disk = True
        scratch_disk.Create()
        self._MULTIWRITER_DISKS[scratch_disk.name] = True

      scratch_disk.Attach(self.vm)

    if create_and_setup_disk:
      GCEPrepareScratchDiskStrategy().PrepareScratchDisk(
          self.vm, self.scratch_disks[0], self.disk_specs[0]
      )

    # Add scratch disk to the vm.scratch_disks list
    for scratch_disk in self.scratch_disks:
      # Add scratch_disk to vm.scratch_disks list
      if (scratch_disk not in self.vm.scratch_disks):
        self.vm.scratch_disks.append(scratch_disk)

    self._GLOBAL_LOCK.release()


class SetUpPDDiskStrategy(SetUpGCEResourceDiskStrategy):
  """Strategies to Persistance disk on GCE."""

  def __init__(self, vm, disk_specs: list[gce_disk.GceDiskSpec]):
    super().__init__(vm, disk_specs[0])
    self.disk_specs = disk_specs
    self.scratch_disks = []
    self.time_to_visible = None

  def SetUpDisk(self):
    # disk spec is not used here.
    create_tasks = []
    scratch_disks = []
    for disk_spec_id, disk_spec in enumerate(self.disk_specs):
      disk_group = self.vm.create_disk_strategy.remote_disk_groups[disk_spec_id]
      if len(disk_group) > 1:
        # If the disk_spec called for a striped disk, create one.
        scratch_disk = gce_disk.GceStripedDisk(disk_spec, disk_group)
      else:
        scratch_disk = disk_group[0]
      scratch_disks.append((scratch_disk, disk_spec))
      if not self.vm.create_disk_strategy.DiskCreatedOnVMCreation():
        create_tasks.append((scratch_disk.Create, (), {}))
    background_tasks.RunParallelThreads(create_tasks, max_concurrency=200)
    self.scratch_disks = [scratch_disk for scratch_disk, _ in scratch_disks]
    self.AttachDisks()
    for scratch_disk, disk_spec in scratch_disks:
      GCEPrepareScratchDiskStrategy().PrepareScratchDisk(
          self.vm, scratch_disk, disk_spec
      )

  def AttachDisks(self):
    attach_tasks = []
    start_time = time.time()
    if (
        self.vm.create_disk_strategy.DiskCreatedOnVMCreation()
        or not self.scratch_disks
    ):
      return
    attach_tasks.append(
        (self.WaitForRemoteDisksToVisibleFromVm, [start_time], {})
    )
    for scratch_disk in self.scratch_disks:
      attach_tasks.append((scratch_disk.Attach, [self.vm], {}))
    return_from_threads = background_tasks.RunParallelThreads(
        attach_tasks, max_concurrency=200
    )
    self.time_to_visible = return_from_threads[0]


class SetUpObjectStorageStrategy(disk_strategies.SetUpDiskStrategy):
  """Strategies to set up ram disks."""

  # Performance tuning -
  # https://cloud.google.com/storage/docs/cloud-storage-fuse/performance#compute-engine
  DEFAULT_MOUNT_OPTIONS = [
      'allow_other',
      '--dir-mode=777',
      '--file-mode=777',
      '--implicit-dirs',
      '--rename-dir-limit=200000',
      '--write-global-max-blocks=-1',
  ]
  FILE_CACHE_OPTIONS = [
      '--cache-dir=/tmp/gcsfuse-cache-path',
      '--file-cache-max-size-mb=-1',
      '--file-cache-cache-file-for-range-read=true',
  ]
  # Bypass TTL expiration and cache metadata indefinitely.
  ENABLE_METADATA_CACHE_OPTIONS = [
      '--metadata-cache-ttl-secs=-1',
  ]
  DISABLE_METADATA_CACHE_OPTIONS = [
      '--metadata-cache-ttl-secs=0',
      '--stat-cache-max-size-mb=0',
      '--metadata-cache-negative-ttl-secs=0',
      '--kernel-list-cache-ttl-secs=0',
  ]

  def SetUpDiskOnLinux(self):
    """Performs Linux specific setup of GCS bucket and optional GCSFuse."""
    target = self.disk_spec.mount_point
    bucket_name = (
        FLAGS.object_storage_fuse_bucket_name or f'gcsfuse-{FLAGS.run_uri}'
    )
    gcs_spec = gcs.GoogleCloudStorageBucketSpec(
        mount_point=target,
        bucket_name=bucket_name,
        region=util.GetRegionFromZone(self.vm.zone),
        zone=self.vm.zone,
        hierarchical_name_space=True,
        uniform_bucket_level_access=True,
    )
    gcs_client = gcs.GoogleCloudStorageBucket(gcs_spec)
    if not FLAGS.object_storage_fuse_bucket_name:
      gcs_client.Create()
    self.vm.scratch_disks.append(gcs_client)

    if FLAGS.object_storage_use_fuse:
      self._MountGcsFuse(bucket_name, target)

  def _MountGcsFuse(self, bucket_name: str, target: str) -> None:
    """Installs and mounts GCSFuse on the VM."""
    self.vm.Install('gcsfuse')
    self.vm.RemoteCommand(
        f'sudo mkdir -p {target} && sudo chmod a+w {target} && '
        'sudo mkdir -p /tmp/logs && sudo chmod a+w /tmp/logs'
    )

    all_mount_options = (
        self.DEFAULT_MOUNT_OPTIONS
        + FLAGS.mount_options
    )
    if FLAGS.gcs_fuse_enable_metadata_cache:
      all_mount_options += self.ENABLE_METADATA_CACHE_OPTIONS
    else:
      all_mount_options += self.DISABLE_METADATA_CACHE_OPTIONS
    if FLAGS.gcs_fuse_enable_file_cache:
      all_mount_options += self.FILE_CACHE_OPTIONS
    if FLAGS.object_storage_fuse_log_trace:
      all_mount_options += [
          '--log-severity=trace',
          '--log-file=/tmp/logs/gcsfuse.log',
      ]
    opts = ' '.join(all_mount_options)
    self.vm.RemoteCommand(f'sudo gcsfuse -o {opts} {bucket_name} {target}')
    # Increase kernel read-ahead size and FUSE background queue limits
    self.vm.RemoteCommand(
        'echo 32768 | sudo tee /sys/class/bdi/0:$(stat -c "%d"'
        f' {target})/read_ahead_kb; '
        'for dir in /sys/fs/fuse/connections/*; do '
        '  echo 1024 | sudo tee "$dir/max_background" > /dev/null; '
        '  echo 1024 | sudo tee "$dir/congestion_threshold" > /dev/null; '
        'done'
    )


class SetUpHyperdiskMLDiskStrategy(SetUpGCEResourceDiskStrategy):
  """Strategies to set up Hyperdisk ML disks."""

  _CLASS_LOCK = threading.Lock()

  def SetUpDiskOnLinux(self):
    """Performs Linux specific setup of HdML disks."""
    hdml_disk = getattr(context.GetThreadBenchmarkSpec(), 'multi_attach_disk')
    should_format = False
    should_mount = False

    self._CLASS_LOCK.acquire()
    if not hdml_disk.writer_vm:
      hdml_disk.AttachWriter(self.vm)
      should_format = True
      should_mount = True
    else:
      hdml_disk.AddFutureReader(self.vm)
    self._CLASS_LOCK.release()

    if should_format:
      self.vm.FormatDisk(hdml_disk.GetDevicePath(), self.disk_spec.disk_type)
    if should_mount:
      self.vm.MountDisk(
          hdml_disk.GetDevicePath(),
          self.disk_spec.mount_point,
          self.disk_spec.disk_type,
          hdml_disk.mount_options,
          hdml_disk.fstab_options,
      )

    self.vm.scratch_disks.append(hdml_disk)


class GCEPrepareScratchDiskStrategy(disk_strategies.PrepareScratchDiskStrategy):
  """Strategies to prepare scratch disk on GCE."""

  def GetLocalSSDNames(self):
    # C3 and C4 VMs have local SSDs with names nvme_card0'
    return ['Google EphemeralDisk', 'nvme_card', 'nvme_card?', 'nvme_card??']


def _GenerateDiskNamePrefix(
    vm: 'virtual_machine. BaseVirtualMachine',  # pyrefly: ignore[missing-attribute]
    group_name: str,
    disk_spec_id: int,
    is_multiwriter: bool,
    index: int,
) -> str:
  """Generates a deterministic disk name given disk_spec_id and index."""
  if is_multiwriter:
    # if group_name is not specified, use the vm_group name
    if not group_name:
      group_name = vm.vm_group
    return f'pkb-{FLAGS.run_uri}-multiwriter-{group_name}-{index}'
  return f'{vm.name}-data-{disk_spec_id}-{index}'


class GcpLustreSetupDiskStrategy(disk_strategies.SetUpLustreDiskStrategy):
  """Strategies to set up Lustre."""

  def SetUpDiskOnLinux(self):
    """Performs Linux specific setup of Lustre disk."""
    # https://docs.cloud.google.com/managed-lustre/docs/connect-from-compute-engine#ubuntu-24.04-lts_1
    cmd = (
        'curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg |'
        ' sudo gpg --dearmor --yes -o /usr/share/keyrings/google-cloud.gpg && '
        'curl -fsSL https://us-apt.pkg.dev/doc/repo-signing-key.gpg | sudo gpg'
        ' --dearmor --yes -o /usr/share/keyrings/lustre-client.gpg && '
        'echo "deb [signed-by=/usr/share/keyrings/google-cloud.gpg]'
        ' http://packages.cloud.google.com/apt'
        ' apt-transport-artifact-registry-stable main" | sudo tee'
        ' /etc/apt/sources.list.d/artifact-registry.list && '
        'sudo apt-get update && sudo apt-get install -y'
        ' apt-transport-artifact-registry && '
        'echo "deb [signed-by=/usr/share/keyrings/lustre-client.gpg]'
        ' ar+https://us-apt.pkg.dev/projects/lustre-client-binaries'
        ' lustre-client-ubuntu-noble main" | sudo tee -a'
        ' /etc/apt/sources.list.d/artifact-registry.list && '
        'sudo apt-get update'
    )
    self.vm.RemoteCommand(cmd)
    self.vm.InstallPackages(
        'lustre-client-modules-$(uname -r)/lustre-client-ubuntu-noble'
    )
    self.vm.InstallPackages('lustre-client-utils/lustre-client-ubuntu-noble')
    self.vm.RemoteCommand('sudo modprobe lustre')
    super().SetUpDiskOnLinux()


class GCPSetUpNFSDiskStrategy(disk_strategies.SetUpNFSDiskStrategy):
  """Strategies to set up NFS disks on GCP."""

  def SetUpDiskOnLinux(self):
    """Performs Linux specific setup of NFS disk."""
    start_time = time.time()
    super().SetUpDiskOnLinux()
    self.nfs_service.time_to_mount = time.time() - start_time
    self.vm.RemoteCommand(
        'echo 20480 | sudo tee /sys/class/bdi/0:$(stat -c "%d"'
        f' {self.disk_spec.mount_point})/read_ahead_kb'
    )


class GCPSetUpNetAppVolumesDiskStrategy(
    disk_strategies.SetUpNetAppDiskStrategy
):
  """Strategies to set up NetApp Volumes disks on GCP.

  Applies the Google Cloud NetApp Volumes Linux NFS client recommendations:
  https://docs.cloud.google.com/netapp/volumes/docs/connect-clients/optimize-linux-nfs-clients
  """

  # Read-ahead of 15 * rsize for sequential reads:
  # https://docs.cloud.google.com/netapp/volumes/docs/connect-clients/linux-nfs-read-ahead
  _READ_AHEAD_RSIZE_MULTIPLIER = 15
  # NetApp Volumes supports 180 NFSv4.1 session slots; the Linux default of 64
  # caps outstanding operations per client regardless of nconnect:
  # https://docs.cloud.google.com/netapp/volumes/docs/connect-clients/linux-nfs-concurrency
  _NFSV4_MAX_SESSION_SLOTS = 180
  _MAX_SESSION_SLOTS_PARAM = '/sys/module/nfs/parameters/max_session_slots'

  def _ConfigureClientBeforeMount(self, netapp_disk: disk.NetAppDisk):
    if not (
        netapp_disk.nfs_version and netapp_disk.nfs_version.startswith('4')
    ):
      return
    # Session slots are negotiated when the mount creates the NFSv4.1 session,
    # so this must happen before the mount. The modprobe option covers a
    # not-yet-loaded nfs module; the sysfs write covers a loaded one.
    self.vm.RemoteCommand(
        'echo "options nfs'
        f' max_session_slots={self._NFSV4_MAX_SESSION_SLOTS}" | sudo tee'
        ' /etc/modprobe.d/nfsclient.conf > /dev/null; if [ -e'
        f' {self._MAX_SESSION_SLOTS_PARAM} ]; then echo'
        f' {self._NFSV4_MAX_SESSION_SLOTS} | sudo tee'
        f' {self._MAX_SESSION_SLOTS_PARAM} > /dev/null; fi'
    )

  def _ConfigureClientAfterMount(self, netapp_disk: disk.NetAppDisk):
    read_ahead_kb = (
        self._READ_AHEAD_RSIZE_MULTIPLIER * netapp_disk.nfs_rsize // 1024
    )
    read_ahead_path = (
        f'/sys/class/bdi/0:$(stat -c "%d" {self.disk_spec.mount_point})'
        '/read_ahead_kb'
    )
    default_read_ahead_kb, _ = self.vm.RemoteCommand(f'cat {read_ahead_path}')
    session_slots, _ = self.vm.RemoteCommand(
        f'cat {self._MAX_SESSION_SLOTS_PARAM} 2>/dev/null || echo n/a'
    )
    logging.info(
        'Default read_ahead_kb for %s on %s is %s; setting it to %s'
        ' (%s * rsize %s). nfs max_session_slots=%s.',
        self.disk_spec.mount_point,
        self.vm.name,
        default_read_ahead_kb.strip(),
        read_ahead_kb,
        self._READ_AHEAD_RSIZE_MULTIPLIER,
        netapp_disk.nfs_rsize,
        session_slots.strip(),
    )
    self.vm.RemoteCommand(f'echo {read_ahead_kb} | sudo tee {read_ahead_path}')
