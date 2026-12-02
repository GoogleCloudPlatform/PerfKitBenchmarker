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

"""Module containing hugepage allocation, dpdk installation, and nic binding to dpdk driver."""

import logging
import re
from absl import flags
from perfkitbenchmarker import errors

_DPDK_INSTALL_PLATFORM = flags.DEFINE_string(
    'dpdk_install_platform',
    'native',
    'DPDK install platform. Default is native.',
)

DPDK_GIT_REPO = 'https://github.com/DPDK/dpdk.git'
DPDK_GIT_REPO_TAG = 'v26.03'
DPDK_AZURE_PATCH = 'dpdk/dpdk_azure.patch'


def _Install(vm):
  """Install DPDK after installing dependencies and applying patches."""
  vm.Install('pip')
  vm.RobustRemoteCommand(f'git clone {DPDK_GIT_REPO}')
  vm.RobustRemoteCommand(f'cd dpdk && git checkout {DPDK_GIT_REPO_TAG}')
  if vm.CLOUD == 'Azure':
    vm.PushDataFile('dpdk_azure.patch', DPDK_AZURE_PATCH)
    vm.RemoteCommand('cd dpdk && patch -l -p1 < dpdk_azure.patch')

  # Installs DPDK.
  vm.RobustRemoteCommand(
      'cd dpdk && sudo env PATH=$PATH:/usr/local/bin meson setup'
      ' -Dexamples=l3fwd,l2fwd -Dmax_lcores=256'
      f' -Dplatform={_DPDK_INSTALL_PLATFORM.value} build'
  )
  vm.RemoteCommand(
      'cd dpdk && yes | sudo env PATH=$PATH:/usr/local/bin ninja install -C'
      ' build && sudo ldconfig'
  )
  if vm.CLOUD != 'Azure':
    _InsertVFIO(vm)
  _AllocateHugePages(vm)
  _BindNICToDPDKDriver(vm)
  vm.has_dpdk = True


def AptInstall(vm):
  """Install DPDK using apt. Tested on Ubuntu20."""
  vm.InstallPackages(
      'build-essential ninja-build meson git pciutils pkg-config'
      ' python3-pyelftools libnuma-dev'
  )
  if vm.CLOUD == 'Azure':
    vm.InstallPackages('driverctl ibverbs-providers libibverbs-dev')
  _Install(vm)


def YumInstall(vm):
  """Install DPDK using yum. Tested on Amazonlinux2023."""
  vm.Install('pip')
  vm.InstallPackages('git kernel-devel kernel-headers libatomic numactl-devel')
  vm.RemoteCommand('sudo pip3 install meson ninja pyelftools')
  _Install(vm)


def _InsertVFIO(vm):
  # Insert vfio-pci kernel module
  vm.RemoteCommand('sudo modprobe vfio-pci')
  # Disable IOMMU for VFIO
  vm.RemoteCommand(
      'echo 1 | sudo tee /sys/module/vfio/parameters/enable_unsafe_noiommu_mode'
  )


# TODO(user): Make generic in linux VM
def _AllocateHugePages(vm):
  """Allocates Huge Pages required for DPDK.

  Args:
    vm: The VM on which to install DPDK.
  """
  # Hugepage Allocation
  vm.RemoteCommand('sudo mkdir /mnt/huge')
  vm.RemoteCommand('sudo mount -t hugetlbfs -o pagesize=1G none /mnt/huge')
  if vm.numa_node_count == 1:
    vm.RemoteCommand(
        'echo 2048 | sudo tee'
        ' /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages'
    )
    vm.RemoteCommand(
        'echo 4 | sudo tee'
        ' /sys/kernel/mm/hugepages/hugepages-1048576kB/nr_hugepages'
    )
  else:
    # Azure multi-NUMA shapes (e.g. 6-NUMA Standard_E372is_v7) need >=2GB per
    # NUMA node for multi-queue Pktgen mempools on socket 0.
    min_1g_pages = 2 if vm.CLOUD == 'Azure' else 1
    for numa_node_num in range(vm.numa_node_count):
      vm.RemoteCommand(
          f'echo {int(2048/vm.numa_node_count)} | sudo tee'
          f' /sys/devices/system/node/node{numa_node_num}/hugepages/hugepages-2048kB/nr_hugepages'
      )
      vm.RemoteCommand(
          f'echo {max(min_1g_pages, int(4/vm.numa_node_count))} | sudo tee'
          f' /sys/devices/system/node/node{numa_node_num}/hugepages/hugepages-1048576kB/nr_hugepages'
      )


def _BindNICToDPDKDriver(vm):
  """Binds NIC's to the DPDK driver.

  Args:
    vm: The VM on which to install DPDK.
  """
  # Get non-primary NIC
  stdout, _ = vm.RemoteCommand('sudo ip addr')
  nic_match = re.search('3: ([a-zA-Z0-9]+):', stdout)
  if not nic_match:
    raise errors.VirtualMachine.VmStateError(
        'No secondary network interface. Make sure the VM has at least 2 NICs.'
    )
  secondary_nic = nic_match.group(1)

  # Get second non-primary NIC if it exists
  tertiary_nic = None
  if vm.CLOUD != 'Azure':
    nic_match_2 = re.search('4: ([a-zA-Z0-9]+):', stdout)
    if nic_match_2:
      logging.info('Found tertiary NIC.')
      tertiary_nic = nic_match_2.group(1)

  # Get non-primary MAC Addresses
  mac_matches = re.findall(r'link/ether ([a-z0-9:]*)', stdout)
  if len(mac_matches) < 2:
    raise errors.VirtualMachine.VmStateError('Not enough MAC addresses.')

  vm.secondary_mac_addr = mac_matches[1]
  vm.tertiary_mac_addr = None
  if tertiary_nic and len(mac_matches) > 2:
    logging.info('Found tertiary MAC address.')
    vm.tertiary_mac_addr = mac_matches[2]

  # On Azure Accelerated Networking, query PCI/driver info on eth1's VF.
  vf_match = re.search(
      rf'\d+: ([^:\s]+): [^\n]*\bmaster {secondary_nic}\b', stdout
  )
  pci_nic = vf_match.group(1) if vf_match else secondary_nic

  # Find bus info for secondary nic
  stdout, _ = vm.RemoteCommand(f'sudo ethtool -i {pci_nic}')
  drv_match = re.search(r'driver:\s*(\S+)', stdout)
  vm.secondary_nic_driver = drv_match.group(1) if drv_match else None
  bus_match = re.search(r'bus-info: ([\da-z]+:[\da-z]+:[\da-z]+\.\d+)', stdout)
  if not bus_match:
    raise errors.VirtualMachine.VmStateError('No bus info for secondary NIC.')
  vm.secondary_nic_bus_info = bus_match.group(1)
  vm.RemoteCommand(f'sudo ip link set {pci_nic} down')
  nic_bus_infos = vm.secondary_nic_bus_info

  # Find bus info for tertiary nic
  vm.tertiary_nic_bus_info = None
  if tertiary_nic:
    stdout, _ = vm.RemoteCommand(f'sudo ethtool -i {tertiary_nic}')
    bus_match = re.search(r'bus-info: (0000:[0-9a-z]+:[0-9a-z]+\.0)', stdout)
    if not bus_match:
      raise errors.VirtualMachine.VmStateError('No bus info for tertiary NIC.')
    vm.tertiary_nic_bus_info = bus_match.group(1)
    vm.RemoteCommand(f'sudo ip link set {tertiary_nic} down')
    nic_bus_infos += f' {vm.tertiary_nic_bus_info}'

  if vm.CLOUD == 'Azure':
    # https://doc.dpdk.org/guides/nics/netvsc.html
    vm.RemoteCommand(f'sudo ip link set {secondary_nic} down')
    vm.RemoteCommand('sudo modprobe -a ib_uverbs mana_ib mlx5_ib || true')
    vm.RemoteCommand('sudo modprobe uio_hv_generic')
    dev_uuid, _ = vm.RemoteCommand(
        f'basename $(readlink /sys/class/net/{secondary_nic}/device)'
    )
    vm.RemoteCommand(
        f'sudo driverctl -b vmbus set-override {dev_uuid.strip()}'
        ' uio_hv_generic'
    )
    return

  # Bind devices to VFIO kernel module
  vm.RobustRemoteCommand(
      'sudo dpdk/usertools/dpdk-devbind.py -b vfio-pci --noiommu-mode'
      f' {nic_bus_infos}'
  )

  # Show bind status of NICs
  # Should see 1 NIC using kernel driver and 1-2 NICs using DPDK-compatible
  # driver
  stdout, _ = vm.RemoteCommand('sudo dpdk/usertools/dpdk-devbind.py --status')
  if not re.search(f'{vm.secondary_nic_bus_info}.*drv=vfio-pci', stdout):
    raise errors.VirtualMachine.VmStateError(
        'Secondary NIC is not using a DPDK-compatible driver.'
    )
  if vm.tertiary_nic_bus_info:
    if not re.search(f'{vm.tertiary_nic_bus_info}.*drv=vfio-pci', stdout):
      raise errors.VirtualMachine.VmStateError(
          'Tertiary NIC is not using a DPDK-compatible driver.'
      )
