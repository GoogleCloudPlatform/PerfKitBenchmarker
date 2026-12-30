# Copyright 2025 PerfKitBenchmarker Authors. All rights reserved.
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
"""Runs DPDK Pktgen benchmarks for high-performance networking.

DPDK Pktgen Benchmark is a more feature-rich DPDK benchmark than dpdk_testpmd.
DPDK bypasses the kernel networking stack, allowing for much higher PPS.

Benchmark Documentation:
https://pktgen-dpdk.readthedocs.io/en/latest/getting_started.html
https://toonk.io/building-a-high-performance-linux-based-traffic-generator-with-dpdk/index.html
"""

from collections.abc import Mapping
import copy
import dataclasses
import logging
import re
from typing import Any

from absl import flags
from perfkitbenchmarker import background_tasks
from perfkitbenchmarker import benchmark_spec as bm_spec
from perfkitbenchmarker import configs
from perfkitbenchmarker import errors
from perfkitbenchmarker import linux_virtual_machine
from perfkitbenchmarker import sample
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.linux_packages import dpdk_pktgen


@dataclasses.dataclass
class PktgenStats:
  """Stats from a Pktgen run."""

  sender_tx_pkts: int | None = None
  sender_rx_pkts: int | None = None
  receiver_rx_pkts: int | None = None
  packet_loss_rate: float | None = None
  # Ring depths actually granted by the NIC: rte_eth_dev_adjust_nb_rx_tx_desc
  # silently clamps --rxd/--txd to the device limit.
  sender_txd: int | None = None
  receiver_rxd: int | None = None

  def GetPacketLossRate(self) -> float:
    """Calculates packet loss rate from sender and receiver stats."""
    return (
        int(self.sender_tx_pkts)  # pyrefly: ignore[bad-argument-type]
        - int(self.receiver_rx_pkts)  # pyrefly: ignore[bad-argument-type]
    ) / int(self.sender_tx_pkts)  # pyrefly: ignore[bad-argument-type]


@dataclasses.dataclass(frozen=True)
class PktgenPort:
  """Addresses of one Pktgen port and of the receiver port it sends to."""

  sender_ip: str
  sender_mac: str
  receiver_ip: str
  receiver_mac: str


BENCHMARK_NAME = 'dpdk_pktgen'
BENCHMARK_CONFIG = """
dpdk_pktgen:
  description: Runs dpdk pktgen benchmarks
  vm_groups:
    vm_1:
      vm_spec: *default_dual_core
    vm_2:
      vm_spec: *default_dual_core
  flags:
    gce_subnet_name: default,dpdk0
    gce_nic_types: GVNIC,GVNIC
    gce_nic_queue_counts: default,default
    gce_network_type: custom
    ip_addresses: INTERNAL
    aws_disable_non_primary_nic_source_dest_check: true
    azure_accelerated_networking: true
"""

FLAGS = flags.FLAGS

_DPDK_PKTGEN_DURATION = flags.DEFINE_integer(
    'dpdk_pktgen_duration', 60, 'Run duration in seconds.'
)
_DPDK_PKTGEN_PACKET_SIZE = flags.DEFINE_integer(
    'dpdk_pktgen_packet_size', 64, 'The packet size in bytes.'
)
_DPDK_PKTGEN_PACKET_LOSS_THRESHOLDS = flags.DEFINE_multi_float(
    'dpdk_pktgen_packet_loss_threshold_rates',
    [0],
    'Packet loss thresholds to record samples for.',
    lower_bound=0,
)
DPDK_PKTGEN_NUM_FLOWS = flags.DEFINE_integer(
    'dpdk_pktgen_num_flows',
    200,
    'Number of flows to use by taking a range of source ports.',
    lower_bound=0,
)
# On GCP, Pktgen-dpdk perform incorrectly with multiple threads, causing both
# incorrect count on the receiver and severe performance limitations. Hence
# restrict the test to single thread. This limits the sending rate to
# approximately 50-55Mpps but the TX path on the NIC is throttled at 48Mpps
# anyways.
# https://github.com/pktgen/Pktgen-DPDK/issues/369#issue-3777028887
_DPDK_PKTGEN_TX_RX_LCORES_LIST = flags.DEFINE_list(
    'dpdk_pktgen_tx_rx_lcores_list',
    [
        # This is optimal on GCP since multiple queues leads to incorrect
        # counters and cache contention.
        '[2:1];[1:2]',
        # This is optimal on AWS.
        '[8:1-7];[1-7:8]',
    ],
    'A list of strings designating logical cores assigned to TX and RX. Each'
    ' string is in the form'
    '"[<sender_rx>:<sender_tx>](#[<sender_rx>:<sender_tx>]);"'
    '"[<receiver_rx>:<receiver_tx>](#[<receiver_rx>:<receiver_tx>])". For TX'
    ' and RX, each hash-separated core-list is assigned to a port.',
)
_DPDK_PKTGEN_NUM_MEMORY_CHANNELS_PER_NUMA = flags.DEFINE_integer(
    'dpdk_pktgen_num_memory_channels_per_numa',
    1,
    'Number of memory channels per NUMA node.',
)
# Use txburst=8, large enough to send sufficiently fast, small enough to avoid
# too much burstiness (only matters on the sender).
_DPDK_PKTGEN_TX_BURST = flags.DEFINE_integer(
    'dpdk_pktgen_tx_burst', 8, 'The TX burst size.'
)
# Use rxburst=64 to be fast enough in draining data, larger values have
# negligible benefits (only matters on the receiver).
_DPDK_PKTGEN_RX_BURST = flags.DEFINE_integer(
    'dpdk_pktgen_rx_burst', 64, 'The RX burst size.'
)
DPDK_PKTGEN_TXD = flags.DEFINE_integer(
    'dpdk_pktgen_txd', 8192, 'The size of the TX descriptor ring size.'
)
_DPDK_PKTGEN_RXD = flags.DEFINE_integer(
    'dpdk_pktgen_rxd', 8192, 'The size of the RX descriptor ring size.'
)
_DPDK_PKTGEN_INITIAL_RATE = flags.DEFINE_integer(
    'dpdk_pktgen_initial_rate',
    50_000_000,
    'Custom initial rate (PPS) per NIC to start the binary search for max'
    ' throughput in specific tests. If not set, the benchmark will use a'
    'default initial rate of 50,000,000.',
)

# DPDK Pktgen maximum logical cores
# _MAX_LCORES is not really useful, pktgen-dpdk is buggy with multiple tx/rx
# queues so we only need 1 core for 1 tx queue, 1 core for 1 rx queue, and 1 to
# run the User interface.
_MAX_LCORES = flags.DEFINE_integer(
    'dpdk_pktgen_max_lcores',
    16,
    'Maximum number of logical cores to use.',
)
# These settings affect the command files, replay buffers or Pktgen build.
# IMIX saves them so a later run-only invocation uses the prepared values.
PREPARED_FLAGS = (
    _DPDK_PKTGEN_DURATION,
    DPDK_PKTGEN_NUM_FLOWS,
    _DPDK_PKTGEN_RX_BURST,
    _DPDK_PKTGEN_TX_BURST,
    DPDK_PKTGEN_TXD,
    dpdk_pktgen.DPDK_PKTGEN_MBUF_CACHE_SIZE,
    dpdk_pktgen.DPDK_PKTGEN_MBUFS_PER_PORT_MULTIPLIER,
)
# This is the default rate defined in dpdk pktgen per NIC.
_PKTGEN_DEFAULT_RATE = 50_000_000
# Percent difference in PPS between consecutive iterations to terminate binary
# search.
_PPS_BINARY_SEARCH_THRESHOLD = 0.01
_STDOUT_LOG_FILE = 'pktgen_stdout.log'
_PKTGEN_FILE = 'pktgen.pkt'
_PKTGEN_2NIC_FILE = 'pktgen_2nics.pkt'
_AZURE_MANA_DRIVER = 'mana'


def _PerPortPps(total_pkts: int, duration: int, num_ports: int) -> int:
  """Converts an aggregate packet count over all ports into per-port PPS.

  The `pps` compiled into app/pktgen.c is the rate of one TX thread on one
  port, so a rate seeded from a previous run's aggregate receiver count must
  be divided by the number of ports it was collected over.
  Negative counts are passed through unchanged.

  Args:
    total_pkts: Packets received, summed over all ports.
    duration: Run duration in seconds.
    num_ports: Number of ports the count was collected over.

  Returns:
    Per-port packets per second.
  """
  if total_pkts < 0:
    return total_pkts
  return total_pkts // duration // num_ports


def _FormatLcoreList(core_spec: str, max_lcores: int) -> str:
  """Returns a DPDK EAL `-l` lcore list for core 0 plus `core_spec`."""
  tokens = [t for t in re.split(r'[#:/\[\]\s]+', core_spec) if t]
  lcores = {0} | linux_virtual_machine.ParseRangeList(','.join(tokens))
  invalid = sorted(c for c in lcores if not 0 <= c < max_lcores)
  if invalid:
    raise errors.Config.InvalidValue(
        f'Configured lcores {invalid} in {core_spec!r} are outside'
        f' [0, {max_lcores}).'
    )
  return ','.join(str(c) for c in sorted(lcores))


def GetConfig(user_config: Mapping[Any, Any]) -> Mapping[Any, Any]:
  """Merge BENCHMARK_CONFIG with user_config to create benchmark_spec.

  Args:
    user_config: user-defined configs (through FLAGS.benchmark_config_file or
      FLAGS.config_override).

  Returns:
    The resulting configs that come from merging user-defined configs with
    BENCHMARK_CONFIG.
  """
  return configs.LoadConfig(BENCHMARK_CONFIG, user_config, BENCHMARK_NAME)


def Prepare(benchmark_spec: bm_spec.BenchmarkSpec) -> None:
  """Prepares both VM's to run DPDK Pktgen.

  Args:
    benchmark_spec: The benchmark specification.
  """
  PreparePktgen(benchmark_spec)


def PreparePktgen(
    benchmark_spec: bm_spec.BenchmarkSpec, pktgen_file: str | None = None
) -> list[PktgenPort]:
  """Installs Pktgen and writes its command file on both VMs.

  Args:
    benchmark_spec: The benchmark specification.
    pktgen_file: Command file template under `data/dpdk_pktgen` to use instead
      of the range-mode template for the number of DPDK NICs.

  Returns:
    The addresses of each Pktgen port, in port order.
  """
  sender_vm, receiver_vm = benchmark_spec.vms[:2]
  background_tasks.RunThreaded(
      lambda vm: vm.Install('dpdk_pktgen'),
      [sender_vm, receiver_vm],
  )
  if (
      sender_vm.CLOUD == 'Azure'  # pyrefly: ignore[missing-argument]
      and sender_vm.secondary_nic_driver == _AZURE_MANA_DRIVER
  ):
    for lcores in _DPDK_PKTGEN_TX_RX_LCORES_LIST.value:
      for spec in re.split('[;#]', lcores):
        queues = [
            len(linux_virtual_machine.ParseRangeList(part.replace('/', ',')))
            for part in spec.strip().strip('[]').split(':')
        ]
        if (
            len(queues) != 2
            or queues[0] <= 0
            or queues[0] != queues[1]
            or (queues[0] & (queues[0] - 1)) != 0
        ):
          raise errors.Config.InvalidValue(
              f'MANA requires equal power-of-2 RX/TX queues, got {spec!r}.'
          )
  if vm_util.ShouldRunOnExternalIpAddress():
    sender_vm_ips = sender_vm.GetExternalIPs()
    receiver_vm_ips = receiver_vm.GetExternalIPs()
  else:
    sender_vm_ips = sender_vm.GetInternalIPs()
    receiver_vm_ips = receiver_vm.GetInternalIPs()

  # If tertiary NIC is present, run DPDK Pktgen on 2 compatible NICs.
  if (
      sender_vm.tertiary_mac_addr
      and receiver_vm.tertiary_mac_addr
      and min(len(sender_vm_ips), len(receiver_vm_ips)) > 2
  ):
    range_pktgen_file = _PKTGEN_2NIC_FILE
    sender_ips = sender_vm_ips[1:3]
    receiver_ips = receiver_vm_ips[1:3]
    sender_macs = [sender_vm.secondary_mac_addr, sender_vm.tertiary_mac_addr]
    receiver_macs = [
        receiver_vm.secondary_mac_addr,
        receiver_vm.tertiary_mac_addr,
    ]
    # TODO: b/486014352 - Remove this hacky solution with a long-term solution.
    if sender_vm.CLOUD == 'GCP':  # pyrefly: ignore[missing-argument]
      # GCP-Specific Workaround: Realign DPDK interfaces with physical NICs.
      # GCP assigns physical NICs to subnets in a round-robin fashion.
      # Our default setup assumes the following mapping:
      #   - default -> nic0
      #   - dpdk0   -> nic0
      #   - dpdk1   -> nic1
      #
      # However, GCP actually allocates them as:
      #   - default -> nic0
      #   - dpdk0   -> nic1
      #   - dpdk1   -> nic0
      #
      # This mismatch causes spoofing drops on the sender's side. To resolve
      # this, we swap the IPs and MACs to ensure the DPDK configurations align
      # correctly with the underlying physical NICs.
      sender_ips.reverse()
      receiver_ips.reverse()
      sender_macs.reverse()
      receiver_macs.reverse()
  else:
    range_pktgen_file = _PKTGEN_FILE
    sender_ips = [sender_vm_ips[1]]
    sender_macs = [sender_vm.secondary_mac_addr]
    receiver_ips = [receiver_vm_ips[1]]
    receiver_macs = [receiver_vm.secondary_mac_addr]
  background_tasks.RunThreaded(
      lambda vm: PrepareVM(
          vm,
          sender_ips,
          sender_macs,  # pyrefly: ignore[bad-argument-type]
          receiver_ips,
          receiver_macs,  # pyrefly: ignore[bad-argument-type]
          pktgen_file or range_pktgen_file,
      ),
      [sender_vm, receiver_vm],
  )
  # Remove the sender-only commands from the receiver's pktgen.pkt file.
  receiver_vm.RemoteCommand(
      'sudo sed -i "/# BEGIN_SENDER_CONFIG/,/# END_SENDER_CONFIG/d" '
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )

  sender_vm.RemoteCommand(
      'sudo sed -i '
      '-e "/# .*_SENDER_CONFIG/d" '
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )

  # Ensure the receiver outlives the sender so it keeps counting until after
  # the last packet arrives. The receiver is started 1 second before the sender
  # and both sides run the same warmup timeline, so 5 extra seconds leaves a
  # comfortable margin here.
  receiver_vm.RemoteCommand(
      f'sudo sed -i "s/<DURATION>/{_DPDK_PKTGEN_DURATION.value+5}/g"'
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )
  sender_vm.RemoteCommand(
      f'sudo sed -i "s/<DURATION>/{_DPDK_PKTGEN_DURATION.value}/g"'
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )
  return [
      PktgenPort(*addresses)  # pyrefly: ignore[bad-argument-type]
      for addresses in zip(
          sender_ips, sender_macs, receiver_ips, receiver_macs, strict=True
      )
  ]


def PrepareVM(
    vm: linux_virtual_machine.BaseLinuxVirtualMachine,
    sender_vm_ips: list[str],
    sender_vm_macs: list[str],
    receiver_vm_ips: list[str],
    receiver_vm_macs: list[str],
    pktgen_file: str,
) -> None:
  """Prepares a VM to run DPDK Pktgen."""
  vm.PushDataFile(
      f'dpdk_pktgen/{pktgen_file}',
      f'{dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt',
  )
  vm.RemoteCommand(
      f'sudo sed -i "s/<SRC_IP>/{sender_vm_ips[0]}/g"'
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )
  vm.RemoteCommand(
      f'sudo sed -i "s/<SRC_MAC>/{sender_vm_macs[0]}/g"'
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )
  # Updating src port numbers for multiple flows.
  vm.RemoteCommand(
      'sudo sed -i "s/1234 1234 1234 0/1234 1234'
      f' {1233+DPDK_PKTGEN_NUM_FLOWS.value} 1/g"'
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )
  vm.RemoteCommand(
      f'sudo sed -i "s/<DST_IP>/{receiver_vm_ips[0]}/g"'
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )
  vm.RemoteCommand(
      f'sudo sed -i "s/<DST_MAC>/{receiver_vm_macs[0]}/g"'
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )
  if pktgen_file == _PKTGEN_2NIC_FILE:
    vm.RemoteCommand(
        f'sudo sed -i "s/<SRC_IP2>/{sender_vm_ips[1]}/g"'
        f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
    )
    vm.RemoteCommand(
        f'sudo sed -i "s/<SRC_MAC2>/{sender_vm_macs[1]}/g"'
        f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
    )
    vm.RemoteCommand(
        f'sudo sed -i "s/<DST_IP2>/{receiver_vm_ips[1]}/g"'
        f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
    )
    vm.RemoteCommand(
        f'sudo sed -i "s/<DST_MAC2>/{receiver_vm_macs[1]}/g"'
        f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
    )

  # Updating dst port numbers for multiple flows.
  vm.RemoteCommand(
      'sudo sed -i "s/5678 5678 5678 0/5678 5678'
      f' {5677+DPDK_PKTGEN_NUM_FLOWS.value} 1/g"'
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )
  # Update burst sizes.
  vm.RemoteCommand(
      f'sudo sed -i "s/<TX_BURST>/{_DPDK_PKTGEN_TX_BURST.value}/g"'
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )
  vm.RemoteCommand(
      f'sudo sed -i "s/<RX_BURST>/{_DPDK_PKTGEN_RX_BURST.value}/g"'
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )
  # Update packet size.
  vm.RemoteCommand(
      f'sudo sed -i "s/<PACKET_SIZE>/{_DPDK_PKTGEN_PACKET_SIZE.value}/g"'
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )


def IssueCommand(vm: linux_virtual_machine.BaseLinuxVirtualMachine, cmd: str):
  # Running Pktgen requires a terminal.
  vm.RemoteCommand(cmd, login_shell=True, disable_tty_lock=True)


def Run(benchmark_spec: bm_spec.BenchmarkSpec) -> list[sample.Sample]:
  """Runs DPDK benchmarks across multiple core configurations.

  Args:
    benchmark_spec: The benchmark specification.

  Returns:
    A list of sample.Sample objects containing the performance results for the
    best-performing core configuration for each packet loss threshold.
  """
  return RunBinarySearch(benchmark_spec)


def RunBinarySearch(
    benchmark_spec: bm_spec.BenchmarkSpec, sender_pktgen_args: str = ''
) -> list[sample.Sample]:
  """Finds the max packet rate across multiple core configurations.

  This function iterates through various combinations of Tx and Rx core settings
  to find the optimal configuration that maximizes the packet rate for different
  packet loss thresholds.

  Args:
    benchmark_spec: The benchmark specification.
    sender_pktgen_args: Extra Pktgen arguments for the sender, with a leading
      space.

  Returns:
    A list of sample.Sample objects containing the performance results for the
    best-performing core configuration for each packet loss threshold.

  Raises:
    RunError: A run-stage error raised by an individual benchmark.
  """
  sender_vm, receiver_vm = benchmark_spec.vms[:2]
  samples = []

  num_lcores = min(sender_vm.NumCpusForBenchmark(), _MAX_LCORES.value)
  num_numa, _ = sender_vm.RemoteCommand(
      "lscpu | grep 'NUMA node(s)' | awk '{print $3}'"
  )
  num_memory_channels = (
      int(num_numa) * _DPDK_PKTGEN_NUM_MEMORY_CHANNELS_PER_NUMA.value
  )

  # Base metadata applicable to all runs
  base_metadata = {
      'dpdk_pktgen_tx_burst': _DPDK_PKTGEN_TX_BURST.value,
      'dpdk_pktgen_rx_burst': _DPDK_PKTGEN_RX_BURST.value,
      'dpdk_pktgen_packet_size': _DPDK_PKTGEN_PACKET_SIZE.value,
      'dpdk_pktgen_lcores': num_lcores,
      'dpdk_pktgen_num_memory_channels': num_memory_channels,
      'dpdk_pktgen_duration': _DPDK_PKTGEN_DURATION.value,
      'dpdk_pktgen_num_flows': DPDK_PKTGEN_NUM_FLOWS.value,
      'dpdk_pktgen_txd': DPDK_PKTGEN_TXD.value,
      'dpdk_pktgen_rxd': _DPDK_PKTGEN_RXD.value,
      'dpdk_pktgen_mbuf_cache_sizes': (
          dpdk_pktgen.DPDK_PKTGEN_MBUF_CACHE_SIZE.value
      ),
      'dpdk_pktgen_mbufs_per_port_multiplier': (
          dpdk_pktgen.DPDK_PKTGEN_MBUFS_PER_PORT_MULTIPLIER.value
      ),
  }
  pktgen_env_var = ''
  cloud = sender_vm.CLOUD  # pyrefly: ignore[missing-argument]
  if cloud == 'AWS':
    pktgen_env_var = ' LD_LIBRARY_PATH=$LD_LIBRARY_PATH:/usr/local/lib64'
  eal_args = ['', '']
  for i, vm in enumerate((sender_vm, receiver_vm)):
    if cloud == 'AWS':
      # Incorrect llq_policy default:
      # https://github.com/amzn/amzn-drivers/issues/331
      eal_args[i] = f' -a "{vm.secondary_nic_bus_info},llq_policy=1"'
      if vm.tertiary_nic_bus_info:
        eal_args[i] += f' -a "{vm.tertiary_nic_bus_info},llq_policy=1"'
    elif cloud == 'Azure':
      dev = f'{vm.secondary_nic_bus_info}'
      if vm.secondary_nic_driver == _AZURE_MANA_DRIVER:
        dev += f',mac={vm.secondary_mac_addr}'
      eal_args[i] = f" -a '{dev}' --vdev='net_vdev_netvsc0,ignore=1'"
  eal_tx_args, eal_rx_args = eal_args

  def RunPktgen(
      tx_cmd: str, rx_cmd: str
  ) -> PktgenStats:
    """Runs a Pktgen instance."""
    try:
      background_tasks.RunParallelThreads(
          [
              (IssueCommand, [receiver_vm, rx_cmd], {}),
              (IssueCommand, [sender_vm, tx_cmd], {}),
          ],
          post_task_delay=1,  # Ensure receiver starts before sender.
          max_concurrency=2,
      )
    except errors.VmUtil.ThreadException as e:
      logging.exception('Pktgen command failed. Checking for crash log.')
      try:
        stdout, _ = receiver_vm.RemoteCommand(
            f'cat {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/{_STDOUT_LOG_FILE}'
        )
        logging.exception('Receiver Pktgen Log:\n%s', stdout)
      except Exception as read_err:  # pylint: disable=broad-except
        logging.exception('Failed to read log from receiver: %s', read_err)
      try:
        stdout, _ = sender_vm.RemoteCommand(
            f'cat {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/{_STDOUT_LOG_FILE}'
        )
        logging.exception('Sender Pktgen Log:\n%s', stdout)
      except Exception as read_err:  # pylint: disable=broad-except
        logging.exception('Failed to read log from sender: %s', read_err)
      raise e

    # Parse ANSI codes from pktgen output to get packet counts.
    stdout_rx_parser = (
        f'cat {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/{_STDOUT_LOG_FILE} |'
        r' grep -oP "\[7;22H\s*\K[0-9]+" | tail -1'
    )
    stdout_tx_parser = (
        f'cat {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/{_STDOUT_LOG_FILE} |'
        r' grep -oP "\[8;22H\s*\K[0-9]+" | tail -1'
    )
    total_sender_tx_pkts, _ = sender_vm.RemoteCommand(stdout_tx_parser)
    total_sender_rx_pkts, _ = sender_vm.RemoteCommand(stdout_rx_parser)
    total_receiver_rx_pkts, _ = receiver_vm.RemoteCommand(stdout_rx_parser)

    if receiver_vm.tertiary_nic_bus_info:
      stdout_rx_parser_2 = stdout_rx_parser.replace('7;22H', '7;46H')
      stdout_tx_parser_2 = stdout_tx_parser.replace('8;22H', '8;46H')
      total_sender_rx_pkts_2, _ = sender_vm.RemoteCommand(stdout_rx_parser_2)
      total_sender_tx_pkts_2, _ = sender_vm.RemoteCommand(stdout_tx_parser_2)
      total_receiver_rx_pkts_2, _ = receiver_vm.RemoteCommand(
          stdout_rx_parser_2
      )
      total_sender_rx_pkts = int(total_sender_rx_pkts) + int(
          total_sender_rx_pkts_2
      )
      total_sender_tx_pkts = int(total_sender_tx_pkts) + int(
          total_sender_tx_pkts_2
      )
      total_receiver_rx_pkts = int(total_receiver_rx_pkts) + int(
          total_receiver_rx_pkts_2
      )
    # Pktgen logs "Updated descriptors RX: <rxd>, TX: <txd>" per port after
    # the device clamps the requested sizes; take the last match.
    descriptors_log = (
        f'cat {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/{_STDOUT_LOG_FILE} |'
        r' grep -oP "Updated descriptors RX:\s*'
    )
    receiver_rxd, _ = receiver_vm.RemoteCommand(
        descriptors_log + r'\K[0-9]+" | tail -1'
    )
    sender_txd, _ = sender_vm.RemoteCommand(
        descriptors_log + r'[0-9]+, TX:\s*\K[0-9]+" | tail -1'
    )
    return PktgenStats(
        sender_tx_pkts=total_sender_tx_pkts,  # pyrefly: ignore[bad-argument-type]
        sender_rx_pkts=total_sender_rx_pkts,  # pyrefly: ignore[bad-argument-type]
        receiver_rx_pkts=total_receiver_rx_pkts,  # pyrefly: ignore[bad-argument-type]
        sender_txd=int(sender_txd) if str(sender_txd).strip() else None,
        receiver_rxd=int(receiver_rxd) if str(receiver_rxd).strip() else None,
    )

  def UpdatePpsAndRecompile(
      vm: linux_virtual_machine.BaseLinuxVirtualMachine,
      curr_rate: int,
      prev_rate: int,
  ) -> None:
    """Updates PPS in app/pktgen.c and compiles Pktgen."""
    vm.RemoteCommand(
        f'sudo sed -i "s/pps        = {prev_rate};/pps        ='
        f' {curr_rate};/g"'
        f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/app/pktgen.c'
    )
    vm.RemoteCommand(
        f'cd {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR} && make'
    )

  def _FindMaxRateFromConfig(
      tx_cmd: str,
      rx_cmd: str,
      packet_loss_threshold: float,
      pktgen_default_rate: float,
      best_config_receiver_pps: int,
  ) -> PktgenStats:
    """Runs a binary search to find the max PPS for a given configuration."""
    valid_run = PktgenStats(packet_loss_rate=1.0)

    # Tracks the set rate to ensure standard binary search convergence.
    prev_offered_pps, curr_offered_pps = -float('inf'), 0
    # Tracks the valid receiver rate to allow early termination on bottleneck.
    prev_achieved_pps, curr_achieved_pps = -float('inf'), 0
    curr_rate = None
    lb, ub = 0, pktgen_default_rate * 2
    prev_rate = pktgen_default_rate
    runs_per_rate = 10
    min_successful_runs = 8
    max_failed_runs = runs_per_rate - min_successful_runs

    while (
        (
            (
                abs(curr_offered_pps - prev_offered_pps)
                / (curr_offered_pps + 1)
            )
            > _PPS_BINARY_SEARCH_THRESHOLD
        )
        and (
            valid_run.receiver_rx_pkts is None
            or (
                abs(curr_achieved_pps - prev_achieved_pps)
                / (curr_achieved_pps + 1)
            )
            > _PPS_BINARY_SEARCH_THRESHOLD
        )
    ) and (ub > best_config_receiver_pps):
      if curr_rate is None:
        # If the best config receiver PPS is known from a previous
        # configuration run, use it as the starting rate.
        # Otherwise, start with the default rate.
        if best_config_receiver_pps > 0:
          curr_rate = best_config_receiver_pps
        else:
          curr_rate = _DPDK_PKTGEN_INITIAL_RATE.value
      else:
        curr_rate = (lb + ub) // 2
      run_count, fail_count, pass_count = 0, 0, 0
      curr_run = PktgenStats()
      UpdatePpsAndRecompile(sender_vm, int(curr_rate), int(prev_rate))  # pyrefly: ignore[bad-argument-type]
      while (
          run_count < runs_per_rate
          and fail_count <= max_failed_runs
          and pass_count < min_successful_runs
      ):
        stats = RunPktgen(tx_cmd, rx_cmd)
        run_count += 1
        if not all([
            stats.sender_tx_pkts,
            stats.sender_rx_pkts,
            stats.receiver_rx_pkts,
        ]):
          # Failed run, treat as 100% loss.
          fail_count += 1
          continue

        stats.packet_loss_rate = stats.GetPacketLossRate()
        logging.info('Target PPS rate: %s', curr_rate)
        logging.info(
            'Sender PPS: %s',
            int(stats.sender_tx_pkts) // _DPDK_PKTGEN_DURATION.value,  # pyrefly: ignore[bad-argument-type]
        )
        logging.info(
            'Receiver PPS: %s',
            int(stats.receiver_rx_pkts) // _DPDK_PKTGEN_DURATION.value,  # pyrefly: ignore[bad-argument-type]
        )
        logging.info('Packet loss rate: %s', stats.packet_loss_rate)
        if stats.packet_loss_rate > packet_loss_threshold:
          fail_count += 1
          if curr_run.sender_tx_pkts is None:
            curr_run = stats
        else:
          pass_count += 1
          curr_run = stats

      if fail_count > max_failed_runs:
        ub = curr_rate
      else:
        valid_run = curr_run
        lb = curr_rate
      # Always update offered PPS to track binary search progress.
      prev_offered_pps, curr_offered_pps = (
          curr_offered_pps,
          curr_rate,
      )
      # Only update achieved PPS on valid runs to avoid early termination on
      # bottleneck.
      if fail_count <= max_failed_runs:
        if valid_run.receiver_rx_pkts is not None:
          prev_achieved_pps, curr_achieved_pps = (
              curr_achieved_pps,
              int(valid_run.receiver_rx_pkts) // _DPDK_PKTGEN_DURATION.value,
          )
      prev_rate = curr_rate

    # Reset PPS target in app/pktgen.c so sed command can work on next
    # function invocation.
    if curr_rate:
      UpdatePpsAndRecompile(sender_vm, int(pktgen_default_rate), int(curr_rate))  # pyrefly: ignore[bad-argument-type]
    return valid_run

  prev_rate = _PKTGEN_DEFAULT_RATE
  for packet_loss_threshold in _DPDK_PKTGEN_PACKET_LOSS_THRESHOLDS.value:
    best_run_results = {}
    max_receiver_pkts = -1

    # Iterate over all combinations of Tx and Rx lcore configurations
    for tx_rx_lcores in _DPDK_PKTGEN_TX_RX_LCORES_LIST.value:
      tx_cores_arg, rx_cores_arg = '', ''
      tx_cores, rx_cores = tx_rx_lcores.split(';')
      tx_core_lists = tx_cores.split('#')
      for port_num, tx_core_list in enumerate(tx_core_lists):
        tx_cores_arg += f' -m "{tx_core_list}.{port_num}"'
      rx_cores_list = rx_cores.split('#')
      for port_num, rx_core_list in enumerate(rx_cores_list):
        rx_cores_arg += f' -m "{rx_core_list}.{port_num}"'

      # Build pktgen commands for the current core configuration
      tx_lcores_arg = _FormatLcoreList(tx_cores, num_lcores)
      rx_lcores_arg = _FormatLcoreList(rx_cores, num_lcores)
      tx_cmd = (
          f'cd {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR} &&'
          f' sudo{pktgen_env_var} ./usr/local/bin/pktgen -l {tx_lcores_arg}'
          f' -n {num_memory_channels}{eal_tx_args} --'
          f' --txd={DPDK_PKTGEN_TXD.value}'
          f' --rxd={_DPDK_PKTGEN_RXD.value}{tx_cores_arg}'
          f'{sender_pktgen_args}'
          ' -f pktgen.pkt'
          f' > {_STDOUT_LOG_FILE} 2>&1'
      )
      rx_cmd = (
          f'cd {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR} &&'
          f' sudo{pktgen_env_var} ./usr/local/bin/pktgen -l {rx_lcores_arg}'
          f' -n {num_memory_channels}{eal_rx_args} --'
          f' --txd={DPDK_PKTGEN_TXD.value}'
          f' --rxd={_DPDK_PKTGEN_RXD.value}{rx_cores_arg}'
          ' -f pktgen.pkt'
          f' > {_STDOUT_LOG_FILE} 2>&1'
      )
      # Find the max rate for this specific core configuration
      stats = _FindMaxRateFromConfig(
          tx_cmd,
          rx_cmd,
          packet_loss_threshold,
          prev_rate,
          _PerPortPps(
              max_receiver_pkts,
              _DPDK_PKTGEN_DURATION.value,
              len(tx_core_lists),
          ),
      )
      s_tx, s_rx, r_rx, loss = (
          stats.sender_tx_pkts,
          stats.sender_rx_pkts,
          stats.receiver_rx_pkts,
          stats.packet_loss_rate,
      )
      if r_rx and int(r_rx) > max_receiver_pkts:
        max_receiver_pkts = int(r_rx)
        # Store the metadata and results of this better-performing run
        current_metadata = copy.deepcopy(base_metadata)
        current_metadata.update({  # pyrefly: ignore[no-matching-overload]
            'dpdk_pktgen_packet_loss_threshold': packet_loss_threshold,
            'dpdk_pktgen_tx_cores': tx_cores,
            'dpdk_pktgen_rx_cores': rx_cores,
            'ip_type': FLAGS.ip_addresses,
            'dpdk_pktgen_rxd_effective': stats.receiver_rxd,
            'dpdk_pktgen_txd_effective': stats.sender_txd,
        })
        best_run_results = {
            'valid_total_sender_tx_pkts': s_tx,
            'valid_total_sender_rx_pkts': s_rx,
            'valid_total_receiver_rx_pkts': r_rx,
            'valid_packet_loss_rate': loss,
            'metadata': current_metadata,
        }

    # After checking all core combinations, if a valid run was found,
    # create samples for the best performing one.
    if best_run_results:
      duration = _DPDK_PKTGEN_DURATION.value
      s_tx_pkts = int(best_run_results['valid_total_sender_tx_pkts'])  # pyrefly: ignore[bad-argument-type]
      s_rx_pkts = int(best_run_results['valid_total_sender_rx_pkts'])  # pyrefly: ignore[bad-argument-type]
      r_rx_pkts = int(best_run_results['valid_total_receiver_rx_pkts'])  # pyrefly: ignore[bad-argument-type]
      meta = best_run_results['metadata']

      samples.extend([
          sample.Sample('Total sender tx packets', s_tx_pkts, 'packets', meta),
          sample.Sample(
              'Total sender tx pps', s_tx_pkts // duration, 'packets/s', meta
          ),
          sample.Sample('Total sender rx packets', s_rx_pkts, 'packets', meta),
          sample.Sample(
              'Total sender rx pps', s_rx_pkts // duration, 'packets/s', meta
          ),
          sample.Sample(
              'Total receiver rx packets', r_rx_pkts, 'packets', meta
          ),
          sample.Sample(
              'Total receiver rx pps', r_rx_pkts // duration, 'packets/s', meta
          ),
          sample.Sample(
              'packet loss rate',
              best_run_results['valid_packet_loss_rate'],
              'rate (1=100%)',
              meta,
          ),
      ])

  return samples


def Cleanup(benchmark_spec: bm_spec.BenchmarkSpec) -> None:
  """Cleanup benchmarks on the target vm.

  Args:
    benchmark_spec: The benchmark specification.
  """
  del benchmark_spec
