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
"""Runs DPDK Pktgen with an IMIX of packet sizes.

By default the sender transmits 60% 64-byte, 20% 570-byte and 20% 1518-byte
frames. Use `--dpdk_pktgen_imix_frame_sizes` to change the mix. For example,
`128,64,128` sends twice as many 128-byte frames as 64-byte frames.

Each port replays a pcap built during `Prepare`. Rerun `Prepare` to change the
mix, flow count, duration or burst sizes. The network MTU must accommodate the
largest frame minus 18 bytes for the Ethernet header and FCS (1500 bytes for
the default mix).
"""

from collections.abc import Mapping
from typing import Any

from absl import flags
from perfkitbenchmarker import benchmark_spec as bm_spec
from perfkitbenchmarker import configs
from perfkitbenchmarker import errors
from perfkitbenchmarker import sample
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.configs import benchmark_config_spec
from perfkitbenchmarker.linux_benchmarks import dpdk_pktgen_benchmark as base_benchmark
from perfkitbenchmarker.linux_benchmarks import dpdk_pktgen_imix_pcap
from perfkitbenchmarker.linux_packages import dpdk_pktgen

BENCHMARK_NAME = 'dpdk_pktgen_imix'
BENCHMARK_CONFIG = """
dpdk_pktgen_imix:
  description: Runs dpdk pktgen benchmarks with an IMIX of packet sizes
  vm_groups:
    # Pktgen needs separate control, TX and RX cores.
    vm_1:
      vm_spec: &imix_vm
        <<: *default_dual_core
        GCP: {machine_type: n4-standard-4, zone: us-central1-b, image: null}
        AWS: {machine_type: m7i.xlarge, zone: us-east-1a, image: null}
        Azure: {machine_type: Standard_D4s_v6, zone: eastus-1, image: null}
    vm_2:
      vm_spec: *imix_vm
  flags:
    gce_subnet_name: default,dpdk-jumbo
    gce_nic_types: GVNIC,GVNIC
    gce_nic_queue_counts: default,default
    gce_network_type: custom
    ip_addresses: INTERNAL
    aws_disable_non_primary_nic_source_dest_check: true
    azure_accelerated_networking: true
    dpdk_pktgen_tx_rx_lcores_list: ['[2:1];[1:2]']
"""

_PKTGEN_FILE = 'pktgen_imix.pkt'
_PCAP_FILE_PREFIX = 'imix_port'
_PCAP_FILE_SUFFIX = '.pcap'
_MIN_WARMUP_PACKETS = 1000
# Pktgen builds one mbuf per pcap record and the TX ring holds on to mbufs
# until it cleans them, so a pcap needs more records than TX descriptors.
_MIN_PCAP_PACKETS = 16384
_PCAP_PACKETS_PER_TX_DESCRIPTOR = 2
_RECEIVER_PPS_METRIC = 'Total receiver rx pps'
_RECEIVER_THROUGHPUT_METRIC = 'Total receiver rx L3 throughput'
# Replaced by the frame sizes of the mix in the sample metadata.
_PACKET_SIZE_METADATA_KEY = 'dpdk_pktgen_packet_size'
_BITS_PER_BYTE = 8
_BITS_PER_GIGABIT = 1e9


class _FrameSizesParser(flags.ArgumentParser[list[int]]):
  """Parses standard Ethernet frame sizes, preserving order and repetitions."""

  def parse(self, argument: str | int | list[int | str]) -> list[int]:
    """Parses a comma-separated flag or a YAML list of frame sizes."""
    if isinstance(argument, list):
      sizes = argument
    else:
      sizes = flags.ListParser().parse(str(argument))
    if not sizes:
      raise ValueError('Specify at least one IMIX frame size.')
    parser = flags.IntegerParser(lower_bound=64, upper_bound=1518)
    return [parser.parse(size) for size in sizes]


_FRAME_SIZES = flags.DEFINE(
    _FrameSizesParser(),
    'dpdk_pktgen_imix_frame_sizes',
    list(dpdk_pktgen_imix_pcap.IMIX_FRAME_SIZES),
    'Comma-separated Ethernet frame sizes in bytes (64-1518, including FCS). '
    'Repeat a size to increase its share of packets.',
    serializer=flags.ListSerializer(','),
)


def GetConfig(user_config: Mapping[Any, Any]) -> Mapping[Any, Any]:
  """Returns the benchmark config, applying user overrides."""
  return configs.LoadConfig(BENCHMARK_CONFIG, user_config, BENCHMARK_NAME)


def CheckPrerequisites(
    benchmark_config: benchmark_config_spec.BenchmarkConfigSpec,
) -> None:
  """Validates the requested UDP flow count before provisioning VMs."""
  del benchmark_config
  try:
    dpdk_pktgen_imix_pcap.ValidateFlowCount(
        base_benchmark.DPDK_PKTGEN_NUM_FLOWS.value
    )
  except ValueError as e:
    raise errors.Config.InvalidValue(str(e)) from e


def Prepare(benchmark_spec: bm_spec.BenchmarkSpec) -> None:
  """Prepares both VMs and pushes one IMIX pcap per port to the sender.

  Args:
    benchmark_spec: The benchmark specification.
  """
  frame_sizes = tuple(_FRAME_SIZES.value)
  num_flows = base_benchmark.DPDK_PKTGEN_NUM_FLOWS.value
  ports = base_benchmark.PreparePktgen(benchmark_spec, _PKTGEN_FILE)
  sender_vm = benchmark_spec.vms[0]
  # The first num_flows packets touch every flow on each port.
  warmup = max(_MIN_WARMUP_PACKETS, num_flows)
  sender_vm.RemoteCommand(
      f'sudo sed -i "s/<WARMUP_COUNT>/{warmup}/g"'
      f' {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/pktgen.pkt'
  )
  min_packets = max(
      _MIN_PCAP_PACKETS,
      _PCAP_PACKETS_PER_TX_DESCRIPTOR * base_benchmark.DPDK_PKTGEN_TXD.value,
  )
  pcap_files = []
  for port_num, port in enumerate(ports):
    frames = dpdk_pktgen_imix_pcap.BuildImixFrames(
        src_mac=port.sender_mac,
        dst_mac=port.receiver_mac,
        src_ip=port.sender_ip,
        dst_ip=port.receiver_ip,
        num_flows=num_flows,
        min_packets=min_packets,
        frame_sizes=frame_sizes,
    )
    with vm_util.NamedTemporaryFile(suffix=_PCAP_FILE_SUFFIX) as pcap_file:
      pcap_file.write(dpdk_pktgen_imix_pcap.PcapBytes(frames))
      pcap_file.close()
      filename = f'{_PCAP_FILE_PREFIX}{port_num}{_PCAP_FILE_SUFFIX}'
      sender_vm.PushFile(
          pcap_file.name, f'{dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR}/{filename}'
      )
      pcap_files.append(filename)
  benchmark_spec.dpdk_pktgen_imix_pcap_files = tuple(pcap_files)
  # PKB restores config flags on run-only invocations unless the caller
  # explicitly overrides them on the command line.
  for flag in base_benchmark.PREPARED_FLAGS:
    benchmark_spec.config.flags[flag.name] = flag.value
  benchmark_spec.config.flags[_FRAME_SIZES.name] = list(frame_sizes)


def Run(benchmark_spec: bm_spec.BenchmarkSpec) -> list[sample.Sample]:
  """Finds the max IMIX packet rate for each packet loss threshold.

  Args:
    benchmark_spec: The benchmark specification.

  Returns:
    The samples of `dpdk_pktgen_benchmark.Run`, plus the receiver L3 throughput
    of each `Total receiver rx pps` sample.

  Raises:
    errors.Config.InvalidValue: If the settings or pcaps differ from `Prepare`.
  """
  for flag in (*base_benchmark.PREPARED_FLAGS, _FRAME_SIZES):
    if flag.value != benchmark_spec.config.flags.get(flag.name):
      raise errors.Config.InvalidValue(
          f'Rerun the prepare stage to change --{flag.name}.'
      )
  frame_sizes = _FRAME_SIZES.value
  sender_vm = benchmark_spec.vms[0]
  expected_files = benchmark_spec.dpdk_pktgen_imix_pcap_files
  # Check the files on disk, but never infer the port mapping from a glob.
  files, _ = sender_vm.RemoteCommand(
      f'cd {dpdk_pktgen.DPDK_PKTGEN_GIT_REPO_DIR} &&'
      f' printf "%s\\n" {_PCAP_FILE_PREFIX}*{_PCAP_FILE_SUFFIX}'
  )
  if set(files.splitlines()) != set(expected_files):
    raise errors.Config.InvalidValue(
        'IMIX pcap files do not match the ports. Rerun the prepare stage.'
    )
  pcap_args = ''.join(
      f' -s {port_num}:{pcap_file}'
      for port_num, pcap_file in enumerate(expected_files)
  )
  profile = ','.join(map(str, frame_sizes))
  bits_per_packet = (
      dpdk_pktgen_imix_pcap.AverageL3Bytes(frame_sizes) * _BITS_PER_BYTE
  )
  samples = []
  for pktgen_sample in base_benchmark.RunBinarySearch(
      benchmark_spec, pcap_args
  ):
    metadata = dict(pktgen_sample.metadata)
    del metadata[_PACKET_SIZE_METADATA_KEY]
    metadata[_FRAME_SIZES.name] = profile
    samples.append(pktgen_sample._replace(metadata=metadata))
    if pktgen_sample.metric == _RECEIVER_PPS_METRIC:
      samples.append(
          sample.Sample(
              _RECEIVER_THROUGHPUT_METRIC,
              pktgen_sample.value * bits_per_packet / _BITS_PER_GIGABIT,
              'Gbps',
              metadata,
          )
      )
  return samples


def Cleanup(benchmark_spec: bm_spec.BenchmarkSpec) -> None:
  """See `dpdk_pktgen_benchmark.Cleanup`."""
  base_benchmark.Cleanup(benchmark_spec)
