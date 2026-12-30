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

import pathlib
import struct
import time
from unittest import mock

from absl import flags
from absl.testing import absltest
from absl.testing import flagsaver
from absl.testing import parameterized
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import data
from perfkitbenchmarker import errors
from perfkitbenchmarker.configs import benchmark_config_spec
from perfkitbenchmarker.linux_benchmarks import dpdk_pktgen_benchmark
from perfkitbenchmarker.linux_benchmarks import dpdk_pktgen_imix_benchmark
from tests import pkb_common_test_case

FLAGS = flags.FLAGS

_PCAP_HEADER_BYTES = 24
_PCAP_RECORD_HEADER_BYTES = 16
_FIRST_FRAME = slice(
    _PCAP_HEADER_BYTES + _PCAP_RECORD_HEADER_BYTES,
    _PCAP_HEADER_BYTES + _PCAP_RECORD_HEADER_BYTES + 60,
)
# Offset of the IPv4 source address in the first frame of a pcap.
_FIRST_FRAME_SRC_IP = slice(66, 70)
# The 64-byte frame from 10.128.0.2:1234 to 10.128.0.3:5678 that `tcpdump -vv`
# decoded with a valid IPv4 header checksum and `udp sum ok`.
_TCPDUMP_VERIFIED_64_BYTE_FRAME = bytes.fromhex(
    '42010a80000342010a8000020800'
    '4500002e00004000401125bb0a8000020a800003'
    '04d2162e001a1af8'
    '6162636465666768696a6b6c6d6e6f707172'
)


def _create_vm(
    internal_ips: list[str], secondary_mac: str, tertiary_mac: str | None
) -> mock.MagicMock:
  vm = mock.MagicMock()
  vm.CLOUD = 'GCP'
  vm.GetInternalIPs.return_value = internal_ips
  vm.secondary_mac_addr = secondary_mac
  vm.tertiary_mac_addr = tertiary_mac
  vm.tertiary_nic_bus_info = None
  return vm


def _create_benchmark_spec(
    sender_vm: mock.MagicMock, receiver_vm: mock.MagicMock
) -> mock.MagicMock:
  spec = mock.MagicMock(spec=benchmark_spec.BenchmarkSpec)
  spec.vms = [sender_vm, receiver_vm]
  spec.config = benchmark_config_spec.BenchmarkConfigSpec(
      dpdk_pktgen_imix_benchmark.BENCHMARK_NAME,
      flag_values=FLAGS,
      **dpdk_pktgen_imix_benchmark.GetConfig({}),
  )
  return spec


def _single_port_spec() -> mock.MagicMock:
  return _create_benchmark_spec(
      _create_vm(['10.0.0.2', '10.128.0.2'], '42:01:0a:80:01:02', None),
      _create_vm(['10.0.0.3', '10.128.0.3'], '42:01:0a:80:01:03', None),
  )


def _two_port_spec() -> mock.MagicMock:
  return _create_benchmark_spec(
      _create_vm(
          ['10.0.0.2', '10.128.1.2', '10.128.0.2'],
          secondary_mac='42:01:0a:80:01:02',
          tertiary_mac='42:01:0a:80:00:02',
      ),
      _create_vm(
          ['10.0.0.3', '10.128.1.3', '10.128.0.3'],
          secondary_mac='42:01:0a:80:01:03',
          tertiary_mac='42:01:0a:80:00:03',
      ),
  )


def _sender_response(command: str, **unused_kwargs) -> tuple[str, str]:
  """Returns counters by command, independent of recompiles between rates."""
  if 'imix_port*.pcap' in command:
    return 'imix_port0.pcap\n', ''
  if 'lscpu' in command:
    return '6', ''
  if '[8;22H' in command:
    return '670441705', ''
  if '[7;22H' in command:
    return '11', ''
  if 'Updated descriptors' in command:
    return '4096', ''
  return '', ''


def _receiver_response(command: str, **unused_kwargs) -> tuple[str, str]:
  """Returns the same measured counters at each offered rate."""
  if '[7;22H' in command:
    return '670421930', ''
  if 'Updated descriptors' in command:
    return '4096', ''
  return '', ''


class DpdkPktgenImixBenchmarkTest(pkb_common_test_case.PkbCommonTestCase):

  def test_get_config_builds_spec(self):
    config = dpdk_pktgen_imix_benchmark.GetConfig({})

    spec = benchmark_config_spec.BenchmarkConfigSpec(
        dpdk_pktgen_imix_benchmark.BENCHMARK_NAME, flag_values=FLAGS, **config
    )
    self.assertCountEqual(spec.vm_groups, ['vm_1', 'vm_2'])
    self.assertEqual(
        spec.flags['dpdk_pktgen_tx_rx_lcores_list'], ['[2:1];[1:2]']
    )

  @parameterized.named_parameters(
      ('gcp', 'GCP', 'n4-standard-4'),
      ('aws', 'AWS', 'm7i.xlarge'),
      ('azure', 'Azure', 'Standard_D4s_v6'),
  )
  def test_default_vms_fit_control_tx_and_rx_cores(
      self, cloud: str, machine_type: str
  ):
    config = dpdk_pktgen_imix_benchmark.GetConfig({})

    self.assertEqual(
        [
            group['vm_spec'][cloud]['machine_type']
            for group in config['vm_groups'].values()
        ],
        [machine_type, machine_type],
    )

  def test_yaml_profile_preserves_repeated_sizes(self):
    config = dpdk_pktgen_imix_benchmark.GetConfig({
        'flags': {'dpdk_pktgen_imix_frame_sizes': [1518, 64, 64]},
    })
    spec = benchmark_config_spec.BenchmarkConfigSpec(
        dpdk_pktgen_imix_benchmark.BENCHMARK_NAME, flag_values=FLAGS, **config
    )

    with spec.RedirectFlags(FLAGS):
      self.assertEqual(FLAGS.dpdk_pktgen_imix_frame_sizes, [1518, 64, 64])

  @parameterized.named_parameters(
      ('empty', ''),
      ('missing_size', '64,,128'),
      ('non_integer', '64,128.5'),
      ('too_small', '63,570'),
      ('too_large', '64,1519'),
  )
  def test_rejects_invalid_profile(self, profile: str):
    with self.assertRaisesRegex(
        flags.IllegalFlagValueError, 'dpdk_pktgen_imix_frame_sizes'
    ):
      self.enter_context(
          flagsaver.as_parsed(dpdk_pktgen_imix_frame_sizes=profile)
      )

  def test_command_file_enables_pcap_before_setting_tx_burst(self):
    # Pktgen sends unpaced when the TX burst is set before pcap mode is enabled.
    command_file = pathlib.Path(
        data.ResourcePath('dpdk_pktgen/pktgen_imix.pkt')
    ).read_text()

    self.assertIn('set all count <WARMUP_COUNT>', command_file)
    self.assertLess(
        command_file.index('enable all pcap'),
        command_file.index('set all txburst'),
    )

  @flagsaver.flagsaver(ip_addresses='INTERNAL')
  def test_prepare_pushes_one_pcap_per_port(self):
    # On GCP the second DPDK NIC is port 0, so port 0 sends from 10.128.0.2.
    spec = _two_port_spec()
    sender_vm, receiver_vm = spec.vms
    pcaps = {}

    def _record_pcap(source_path: str, remote_path: str) -> None:
      pcaps[remote_path] = pathlib.Path(source_path).read_bytes()

    sender_vm.PushFile.side_effect = _record_pcap

    dpdk_pktgen_imix_benchmark.Prepare(spec)

    self.assertEqual(
        spec.config.flags['dpdk_pktgen_imix_frame_sizes'],
        [64, 64, 64, 570, 1518],
    )
    sender_vm.PushDataFile.assert_called_once_with(
        'dpdk_pktgen/pktgen_imix.pkt', 'Pktgen-DPDK/pktgen.pkt'
    )
    self.assertCountEqual(
        pcaps, ['Pktgen-DPDK/imix_port0.pcap', 'Pktgen-DPDK/imix_port1.pcap']
    )
    port_0_pcap = pcaps['Pktgen-DPDK/imix_port0.pcap']
    self.assertEqual(port_0_pcap[_FIRST_FRAME], _TCPDUMP_VERIFIED_64_BYTE_FRAME)
    # 17 cycles of 1000 packets, the first whole cycle count above 16384.
    self.assertLen(port_0_pcap, 7_956_024)
    self.assertEqual(
        pcaps['Pktgen-DPDK/imix_port1.pcap'][_FIRST_FRAME_SRC_IP],
        bytes([10, 128, 1, 2]),
    )
    receiver_vm.PushFile.assert_not_called()

  @parameterized.named_parameters(
      ('weighted', '128,64,128', (128, 64, 128)),
      ('fixed_size', '456', (456,)),
  )
  @flagsaver.flagsaver(ip_addresses='INTERNAL', dpdk_pktgen_num_flows=1)
  def test_prepare_replays_requested_sizes(
      self, profile: str, expected_sizes: tuple[int, ...]
  ):
    spec = _single_port_spec()
    sender_vm = spec.vms[0]
    record_sizes = []

    def _read_cycle(source_path: str, remote_path: str) -> None:
      del remote_path
      with open(source_path, 'rb') as pcap:
        pcap.read(_PCAP_HEADER_BYTES)
        for _ in expected_sizes:
          header = pcap.read(_PCAP_RECORD_HEADER_BYTES)
          _, _, length, _ = struct.unpack('<IIII', header)
          record_sizes.append(length + 4)  # Add the FCS omitted from the pcap.
          pcap.read(length)

    sender_vm.PushFile.side_effect = _read_cycle

    with flagsaver.as_parsed(dpdk_pktgen_imix_frame_sizes=profile):
      dpdk_pktgen_imix_benchmark.Prepare(spec)

    self.assertSequenceEqual(record_sizes, expected_sizes)
    self.assertSequenceEqual(
        spec.config.flags['dpdk_pktgen_imix_frame_sizes'], expected_sizes
    )

  @parameterized.named_parameters(('zero', 0), ('port_overflow', 59859))
  def test_invalid_flow_count_fails_before_provisioning(self, flows: int):
    config = _single_port_spec().config

    with flagsaver.flagsaver(dpdk_pktgen_num_flows=flows):
      with self.assertRaisesRegex(errors.Config.InvalidValue, 'flows'):
        dpdk_pktgen_imix_benchmark.CheckPrerequisites(config)

  @parameterized.named_parameters(('default', 200, 1000), ('many', 1024, 1024))
  @flagsaver.flagsaver(ip_addresses='INTERNAL')
  def test_warmup_covers_all_flows(self, flows: int, warmup: int):
    spec = _single_port_spec()

    with flagsaver.flagsaver(dpdk_pktgen_num_flows=flows):
      dpdk_pktgen_imix_benchmark.Prepare(spec)

    spec.vms[0].RemoteCommand.assert_any_call(
        f'sudo sed -i "s/<WARMUP_COUNT>/{warmup}/g" Pktgen-DPDK/pktgen.pkt'
    )

  @flagsaver.flagsaver(ip_addresses='INTERNAL')
  def test_run_only_restores_prepared_settings(self):
    spec = _single_port_spec()
    with flagsaver.as_parsed(
        dpdk_pktgen_duration='10',
        dpdk_pktgen_num_flows='1',
        dpdk_pktgen_tx_burst='32',
        dpdk_pktgen_rx_burst='128',
    ):
      dpdk_pktgen_imix_benchmark.Prepare(spec)

    with spec.config.RedirectFlags(FLAGS):
      self.assertEqual(FLAGS.dpdk_pktgen_duration, 10)
      self.assertEqual(FLAGS.dpdk_pktgen_num_flows, 1)
      self.assertEqual(FLAGS.dpdk_pktgen_tx_burst, 32)
      self.assertEqual(FLAGS.dpdk_pktgen_rx_burst, 128)

  @parameterized.named_parameters(
      ('duration', 'dpdk_pktgen_duration', '10'),
      ('flows', 'dpdk_pktgen_num_flows', '1'),
      ('tx_burst', 'dpdk_pktgen_tx_burst', '32'),
      ('rx_burst', 'dpdk_pktgen_rx_burst', '128'),
      ('descriptors', 'dpdk_pktgen_txd', '2048'),
      ('profile', 'dpdk_pktgen_imix_frame_sizes', '456'),
  )
  @flagsaver.flagsaver(ip_addresses='INTERNAL')
  def test_run_rejects_changed_settings(self, name: str, value: str):
    spec = _single_port_spec()
    dpdk_pktgen_imix_benchmark.Prepare(spec)

    with flagsaver.as_parsed(**{name: value}), spec.config.RedirectFlags(FLAGS):
      with self.assertRaisesRegex(
          errors.Config.InvalidValue, f'prepare stage.*{name}'
      ):
        dpdk_pktgen_imix_benchmark.Run(spec)

  @parameterized.named_parameters(
      ('none', 'imix_port*.pcap\n'),
      ('missing_first', 'imix_port1.pcap\n'),
      ('extra', 'imix_port0.pcap\nimix_port1.pcap\nimix_port2.pcap\n'),
  )
  @flagsaver.flagsaver(ip_addresses='INTERNAL')
  def test_run_rejects_mismatched_port_files(self, files: str):
    spec = _two_port_spec()
    dpdk_pktgen_imix_benchmark.Prepare(spec)
    spec.vms[0].RemoteCommand.return_value = (files, '')
    search = self.enter_context(
        mock.patch.object(
            dpdk_pktgen_benchmark, 'RunBinarySearch', autospec=True
        )
    )

    with self.assertRaisesRegex(errors.Config.InvalidValue, 'pcap'):
      dpdk_pktgen_imix_benchmark.Run(spec)
    search.assert_not_called()

  @flagsaver.flagsaver(ip_addresses='INTERNAL')
  def test_run_maps_pcaps_by_prepared_port_not_listing_order(self):
    spec = _two_port_spec()
    dpdk_pktgen_imix_benchmark.Prepare(spec)
    spec.vms[0].RemoteCommand.return_value = (
        'imix_port1.pcap\nimix_port0.pcap\n',
        '',
    )
    search = self.enter_context(
        mock.patch.object(
            dpdk_pktgen_benchmark,
            'RunBinarySearch',
            autospec=True,
            return_value=[],
        )
    )

    dpdk_pktgen_imix_benchmark.Run(spec)

    search.assert_called_once_with(
        spec, ' -s 0:imix_port0.pcap -s 1:imix_port1.pcap'
    )

  @parameterized.named_parameters(
      ('default', '64,64,64,570,1518', '60', 39.152637792),
      ('weighted', '128,64,128', '60', 7.925876448),
      ('resumed', '128,64,128', '10', 47.555262234667),
  )
  @flagsaver.as_parsed(
      ip_addresses='INTERNAL',
      dpdk_pktgen_packet_loss_threshold_rates=['1'],
      dpdk_pktgen_tx_rx_lcores_list='[8:1];[1:8]',
  )
  def test_run_replays_pcap_and_reports_l3_throughput(
      self, profile: str, duration: str, expected_gbps: float
  ):
    spec = _single_port_spec()
    sender_vm, receiver_vm = spec.vms
    with flagsaver.as_parsed(
        dpdk_pktgen_imix_frame_sizes=profile, dpdk_pktgen_duration=duration
    ):
      dpdk_pktgen_imix_benchmark.Prepare(spec)
    sender_vm.NumCpusForBenchmark.return_value = 22
    sender_vm.RemoteCommand.side_effect = _sender_response
    receiver_vm.RemoteCommand.side_effect = _receiver_response

    # The mock VMs don't need the delay between receiver and sender startup.
    with (
        spec.config.RedirectFlags(FLAGS),
        mock.patch.object(time, 'sleep', autospec=True),
    ):
      samples = dpdk_pktgen_imix_benchmark.Run(spec)

    self.assertEqual(
        [sample.metric for sample in samples],
        [
            'Total sender tx packets',
            'Total sender tx pps',
            'Total sender rx packets',
            'Total sender rx pps',
            'Total receiver rx packets',
            'Total receiver rx pps',
            'Total receiver rx L3 throughput',
            'packet loss rate',
        ],
    )
    throughput = samples[6]
    # 670,421,930 packets over the prepared duration at the mix's mean L3 size.
    self.assertAlmostEqual(throughput.value, expected_gbps)
    self.assertEqual(throughput.unit, 'Gbps')
    for sample in samples:
      self.assertEqual(sample.metadata['dpdk_pktgen_imix_frame_sizes'], profile)
      self.assertNotIn('dpdk_pktgen_packet_size', sample.metadata)
    sender_commands = [
        call.args[0] for call in sender_vm.RemoteCommand.call_args_list
    ]
    self.assertIn(
        'cd Pktgen-DPDK && sudo ./usr/local/bin/pktgen -l 0,1,8 -n 6 --'
        ' --txd=8192 --rxd=8192 -m "[8:1].0" -s 0:imix_port0.pcap'
        ' -f pktgen.pkt > pktgen_stdout.log 2>&1',
        sender_commands,
    )
    receiver_commands = [
        call.args[0] for call in receiver_vm.RemoteCommand.call_args_list
    ]
    self.assertIn(
        'cd Pktgen-DPDK && sudo ./usr/local/bin/pktgen -l 0,1,8 -n 6 --'
        ' --txd=8192 --rxd=8192 -m "[1:8].0" -f pktgen.pkt'
        ' > pktgen_stdout.log 2>&1',
        receiver_commands,
    )


if __name__ == '__main__':
  absltest.main()
