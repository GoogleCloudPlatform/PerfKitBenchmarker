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

import collections
from collections.abc import Mapping
import functools

from absl.testing import absltest
from absl.testing import parameterized
from perfkitbenchmarker.linux_benchmarks import dpdk_pktgen_imix_pcap

_SRC_MAC = '42:01:0a:80:00:02'
_DST_MAC = '42:01:0a:80:00:03'
_SRC_IP = '10.128.0.2'
_DST_IP = '10.128.0.3'
_FCS_BYTES = 4
_UDP_PORTS = slice(34, 38)
_UDP_CHECKSUM = slice(40, 42)

# Frames from 10.128.0.2:1234 to 10.128.0.3:5678 that `tcpdump -vv` decoded
# with a valid IPv4 header checksum and `udp sum ok`.
_TCPDUMP_VERIFIED_64_BYTE_FRAME = bytes.fromhex(
    '42010a80000342010a8000020800'
    '4500002e00004000401125bb0a8000020a800003'
    '04d2162e001a1af8'
    '6162636465666768696a6b6c6d6e6f707172'
)
_TCPDUMP_VERIFIED_65_BYTE_FRAME = bytes.fromhex(
    '42010a80000342010a8000020800'
    '4500002f00004000401125ba0a8000020a800003'
    '04d2162e001ba7f5'
    '6162636465666768696a6b6c6d6e6f70717273'
)
_PCAP_HEADER = bytes.fromhex('d4c3b2a1020004000000000000000000ffff000001000000')
_PCAP_RECORD_HEADER_OF_60_BYTES = bytes.fromhex(
    '00000000000000003c0000003c000000'
)
_PCAP_RECORD_HEADER_OF_61_BYTES = bytes.fromhex(
    '00000000000000003d0000003d000000'
)

_build_imix_frames = functools.partial(
    dpdk_pktgen_imix_pcap.BuildImixFrames,
    src_mac=_SRC_MAC,
    dst_mac=_DST_MAC,
    src_ip=_SRC_IP,
    dst_ip=_DST_IP,
    min_packets=1,
)


class AverageL3BytesTest(absltest.TestCase):

  def test_imix_averages_438_bytes(self):
    average = dpdk_pktgen_imix_pcap.AverageL3Bytes(
        dpdk_pktgen_imix_pcap.IMIX_FRAME_SIZES
    )

    self.assertEqual(average, 438.0)


class BuildImixFramesTest(parameterized.TestCase):

  @parameterized.named_parameters(
      dict(
          testcase_name='even_length',
          frame_size=64,
          expected_frame=_TCPDUMP_VERIFIED_64_BYTE_FRAME,
      ),
      dict(
          testcase_name='odd_length',
          frame_size=65,
          expected_frame=_TCPDUMP_VERIFIED_65_BYTE_FRAME,
      ),
  )
  def test_frame_matches_tcpdump_verified_frame(
      self, frame_size: int, expected_frame: bytes
  ):
    frames = _build_imix_frames(num_flows=1, frame_sizes=(frame_size,))

    self.assertEqual(frames, [expected_frame])

  @parameterized.named_parameters(
      dict(testcase_name='imix_medium', frame_size=570, expected_bytes=566),
      dict(testcase_name='imix_large', frame_size=1518, expected_bytes=1514),
  )
  def test_frame_omits_fcs(self, frame_size: int, expected_bytes: int):
    frames = _build_imix_frames(num_flows=1, frame_sizes=(frame_size,))

    self.assertLen(frames[0], expected_bytes)

  def test_sends_zero_udp_checksum_as_all_ones(self):
    # The UDP checksum of flow 0 from this source address computes to zero;
    # tcpdump reports `udp sum ok` for the resulting frame.
    frames = _build_imix_frames(
        num_flows=1, frame_sizes=(64,), src_ip='10.128.26.250'
    )

    self.assertEqual(frames[0][_UDP_CHECKSUM], b'\xff\xff')

  @parameterized.named_parameters(
      dict(
          testcase_name='200_flows',
          num_flows=200,
          expected_packets_by_size={64: 600, 570: 200, 1518: 200},
      ),
      dict(
          testcase_name='flow_count_not_multiple_of_pattern',
          num_flows=66,
          expected_packets_by_size={64: 198, 570: 66, 1518: 66},
      ),
      dict(
          testcase_name='fewer_flows_than_pattern',
          num_flows=4,
          expected_packets_by_size={64: 12, 570: 4, 1518: 4},
      ),
  )
  def test_one_cycle_of_imix_sizes_is_60_20_20(
      self, num_flows: int, expected_packets_by_size: Mapping[int, int]
  ):
    frames = _build_imix_frames(
        num_flows=num_flows,
        frame_sizes=dpdk_pktgen_imix_pcap.IMIX_FRAME_SIZES,
    )

    packets_by_size = collections.Counter(
        len(frame) + _FCS_BYTES for frame in frames
    )
    self.assertEqual(packets_by_size, expected_packets_by_size)

  def test_first_packets_touch_every_flow(self):
    frames = _build_imix_frames(
        num_flows=200, frame_sizes=dpdk_pktgen_imix_pcap.IMIX_FRAME_SIZES
    )

    leading_flows = {frame[_UDP_PORTS] for frame in frames[:200]}
    self.assertLen(leading_flows, 200)

  def test_every_flow_carries_every_size(self):
    frames = _build_imix_frames(
        num_flows=4, frame_sizes=dpdk_pktgen_imix_pcap.IMIX_FRAME_SIZES
    )

    flow_and_size_pairs = {
        (frame[_UDP_PORTS], len(frame) + _FCS_BYTES) for frame in frames
    }
    # 4 flows, each with the 3 distinct sizes of the mix.
    self.assertLen(flow_and_size_pairs, 12)

  @parameterized.named_parameters(
      dict(testcase_name='zero', min_packets=0, expected_packets=1000),
      dict(testcase_name='one_cycle', min_packets=1000, expected_packets=1000),
      dict(testcase_name='rounds_up', min_packets=1001, expected_packets=2000),
  )
  def test_repeats_whole_cycles(self, min_packets: int, expected_packets: int):
    frames = _build_imix_frames(
        num_flows=200,
        min_packets=min_packets,
        frame_sizes=dpdk_pktgen_imix_pcap.IMIX_FRAME_SIZES,
    )

    self.assertLen(frames, expected_packets)

  def test_accepts_flow_count_that_ends_at_port_65535(self):
    frames = _build_imix_frames(num_flows=59858, frame_sizes=(64,))

    self.assertLen(frames, 59858)

  @parameterized.named_parameters(
      dict(
          testcase_name='zero_flows',
          num_flows=0,
          expected_message='num_flows must be at least 1',
      ),
      dict(
          testcase_name='first_flow_count_past_port_65535',
          num_flows=59859,
          expected_message='59859 flows exceed UDP port 65535',
      ),
  )
  def test_rejects_flow_count(self, num_flows: int, expected_message: str):
    with self.assertRaisesRegex(ValueError, expected_message):
      _build_imix_frames(num_flows=num_flows, frame_sizes=(64,))

  @parameterized.named_parameters(
      dict(
          testcase_name='mac',
          src_mac='42:01:0a',
          src_ip=_SRC_IP,
          expected_message='Invalid MAC address',
      ),
      dict(
          testcase_name='ipv4',
          src_mac=_SRC_MAC,
          src_ip='10.128.0',
          expected_message='Expected 4 octets',
      ),
  )
  def test_rejects_malformed_address(
      self, src_mac: str, src_ip: str, expected_message: str
  ):
    with self.assertRaisesRegex(ValueError, expected_message):
      _build_imix_frames(
          num_flows=1, frame_sizes=(64,), src_mac=src_mac, src_ip=src_ip
      )

  def test_rejects_frame_below_ethernet_minimum(self):
    with self.assertRaisesRegex(ValueError, 'Frame size 63 is below 64'):
      _build_imix_frames(num_flows=1, frame_sizes=(63,))


class PcapBytesTest(absltest.TestCase):

  def test_writes_global_header_then_one_record_per_frame(self):
    data = dpdk_pktgen_imix_pcap.PcapBytes(
        [_TCPDUMP_VERIFIED_64_BYTE_FRAME, _TCPDUMP_VERIFIED_65_BYTE_FRAME]
    )

    self.assertEqual(
        data,
        _PCAP_HEADER
        + _PCAP_RECORD_HEADER_OF_60_BYTES
        + _TCPDUMP_VERIFIED_64_BYTE_FRAME
        + _PCAP_RECORD_HEADER_OF_61_BYTES
        + _TCPDUMP_VERIFIED_65_BYTE_FRAME,
    )


if __name__ == '__main__':
  absltest.main()
