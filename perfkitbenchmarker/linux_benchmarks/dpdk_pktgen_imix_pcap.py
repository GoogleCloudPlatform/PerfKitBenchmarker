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
"""Builds the pcap file that DPDK Pktgen replays to send an IMIX.

Sizes are Ethernet frame sizes on the wire, including the 4-byte FCS, which is
the unit Pktgen's `size` uses. A pcap record does not hold the FCS, so each
record is 4 bytes shorter than its frame size.
"""

from collections.abc import Iterable, Sequence
import ipaddress
import math
import struct

# 60% 64-byte, 20% 570-byte and 20% 1518-byte frames, as a 3:1:1 pattern.
IMIX_FRAME_SIZES = (64, 64, 64, 570, 1518)

_FCS_BYTES = 4
_MAC_BYTES = 6
_ETH_HEADER_BYTES = 14
_IPV4_HEADER_BYTES = 20
_UDP_HEADER_BYTES = 8
_L2_OVERHEAD_BYTES = _ETH_HEADER_BYTES + _FCS_BYTES
_MIN_FRAME_BYTES = 64
_ETHERTYPE_IPV4 = 0x0800
_IPV4_VERSION_AND_HEADER_WORDS = 0x45
_IPV4_DONT_FRAGMENT = 0x4000
_IPV4_TTL = 64
_IPPROTO_UDP = 17
_IPV4_HEADER = struct.Struct('!BBHHHBBH4s4s')
_UDP_HEADER = struct.Struct('!HHHH')
_UDP_PSEUDO_HEADER_TAIL = struct.Struct('!BBH')
# A transmitted UDP checksum of 0 means "no checksum", so a computed 0 is sent
# as all ones.
_UDP_ZERO_CHECKSUM_ON_WIRE = 0xFFFF
_MAX_UDP_PORT = 65535
# The port pairing of the range-mode Pktgen command files.
_SRC_PORT_BASE = 1234
_DST_PORT_BASE = 5678
_PAYLOAD_PATTERN = b'abcdefghijklmnopqrstuvwxyz012345'
_PCAP_MAGIC = 0xA1B2C3D4
_PCAP_VERSION = (2, 4)
_PCAP_SNAPLEN = 65535
_PCAP_LINKTYPE_ETHERNET = 1
_PCAP_GLOBAL_HEADER = struct.Struct('<IHHiIII')
_PCAP_RECORD_HEADER = struct.Struct('<IIII')


def AverageL3Bytes(frame_sizes: Sequence[int]) -> float:
  """Returns the average IP packet size of frames of the given sizes."""
  return sum(frame_sizes) / len(frame_sizes) - _L2_OVERHEAD_BYTES


def _Checksum(data: bytes) -> int:
  """Returns the Internet checksum (RFC 1071) of `data`."""
  padded = data + b'\x00' * (len(data) % 2)
  total = sum(struct.unpack(f'!{len(padded) // 2}H', padded))
  while total >> 16:
    total = (total & 0xFFFF) + (total >> 16)
  return ~total & 0xFFFF


def _MacBytes(mac: str) -> bytes:
  """Returns the 6 bytes of a MAC written as `aa:bb:cc:dd:ee:ff`."""
  raw = bytes.fromhex(mac.replace(':', ''))
  if len(raw) != _MAC_BYTES:
    raise ValueError(f'Invalid MAC address: {mac!r}')
  return raw


def _BuildFrame(
    *,
    src_mac: bytes,
    dst_mac: bytes,
    src_ip: bytes,
    dst_ip: bytes,
    src_port: int,
    dst_port: int,
    frame_size: int,
) -> bytes:
  """Builds one Ethernet/IPv4/UDP frame without the FCS.

  Args:
    src_mac: Source MAC address, 6 packed bytes.
    dst_mac: Destination MAC address, 6 packed bytes.
    src_ip: Source IPv4 address, 4 packed bytes.
    dst_ip: Destination IPv4 address, 4 packed bytes.
    src_port: UDP source port.
    dst_port: UDP destination port.
    frame_size: Frame size on the wire in bytes, including the 4-byte FCS.

  Returns:
    The frame bytes, `frame_size - 4` long, with valid IPv4 and UDP checksums.

  Raises:
    ValueError: If `frame_size` is below the 64-byte Ethernet minimum.
  """
  if frame_size < _MIN_FRAME_BYTES:
    raise ValueError(f'Frame size {frame_size} is below {_MIN_FRAME_BYTES}.')
  ip_total_len = frame_size - _L2_OVERHEAD_BYTES
  udp_len = ip_total_len - _IPV4_HEADER_BYTES
  payload_len = udp_len - _UDP_HEADER_BYTES
  pattern_repeats = payload_len // len(_PAYLOAD_PATTERN) + 1
  payload = (_PAYLOAD_PATTERN * pattern_repeats)[:payload_len]

  ip_fields = (
      _IPV4_VERSION_AND_HEADER_WORDS,
      0,  # DSCP and ECN.
      ip_total_len,
      0,  # Identification.
      _IPV4_DONT_FRAGMENT,
      _IPV4_TTL,
      _IPPROTO_UDP,
  )
  ip_checksum = _Checksum(_IPV4_HEADER.pack(*ip_fields, 0, src_ip, dst_ip))
  ip_header = _IPV4_HEADER.pack(*ip_fields, ip_checksum, src_ip, dst_ip)

  pseudo_header = (
      src_ip + dst_ip + _UDP_PSEUDO_HEADER_TAIL.pack(0, _IPPROTO_UDP, udp_len)
  )
  udp_header_without_checksum = _UDP_HEADER.pack(src_port, dst_port, udp_len, 0)
  udp_checksum = (
      _Checksum(pseudo_header + udp_header_without_checksum + payload)
      or _UDP_ZERO_CHECKSUM_ON_WIRE
  )
  udp_header = _UDP_HEADER.pack(src_port, dst_port, udp_len, udp_checksum)

  eth_header = dst_mac + src_mac + struct.pack('!H', _ETHERTYPE_IPV4)
  return eth_header + ip_header + udp_header + payload


def ValidateFlowCount(num_flows: int) -> None:
  """Raises ValueError if the flows cannot use distinct UDP port pairs."""
  if num_flows < 1:
    raise ValueError(f'num_flows must be at least 1, got {num_flows}.')
  if _DST_PORT_BASE + num_flows - 1 > _MAX_UDP_PORT:
    raise ValueError(f'{num_flows} flows exceed UDP port {_MAX_UDP_PORT}.')


def BuildImixFrames(
    *,
    src_mac: str,
    dst_mac: str,
    src_ip: str,
    dst_ip: str,
    num_flows: int,
    min_packets: int,
    frame_sizes: Sequence[int],
) -> list[bytes]:
  """Builds the ordered frame list for an IMIX pcap.

  One cycle holds `num_flows * len(frame_sizes)` frames. Block `b` of a cycle
  sends flow `f` with size `frame_sizes[(f + b) % len(frame_sizes)]`, so a cycle
  has the exact size ratio of `frame_sizes` for any flow count, every flow
  carries each pattern entry once, and the first `num_flows` frames touch every
  flow. Flow `f` uses UDP ports `1234 + f` and `5678 + f`.

  Args:
    src_mac: Sender MAC address, colon separated.
    dst_mac: Receiver MAC address, colon separated.
    src_ip: Sender IPv4 address.
    dst_ip: Receiver IPv4 address.
    num_flows: Number of UDP flows.
    min_packets: Lower bound on the packet count. Whole cycles are repeated
      until it is reached, and at least one cycle is always built.
    frame_sizes: Size pattern in bytes on the wire, FCS included.

  Returns:
    The frames in transmit order, each without its FCS.

  Raises:
    ValueError: If `num_flows` is below 1 or needs a UDP port above 65535, a
      MAC or IPv4 address is malformed, or a frame size is below the 64-byte
      minimum.
  """
  ValidateFlowCount(num_flows)
  src_mac_bytes = _MacBytes(src_mac)
  dst_mac_bytes = _MacBytes(dst_mac)
  src_ip_bytes = ipaddress.IPv4Address(src_ip).packed
  dst_ip_bytes = ipaddress.IPv4Address(dst_ip).packed

  cycle = []
  for block in range(len(frame_sizes)):
    for flow in range(num_flows):
      cycle.append(
          _BuildFrame(
              src_mac=src_mac_bytes,
              dst_mac=dst_mac_bytes,
              src_ip=src_ip_bytes,
              dst_ip=dst_ip_bytes,
              src_port=_SRC_PORT_BASE + flow,
              dst_port=_DST_PORT_BASE + flow,
              frame_size=frame_sizes[(flow + block) % len(frame_sizes)],
          )
      )
  num_cycles = max(1, math.ceil(min_packets / len(cycle)))
  return cycle * num_cycles


def PcapBytes(frames: Iterable[bytes]) -> bytes:
  """Returns `frames` serialized as a little-endian classic pcap file."""
  global_header = _PCAP_GLOBAL_HEADER.pack(
      _PCAP_MAGIC,
      *_PCAP_VERSION,
      0,  # Time zone offset.
      0,  # Timestamp accuracy.
      _PCAP_SNAPLEN,
      _PCAP_LINKTYPE_ETHERNET,
  )
  # Every record carries a zero timestamp (seconds, then microseconds).
  records = (
      _PCAP_RECORD_HEADER.pack(0, 0, len(frame), len(frame)) + frame
      for frame in frames
  )
  return global_header + b''.join(records)
