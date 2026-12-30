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
"""Tests stdout parsing for dpdk_pktgen_benchmark."""

import os
import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from absl.testing import parameterized
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import errors
from perfkitbenchmarker import sample
from perfkitbenchmarker.linux_benchmarks import dpdk_pktgen_benchmark

FLAGS = flags.FLAGS
FLAGS.mark_as_parsed()

DATA_FILENAMES = [
    'sender_stdout.txt',
    'receiver_stdout.txt',
]


def _load_data(filename):
  path = os.path.join(
      os.path.dirname(__file__), '..', 'data', 'dpdk', 'dpdk_pktgen', filename
  )
  with open(path) as fp:
    data = fp.read().strip('\n')
  return data


class DpdkBenchmarkTestCase(parameterized.TestCase, unittest.TestCase):

  def setUp(self):
    super().setUp()
    # Load data
    self.sender_stdout = _load_data(DATA_FILENAMES[0])
    self.receiver_stdout = _load_data(DATA_FILENAMES[1])

    self.expected_output_samples = [
        sample.Sample(
            'Total sender tx packets',
            670441705,
            'packets',
            {},
        ),
        sample.Sample(
            'Total sender tx pps',
            11174028,
            'packets/s',
            {},
        ),
        sample.Sample(
            'Total sender rx packets',
            11,
            'packets',
            {},
        ),
        sample.Sample(
            'Total sender rx pps',
            0,
            'packets/s',
            {},
        ),
        sample.Sample(
            'Total receiver rx packets',
            670421930,
            'packets',
            {},
        ),
        sample.Sample(
            'Total receiver rx pps',
            11173698,
            'packets/s',
            {},
        ),
        sample.Sample(
            'packet loss rate',
            0.00002949548014767369,
            'rate (1=100%)',
            {},
        ),
    ]

    self.bm_spec = mock.MagicMock(spec=benchmark_spec.BenchmarkSpec)
    self.bm_spec.vms = [mock.MagicMock(), mock.MagicMock()]
    self.bm_spec.vms[0].NumCpusForBenchmark.return_value = 22
    self.bm_spec.vms[0].tertiary_nic_bus_info = None
    self.bm_spec.vms[1].tertiary_nic_bus_info = None

  @flagsaver.flagsaver(
      dpdk_pktgen_packet_loss_threshold_rates=[1],
      dpdk_pktgen_tx_rx_lcores_list=['[8:1];[1:8]'],
  )
  def testClientServerStdout(self):
    self.bm_spec.vms[0].RemoteCommand.side_effect = [
        ('6', ''),
        ('', ''),
        ('', ''),
        (self.sender_stdout, ''),
    ] + [
        (670441705, ''),
        (11, ''),
        ('4096\n', ''),  # Effective TX descriptors.
        ('', ''),
    ] * 25
    self.bm_spec.vms[1].RemoteCommand.side_effect = [
        (self.receiver_stdout, ''),
        (670421930, ''),
        ('4096\n', ''),  # Effective RX descriptors.
    ] * 25
    output_samples = dpdk_pktgen_benchmark.Run(self.bm_spec)

    # Compare each element except timestamp for each sample
    self.assertEqual(len(output_samples), len(self.expected_output_samples))
    for sample_idx in range(len(output_samples)):
      output_sample = output_samples[sample_idx]
      expected_output_sample = self.expected_output_samples[sample_idx]
      self.assertEqual(
          output_sample.metric,
          expected_output_sample.metric,
      )
      self.assertEqual(
          output_sample.value,
          expected_output_sample.value,
      )
    self.assertEqual(
        output_samples[0].metadata['dpdk_pktgen_rxd_effective'], 4096
    )
    self.assertEqual(
        output_samples[0].metadata['dpdk_pktgen_txd_effective'], 4096
    )
    for vm_idx in (0, 1):
      pktgen_cmds = [
          call.args[0]
          for call in self.bm_spec.vms[vm_idx].RemoteCommand.call_args_list
          if './usr/local/bin/pktgen' in call.args[0]
      ]
      self.assertNotEmpty(pktgen_cmds)
      for cmd in pktgen_cmds:
        self.assertIn(' -l 0,1,8 -n ', cmd)
        self.assertNotIn(' -l 0-15 ', cmd)

  @parameterized.named_parameters(
      dict(
          testcase_name='single_port',
          core_spec='[2:1]',
          max_lcores=16,
          expected='0,1,2',
      ),
      dict(
          testcase_name='discontiguous_single_port',
          core_spec='[8:1]',
          max_lcores=16,
          expected='0,1,8',
      ),
      dict(
          testcase_name='multi_port_smt_discontiguous',
          core_spec='[6:1-5]#[14:9-13]',
          max_lcores=16,
          expected='0,1,2,3,4,5,6,9,10,11,12,13,14',
      ),
      dict(
          testcase_name='slash_separated_cores',
          core_spec='[1/3:2/4]',
          max_lcores=16,
          expected='0,1,2,3,4',
      ),
      dict(
          testcase_name='high_core_ids',
          core_spec='[2:1]#[51:52]',
          max_lcores=128,
          expected='0,1,2,51,52',
      ),
      dict(
          testcase_name='multi_nic_128_lcores',
          core_spec='[8:1-7]#[16:9-15]',
          max_lcores=128,
          expected='0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16',
      ),
  )
  def testFormatLcoreList(self, core_spec, max_lcores, expected):
    self.assertEqual(
        dpdk_pktgen_benchmark._FormatLcoreList(core_spec, max_lcores),
        expected,
    )

  @parameterized.named_parameters(
      dict(
          testcase_name='core_exceeds_max_lcores',
          core_spec='[8:1-7]#[16:9-15]',
          max_lcores=16,
      ),
      dict(
          testcase_name='non_positive_max_lcores',
          core_spec='[2:1]',
          max_lcores=0,
      ),
  )
  def testFormatLcoreListOutOfRange(self, core_spec, max_lcores):
    with self.assertRaises(errors.Config.InvalidValue):
      dpdk_pktgen_benchmark._FormatLcoreList(core_spec, max_lcores)

  @parameterized.named_parameters(
      dict(
          testcase_name='one_dpdk_nic',
          sender_tertiary_mac=None,
          receiver_tertiary_mac=None,
          expected_pktgen_file='dpdk_pktgen/pktgen.pkt',
          expected_ports=[
              dpdk_pktgen_benchmark.PktgenPort(
                  sender_ip='10.0.1.2',
                  sender_mac='02:00:00:00:01:02',
                  receiver_ip='10.0.1.3',
                  receiver_mac='02:00:00:00:01:03',
              ),
          ],
      ),
      # On GCP the second DPDK NIC is Pktgen port 0.
      dict(
          testcase_name='two_dpdk_nics_on_gcp',
          sender_tertiary_mac='02:00:00:00:02:02',
          receiver_tertiary_mac='02:00:00:00:02:03',
          expected_pktgen_file='dpdk_pktgen/pktgen_2nics.pkt',
          expected_ports=[
              dpdk_pktgen_benchmark.PktgenPort(
                  sender_ip='10.0.2.2',
                  sender_mac='02:00:00:00:02:02',
                  receiver_ip='10.0.2.3',
                  receiver_mac='02:00:00:00:02:03',
              ),
              dpdk_pktgen_benchmark.PktgenPort(
                  sender_ip='10.0.1.2',
                  sender_mac='02:00:00:00:01:02',
                  receiver_ip='10.0.1.3',
                  receiver_mac='02:00:00:00:01:03',
              ),
          ],
      ),
  )
  @flagsaver.flagsaver(ip_addresses='INTERNAL')
  def testPreparePktgen(
      self,
      sender_tertiary_mac,
      receiver_tertiary_mac,
      expected_pktgen_file,
      expected_ports,
  ):
    sender_vm, receiver_vm = self.bm_spec.vms
    sender_vm.CLOUD = 'GCP'
    sender_vm.GetInternalIPs.return_value = ['10.0.0.2', '10.0.1.2', '10.0.2.2']
    sender_vm.secondary_mac_addr = '02:00:00:00:01:02'
    sender_vm.tertiary_mac_addr = sender_tertiary_mac
    receiver_vm.GetInternalIPs.return_value = [
        '10.0.0.3',
        '10.0.1.3',
        '10.0.2.3',
    ]
    receiver_vm.secondary_mac_addr = '02:00:00:00:01:03'
    receiver_vm.tertiary_mac_addr = receiver_tertiary_mac

    ports = dpdk_pktgen_benchmark.PreparePktgen(self.bm_spec)

    sender_vm.PushDataFile.assert_called_once_with(
        expected_pktgen_file, 'Pktgen-DPDK/pktgen.pkt'
    )
    self.assertEqual(ports, expected_ports)

  @parameterized.named_parameters(
      dict(
          testcase_name='single_port',
          total_pkts=600_000_000,
          duration=60,
          num_ports=1,
          expected_pps=10_000_000,
      ),
      dict(
          testcase_name='two_ports',
          total_pkts=600_000_000,
          duration=60,
          num_ports=2,
          expected_pps=5_000_000,
      ),
      dict(
          testcase_name='floor_division',
          total_pkts=601,
          duration=60,
          num_ports=2,
          expected_pps=5,
      ),
      dict(
          testcase_name='negative_passthrough',
          total_pkts=-1,
          duration=60,
          num_ports=2,
          expected_pps=-1,
      ),
  )
  def testPerPortPps(self, total_pkts, duration, num_ports, expected_pps):
    self.assertEqual(
        dpdk_pktgen_benchmark._PerPortPps(total_pkts, duration, num_ports),
        expected_pps,
    )


if __name__ == '__main__':
  unittest.main()
