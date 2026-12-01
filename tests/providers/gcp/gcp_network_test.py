# Copyright 2019 PerfKitBenchmarker Authors. All rights reserved.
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
"""Tests for perfkitbenchmarker.providers.gcp.gce_network."""

import builtins
import contextlib
from typing import Any
import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from absl.testing import parameterized
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import configs
from perfkitbenchmarker import errors
from perfkitbenchmarker import linux_benchmarks
from perfkitbenchmarker import placement_group
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.configs import benchmark_config_spec
from perfkitbenchmarker.providers.gcp import gce_network
from perfkitbenchmarker.providers.gcp import gce_placement_group
from perfkitbenchmarker.providers.gcp import gce_virtual_machine
from tests import pkb_common_test_case

FLAGS = flags.FLAGS

_PROJECT = 'project'
_CLOUD = 'GCP'
_BENCHMARK_NAME = 'iperf'
_URI = 'uri45678'
_COMPONENT = 'test_component'

_CFG_DEFAULT_DEFAULT = """
iperf:
  vm_groups:
    vm_1:
      cloud: GCP
      vm_spec:
        GCP:
            zone: us-west1-b
            machine_type: n1-standard-4
    vm_2:
      cloud: GCP
      vm_spec:
        GCP:
            zone: us-central1-c
            machine_type: n1-standard-4
"""

_CFG_MULTI_MULTI = """
iperf:
  vm_groups:
    vm_1:
      cloud: GCP
      cidr: 10.0.1.0/24
      vm_spec:
        GCP:
            zone: us-west1-b
            machine_type: n1-standard-4
    vm_2:
      cloud: GCP
      cidr: 192.168.1.0/24
      vm_spec:
        GCP:
            zone: us-central1-c
            machine_type: n1-standard-4
"""

_CFG_DEFAULT_MULTI = """
iperf:
  vm_groups:
    vm_1:
      cloud: GCP
      vm_spec:
        GCP:
            zone: us-west1-b
            machine_type: n1-standard-4
    vm_2:
      cloud: GCP
      cidr: 192.168.1.0/24
      vm_spec:
        GCP:
            zone: us-central1-c
            machine_type: n1-standard-4
"""

_CFG_SAME_ZONE_AND_CIDR = """
iperf:
  vm_groups:
    vm_1:
      cloud: GCP
      cidr: 10.0.1.0/24
      vm_spec:
        GCP:
            zone: us-west1-b
            machine_type: n1-standard-4
    vm_2:
      cloud: GCP
      cidr: 10.0.1.0/24
      vm_spec:
        GCP:
            zone: us-west1-b
            machine_type: n1-standard-4
"""

_CFG_SAME_ZONE_DIFF_CIDR = """
iperf:
  vm_groups:
    vm_1:
      cloud: GCP
      cidr: 10.0.1.0/24
      vm_spec:
        GCP:
            zone: us-west1-b
            machine_type: n1-standard-4
    vm_2:
      cloud: GCP
      cidr: 10.0.2.0/24
      vm_spec:
        GCP:
            zone: us-west1-b
            machine_type: n1-standard-4
"""

_REGEX_GCE_NET_NAMES = r'(?:[a-z](?:[-a-z0-9]{0,61}[a-z0-9])?)'
_REGEX_GCE_FW_NAMES = r'(?:[a-z](?:[-a-z0-9]{0,61}[a-z0-9])?)'


class BaseGceNetworkTest(pkb_common_test_case.PkbCommonTestCase):

  def _CreateBenchmarkSpecFromYaml(
      self, yaml_string, benchmark_name=_BENCHMARK_NAME
  ):
    config = configs.LoadConfig(yaml_string, {}, benchmark_name)
    return self._CreateBenchmarkSpecFromConfigDict(config, benchmark_name)

  def _CreateBenchmarkSpecFromConfigDict(self, config_dict, benchmark_name):
    config_spec = benchmark_config_spec.BenchmarkConfigSpec(
        benchmark_name, flag_values=FLAGS, **config_dict
    )
    benchmark_module = next(
        b
        for b in linux_benchmarks.BENCHMARKS
        if b.BENCHMARK_NAME == benchmark_name
    )
    return benchmark_spec.BenchmarkSpec(benchmark_module, config_spec, _URI)


class TestGceNetworkConfig(BaseGceNetworkTest):

  def testLoadDefaultConfig(self):
    spec = self._CreateBenchmarkSpecFromYaml(_CFG_DEFAULT_DEFAULT)
    with PatchCriticalObjects([('', '', 0)]):
      spec.ConstructVirtualMachines()

      expected = {'cidr': None}
      actual_vm_1 = spec.custom_subnets['vm_1']
      self.assertEqual(actual_vm_1, {**actual_vm_1, **expected})
      actual_vm_2 = spec.custom_subnets['vm_2']
      self.assertEqual(actual_vm_2, {**actual_vm_2, **expected})
      self.assertLen(spec.networks, 1)
      for k in spec.networks.keys():
        self.assertCountEqual(['10.0.0.0/8'], spec.networks[k].all_nets)

  def testLoadDefaultConfigWithFlags(self):
    FLAGS.gce_subnet_region = 'us-north1-b'
    FLAGS.gce_subnet_addr = '1.2.3.4/33'

    spec = self._CreateBenchmarkSpecFromYaml(_CFG_DEFAULT_DEFAULT)
    with PatchCriticalObjects([('', '', 0)]):
      spec.ConstructVirtualMachines()

      expected = {'cidr': None}
      actual_vm_1 = spec.custom_subnets['vm_1']
      self.assertEqual(actual_vm_1, {**actual_vm_1, **expected})
      actual_vm_2 = spec.custom_subnets['vm_2']
      self.assertEqual(actual_vm_2, {**actual_vm_2, **expected})
      self.assertLen(spec.networks, 1)
      for k in spec.networks.keys():
        self.assertCountEqual(['1.2.3.4/33'], spec.networks[k].all_nets)

  def testLoadCustomConfig(self):
    spec = self._CreateBenchmarkSpecFromYaml(_CFG_MULTI_MULTI)
    with PatchCriticalObjects([('', '', 0)]):
      spec.ConstructVirtualMachines()

      expected_vm_1 = {'cidr': '10.0.1.0/24'}
      actual_vm_1 = spec.custom_subnets['vm_1']
      self.assertEqual(actual_vm_1, {**actual_vm_1, **expected_vm_1})

      expected_vm_2 = {'cidr': '192.168.1.0/24'}
      actual_vm_2 = spec.custom_subnets['vm_2']
      self.assertEqual(actual_vm_2, {**actual_vm_2, **expected_vm_2})
      self.assertLen(spec.networks, 2)
      for k in spec.networks.keys():
        self.assertCountEqual(
            ['192.168.1.0/24', '10.0.1.0/24'], spec.networks[k].all_nets
        )

  def testLoadCustomConfigWithFlags(self):
    FLAGS.gce_subnet_region = 'us-north1-b'
    FLAGS.gce_subnet_addr = '1.2.3.4/33'

    spec = self._CreateBenchmarkSpecFromYaml(_CFG_MULTI_MULTI)
    with PatchCriticalObjects([('', '', 0)]):
      spec.ConstructVirtualMachines()

      expected_vm_1 = {'cidr': '10.0.1.0/24'}
      actual_vm_1 = spec.custom_subnets['vm_1']
      self.assertEqual(actual_vm_1, {**actual_vm_1, **expected_vm_1})

      expected_vm_2 = {'cidr': '192.168.1.0/24'}
      actual_vm_2 = spec.custom_subnets['vm_2']
      self.assertEqual(actual_vm_2, {**actual_vm_2, **expected_vm_2})
      self.assertLen(spec.networks, 2)
      for k in spec.networks.keys():
        self.assertCountEqual(
            ['192.168.1.0/24', '10.0.1.0/24'], spec.networks[k].all_nets
        )

  def testLoadMixedConfig(self):
    spec = self._CreateBenchmarkSpecFromYaml(_CFG_DEFAULT_MULTI)
    with PatchCriticalObjects([('', '', 0)]):
      spec.ConstructVirtualMachines()

      expected_vm_1 = {'cidr': None}
      actual_vm_1 = spec.custom_subnets['vm_1']
      self.assertEqual(actual_vm_1, {**actual_vm_1, **expected_vm_1})

      expected_vm_2 = {'cidr': '192.168.1.0/24'}
      actual_vm_2 = spec.custom_subnets['vm_2']
      self.assertEqual(actual_vm_2, {**actual_vm_2, **expected_vm_2})
      self.assertLen(spec.networks, 2)
      for k in spec.networks.keys():
        self.assertCountEqual(
            ['10.0.0.0/8', '192.168.1.0/24'], spec.networks[k].all_nets
        )

  def testLoadMixedConfigWithFlags(self):
    FLAGS.gce_subnet_region = 'us-north1-b'
    FLAGS.gce_subnet_addr = '1.2.3.4/33'

    spec = self._CreateBenchmarkSpecFromYaml(_CFG_DEFAULT_MULTI)
    with PatchCriticalObjects([('', '', 0)]):
      spec.ConstructVirtualMachines()

      expected_vm_1 = {'cidr': None}
      actual_vm_1 = spec.custom_subnets['vm_1']
      self.assertEqual(actual_vm_1, {**actual_vm_1, **expected_vm_1})

      expected_vm_2 = {'cidr': '192.168.1.0/24'}
      actual_vm_2 = spec.custom_subnets['vm_2']
      self.assertEqual(actual_vm_2, {**actual_vm_2, **expected_vm_2})
      self.assertLen(spec.networks, 2)
      for k in spec.networks.keys():
        self.assertCountEqual(
            ['1.2.3.4/33', '192.168.1.0/24'], spec.networks[k].all_nets
        )

  def testLoadSameZoneCidrConfig(self):
    spec = self._CreateBenchmarkSpecFromYaml(_CFG_SAME_ZONE_AND_CIDR)
    with PatchCriticalObjects([('', '', 0)]):
      spec.ConstructVirtualMachines()

      expected = {'cidr': '10.0.1.0/24'}  # Same expected CIDR for both VMs
      actual_vm_1 = spec.custom_subnets['vm_1']
      self.assertEqual(actual_vm_1, {**actual_vm_1, **expected})

      actual_vm_2 = spec.custom_subnets['vm_2']
      self.assertEqual(actual_vm_2, {**actual_vm_2, **expected})
      self.assertLen(spec.networks, 1)
      for k in spec.networks.keys():
        self.assertCountEqual(['10.0.1.0/24'], spec.networks[k].all_nets)

  def testLoadSameZoneDiffCidrConfig(self):
    spec = self._CreateBenchmarkSpecFromYaml(_CFG_SAME_ZONE_DIFF_CIDR)
    with PatchCriticalObjects([('', '', 0)]):
      spec.ConstructVirtualMachines()

      expected_vm_1 = {'cidr': '10.0.1.0/24'}
      actual_vm_1 = spec.custom_subnets['vm_1']
      self.assertEqual(actual_vm_1, {**actual_vm_1, **expected_vm_1})

      expected_vm_2 = {'cidr': '10.0.2.0/24'}
      actual_vm_2 = spec.custom_subnets['vm_2']
      self.assertEqual(actual_vm_2, {**actual_vm_2, **expected_vm_2})
      self.assertLen(spec.networks, 2)
      for k in spec.networks.keys():
        self.assertCountEqual(
            ['10.0.1.0/24', '10.0.2.0/24'], spec.networks[k].all_nets
        )


class TestGceNetworkNames(BaseGceNetworkTest):

  def setUp(self):
    super().setUp()
    # need a benchmarkspec in the context to run
    FLAGS.run_uri = _URI
    config_spec = benchmark_config_spec.BenchmarkConfigSpec(
        'cluster_boot', flag_values=FLAGS
    )
    benchmark_spec.BenchmarkSpec(mock.Mock(), config_spec, 'uid')

  ########
  # Network Names
  ########
  def testGetDefaultNetworkName(self):
    project = _PROJECT
    zone = 'us-north1-b'
    cidr = None
    # long_cidr = '123.567.901/13'  # @TODO net_utils for address sanity checks
    vm = gce_virtual_machine.GceVmSpec(
        'test_component',
        project=project,
        zone=zone,
        cidr=cidr,
    )
    net = gce_network.GceNetwork.GetNetwork(vm)
    net_name = net._MakeGceNetworkName()

    net_type = 'default'
    cidr_string = None
    uri = _URI
    expected_netname = '-'.join(
        i
        for i in ('pkb-network', net_type, cidr_string, uri)
        if i and i not in 'default'
    )

    self.assertFalse(net.is_existing_network)
    self.assertEqual(
        expected_netname, net_name
    )  # pkb-network-uri45678 (default)
    self.assertRegex(net_name, _REGEX_GCE_NET_NAMES)

  def testGetSingleNetworkName(self):
    FLAGS.gce_subnet_region = 'us-south1-c'
    FLAGS.gce_subnet_addr = '2.2.3.4/33'

    project = _PROJECT
    zone = 'us-north1-b'
    cidr = None
    vm = gce_virtual_machine.GceVmSpec(
        'test_component',
        project=project,
        zone=zone,
        cidr=cidr,
    )
    net = gce_network.GceNetwork.GetNetwork(vm)
    net_name = net._MakeGceNetworkName()

    net_type = 'single'
    cidr_string = '2-2-3-4-33'
    uri = _URI
    expected_netname = '-'.join(
        i
        for i in ('pkb-network', net_type, cidr_string, uri)
        if i and i not in 'default'
    )

    self.assertFalse(net.is_existing_network)
    self.assertEqual(
        expected_netname, net_name
    )  # pkb-network-single-2-2-3-4-33-uri45678 (single)
    self.assertRegex(net_name, _REGEX_GCE_NET_NAMES)

  def testGetMultiNetworkName(self):
    project = _PROJECT
    zone = 'us-north1-b'
    cidr = '1.2.3.4/56'
    vm = gce_virtual_machine.GceVmSpec(
        'test_component',
        project=project,
        zone=zone,
        cidr=cidr,
    )
    net = gce_network.GceNetwork.GetNetwork(vm)
    net_name = net._MakeGceNetworkName()

    net_type = 'multi'
    cidr_string = '1-2-3-4-56'
    uri = _URI
    expected_netname = '-'.join(
        i
        for i in ('pkb-network', net_type, cidr_string, uri)
        if i and i not in 'default'
    )

    self.assertFalse(net.is_existing_network)
    self.assertEqual(
        expected_netname, net_name
    )  # pkb-network-multi-1-2-3-4-56-uri45678 (multi)
    self.assertRegex(net_name, _REGEX_GCE_NET_NAMES)

  @flagsaver.flagsaver(gce_network_name=['my-network'])
  def testSpecifyNetworkName(self):
    vm = gce_virtual_machine.GceVmSpec(
        'test_component',
        project=_PROJECT,
        zone='us-north1-b',
        cidr='1.2.3.4/56',
    )
    net = gce_network.GceNetwork.GetNetwork(vm)
    self.assertTrue(net.is_existing_network)
    self.assertEqual('my-network', net.network_resource.name)
    self.assertEqual('my-network', net.subnet_resource.name)

  @flagsaver.flagsaver(
      gce_network_name=['my-network'],
      gce_subnet_name=['my-subnet'],
      gce_network_type='custom',
  )
  def testSpecifySubnetName(self):
    vm = gce_virtual_machine.GceVmSpec(
        'test_component',
        zone='us-north1-b',
        project=_PROJECT,
        cidr='1.2.3.4/56',
    )
    net = gce_network.GceNetwork.GetNetwork(vm)
    self.assertTrue(net.is_existing_network)
    self.assertEqual('my-network', net.subnet_resource.name)

  @flagsaver.flagsaver(
      gce_network_name=['my-network'], gce_subnet_name=['my-subnet']
  )
  def testSubnetFlagPrecedence(self):
    vm = gce_virtual_machine.GceVmSpec(
        'test_component',
        zone='us-north1-b',
        project=_PROJECT,
        cidr='1.2.3.4/56',
        subnet_names=['default'],
    )
    net = gce_network.GceNetwork.GetNetwork(vm)
    self.assertTrue(net.is_existing_network)
    self.assertEqual('default', net.subnet_resource.name)

  ########
  # FireWall Names
  ########
  def testGetDefaultFWName(self):
    project = _PROJECT
    zone = 'us-north1-b'
    cidr = None
    vm = gce_virtual_machine.GceVmSpec(
        'test_component', zone=zone, project=project, cidr=cidr
    )
    net = gce_network.GceNetwork.GetNetwork(vm)
    fw_name = net._MakeGceFWRuleName()

    net_type = 'default'
    src_cidr_string = 'internal'
    dst_cidr_string = '10-0-0-0-8'
    src_port = None
    dst_port = None
    uri = _URI
    expected_name = '-'.join(
        i
        for i in (
            net_type,
            src_cidr_string,
            dst_cidr_string,
            src_port,
            dst_port,
            uri,
        )
        if i
    )

    self.assertEqual(expected_name, fw_name)
    self.assertRegex(fw_name, _REGEX_GCE_FW_NAMES)

  def testGetSingleFWName(self):
    FLAGS.gce_subnet_region = 'us-south1-c'
    FLAGS.gce_subnet_addr = '2.2.3.4/33'

    project = _PROJECT
    zone = 'us-north1-b'
    cidr = None
    lo_port = None
    hi_port = None
    vm = gce_virtual_machine.GceVmSpec(
        'test_component', zone=zone, project=project, cidr=cidr
    )
    net = gce_network.GceNetwork.GetNetwork(vm)
    fw_name = net._MakeGceFWRuleName(
        net_type=None,
        src_cidr=None,
        dst_cidr=None,
        port_range_lo=lo_port,
        port_range_hi=hi_port,
        uri=None,
    )

    net_type = 'single'
    src_cidr_string = 'internal'
    dst_cidr_string = '2-2-3-4-33'
    src_port = None
    dst_port = None
    uri = _URI
    expected_name = '-'.join(
        i
        for i in (
            net_type,
            src_cidr_string,
            dst_cidr_string,
            src_port,
            dst_port,
            uri,
        )
        if i
    )

    self.assertEqual(
        expected_name, fw_name
    )  # single-internal-2-2-3-4-33-uri45678
    self.assertRegex(fw_name, _REGEX_GCE_FW_NAMES)

  def testGetMultiFWNameWithPorts(self):
    project = _PROJECT
    zone = 'us-north1-b'
    cidr = '1.2.3.4/56'
    # cidr = None
    vm = gce_virtual_machine.GceVmSpec(
        'test_component', zone=zone, project=project, cidr=cidr
    )
    net = gce_network.GceNetwork.GetNetwork(vm)

    dst_cidr = None
    lo_port = 49152
    hi_port = 65535
    fw_name = net._MakeGceFWRuleName(
        net_type=None,
        src_cidr=None,
        dst_cidr=dst_cidr,
        port_range_lo=lo_port,
        port_range_hi=hi_port,
        uri=None,
    )

    prefix = None
    net_type = 'multi'
    src_cidr_string = 'internal'
    dst_cidr_string = '1-2-3-4-56'
    src_port = '49152'
    dst_port = '65535'
    uri = _URI
    expected_name = '-'.join(
        i
        for i in (
            prefix,
            net_type,
            src_cidr_string,
            dst_cidr_string,
            src_port,
            dst_port,
            uri,
        )
        if i
    )

    self.assertEqual(
        expected_name, fw_name
    )  # multi-internal-1-2-3-4-56-49152-65535-uri45678
    self.assertRegex(fw_name, _REGEX_GCE_FW_NAMES)

  def testGetMultiFWNameWithPortsDst(self):
    project = _PROJECT
    zone = 'us-north1-b'
    cidr = '1.2.3.4/56'
    vm = gce_virtual_machine.GceVmSpec(
        'test_component', zone=zone, project=project, cidr=cidr
    )
    net = gce_network.GceNetwork.GetNetwork(vm)

    dst_cidr = '123.567.9.1/13'
    lo_port = 49152
    hi_port = 65535
    fw_name = net._MakeGceFWRuleName(
        net_type=None,
        src_cidr=None,
        dst_cidr=dst_cidr,
        port_range_lo=lo_port,
        port_range_hi=hi_port,
        uri=None,
    )

    prefix = 'perfkit-firewall'
    net_type = 'multi'
    src_cidr_string = '1-2-3-4-56'
    dst_cidr_string = '123-567-9-1-13'
    src_port = '49152'
    dst_port = '65535'
    uri = _URI
    expected_name = '-'.join(
        i
        for i in (
            prefix,
            net_type,
            src_cidr_string,
            dst_cidr_string,
            src_port,
            dst_port,
            uri,
        )
        if i
    )

    # perfkit-firewall-multi-1-2-3-4-56-123-567-901-13-49152-65535-uri45678
    self.assertEqual(expected_name, fw_name)
    self.assertRegex(fw_name, _REGEX_GCE_FW_NAMES)


#  found in tests/gce_virtual_machine_test.py
@contextlib.contextmanager
def PatchCriticalObjects(retvals=None):
  """A context manager that patches a few critical objects with mocks."""

  def ReturnVal(*unused_arg, **unused_kwargs):
    del unused_arg
    del unused_kwargs
    return ('', '', 0) if retvals is None else retvals.pop(0)

  with mock.patch(
      vm_util.__name__ + '.IssueCommand', side_effect=ReturnVal
  ) as issue_command, mock.patch(builtins.__name__ + '.open'), mock.patch(
      vm_util.__name__ + '.NamedTemporaryFile'
  ):
    yield issue_command


class TestGceNetwork(BaseGceNetworkTest):

  def setUp(self):
    super().setUp()
    # need a benchmarkspec in the context to run
    config_spec = benchmark_config_spec.BenchmarkConfigSpec(
        'cluster_boot', flag_values=FLAGS
    )
    benchmark_spec.BenchmarkSpec(mock.Mock(), config_spec, 'uid')

  @mock.patch.object(vm_util, 'IssueCommand', return_value=('', '', 0))
  def testGetNetwork(self, mock_issue):
    project = 'myproject'
    zone = 'us-east1-a'
    vm = gce_virtual_machine.GceVmSpec(
        'test_component',
        zone=zone,
        project=project,
        cidr=None,
    )

    net = gce_network.GceNetwork.GetNetwork(vm)
    net.Create()

    self.assertEqual(project, net.project)
    self.assertEqual(zone, net.zone)
    self.assertIsNone(net.mtu)
    create_network_cmd = mock_issue.call_args_list[0][0][0]
    self.assertRegex(' '.join(create_network_cmd), 'compute networks create ')
    # --mtu does NOT appear in the compute network create command
    self.assertNotIn('--mtu', ' '.join(create_network_cmd))

  @mock.patch.object(vm_util, 'IssueCommand', return_value=('', '', 0))
  def testMtuSupport(self, mock_issue):
    vm = gce_virtual_machine.GceVmSpec(
        'test_component',
        project='abc',
        zone='us-central1-a',
        cidr=None,
        mtu=1500,
    )

    net = gce_network.GceNetwork.GetNetwork(vm)
    net.Create()

    self.assertEqual(1500, net.mtu)
    create_network_cmd = mock_issue.call_args_list[0][0][0]
    self.assertRegex(
        ' '.join(create_network_cmd), 'compute networks create .*--mtu 1500'
    )

  @parameterized.named_parameters(
      dict(testcase_name='c4n', machine_type='c4n-standard-4', expected=True),
      dict(testcase_name='c4d', machine_type='c4d-standard-4', expected=True),
      dict(testcase_name='e2', machine_type='e2-standard-4', expected=False),
  )
  def testIsPlacementGroupCompatible(
      self, machine_type: str, expected: bool
  ) -> None:
    self.assertEqual(
        gce_network.IsPlacementGroupCompatible(machine_type), expected
    )

  @parameterized.named_parameters(
      dict(
          testcase_name='collocated_default_distance',
          placement_group_style=gce_placement_group.COLLOCATED,
          prefer_rack=False,
          expected_max_distance=None,
      ),
      dict(
          testcase_name='collocated_prefer_rack',
          placement_group_style=gce_placement_group.COLLOCATED,
          prefer_rack=True,
          expected_max_distance=1,
      ),
      dict(
          testcase_name='closest_supported_prefer_rack',
          placement_group_style=(
              placement_group.PLACEMENT_GROUP_CLOSEST_SUPPORTED
          ),
          prefer_rack=True,
          expected_max_distance=1,
      ),
  )
  def testC4nPlacementGroup(
      self,
      placement_group_style: str,
      prefer_rack: bool,
      expected_max_distance: int | None,
  ) -> None:
    with flagsaver.flagsaver(
        placement_group_style=placement_group_style,
        gce_prefer_rack_placement=prefer_rack,
        zone=['us-central1-a'],
    ):
      vm = gce_virtual_machine.GceVmSpec(
          'test_component',
          project='abc',
          zone='us-central1-a',
          machine_type='c4n-standard-4',
          cidr=None,
      )
      net = gce_network.GceNetwork.GetNetwork(vm)
    self.assertIsNotNone(net.placement_group)
    self.assertEqual(net.placement_group.style, gce_placement_group.COLLOCATED)
    self.assertEqual(net.placement_group.max_distance, expected_max_distance)

  @flagsaver.flagsaver(
      placement_group_style=gce_placement_group.COLLOCATED,
      zone=['us-central1-a'],
  )
  def testUnsupportedMachineTypePlacementGroupRaises(self) -> None:
    vm = gce_virtual_machine.GceVmSpec(
        'test_component',
        project='abc',
        zone='us-central1-a',
        machine_type='e2-standard-4',
        cidr=None,
    )
    with self.assertRaisesRegex(
        errors.Benchmarks.UnsupportedConfigError,
        'machine type e2-standard-4 does not support placement groups',
    ):
      gce_network.GceNetwork.GetNetwork(vm)

  def testSubnetCreatePrivateIpv6Access(self) -> None:
    for enable_ipv6 in (False, True):
      with self.subTest(enable_ipv6=enable_ipv6):
        with (
            flagsaver.flagsaver(
                gce_network_type='custom',
                gce_enable_private_ipv6_access=enable_ipv6,
            ),
            mock.patch.object(
                vm_util, 'IssueCommand', return_value=('', '', 0)
            ) as mock_issue,
        ):
          subnet = gce_network.GceSubnetResource(
              'test-subnet',
              'test-network',
              'us-central1',
              '10.128.0.0/20',
              'test-project',
          )
          subnet._Create()
        cmd_str = ' '.join(mock_issue.call_args_list[0][0][0])
        if enable_ipv6:
          self.assertIn('--stack-type IPV4_IPV6', cmd_str)
          self.assertIn('--ipv6-access-type INTERNAL', cmd_str)
          self.assertIn('--enable-private-ip-google-access', cmd_str)
          self.assertIn(
              '--private-ipv6-google-access-type enable-bidirectional-access',
              cmd_str,
          )
        else:
          self.assertNotIn('--stack-type', cmd_str)
          self.assertNotIn('--ipv6-access-type', cmd_str)
          self.assertNotIn('--enable-private-ip-google-access', cmd_str)
          self.assertNotIn('--private-ipv6-google-access-type', cmd_str)

  @flagsaver.flagsaver(
      gce_network_type='custom', gce_enable_private_ipv6_access=True
  )
  @mock.patch.object(vm_util, 'IssueCommand', return_value=('', '', 0))
  def testNetworkCreateWithPrivateIpv6AccessCustomMode(
      self, mock_issue: mock.MagicMock
  ) -> None:
    vm = gce_virtual_machine.GceVmSpec(
        'test_component',
        project='abc',
        zone='us-central1-a',
        cidr=None,
    )
    net = gce_network.GceNetwork.GetNetwork(vm)
    net.Create()
    cmds = [' '.join(call[0][0]) for call in mock_issue.call_args_list]
    self.assertTrue(
        any(
            'compute networks create' in c
            and '--subnet-mode custom' in c
            and '--enable-ula-internal-ipv6' in c
            for c in cmds
        ),
        f'Expected custom ULA IPv6 network creation in {cmds}',
    )
    self.assertTrue(
        any(
            'compute networks subnets create' in c
            and '--private-ipv6-google-access-type enable-bidirectional-access'
            in c
            for c in cmds
        ),
        f'Expected dual-stack subnet creation in {cmds}',
    )

  @parameterized.named_parameters(
      dict(
          testcase_name='default_auto_mode',
          flag_overrides={},
      ),
      dict(
          testcase_name='legacy_mode',
          flag_overrides={'gce_network_type': 'legacy'},
      ),
      dict(
          testcase_name='existing_network_name',
          flag_overrides={
              'gce_network_type': 'custom',
              'gce_network_name': ['my-network'],
          },
      ),
      dict(
          testcase_name='existing_subnet_flag',
          flag_overrides={
              'gce_network_type': 'custom',
              'gce_subnet_name': ['my-subnet'],
          },
      ),
  )
  def testNetworkWithPrivateIpv6AccessRejectsIncompatibleFlags(
      self, flag_overrides: dict[str, Any]
  ) -> None:
    with self.assertRaises(flags.IllegalFlagValueError):
      with flagsaver.flagsaver(
          gce_enable_private_ipv6_access=True, **flag_overrides
      ):
        pass

  @flagsaver.flagsaver(
      gce_network_type='custom', gce_enable_private_ipv6_access=True
  )
  def testNetworkWithPrivateIpv6AccessRejectsExistingSubnetSpec(self) -> None:
    vm = gce_virtual_machine.GceVmSpec(
        'test_component',
        project='abc',
        zone='us-central1-a',
        cidr=None,
        subnet_names=['my-subnet'],
    )
    with self.assertRaises(errors.Config.InvalidValue):
      gce_network.GceNetwork.GetNetwork(vm)

  @flagsaver.flagsaver(
      gce_network_type='custom', gce_enable_private_ipv6_access=True
  )
  def testVmCreateCommandAndMetadataWithPrivateIpv6Access(self) -> None:
    vm_spec = gce_virtual_machine.GceVmSpec(
        'test_component',
        project='abc',
        zone='us-central1-a',
        machine_type='n2-standard-4',
    )
    vm = gce_virtual_machine.Ubuntu2204BasedGceVirtualMachine(vm_spec)
    cmd = vm._GenerateCreateCommand('/tmp/ssh_key')
    ni_idx = cmd.additional_flags.index('--network-interface')
    ni_val = cmd.additional_flags[ni_idx + 1]
    self.assertIn('stack-type=IPV4_IPV6', ni_val)
    self.assertEqual(ni_val.count('stack-type='), 1)
    self.assertTrue(
        vm.GetResourceMetadata().get('gce_enable_private_ipv6_access')
    )

    with flagsaver.flagsaver(
        gce_extra_network_interface_options=['stack-type=IPV4_IPV6']
    ):
      cmd_dedup = vm._GenerateCreateCommand('/tmp/ssh_key')
      ni_val_dedup = cmd_dedup.additional_flags[
          cmd_dedup.additional_flags.index('--network-interface') + 1
      ]
      self.assertEqual(ni_val_dedup.count('stack-type='), 1)


class GceFirewallRuleTest(pkb_common_test_case.PkbCommonTestCase):

  @mock.patch('time.sleep', side_effect=lambda _: None)
  def testGceFirewallRuleSuccessfulAfterRateLimited(self, mock_cmd):
    fake_rets = [
        ('stdout', 'Rate Limit Exceeded', 1),
        ('stdout', 'some warning perhaps', 0),
    ]
    with PatchCriticalObjects(fake_rets) as issue_command:
      fr = gce_network.GceFirewallRule(
          'name', 'project', 'allow', 'network_name'
      )
      fr._Create()
      self.assertEqual(issue_command.call_count, 2)

  @mock.patch('time.sleep', side_effect=lambda _: None)
  def testGceFirewallRuleGenericErrorAfterRateLimited(self, mock_cmd):
    fake_rets = [
        ('stdout', 'Rate Limit Exceeded', 1),
        ('stdout', 'Rate Limit Exceeded', 1),
        ('stdout', 'some random firewall error', 1),
    ]
    with PatchCriticalObjects(fake_rets) as issue_command:
      with self.assertRaises(errors.VmUtil.IssueCommandError):
        fr = gce_network.GceFirewallRule(
            'name', 'project', 'allow', 'network_name'
        )
        fr._Create()
      self.assertEqual(issue_command.call_count, 3)

  @mock.patch('time.sleep', side_effect=lambda _: None)
  def testGceFirewallRuleAlreadyExistsAfterRateLimited(self, mock_cmd):
    fake_rets = [
        ('stdout', 'Rate Limit Exceeded', 1),
        ('stdout', 'Rate Limit Exceeded', 1),
        ('stdout', 'firewall already exists', 1),
    ]
    with PatchCriticalObjects(fake_rets) as issue_command:
      fr = gce_network.GceFirewallRule(
          'name', 'project', 'allow', 'network_name'
      )
      fr._Create()
      self.assertEqual(issue_command.call_count, 3)

  @mock.patch('time.sleep', side_effect=lambda _: None)
  def testGceFirewallRuleGenericError(self, mock_cmd):
    fake_rets = [('stdout', 'some random firewall error', 1)]
    with PatchCriticalObjects(fake_rets) as issue_command:
      with self.assertRaises(errors.VmUtil.IssueCommandError):
        fr = gce_network.GceFirewallRule(
            'name', 'project', 'allow', 'network_name'
        )
        fr._Create()
      self.assertEqual(issue_command.call_count, 1)


if __name__ == '__main__':
  unittest.main()
