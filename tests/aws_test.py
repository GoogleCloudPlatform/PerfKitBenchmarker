# Copyright 2018 PerfKitBenchmarker Authors. All rights reserved.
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

"""Tests for perfkitbenchmarker.providers.aws."""

import json
import os.path
import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from absl.testing import parameterized
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import context
from perfkitbenchmarker import disk
from perfkitbenchmarker import errors
from perfkitbenchmarker import provider_info
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.configs import benchmark_config_spec
from perfkitbenchmarker.providers.aws import aws_disk
from perfkitbenchmarker.providers.aws import aws_disk_strategies
from perfkitbenchmarker.providers.aws import aws_network
from perfkitbenchmarker.providers.aws import aws_virtual_machine
from perfkitbenchmarker.providers.aws import util
from tests import pkb_common_test_case

FLAGS = flags.FLAGS

_BENCHMARK_NAME = 'name'
_BENCHMARK_UID = 'uid'
_COMPONENT = 'test_component'


def _AwsCommand(region, topic, *args):
  return [
      'aws',
      '--output',
      'json',
      'ec2',
      topic,
      '--region={}'.format(region),
  ] + list(args)


class AwsVolumeExistsTestCase(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    p = mock.patch(util.__name__ + '.IssueRetryableCommand')
    p.start()
    self.addCleanup(p.stop)
    self.disk = aws_disk.AwsDisk(
        aws_disk.AwsDiskSpec(_COMPONENT, disk_type='standard'),
        'us-east-1',
        'm4.2xlarge',
    )
    self.disk.id = 'vol-foo'

  def testVolumePresent(self):
    response = (
        '{"Volumes":[{"Size":500,"Attachments":[],"SnapshotId":null,'
        '"CreateTime": "2015-05-04T23:47:31.726Z","VolumeId":'
        '"vol-5859691f","AvailabilityZone":"us-east-1a","VolumeType":'
        '"standard","State":"creating"}]}'
    )
    util.IssueRetryableCommand.side_effect = [(response, None)]
    self.assertTrue(self.disk._Exists())

  def testVolumeDeleted(self):
    response = (
        '{"Volumes":[{"VolumeId":"vol-e45b6ba3","Size": 500,'
        '"AvailabilityZone": "us-east-1a","CreateTime":'
        '"2015-05-04T23:53:42.952Z","Attachments":[],"State":'
        '"deleting","SnapshotId":null,"VolumeType": "standard"}]}'
    )
    util.IssueRetryableCommand.side_effect = [(response, None)]
    self.assertFalse(self.disk._Exists())


class AwsVpcTestCase(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    p = mock.patch(
        'perfkitbenchmarker.providers.aws.util.IssueRetryableCommand'
    )
    p.start()
    self.addCleanup(p.stop)
    self.vpc = aws_network.AwsVpc('region')

  @mock.patch.object(vm_util, 'IssueCommand')
  def testCreateNormalVpc(self, mock_cmd):
    vpc_id = 'vpc-1234'
    security_group_id = 'sg-1234'
    res1 = {'Vpc': {'VpcId': vpc_id}}
    res2 = {'Vpcs': [1]}
    res3 = {'SecurityGroups': [{'GroupId': security_group_id}]}
    mock_cmd.side_effect = [
        (json.dumps(res1), '', 0),
        (json.dumps(res3), '', 0),
    ]
    util.IssueRetryableCommand.return_value = json.dumps(res2), ''
    self.assertFalse(self.vpc.user_managed)
    self.vpc.Create()
    self.assertEqual(vpc_id, self.vpc.id)
    self.assertEqual(security_group_id, self.vpc.default_security_group_id)

  def testInstanceVpcQuotaExceededDuringCreate(self):
    stderr = (
        'An error occurred (VpcLimitExceeded) when calling the CreateVpc '
        'operation: The maximum number of VPCs has been reached.'
    )
    self.MockIssueCommand(
        {
            '': ('', stderr, 255),
        },
    )
    with self.assertRaises(errors.Benchmarks.QuotaFailure) as e:
      self.vpc.Create()
    self.assertEqual(str(e.exception), stderr)

  def testVpcCreateError(self):
    stderr = 'An unknown error occurred when calling the CreateVpc opeartion.'
    retcode = 1
    error_msg = 'Failed to create Vpc: %s return code: %s' % (retcode, stderr)
    self.MockIssueCommand(
        {
            '': ('', stderr, retcode),
        },
    )
    with self.assertRaises(errors.Resource.CreationError) as e:
      self.vpc.Create()
    self.assertEqual(str(e.exception), error_msg)

  def testVpcDeleted(self):
    response = '{"Vpcs": [] }'
    util.IssueRetryableCommand.side_effect = [(response, None)]
    self.assertFalse(self.vpc._Exists())

  def testVpcPresent(self):
    response = (
        '{"Vpcs":[{"InstanceTenancy":"default","CidrBlock":'
        '"10.0.0.0/16","IsDefault":false,"DhcpOptionsId":'
        '"dopt-59b12f38","State":"available","VpcId":"vpc-2289a647"'
        '}]}'
    )
    util.IssueRetryableCommand.side_effect = [(response, None)]
    self.assertTrue(self.vpc._Exists())

  def testNetworkSpec(self):
    zone = 'us-west-1a'
    spec = aws_network.AwsNetworkSpec(zone)
    self.assertEqual(zone, spec.zone)
    self.assertIsNone(spec.vpc_id)
    self.assertIsNone(spec.subnet_id)
    self.assertIsNone(spec.cidr_block)

  @mock.patch.object(vm_util, 'IssueCommand')
  def testInternetGatewayLifecycle(self, mock_cmd):
    region = 'us-west-1'
    gateway_id = 'igw-123'
    create_response = {'InternetGateway': {'InternetGatewayId': gateway_id}}
    exists_response = {'InternetGateways': [{'InternetGatewayId': gateway_id}]}
    exists_response_no_resources = {'InternetGateways': []}
    delete_response = {}
    create_cmd = _AwsCommand(region, 'create-internet-gateway')
    describe_cmd = _AwsCommand(
        region,
        'describe-internet-gateways',
        '--filter=Name=internet-gateway-id,Values={}'.format(gateway_id),
    )
    delete_cmd = _AwsCommand(
        region,
        'delete-internet-gateway',
        '--internet-gateway-id={}'.format(gateway_id),
    )

    # Test the Create() command
    mock_cmd.side_effect = [(json.dumps(create_response), '', 0)]
    util.IssueRetryableCommand.side_effect = [(json.dumps(exists_response), '')]
    gateway = aws_network.AwsInternetGateway(region)
    gateway.Create()
    mock_cmd.assert_called_with(create_cmd)
    util.IssueRetryableCommand.assert_called_with(describe_cmd)

    # Reset the mocks and call the Delete() command.
    mock_cmd.reset_mock()
    util.IssueRetryableCommand.reset_mock()
    # Confirms that _Delete() is called twice as the first describe response
    # still shows the gateway id as active.
    mock_cmd.side_effect = [(json.dumps(delete_response), '', 0)] * 2
    util.IssueRetryableCommand.side_effect = [
        (json.dumps(exists_response), ''),
        (json.dumps(exists_response_no_resources), ''),
    ]
    gateway.Delete()
    mock_cmd.assert_called_with(delete_cmd, raise_on_failure=False)
    util.IssueRetryableCommand.assert_called_with(describe_cmd)

  @mock.patch.object(vm_util, 'IssueCommand')
  def testSubnetLifecycle(self, mock_cmd):
    zone = 'us-west-1a'
    vpc_id = 'vpc-1234'
    region = 'us-west-1'
    subnet_id = 'subnet-1234'
    create_response = {'Subnet': {'SubnetId': subnet_id}}
    exists_response = {'Subnets': [{'SubnetId': subnet_id, 'VpcId': vpc_id}]}
    exists_response_no_resources = {'Subnets': []}
    delete_response = {}
    create_cmd = _AwsCommand(
        region,
        'create-subnet',
        '--vpc-id={}'.format(vpc_id),
        '--cidr-block=10.0.0.0/24',
        '--availability-zone={}'.format(zone),
    )
    describe_cmd = _AwsCommand(
        region,
        'describe-subnets',
        '--filter=Name=vpc-id,Values={}'.format(vpc_id),
        '--filter=Name=subnet-id,Values={}'.format(subnet_id),
    )
    delete_cmd = _AwsCommand(
        region, 'delete-subnet', '--subnet-id={}'.format(subnet_id)
    )

    # Test the Create() command
    mock_cmd.side_effect = [(json.dumps(create_response), '', 0)]
    util.IssueRetryableCommand.side_effect = [(json.dumps(exists_response), '')]
    subnet = aws_network.AwsSubnet(zone, vpc_id)
    subnet.Create()
    mock_cmd.assert_called_with(create_cmd)
    util.IssueRetryableCommand.assert_called_with(describe_cmd)

    # Reset the mocks and call the Delete() command.
    mock_cmd.reset_mock()
    util.IssueRetryableCommand.reset_mock()
    mock_cmd.side_effect = [(json.dumps(delete_response), '', 0)]
    util.IssueRetryableCommand.side_effect = [(
        json.dumps(exists_response_no_resources),
        '',
    )]
    subnet.Delete()
    mock_cmd.assert_called_with(delete_cmd, raise_on_failure=False)
    util.IssueRetryableCommand.assert_called_with(describe_cmd)

  @mock.patch.object(vm_util, 'IssueCommand')
  def testStaticVpc(self, mock_cmd):
    vpc_id = 'vpc-1234'
    security_group_id = 'sg-1234'
    security_group_res = {'SecurityGroups': [{'GroupId': security_group_id}]}
    does_exist_res = {'Vpcs': [1]}
    does_not_exist_res = {'Vpcs': []}
    mock_cmd.return_value = json.dumps(security_group_res), '', 0
    util.IssueRetryableCommand.side_effect = [
        (json.dumps(does_exist_res), ''),
        (json.dumps(does_not_exist_res), ''),
    ]
    vpc = aws_network.AwsVpc('region', vpc_id)
    self.assertTrue(vpc.user_managed)
    # show Create() works
    vpc.Create()
    self.assertEqual(vpc_id, vpc.id)
    self.assertEqual(security_group_id, vpc.default_security_group_id)
    # show Delete() doesn't delete, but it does call _Exists() again
    vpc.Delete()

  def testNetworkSpecWithVpcId(self):
    zone = 'us-west-1a'
    vpc_id = 'vpc-1234'
    subnet_id = 'subnet-1234'
    cidr = '10.0.0.0/24'
    res = {
        'Subnets': [{'VpcId': vpc_id, 'SubnetId': subnet_id, 'CidrBlock': cidr}]
    }
    util.IssueRetryableCommand.return_value = json.dumps(res), None
    spec = aws_network.AwsNetworkSpec(zone, vpc_id)
    self.assertEqual(zone, spec.zone)
    self.assertEqual(vpc_id, spec.vpc_id)
    self.assertEqual(subnet_id, spec.subnet_id)
    self.assertEqual(cidr, spec.cidr_block)


class TestAwsVirtualMachine(
    pkb_common_test_case.TestOsMixin, aws_virtual_machine.AwsVirtualMachine
):
  pass


def TestVmSpec():
  return aws_virtual_machine.AwsVmSpec(
      'test_vm_spec.AWS',
      zone='us-east-1a',
      machine_type='c3.large',
      spot_price=123.45,
  )


def OpenJSONData(filename):
  path = os.path.join(os.path.dirname(__file__), 'data', filename)
  with open(path) as f:
    return f.read()


def CreateTestAwsVm():
  vm = TestAwsVirtualMachine(vm_spec=TestVmSpec())
  disk_spec = disk.BaseDiskSpec(_COMPONENT, mount_point='/mountpoint')
  disk_spec.disk_type = aws_disk.GP2
  disk_spec.disk_size = 10
  disk_spec.provisioned_iops = 1000
  disk_spec.provisioned_throughput = 256
  disk_spec.create_with_vm = False
  vm.create_disk_strategy = aws_disk_strategies.GetCreateDiskStrategy(
      vm, disk_spec, 1
  )
  return vm


class AwsVirtualMachineTestCase(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    FLAGS.cloud = provider_info.AWS
    FLAGS.run_uri = 'aaaaaa'
    FLAGS.temp_dir = 'tmp'
    p = mock.patch(
        'perfkitbenchmarker.providers.aws.util.IssueRetryableCommand'
    )
    p.start()
    self.addCleanup(p.stop)
    p2 = mock.patch('perfkitbenchmarker.vm_util.IssueCommand')
    p2.start()
    self.addCleanup(p2.stop)

    # VM Creation depends on there being a BenchmarkSpec.
    config_spec = benchmark_config_spec.BenchmarkConfigSpec(
        _BENCHMARK_NAME, flag_values=FLAGS, vm_groups={}
    )
    self.spec = benchmark_spec.BenchmarkSpec(
        mock.MagicMock(), config_spec, _BENCHMARK_UID
    )
    self.addCleanup(context.SetThreadBenchmarkSpec, None)

    self.vm = CreateTestAwsVm()
    self.vm.id = 'i-foo'
    self.vm.image = 'ami-12345'
    self.vm.client_token = '00000000-1111-2222-3333-444444444444'
    network_mock = mock.MagicMock()
    network_mock.subnet = mock.MagicMock(id='subnet-id')
    placement_group = mock.MagicMock()
    placement_group.name = 'placement_group_name'
    placement_group.strategy = 'cluster'
    network_mock.placement_group = placement_group
    self.vm.network = network_mock
    self.vm.placement_group = placement_group

    self.response = OpenJSONData('aws-describe-instance.json')
    self.sir_response = OpenJSONData('aws-describe-spot-instance-requests.json')
    self.describe_image_output = OpenJSONData('describe_image_output.txt')
    util.IssueRetryableCommand.return_value = (self.describe_image_output, '')
    self.vm.network.is_static = False
    self.vm.network.regional_network.vpc.default_security_group_id = 'sg-1234'

  def testInstancePresent(self):
    util.IssueRetryableCommand.side_effect = [(self.response, None)]
    self.assertTrue(self.vm._Exists())

  @parameterized.named_parameters(
      {
          'testcase_name': 'vpcu_quota_exceeded',
          'stderr': (
              'An error occurred (VcpuLimitExceeded) when calling the '
              'RunInstances operation: You have requested more vCPU capacity '
              'than your current vCPU limit of 1145 allows for the instance '
              'bucket that the specified instance type belongs to. Please '
              'visit http://aws.amazon.com/contact-us/ec2-request to request '
              'an adjustment to this limit.'
          ),
          'expected_error': errors.Benchmarks.QuotaFailure,
      },
      {
          'testcase_name': 'instance_quota_exceed',
          'stderr': (
              'An error occurred (InstanceLimitExceeded) when calling the'
              ' RunInstances operation: You have requested more instances (21)'
              ' than your current instance limit of 20 allows for the specified'
              ' instance type. Please visit'
              ' http://aws.amazon.com/contact-us/ec2-request to request an'
              ' adjustment to this limit.'
          ),
          'expected_error': errors.Benchmarks.QuotaFailure,
      },
      {
          'testcase_name': 'instance_unsupported_config_create',
          'stderr': (
              'An error occurred (Unsupported) when calling the RunInstances'
              ' operation: The requested configuration is currently not'
              ' supported. Please check the documentation for supported'
              ' configurations.'
          ),
          'expected_error': errors.Benchmarks.UnsupportedConfigError,
      },
      {
          'testcase_name': 'instance_stocked_out_during_create',
          'stderr': (
              'An error occurred (InsufficientInstanceCapacity) when '
              'the RunInstances operation (reached max retries: 4): '
              'Insufficient capacity.'
          ),
          'expected_error': errors.Benchmarks.InsufficientCapacityCloudFailure,
      },
      {
          'testcase_name': 'instance_internal_error_during_create',
          'stderr': (
              'An error occurred (InternalError) when calling the RunInstances'
              ' operation (reached max retries: 4): An internal error has'
              ' occurred'
          ),
          'expected_error': errors.Resource.CreationInternalError,
      },
      {
          'testcase_name': 'instance_invalid_keypair_notfound_error',
          'stderr': (
              'An error occurred (InvalidKeyPair.NotFound) when calling the '
              'RunInstances operation: The key pair "perfkit-key-test_run_uri" '
              'does not exist'
          ),
          'expected_error': errors.Benchmarks.KnownIntermittentError,
      },
  )
  def testVMCreationError(self, stderr, expected_error):
    vm_util.IssueCommand.side_effect = [('', '', 0)]
    self.vm._CreateDependencies()
    vm_util.IssueCommand.side_effect = [(None, stderr, None)]
    with self.assertRaises(expected_error) as e:
      self.vm._Create()
    self.assertEqual(str(e.exception), stderr)

  @parameterized.named_parameters(
      {
          'testcase_name': 'retry_rate_limited',
          'retry_rate_limited': True,
          'expected_error': errors.Resource.RetryableCreationError,
      },
      {
          'testcase_name': 'do_not_retry_rate_limited',
          'retry_rate_limited': False,
          'expected_error': errors.Benchmarks.QuotaFailure,
      },
  )
  def testInstanceRequestLimitExceededCreate(
      self, retry_rate_limited, expected_error
  ):
    FLAGS.retry_on_rate_limited = retry_rate_limited
    stderr = (
        'An error occurred (RequestLimitExceeded) when calling the RunInstances'
        ' operation (reached max retries: 4): Request limit exceeded.'
    )
    vm_util.IssueCommand.side_effect = [('', '', 0)]
    self.vm._CreateDependencies()
    vm_util.IssueCommand.side_effect = [(None, stderr, None)]
    with self.assertRaises(expected_error) as e:
      self.vm._Create()
    self.assertEqual(str(e.exception), stderr)

  def testInstanceStockedOutAfterCreate(self):
    """This tests when run-instances succeeds and returns a pending instance.

    The instance then is not fulfilled and transitions to terminated.
    """
    response = OpenJSONData('aws-describe-instance-stockout.json')
    util.IssueRetryableCommand.side_effect = [(response, None)]
    with self.assertRaises(
        errors.Benchmarks.InsufficientCapacityCloudFailure
    ) as e:
      self.vm._Exists()
    self.assertEqual(
        str(e.exception),
        'Server.InsufficientInstanceCapacity:'
        ' Insufficient capacity to satisfy instance request',
    )

  def testInternalServerErrorAfterCreate(self):
    """This tests when run-instances succeeds and returns a pending instance.

    The instance then is not fulfilled and transitions to shutting-down due to
    an internal server error.
    """
    response = json.loads(self.response)
    state = response['Reservations'][0]['Instances'][0]['State']
    state['Name'] = 'shutting-down'
    state_reason = {'Code': 'Server.InternalError'}
    response['Reservations'][0]['Instances'][0]['StateReason'] = state_reason
    util.IssueRetryableCommand.side_effect = [(json.dumps(response), None)]
    initial_client_token = self.vm.client_token
    self.assertFalse(self.vm._Exists())
    # Token should be refreshed
    self.assertNotEqual(initial_client_token, self.vm.client_token)

  def testInstanceDeleted(self):
    response = json.loads(self.response)
    state = response['Reservations'][0]['Instances'][0]['State']
    state['Name'] = 'shutting-down'
    state_reason = {'Code': 'shutting-down-test'}
    response['Reservations'][0]['Instances'][0]['StateReason'] = state_reason
    util.IssueRetryableCommand.side_effect = [(json.dumps(response), None)]
    self.assertFalse(self.vm._Exists())

  @flagsaver.flagsaver(collect_delete_samples='true')
  def testInstanceExistsRetryWithFlag(self):
    shutting_down_response = json.loads(self.response)
    shutting_down_response['Reservations'][0]['Instances'][0]['State'][
        'Name'
    ] = 'shutting-down'
    shutting_down_response['Reservations'][0]['Instances'][0]['StateReason'] = {
        'Code': 'shutting-down-retry-test'
    }

    # Update the response to mock the VM moving from 'shutting-down' to
    # 'terminated'
    terminated_response = json.loads(self.response)
    terminated_response['Reservations'][0]['Instances'][0]['State'][
        'Name'
    ] = 'terminated'
    terminated_response['Reservations'][0]['Instances'][0]['StateReason'] = {
        'Code': 'terminated-test'
    }

    # The first response should prompt a retry of Exists, leading to the
    # second response.
    util.IssueRetryableCommand.side_effect = [
        (json.dumps(shutting_down_response), None),
        (json.dumps(terminated_response), None),
    ]

    # When measuring time to delete, Exists should return False upon seeing the
    # second response, indicating that the VM is terminated.
    self.assertFalse(self.vm._Exists())

  @mock.patch.object(util, 'FormatTagSpecifications')
  def testCreateSpot(self, mock_cmd):
    mock_cmd.return_value = 'foobar'
    self.vm.use_spot_instance = True
    vm_util.IssueCommand.side_effect = [(None, '', None)] * 2
    self.vm._CreateDependencies()
    vm_util.IssueCommand.side_effect = [(None, '', None)]
    self.vm._Create()

    vm_util.IssueCommand.assert_called_with(
        [
            'aws',
            '--output',
            'json',
            'ec2',
            'run-instances',
            '--region=us-east-1',
            '--client-token=00000000-1111-2222-3333-444444444444',
            '--image-id=ami-12345',
            '--instance-type=c3.large',
            '--key-name=perfkit-key-aaaaaa',
            '--tag-specifications=foobar',
            '--network-interfaces',
            'AssociatePublicIpAddress=True,DeviceIndex=0,Groups=sg-1234,InterfaceType=interface,NetworkCardIndex=0,SubnetId=subnet-id',
            (
                '--block-device-mappings=[{"DeviceName": "/dev/sda1", "Ebs":'
                ' {"DeleteOnTermination": true, "SnapshotId": "snap-826344d5",'
                ' "VolumeSize": 8, "VolumeType": "gp2", "Encrypted": true}}]'
            ),
            (
                '--placement=AvailabilityZone=us-east-1a,GroupName=placement_group_name'
            ),
            (
                '--instance-market-options={"MarketType": "spot",'
                ' "SpotOptions": {"SpotInstanceType": "one-time",'
                ' "InstanceInterruptionBehavior": "terminate", "MaxPrice":'
                ' "123.45"}}'
            ),
        ],
        raise_on_failure=False,
    )
    self.vm.use_spot_instance = False

  def testCreateSpotFailure(self):
    stderr = (
        'An error occurred (InsufficientInstanceCapacity) when calling '
        'the RunInstances operation (reached max retries: 4): '
        'Insufficient capacity.'
    )
    vm_util.IssueCommand.side_effect = [('', '', 0)]

    self.vm._CreateDependencies()
    vm_util.IssueCommand.side_effect = [(None, stderr, None)]
    with self.assertRaises(
        errors.Benchmarks.InsufficientCapacityCloudFailure
    ) as e:
      self.vm.use_spot_instance = True
      self.vm._Create()
    self.assertEqual(str(e.exception), stderr)
    self.assertEqual(
        self.vm.spot_status_code, 'InsufficientSpotInstanceCapacity'
    )
    self.assertTrue(self.vm.spot_early_termination)
    self.vm.use_spot_instance = False

  def testDeleteCancelsSpotInstanceRequest(self):
    self.vm.spot_instance_request_id = 'sir-abc'
    self.vm.use_spot_instance = True
    self.vm._Delete()

    vm_util.IssueCommand.assert_called_with(
        [
            'aws',
            '--output',
            'json',
            '--region=us-east-1',
            'ec2',
            'cancel-spot-instance-requests',
            '--spot-instance-request-ids=sir-abc',
        ],
        raise_on_failure=False,
    )
    self.vm.use_spot_instance = False

  def testFirewallAllowPortNonStatic(self):
    check_firewall = {'SecurityGroups': []}
    util.IssueRetryableCommand.return_value = json.dumps(check_firewall), ''
    self.vm.firewall.AllowPort(self.vm, 22)
    # only checking that the 2nd of the tcp/udp calls are done
    cmd = _AwsCommand(
        'us-east-1',
        'authorize-security-group-ingress',
        '--group-id=sg-1234',
        '--port=22-22',
        '--cidr=0.0.0.0/0',
        '--protocol=udp',
    )
    util.IssueRetryableCommand.assert_called_with(cmd)

  def testFirewallAllowPortStaticVm(self):
    self.vm.is_static = True
    self.vm.firewall.AllowPort(self.vm, 22)
    util.IssueRetryableCommand.assert_not_called()
    self.vm.is_static = False

  def testFirewallAllowPortStaticNetwork(self):
    self.vm.network.is_static = True
    self.vm.firewall.AllowPort(self.vm, 22)
    util.IssueRetryableCommand.assert_not_called()
    self.vm.network.is_static = False

  @parameterized.named_parameters(
      ('use_efa', True),
      ('no_efa', False),
  )
  def testElasticNetwork(self, use_efa):
    FLAGS.aws_efa = use_efa
    aws_cmd = CreateVm()
    self.assertRegex(
        aws_cmd,
        'run-instances .*--network-interfaces .*AssociatePublicIpAddress=True',
    )

  @parameterized.named_parameters(
      ('default', None, False, None),
      ('required', 'required', True, 'required'),
      ('optional', 'optional', True, 'optional'),
  )
  def testMetadataHttpTokens(
      self, token_value, expected_present, expected_value
  ):
    FLAGS.aws_metadata_http_tokens = token_value
    aws_cmd = CreateVm()
    if expected_present:
      self.assertRegex(
          aws_cmd,
          r'run-instances'
          r' .*--metadata-options=HttpEndpoint=enabled,HttpTokens=%s'
          % expected_value,
      )
    else:
      self.assertNotRegex(aws_cmd, r'--metadata-options')

  def testSkipEfaInstall(self):
    # when aws_efa_version is blanked out do not install EFA
    FLAGS.aws_efa = True
    FLAGS.aws_efa_version = ''
    vm = InitVm()
    vm._InstallEfa = mock.Mock()
    vm._ConfigureEfa = mock.Mock()
    vm._PostCreate()
    vm._InstallEfa.assert_not_called()

  def testInstallEfa(self):
    # Confirms vm._PostCreate() calls for EFA creation
    FLAGS.aws_efa = True
    vm = InitVm()
    vm._ConfigureElasticIp = mock.Mock()
    vm._PostCreate()
    aws_cmd = '; '.join(
        [cmd[0][0] for cmd in vm.RemoteHostCommandWithReturnCode.call_args_list]
    )
    self.assertRegex(
        aws_cmd,
        '.*'.join([
            'curl -O https://s3-us-west-2',
            'efa_installer.sh -y',
            './efa_test.sh',
        ]),
    )

  def testPostCreateOfficialCreateTime(self):
    vm = InitVm()
    vm._PostCreate()
    self.assertEqual(vm.official_create_time, 1784116800)

  @flagsaver.flagsaver(aws_disk_encryption=True)
  def testCreateVmBlockDeviceMappingsEncrypted(self):
    aws_cmd = CreateVm()
    self.assertRegex(
        aws_cmd,
        r'run-instances .*--block-device-mappings=.*"Encrypted": true',
    )

  @flagsaver.flagsaver(aws_disk_encryption=False)
  def testCreateVmBlockDeviceMappingsUnencrypted(self):
    aws_cmd = CreateVm()
    self.assertNotRegex(aws_cmd, r'--block-device-mappings')

  @parameterized.named_parameters(
      dict(
          testcase_name='all_encrypted_even_with_flag_false',
          aws_disk_encryption=False,
          volumes=[
              {'VolumeId': 'vol-boot', 'Encrypted': True},
              {'VolumeId': 'vol-data1', 'Encrypted': True},
          ],
          expected_ebs_encrypted=True,
      ),
      dict(
          testcase_name='heterogeneous_boot_encrypted_data_unencrypted',
          aws_disk_encryption=True,
          volumes=[
              {'VolumeId': 'vol-boot', 'Encrypted': True},
              {'VolumeId': 'vol-data1', 'Encrypted': False},
          ],
          expected_ebs_encrypted=False,
      ),
      dict(
          testcase_name='heterogeneous_boot_unencrypted_data_encrypted',
          aws_disk_encryption=True,
          volumes=[
              {'VolumeId': 'vol-boot', 'Encrypted': False},
              {'VolumeId': 'vol-data1', 'Encrypted': True},
          ],
          expected_ebs_encrypted=False,
      ),
      dict(
          testcase_name='all_unencrypted',
          aws_disk_encryption=False,
          volumes=[{'VolumeId': 'vol-boot', 'Encrypted': False}],
          expected_ebs_encrypted=False,
      ),
  )
  def testPostCreateAndGetResourceMetadataEbsEncrypted(
      self, aws_disk_encryption, volumes, expected_ebs_encrypted
  ):
    self.enter_context(
        mock.patch.object(util, 'AddDefaultTags', autospec=True, spec_set=True)
    )
    vm = InitVm()
    vm.created = True
    block_device_mappings = [
        {
            'DeviceName': f'/dev/sd{chr(ord("a") + i)}',
            'Ebs': {'VolumeId': vol['VolumeId']},
        }
        for i, vol in enumerate(volumes)
    ]
    block_device_mappings.append(
        {'DeviceName': '/dev/sdz', 'VirtualName': 'ephemeral0'}
    )
    describe_instances_response = {
        'Reservations': [{
            'Instances': [{
                'PublicIpAddress': '10.0.0.1',
                'PrivateIpAddress': '10.0.0.2',
                'SecurityGroups': [{'GroupId': None}],
                'NetworkInterfaces': [{
                    'Attachment': {'DeviceIndex': 0},
                    'PrivateIpAddress': '10.0.0.2',
                }],
                'BlockDeviceMappings': block_device_mappings,
            }]
        }]
    }
    describe_volumes_response = {'Volumes': volumes}
    util.IssueRetryableCommand.side_effect = [
        (json.dumps(describe_instances_response), ''),
        (json.dumps(describe_volumes_response), ''),
    ]

    with flagsaver.flagsaver(aws_disk_encryption=aws_disk_encryption):
      vm._PostCreate()
      expected_volume_ids = ','.join(sorted(v['VolumeId'] for v in volumes))
      util.IssueRetryableCommand.assert_called_with([
          'aws',
          '--output',
          'json',
          'ec2',
          'describe-volumes',
          '--region=us-east-1',
          f'--filters=Name=volume-id,Values={expected_volume_ids}',
      ])
      metadata = vm.GetResourceMetadata()

    self.assertIs(metadata['ebs_encrypted'], expected_ebs_encrypted)
    self.assertEqual(util.IssueRetryableCommand.call_count, 2)

  def testGetResourceMetadataIgnoresNonEbsLocalDisk(self):
    self.enter_context(
        mock.patch.object(util, 'AddDefaultTags', autospec=True, spec_set=True)
    )
    vm = InitVm()
    vm.created = True
    describe_instances_response = {
        'Reservations': [{
            'Instances': [{
                'PublicIpAddress': '10.0.0.1',
                'PrivateIpAddress': '10.0.0.2',
                'SecurityGroups': [{'GroupId': None}],
                'NetworkInterfaces': [{
                    'Attachment': {'DeviceIndex': 0},
                    'PrivateIpAddress': '10.0.0.2',
                }],
                'BlockDeviceMappings': [
                    {
                        'DeviceName': '/dev/sda1',
                        'Ebs': {'VolumeId': 'vol-boot'},
                    },
                ],
            }]
        }]
    }
    describe_volumes_response = {
        'Volumes': [{'VolumeId': 'vol-boot', 'Encrypted': True}]
    }
    util.IssueRetryableCommand.side_effect = [
        (json.dumps(describe_instances_response), ''),
        (json.dumps(describe_volumes_response), ''),
    ]

    vm._PostCreate()
    vm.LogDeviceByName('/dev/nvme1n1', None, '/dev/nvme1n1')
    metadata = vm.GetResourceMetadata()

    self.assertTrue(metadata['ebs_encrypted'])
    self.assertEqual(util.IssueRetryableCommand.call_count, 2)

  def testGetResourceMetadataLazyUpdateEbsVolumeEncryption(self):
    self.vm.created = True
    self.vm.LogDeviceByName('/dev/sda1', 'vol-lazy1', '/dev/sda1')
    util.IssueRetryableCommand.side_effect = [(
        json.dumps({'Volumes': [{'VolumeId': 'vol-lazy1', 'Encrypted': True}]}),
        '',
    )]

    first_metadata = self.vm.GetResourceMetadata()
    second_metadata = self.vm.GetResourceMetadata()

    self.assertTrue(first_metadata['ebs_encrypted'])
    self.assertTrue(second_metadata['ebs_encrypted'])
    util.IssueRetryableCommand.assert_called_once_with([
        'aws',
        '--output',
        'json',
        'ec2',
        'describe-volumes',
        '--region=us-east-1',
        '--filters=Name=volume-id,Values=vol-lazy1',
    ])

  def testLogDeviceByNamePreservesRecordedEncryption(self):
    self.vm.created = True
    self.vm.LogDeviceByName('/dev/xvdf', 'vol-123', '/dev/xvdf', encrypted=True)
    self.vm.LogDeviceByName('/dev/xvdf', 'vol-123', '/dev/nvme1n1')

    metadata = self.vm.GetResourceMetadata()

    self.assertTrue(metadata['ebs_encrypted'])
    util.IssueRetryableCommand.assert_not_called()

  def testGetResourceMetadataOmitsEbsEncryptedWhenNotCreated(self):
    self.vm.created = False
    self.vm.LogDeviceByName('/dev/sda1', 'vol-123', '/dev/sda1')

    metadata = self.vm.GetResourceMetadata()

    self.assertNotIn('ebs_encrypted', metadata)
    util.IssueRetryableCommand.assert_not_called()

  def testGetResourceMetadataOmitsEbsEncryptedWhenDescribeLacksEncrypted(self):
    self.vm.created = True
    self.vm.LogDeviceByName('/dev/sda1', 'vol-123', '/dev/sda1')
    util.IssueRetryableCommand.side_effect = [(
        json.dumps({'Volumes': [{'VolumeId': 'vol-123'}]}),
        '',
    )]

    metadata = self.vm.GetResourceMetadata()

    self.assertNotIn('ebs_encrypted', metadata)


def CreateVm():
  """Returns the AWS run-instances command line."""
  vm_util.IssueCommand.side_effect = None
  vm_util.IssueCommand.return_value = ('', '', 0)
  util.IssueRetryableCommand.side_effect = None
  util.IssueRetryableCommand.return_value = (
      OpenJSONData('describe_image_output.txt'),
      '',
  )
  vm = CreateTestAwsVm()
  vm.network.regional_network = mock.Mock()
  vm.network.subnet = mock.Mock(id='subnet-1234')
  vm.network.placement_group = mock.Mock()
  vm.network.Create()
  vm.image = 'ami-12345'
  vm._CreateDependencies()
  vm._Create()
  return ' '.join(vm_util.IssueCommand.call_args[0][0])


def InitVm():
  aws_response = {
      'Reservations': [{
          'Instances': [{
              'PublicIpAddress': '10.0.0.1',
              'PrivateIpAddress': '10.0.0.2',
              'SecurityGroups': [{'GroupId': None}],
              'NetworkInterfaces': [{
                  'Attachment': {
                      'DeviceIndex': 0,
                      'AttachTime': '2026-07-15T12:00:00.000Z',
                  },
                  'PrivateIpAddress': '10.0.0.2',
              }],
          }]
      }]
  }
  util.IssueRetryableCommand.return_value = json.dumps(aws_response), ''
  vm = aws_virtual_machine.Ubuntu2404BasedAwsVirtualMachine(TestVmSpec())
  # This assumes that STDOUT is never parsed, which is incredibly brittle.
  # If this test starts infinitely looping it's probably retrying an error
  # based on this mock.
  vm.RemoteHostCommandWithReturnCode = mock.Mock(return_value=('', '', 0))  # pylint: disable=invalid-name
  # Reboot can never be called without mocking out VMLastBootTime to change or
  # it infinitely loops.
  vm.Reboot = mock.Mock()
  return vm


class AwsIsRegionTestCase(pkb_common_test_case.PkbCommonTestCase):

  def testBadFormat(self):
    with self.assertRaises(ValueError):
      util.IsRegion('us-east')

  def testZone(self):
    self.assertFalse(util.IsRegion('us-east-1a'))

  def testRegion(self):
    self.assertTrue(util.IsRegion('eu-central-1'))


class AwsGetRegionFromZoneTestCase(pkb_common_test_case.PkbCommonTestCase):

  def testBadFormat(self):
    with self.assertRaises(ValueError):
      util.GetRegionFromZone('invalid')

  def testZone(self):
    self.assertEqual(util.GetRegionFromZone('us-east-1a'), 'us-east-1')

  def testRegion(self):
    self.assertEqual(util.GetRegionFromZone('eu-central-1'), 'eu-central-1')


class AwsGetBlockDeviceMapTestCase(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    p = mock.patch(util.__name__ + '.IssueRetryableCommand')
    p.start()
    self.addCleanup(p.stop)
    config_spec = benchmark_config_spec.BenchmarkConfigSpec(
        _BENCHMARK_NAME, flag_values=FLAGS, vm_groups={}
    )
    self.spec = benchmark_spec.BenchmarkSpec(
        mock.MagicMock(), config_spec, _BENCHMARK_UID
    )
    self.aws_vm = CreateTestAwsVm()
    self.aws_vm.machine_type = 'c1.medium'
    self.aws_vm.zone = 'us-east-1c'
    disk_spec = disk.BaseDiskSpec(_COMPONENT, mount_point='/mountpoint')
    disk_spec.disk_type = aws_disk.GP2
    disk_spec.disk_size = 10
    disk_spec.provisioned_iops = 1000
    disk_spec.provisioned_throughput = 256
    disk_spec.create_with_vm = False
    self.aws_vm.create_disk_strategy = (
        aws_disk_strategies.GetCreateDiskStrategy(self.aws_vm, disk_spec, 1)
    )

    path = os.path.join(
        os.path.dirname(__file__), 'data', 'describe_image_output.txt'
    )
    with open(path) as fp:
      self.describe_image_output = fp.read()
    self.addCleanup(aws_disk.AwsDisk.available_device_letters_by_vm.clear)

  @flagsaver.flagsaver(aws_disk_encryption=False)
  def testInvalidMachineType(self):
    self.aws_vm.machine_type = 'invalid'
    self.assertIsNone(aws_virtual_machine.GetBlockDeviceMap(self.aws_vm))

  @flagsaver.flagsaver(aws_disk_encryption=False, aws_vm_hibernate=False)
  def testNoRootVolumeWhenUnencryptedAndNoBootDiskSize(self):
    self.aws_vm.machine_type = 'c1.medium'
    actual = aws_virtual_machine.GetBlockDeviceMap(self.aws_vm)
    self.assertIsNone(actual)
    util.IssueRetryableCommand.assert_not_called()

  @flagsaver.flagsaver(aws_disk_encryption=True)
  def testMissingImageRaisesWhenEncryptionEnabled(self):
    self.aws_vm.boot_disk_size = None
    self.aws_vm.image = None
    self.aws_vm.region = 'us-west-2'
    with self.assertRaisesRegex(ValueError, 'Image must be provided'):
      aws_virtual_machine.GetBlockDeviceMap(self.aws_vm)

  @parameterized.named_parameters(
      dict(
          testcase_name='default_encrypted_no_boot_disk_size',
          boot_disk_size=None,
          aws_disk_encryption=True,
          aws_vm_hibernate=False,
          expected_ebs={
              'SnapshotId': 'snap-826344d5',
              'DeleteOnTermination': True,
              'VolumeType': 'gp2',
              'VolumeSize': 8,
              'Encrypted': True,
          },
      ),
      dict(
          testcase_name='encrypted_with_boot_disk_size',
          boot_disk_size=35,
          aws_disk_encryption=True,
          aws_vm_hibernate=False,
          expected_ebs={
              'SnapshotId': 'snap-826344d5',
              'DeleteOnTermination': True,
              'VolumeType': 'gp2',
              'VolumeSize': 35,
              'Encrypted': True,
          },
      ),
      dict(
          testcase_name='unencrypted_with_boot_disk_size',
          boot_disk_size=35,
          aws_disk_encryption=False,
          aws_vm_hibernate=False,
          expected_ebs={
              'SnapshotId': 'snap-826344d5',
              'DeleteOnTermination': True,
              'VolumeType': 'gp2',
              'VolumeSize': 35,
          },
      ),
      dict(
          testcase_name='hibernate_forces_encryption_no_boot_disk_size',
          boot_disk_size=None,
          aws_disk_encryption=False,
          aws_vm_hibernate=True,
          expected_ebs={
              'SnapshotId': 'snap-826344d5',
              'DeleteOnTermination': True,
              'VolumeType': 'gp2',
              'VolumeSize': 8,
              'Encrypted': True,
          },
      ),
      dict(
          testcase_name='hibernate_forces_encryption_with_boot_disk_size',
          boot_disk_size=35,
          aws_disk_encryption=False,
          aws_vm_hibernate=True,
          expected_ebs={
              'SnapshotId': 'snap-826344d5',
              'DeleteOnTermination': True,
              'VolumeType': 'gp2',
              'VolumeSize': 35,
              'Encrypted': True,
          },
      ),
  )
  def testRootBlockDeviceMap(
      self,
      boot_disk_size,
      aws_disk_encryption,
      aws_vm_hibernate,
      expected_ebs,
  ):
    util.IssueRetryableCommand.side_effect = [(
        self.describe_image_output,
        None,
    )]
    self.aws_vm.boot_disk_size = boot_disk_size
    self.aws_vm.machine_type = 'c1.medium'
    self.aws_vm.image = 'ami-a9d276c9'
    self.aws_vm.region = 'us-west-2'
    expected = [{
        'DeviceName': '/dev/sda1',
        'Ebs': expected_ebs,
    }]

    with flagsaver.flagsaver(
        aws_disk_encryption=aws_disk_encryption,
        aws_vm_hibernate=aws_vm_hibernate,
    ):
      actual = json.loads(aws_virtual_machine.GetBlockDeviceMap(self.aws_vm))

    self.assertEqual(actual, expected)

  @parameterized.named_parameters(
      dict(
          testcase_name='encrypted',
          aws_disk_encryption=True,
          expected_ebs={
              'VolumeType': 'gp3',
              'VolumeSize': 100,
              'DeleteOnTermination': True,
              'Encrypted': True,
              'Iops': 3000,
              'Throughput': 125,
          },
      ),
      dict(
          testcase_name='unencrypted',
          aws_disk_encryption=False,
          expected_ebs={
              'VolumeType': 'gp3',
              'VolumeSize': 100,
              'DeleteOnTermination': True,
              'Iops': 3000,
              'Throughput': 125,
          },
      ),
  )
  def testRemoteDataDiskBlockDeviceMap(self, aws_disk_encryption, expected_ebs):
    disk_spec = aws_disk.AwsDiskSpec(_COMPONENT, mount_point='/mountpoint')
    disk_spec.disk_type = aws_disk.GP3
    disk_spec.disk_size = 100
    disk_spec.provisioned_iops = 3000
    disk_spec.provisioned_throughput = 125
    disk_spec.create_with_vm = True
    self.aws_vm.create_disk_strategy = (
        aws_disk_strategies.GetCreateDiskStrategy(self.aws_vm, disk_spec, 1)
    )

    with flagsaver.flagsaver(aws_disk_encryption=aws_disk_encryption):
      actual = self.aws_vm.create_disk_strategy.GetBlockDeviceMap()

    self.assertEqual(
        actual,
        [{
            'DeviceName': '/dev/xvdaa',
            'Ebs': expected_ebs,
        }],
    )

  @flagsaver.flagsaver(aws_disk_encryption=True)
  def testLocalDiskBlockDeviceMapUnencrypted(self):
    disk_spec = aws_disk.AwsDiskSpec(_COMPONENT, mount_point='/mountpoint')
    disk_spec.disk_type = disk.LOCAL
    disk_spec.create_with_vm = True
    self.aws_vm.max_local_disks = 1
    self.aws_vm.create_disk_strategy = (
        aws_disk_strategies.GetCreateDiskStrategy(self.aws_vm, disk_spec, 1)
    )

    actual = self.aws_vm.create_disk_strategy.GetBlockDeviceMap()

    self.assertEqual(
        actual,
        [{
            'DeviceName': '/dev/xvdaa',
            'VirtualName': 'ephemeral0',
        }],
    )

  @flagsaver.flagsaver(aws_disk_encryption=True)
  def testGetBlockDeviceMapWithRootAndRemoteDisk(self):
    util.IssueRetryableCommand.side_effect = [(
        self.describe_image_output,
        None,
    )]
    self.aws_vm.boot_disk_size = None
    self.aws_vm.image = 'ami-a9d276c9'
    self.aws_vm.region = 'us-west-2'
    disk_spec = aws_disk.AwsDiskSpec(_COMPONENT, mount_point='/mountpoint')
    disk_spec.disk_type = aws_disk.GP2
    disk_spec.disk_size = 50
    disk_spec.create_with_vm = True
    self.aws_vm.create_disk_strategy = (
        aws_disk_strategies.GetCreateDiskStrategy(self.aws_vm, disk_spec, 1)
    )

    actual = json.loads(aws_virtual_machine.GetBlockDeviceMap(self.aws_vm))

    self.assertEqual(
        actual,
        [
            {
                'DeviceName': '/dev/sda1',
                'Ebs': {
                    'SnapshotId': 'snap-826344d5',
                    'DeleteOnTermination': True,
                    'VolumeType': 'gp2',
                    'VolumeSize': 8,
                    'Encrypted': True,
                },
            },
            {
                'DeviceName': '/dev/xvdaa',
                'Ebs': {
                    'VolumeType': 'gp2',
                    'VolumeSize': 50,
                    'DeleteOnTermination': True,
                    'Encrypted': True,
                },
            },
        ],
    )


class AwsGetRootBlockDeviceSpecForImageTestCase(
    pkb_common_test_case.PkbCommonTestCase
):

  def setUp(self):
    super().setUp()
    p = mock.patch(util.__name__ + '.IssueRetryableCommand')
    p.start()
    self.addCleanup(p.stop)

    path = os.path.join(
        os.path.dirname(__file__), 'data', 'describe_image_output.txt'
    )
    with open(path) as fp:
      self.describe_image_output = fp.read()

  def testOk(self):
    util.IssueRetryableCommand.side_effect = [(
        self.describe_image_output,
        None,
    )]
    image_id = 'ami-a9d276c9'
    region = 'us-west-2'
    expected = {
        'DeviceName': '/dev/sda1',
        'Ebs': {
            'SnapshotId': 'snap-826344d5',
            'DeleteOnTermination': True,
            'VolumeType': 'gp2',
            'VolumeSize': 8,
            'Encrypted': False,
        },
    }
    actual = aws_virtual_machine.GetRootBlockDeviceSpecForImage(
        image_id, region
    )
    self.assertEqual(actual, expected)


class AwsKeyFileManagerTestCase(pkb_common_test_case.PkbCommonTestCase):

  @mock.patch.object(vm_util, 'IssueRetryableCommand')
  @mock.patch.object(vm_util, 'IssueCommand')
  def testKeyPairLimitExceeded(self, import_cmd, cat_cmd):
    cat_cmd.side_effect = [('key_content', None)]
    import_cmd.side_effect = [(
        '',
        (
            'An error occurred (KeyPairLimitExceeded) when calling the '
            'ImportKeyPair operation: Maximum of 5000 keypairs reached.'
        ),
        255,
    )]
    with self.assertRaises(errors.Benchmarks.QuotaFailure):
      aws_virtual_machine.AwsKeyFileManager.ImportKeyfile('region')


if __name__ == '__main__':
  unittest.main()
