"""Unit tests for aws_cluster.py.
"""

import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from perfkitbenchmarker import cluster
from perfkitbenchmarker import errors
from perfkitbenchmarker import virtual_machine
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.providers.aws import aws_cluster
from perfkitbenchmarker.providers.aws import util
from perfkitbenchmarker.resources.container_service import kubernetes_commands
from tests import pkb_common_test_case
import yaml


FLAGS = flags.FLAGS


class TestAwsClusterSpec(aws_cluster.AWSClusterSpec):
  pass


class TestAwsVM(pkb_common_test_case.TestVirtualMachine):

  def __init__(self, vm_spec):
    super().__init__(vm_spec)
    self.network = TestAwsNetwork()


class TestAwsNetwork(object):

  def __init__(self):
    self.regional_network = mock.MagicMock()
    self.regional_network._reference_count = 0


class AwsClusterTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    vm_config = {
        'cloud': 'AWS',
        'os_type': 'ubuntu2004',
        'vm_spec': {'AWS': {'zone': 'us-fake-1a'}}
    }
    FLAGS.run_uri = 'run12345'
    self.cluster_spec = TestAwsClusterSpec(
        'test_aws_cluster', headnode=vm_config, workers=vm_config)
    self.cluster_spec.workers.vm_spec.zone = 'us-fake-1a'  # pyrefly: ignore[missing-attribute]
    self.mock_issue = self.enter_context(
        mock.patch.object(vm_util, 'IssueCommand', autospec=True))
    self.mock_issue.return_value = ('fake_key', None, None)
    self.cluster = aws_cluster.AWSCluster(self.cluster_spec)
    self.cluster.name = 'test_aws_cluster'
    self.cluster.num_workers = 2
    self.mock_vm_class = self.enter_context(
        mock.patch.object(virtual_machine, 'GetVmClass', autospec=True)
    )
    self.mock_vm_class.return_value = TestAwsVM

  def testCreateDependencies(self):
    self.mock_issue.side_effect = [
        ('fake_key', None, None),  # Mock 'cat key' from __init__
        ('', None, None),  # Mock import key from ImportKeyfile
        # Mock vpc creation
        ('''Creating CloudFormation stack...
Stack Name: parallelclusternetworking-pubpriv-12345
Status: parallelclusternetworking-pubpriv-12345 - CREATE_COMPLETE''',
         None, None),
        # Mock vpc describe
        ('''
{
    "Vpcs": [
        {
            "VpcId": "vpc-fakevpc"
        }
    ]
}''', None, None),
        # Mock security group
        ('''
{
    "SecurityGroups": [
        {
            "GroupId": "sg-fake"
        }
    ]
}''', None, None),
        # Mock subnet extraction
        ('''
HeadNode:
  InstanceType: t2.micro
  Networking:
    SubnetId: subnet-123
Scheduling:
  SlurmQueues:
  - Name: queue1
    Networking:
      SubnetIds:
      - subnet-456
         ''', None, None),
        ('''{
    "InternetGateways": [
        {
            "InternetGatewayId": "igw-123"
        }
    ]
}
''', None, None),  # Internet Gateway
        ('''{
    "RouteTables": [
        {
            "Associations": [
                {
                    "Main": false
                }
            ],
            "RouteTableId": "rtb-123"
        },
        {
            "Associations": [
                {
                    "Main": true
                }
            ],
            "RouteTableId": "rtb-456"
        },
        {
            "Associations": [
                {
                    "Main": false
                }
            ],
            "RouteTableId": "rtb-789"
        }
    ]
}''', None, None),  # Route Table
        ('''{
    "NatGateways": [
        {
            "NatGatewayAddresses": [
                {
                    "NetworkInterfaceId": "eni-123"
                }
            ],
            "NatGatewayId": "nat-123"
        }
    ]
}
''', None, None),  # Nat Gateway,
        # Mock tagging
        ('', None, None),
        ('', None, None),
        ('', None, None),
        ('', None, None),
        ('', None, None),
        ('', None, None),
        ('', None, None),
        ('', None, None),
    ]
    self.cluster._CreateDependencies()
    self.assertEqual(
        self.cluster._config,
        '''Region: us-fake-1
Image:
  Os: ubuntu2004
Tags:

SharedStorage:
  - MountDir: /opt/apps
    Name: nfs
    StorageType: Ebs
    EbsSettings:
      VolumeType: gp3
      Iops: 5000
      Size: None
      Encrypted: True
HeadNode:
  InstanceType: None
  Networking:
    ElasticIp: true
    SubnetId: subnet-123
  Ssh:
    KeyName: perfkit-key-run12345
  SharedStorageType: Ebs
  Iam:
    S3Access:
      - BucketName: *
        EnableWriteAccess: false
Scheduling:
  Scheduler: slurm
  SlurmQueues:
  - Name: queue1
    CapacityType: ONDEMAND
    ComputeResources:
    - Name: test_aws_cluster
      Instances:
      - InstanceType: None
      MinCount: 2
      MaxCount: 2
      DisableSimultaneousMultithreading: False
      Efa:
        Enabled: False
    Networking:
      PlacementGroup:
        Enabled: true
      SubnetIds:
      - subnet-456
Monitoring:
  Logs:
    CloudWatch:
      Enabled: false
    Rotation:
      Enabled: false
  Dashboards:
    CloudWatch:
      Enabled: false
  DetailedMonitoring: false
  Alarms:
    Enabled: false''')

  def testPostCreate(self):
    self.mock_issue.return_value = (
        '''{
  "instances": [
    {
      "instanceId": "i-05f03402c2fd5ba3e",
      "publicIpAddress": "54.82.234.236",
      "instanceType": "m6i.4xlarge",
      "nodeType": "HeadNode",
      "privateIpAddress": "10.0.0.4"
    },
    {
      "instanceId": "i-0f54fd02096b22aee",
      "queueName": "queue1",
      "instanceType": "c6i.4xlarge",
      "nodeType": "ComputeNode",
      "privateIpAddress": "10.0.21.77"
    },
    {
      "instanceId": "i-058afb44c0e27a1c0",
      "queueName": "queue1",
      "instanceType": "c6i.4xlarge",
      "nodeType": "ComputeNode",
      "privateIpAddress": "10.0.30.141"
    }
  ]
}''', None, None)
    self.mock_generate_ssh_config = self.enter_context(
        mock.patch.object(vm_util, 'GenerateSSHConfig', autospec=True))
    # Test _PostCreate
    self.cluster._PostCreate()
    self.assertEqual(
        self.cluster.headnode_vm.name, 'pkb-run12345-0')  # pyrefly: ignore[missing-attribute]
    self.assertEqual(
        self.cluster.headnode_vm.ip_address, '54.82.234.236')  # pyrefly: ignore[missing-attribute]
    self.assertEqual(
        self.cluster.headnode_vm.internal_ip, '10.0.0.4')  # pyrefly: ignore[missing-attribute]
    self.assertEqual(
        self.cluster.worker_vms[0].name, 'pkb-run12345-1')
    self.assertEqual(
        self.cluster.worker_vms[0].internal_ip, '10.0.21.77')
    self.assertEqual(
        self.cluster.worker_vms[0].proxy_jump, 'pkb-run12345-0')
    self.assertEqual(
        self.cluster.worker_vms[1].name, 'pkb-run12345-2')
    self.assertEqual(
        self.cluster.worker_vms[1].internal_ip, '10.0.30.141')
    self.assertEqual(
        self.cluster.worker_vms[1].proxy_jump, 'pkb-run12345-0')
    self.assertEqual(
        self.cluster.vms, [self.cluster.headnode_vm] + self.cluster.worker_vms)

  def testAwsP6ClusterRunJobMergesDefaultEnv(self):
    self.assertFalse(hasattr(self.cluster, 'gpus_per_node'))
    p6_cluster = aws_cluster.AWSP6Cluster(self.cluster_spec)
    self.assertEqual(p6_cluster.gpus_per_node, 8)
    p6_cluster.num_workers = 2
    p6_cluster.headnode_vm = mock.MagicMock()
    p6_cluster._container_images['nccl_cluster'] = '/opt/apps/p6.sqsh'
    p6_cluster.headnode_vm.RemoteCommand.side_effect = [
        ('Submitted batch job 7\n', ''),
        ('nccl output', ''),
    ]
    with mock.patch.object(
        aws_cluster.data,
        'ResourcePath',
        return_value='/path/to/slurm_job.sbatch.j2',
    ):
      p6_cluster.RunJob(
          'nccl_cluster',
          command='./all_reduce_perf',
          env={'NCCL_DEBUG': 'INFO'},
          gpus_per_node=8,
      )
      p6_cluster.headnode_vm.RenderTemplate.assert_called_once_with(
          '/path/to/slurm_job.sbatch.j2',
          '/opt/apps/slurm_job.sbatch',
          {
              'job_name': 'slurm_job',
              'num_workers': 2,
              'output_path': '/opt/apps/slurm-%j.out',
              'env': {'FI_PROVIDER': 'efa', 'NCCL_DEBUG': 'INFO'},
              'image': '/opt/apps/p6.sqsh',
              'command': './all_reduce_perf',
              'gpus_per_node': 8,
          },
          should_log_file=True,
      )
      p6_cluster.headnode_vm.PullFile.assert_called_once_with(
          vm_util.GetTempDir(), '/opt/apps/slurm-7.out'
      )


class EksK8sClusterTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    self.enter_context(
        flagsaver.flagsaver(
            run_uri='eks12345',
            eksctl='/usr/local/bin/eksctl',
        )
    )
    self.mock_get_zones = self.enter_context(
        mock.patch.object(
            util,
            'GetZonesInRegion',
            autospec=True,
            return_value={'us-east-2a', 'us-east-2b', 'us-east-2c'},
        )
    )

  def _CreateEksCluster(
      self,
      *,
      zone: str = 'us-east-2a',
      num_workers: int = 2,
      worker_machine_type: str = 'm7i.8xlarge',
      default_pool_machine_type: str = 'm7i.2xlarge',
      default_pool_vm_count: int = 1,
  ) -> aws_cluster.EksK8sCluster:
    cluster_spec = TestAwsClusterSpec(
        'test_eks_k8s_spec',
        cloud='AWS',
        default_pool={
            'cloud': 'AWS',
            'os_type': 'ubuntu2204',
            'vm_count': default_pool_vm_count,
            'vm_spec': {
                'AWS': {
                    'machine_type': default_pool_machine_type,
                    'zone': zone,
                }
            },
        },
        workers={
            'cloud': 'AWS',
            'os_type': 'ubuntu2204',
            'vm_count': num_workers,
            'vm_spec': {
                'AWS': {
                    'machine_type': worker_machine_type,
                    'zone': zone,
                }
            },
        },
    )
    return aws_cluster.EksK8sCluster(cluster_spec)

  @flagsaver.flagsaver(cluster_scheduler='k8s', cluster_type='default')
  def testGetClusterClassDispatchesEksK8sCluster(self):
    self.assertIs(cluster.GetClusterClass('AWS'), aws_cluster.EksK8sCluster)

  def testInitRejectsRegionZone(self):
    with self.assertRaisesRegex(
        errors.Config.InvalidValue, 'EksK8sCluster requires a zone'
    ):
      self._CreateEksCluster(zone='us-east-2')

  def testInitSelectsSecondZoneInRegionsWithoutZoneAOrB(self):
    self.mock_get_zones.return_value = {
        'ap-northeast-1a',
        'ap-northeast-1c',
        'ap-northeast-1d',
    }
    eks_cluster = self._CreateEksCluster(zone='ap-northeast-1a')

    self.mock_get_zones.assert_called_once_with('ap-northeast-1')
    self.assertEqual(
        eks_cluster.control_plane_zones,
        ['ap-northeast-1a', 'ap-northeast-1c'],
    )

  def testInitRaisesWhenNoSecondZoneAvailable(self):
    self.mock_get_zones.return_value = {'us-west-1b'}

    with self.assertRaisesRegex(
        errors.Config.InvalidValue, 'No second availability zone'
    ):
      self._CreateEksCluster(zone='us-west-1b')

  def testRenderClusterConfigProducesValidEksctlYaml(self):
    self.enter_context(
        mock.patch.object(
            util,
            'MakeDefaultTags',
            autospec=True,
            return_value={'owner': 'perfkit', 'perfkitbenchmarker-run': 'eks1'},
        )
    )
    with flagsaver.flagsaver(
        container_cluster_version='1.33',
        aws_spot_instances=True,
    ):
      eks_cluster = self._CreateEksCluster(zone='us-east-2a')
      eks_cluster._RenderClusterConfig()

    self.mock_get_zones.assert_called_once_with('us-east-2')
    rendered = yaml.safe_load(eks_cluster._config)
    self.assertEqual(rendered['apiVersion'], 'eksctl.io/v1alpha5')
    self.assertEqual(rendered['kind'], 'ClusterConfig')
    self.assertEqual(rendered['metadata']['name'], 'pkbeks1234')
    self.assertEqual(rendered['metadata']['region'], 'us-east-2')
    self.assertEqual(rendered['metadata']['version'], '1.33')
    self.assertEqual(
        rendered['metadata']['tags'],
        {'owner': 'perfkit', 'perfkitbenchmarker-run': 'eks1'},
    )
    self.assertEqual(
        rendered['availabilityZones'], ['us-east-2a', 'us-east-2b']
    )
    self.assertEqual(
        rendered['accessConfig']['authenticationMode'], 'API_AND_CONFIG_MAP'
    )
    self.assertTrue(rendered['iam']['withOIDC'])
    self.assertEqual(rendered['autoModeConfig'], {'enabled': False})
    self.assertEqual(rendered['vpc']['nat']['gateway'], 'Disable')

    nodegroups = {ng['name']: ng for ng in rendered['managedNodeGroups']}
    self.assertEqual(nodegroups['default-pool']['instanceType'], 'm7i.2xlarge')
    self.assertEqual(nodegroups['default-pool']['desiredCapacity'], 1)
    self.assertEqual(
        nodegroups['default-pool']['availabilityZones'], ['us-east-2a']
    )
    self.assertEqual(nodegroups['workers']['instanceType'], 'm7i.8xlarge')
    self.assertEqual(nodegroups['workers']['desiredCapacity'], 2)
    self.assertEqual(nodegroups['workers']['availabilityZones'], ['us-east-2a'])
    self.assertTrue(nodegroups['workers']['spot'])
    self.assertEqual(eks_cluster.GetResourceMetadata()['region'], 'us-east-2')

  def testRenderClusterConfigOmitsVersionAndSpotByDefault(self):
    self.enter_context(
        mock.patch.object(
            util, 'MakeDefaultTags', autospec=True, return_value={}
        )
    )
    self.mock_get_zones.return_value = {'us-west-2b', 'us-west-2c'}
    eks_cluster = self._CreateEksCluster(zone='us-west-2b')
    eks_cluster._RenderClusterConfig()

    rendered = yaml.safe_load(eks_cluster._config)
    self.assertNotIn('version', rendered['metadata'])
    self.assertEqual(
        rendered['availabilityZones'], ['us-west-2b', 'us-west-2c']
    )
    nodegroups = {ng['name']: ng for ng in rendered['managedNodeGroups']}
    self.assertNotIn('spot', nodegroups['workers'])

  def testCreateWritesConfigAndInvokesEksctl(self):
    mock_issue = self.enter_context(
        mock.patch.object(
            vm_util,
            'IssueCommand',
            autospec=True,
            return_value=('created', '', 0),
        )
    )
    temp_dir = self.create_tempdir()
    self.enter_context(
        mock.patch.object(
            vm_util,
            'GetTempDir',
            autospec=True,
            return_value=temp_dir.full_path,
        )
    )
    eks_cluster = self._CreateEksCluster()
    eks_cluster._config = 'kind: ClusterConfig\n'

    eks_cluster._Create()

    mock_issue.assert_called_once_with(
        [
            '/usr/local/bin/eksctl',
            'create',
            'cluster',
            '-f',
            eks_cluster._config_path,
            '--write-kubeconfig=false',
        ],
        timeout=2700,
        raise_on_failure=False,
    )
    with open(eks_cluster._config_path, 'r', encoding='utf-8') as f:
      self.assertEqual(f.read(), 'kind: ClusterConfig\n')

  def testCreateRaisesQuotaFailureOnMaxVpcs(self):
    self.enter_context(
        mock.patch.object(
            vm_util,
            'IssueCommand',
            autospec=True,
            return_value=(
                'The maximum number of VPCs has been reached.',
                '',
                1,
            ),
        )
    )
    temp_dir = self.create_tempdir()
    self.enter_context(
        mock.patch.object(
            vm_util,
            'GetTempDir',
            autospec=True,
            return_value=temp_dir.full_path,
        )
    )
    eks_cluster = self._CreateEksCluster()
    eks_cluster._config = 'kind: ClusterConfig\n'

    with self.assertRaises(errors.Benchmarks.QuotaFailure):
      eks_cluster._Create()

  def testCreateRaisesCreationErrorOnFailure(self):
    self.enter_context(
        mock.patch.object(
            vm_util,
            'IssueCommand',
            autospec=True,
            return_value=('', 'unexpected error', 1),
        )
    )
    temp_dir = self.create_tempdir()
    self.enter_context(
        mock.patch.object(
            vm_util,
            'GetTempDir',
            autospec=True,
            return_value=temp_dir.full_path,
        )
    )
    eks_cluster = self._CreateEksCluster()
    eks_cluster._config = 'kind: ClusterConfig\n'

    with self.assertRaisesRegex(
        errors.Resource.CreationError, 'unexpected error'
    ):
      eks_cluster._Create()

  def testPostCreateUpdatesKubeconfigAndRecordsK8sVersion(self):
    mock_retryable = self.enter_context(
        mock.patch.object(
            vm_util, 'IssueRetryableCommand', autospec=True
        )
    )
    mock_get_version = self.enter_context(
        mock.patch.object(
            kubernetes_commands,
            'GetK8sVersion',
            autospec=True,
            return_value='v1.33.5-eks-113cf36',
        )
    )
    with flagsaver.flagsaver(
        kubeconfig='/tmp/test-eks-kubeconfig', container_cluster_version='1.33'
    ):
      eks_cluster = self._CreateEksCluster()
      eks_cluster._PostCreate()

    mock_retryable.assert_called_once_with([
        'aws',
        '--output',
        'json',
        'eks',
        'update-kubeconfig',
        '--name',
        'pkbeks1234',
        '--region',
        'us-east-2',
        '--kubeconfig',
        '/tmp/test-eks-kubeconfig',
    ])
    mock_get_version.assert_called_once_with()
    self.assertEqual(eks_cluster.k8s_version, 'v1.33.5-eks-113cf36')
    self.assertEqual(
        eks_cluster.GetResourceMetadata()['k8s_version'], 'v1.33.5-eks-113cf36'
    )

  def testDeleteInvokesEksctlDeleteCluster(self):
    mock_issue = self.enter_context(
        mock.patch.object(
            vm_util, 'IssueCommand', autospec=True, return_value=('', '', 0)
        )
    )
    eks_cluster = self._CreateEksCluster()

    eks_cluster._Delete()

    mock_issue.assert_called_once_with(
        [
            '/usr/local/bin/eksctl',
            'delete',
            'cluster',
            '--name',
            'pkbeks1234',
            '--region',
            'us-east-2',
            '--wait',
        ],
        timeout=1800,
    )


if __name__ == '__main__':
  unittest.main()
