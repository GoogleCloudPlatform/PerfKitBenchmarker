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

"""Contains classes/functions related to EKS (Elastic Kubernetes Service).

This requires that the eksServiceRole IAM role has already been created and
requires that the aws-iam-authenticator binary has been installed.
See https://docs.aws.amazon.com/eks/latest/userguide/getting-started.html for
instructions.
"""

from collections import abc
import copy
import json
import logging
import math
import re
from typing import Any
from urllib import parse

from absl import flags
from perfkitbenchmarker import errors
from perfkitbenchmarker import provider_info
from perfkitbenchmarker import virtual_machine_spec
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.providers.aws import aws_disk
from perfkitbenchmarker.providers.aws import aws_virtual_machine
from perfkitbenchmarker.providers.aws import flags as aws_flags
from perfkitbenchmarker.providers.aws import util
from perfkitbenchmarker.resources.container_service import container
from perfkitbenchmarker.resources.container_service import container_cluster
from perfkitbenchmarker.resources.container_service import kubectl
from perfkitbenchmarker.resources.container_service import kubernetes_cluster
from perfkitbenchmarker.resources.container_service import kubernetes_commands
import yaml

FLAGS = flags.FLAGS
# GPU types which practically require spot to get.
_RARE_GPU_TYPES = [
    virtual_machine_spec.GPU_H100,
    virtual_machine_spec.GPU_A100,
    virtual_machine_spec.GPU_B200,
]
_EKS_AUTO_GPU_FAMILIES = ('g6', 'g6e', 'g5', 'p4d', 'p5')


def RecursivelyUpdateDictionary(
    original: dict[str, Any], updates: dict[str, Any]
) -> dict[str, Any]:
  """Updates a nested dictionary.

  Overwrites values in the original dictionary with the values in the updates
  dictionary, but preserves nested dictionaries even if both have a value.

  Args:
    original: The original dictionary to update.
    updates: The dictionary of updates to apply to the original dictionary.

  Returns:
    The updated dictionary, with keys + values from both.
  """
  # Copied from https://stackoverflow.com/questions/3232943
  for k, v in updates.items():
    if isinstance(v, abc.Mapping):
      original[k] = RecursivelyUpdateDictionary(original.get(k, {}), v)  # pyrefly: ignore[bad-argument-type]
    else:
      original[k] = v
  return original


def ApplyInferenceS3PvAndPvc() -> None:
  """Apply the PV and PVC backed by Mountpoint for Amazon S3 CSI driver.

  Prerequisites:
    - Model weights uploaded to the S3 bucket
    (--k8s_inference_server_s3_bucket).
    - S3 CSI driver installed on the cluster (--eks_install_s3_csi_addon).
  """
  bucket = aws_flags.K8S_INFERENCE_SERVER_S3_BUCKET.value
  region = aws_flags.K8S_INFERENCE_SERVER_S3_REGION.value
  if not bucket or not region:
    raise errors.Resource.CreationError(
        'Both --k8s_inference_server_s3_bucket and '
        '--k8s_inference_server_s3_region are required to apply the S3 PVC.'
    )
  kubernetes_commands.ApplyManifest(
      'container/kubernetes_ai_inference/s3_pv_pvc.yaml.j2',
      s3_bucket=bucket,
      s3_region=region,
  )
  logging.info('Successfully applied S3 PVC.')


class BaseEksCluster(kubernetes_cluster.KubernetesCluster):
  """Shared base class for Elastic Kubernetes Service cluster auto mode & not."""

  def __init__(self, spec):
    # EKS requires a region and optionally a list of one or zones.
    # Interpret the zone as a comma separated list of zones or a region.
    self.control_plane_zones: list[str] = (
        spec.vm_spec.zone and spec.vm_spec.zone.split(',')
    )
    # Do this before super, because commas in zones confuse EC2 virtual machines
    if len(self.control_plane_zones) > 1:
      # This will become self.zone
      spec.vm_spec.zone = self.control_plane_zones[0]
    super().__init__(spec)
    if not self.control_plane_zones:
      raise errors.Config.MissingOption(
          'container_cluster.vm_spec.AWS.zone is required.'
      )
    self.region: str | None = None
    if len(self.control_plane_zones) == 1 and util.IsRegion(self.zone):
      self.region = self.zone
      self.control_plane_zones = []
      logging.info("Interpreting zone '%s' as a region", self.zone)
    else:
      self.region = util.GetRegionFromZones(self.control_plane_zones)
    self.cluster_version: str = FLAGS.container_cluster_version
    self.account: str = util.GetAccount()
    self.node_to_nodepool: dict[str, container.BaseNodePoolConfig | None] = {}
    self.node_to_machine_type: dict[str, str | None] = {}

  def _ChooseSecondZone(self):
    """Choose a second zone for the control plane if only one is specified."""
    if len(self.control_plane_zones) == 1:
      # eksctl essentially requires you pass --zones if you pass --node-zones
      # and --zones must have at least 2 zones
      # https://github.com/weaveworks/eksctl/issues/4735
      self.control_plane_zones.append(
          self.region + ('b' if self.zone.endswith('a') else 'a')  # pyrefly: ignore[unsupported-operation]
      )

  def _VpcCniAddon(self) -> dict[str, Any]:
    """Returns the eksctl addon entry that enables VPC CNI network policy."""
    return {
        'name': 'vpc-cni',
        'configurationValues': json.dumps({'enableNetworkPolicy': 'true'}),
        'resolveConflicts': 'overwrite',
    }

  def GetResourceMetadata(self):
    """Returns a dict containing metadata about the cluster."""
    result = super().GetResourceMetadata()
    if self.enable_network_policy:
      result['eks_vpc_cni_network_policy'] = True
    return result

  def _CreateDependencies(self):
    """Set up the ssh key."""
    aws_virtual_machine.AwsKeyFileManager.ImportKeyfile(self.region)

  def _DeleteDependencies(self):
    """Delete the ssh key."""
    aws_virtual_machine.AwsKeyFileManager.DeleteKeyfile(self.region)

  def _EksCtlCreate(self, create_json: dict[str, Any]):
    """Creates the EKS cluster."""
    # If multiple zones are passed use them for the control plane.
    # Otherwise EKS will auto-select control plane zones in the region.
    if self.control_plane_zones:
      create_json['availabilityZones'] = self.control_plane_zones
    if self.enable_network_policy:
      create_json.setdefault('addons', []).append(self._VpcCniAddon())
    # Schema for the cluster create command is here:
    # https://schema.eksctl.io/
    create_json = RecursivelyUpdateDictionary(
        {
            'apiVersion': 'eksctl.io/v1alpha5',
            'kind': 'ClusterConfig',
            'metadata': {
                'name': self.name,
                'region': self.region,
                'version': self.cluster_version,
                'tags': util.MakeDefaultTags(),
            },
            'iam': {
                # Required for IAM Roles for Service Accounts (IRSA),
                # which KEDA and Karpenter rely on for AWS authentication.
                'withOIDC': True,
            },
        },
        create_json,
    )
    filename = self._WriteJsonToFile(create_json)
    cmd = [
        FLAGS.eksctl,
        'create',
        'cluster',
        '-f',
        filename,
        f'--kubeconfig={FLAGS.kubeconfig}',
    ]
    stdout, _, retcode = vm_util.IssueCommand(
        cmd, timeout=2700, raise_on_failure=False
    )
    if retcode:
      if 'The maximum number of VPCs has been reached' in stdout:
        raise errors.Benchmarks.QuotaFailure(stdout)
      else:
        raise errors.Resource.CreationError(stdout)

  def _RenderNodeGroupJson(
      self, nodepool: container.BaseNodePoolConfig
  ) -> dict[str, Any]:
    """Constructs the node group json dictionary."""
    group_json = {
        'name': nodepool.name,
        'instanceType': nodepool.machine_type,
        'desiredCapacity': nodepool.num_nodes,
        'amiFamily': 'AmazonLinux2023',
        'tags': util.MakeDefaultTags(),
        'labels': {
            'pkb_nodepool': nodepool.name,
        },
    }
    if nodepool.min_nodes != nodepool.max_nodes:
      group_json['minSize'] = nodepool.min_nodes
      group_json['maxSize'] = nodepool.max_nodes
    return group_json

  def _WriteJsonToFile(self, json_dict: dict[str, Any]) -> str:
    """Renders the given json dict to a file.

    Args:
      json_dict: The json dict to render.

    Returns:
      The file path of the rendered json.
    """
    with vm_util.NamedTemporaryFile(
        dir=vm_util.GetTempDir(), delete=False, mode='w'
    ) as tf:
      rendered_json = json.dumps(json_dict, indent=2)
      logging.info(
          'Writing to %s rendered eksctl create json: %s',
          tf.name,
          rendered_json,
      )
      tf.write(rendered_json)
      tf.close()
      return tf.name

  def _Delete(self):
    """Deletes the control plane and worker nodes."""
    super()._Delete()
    cmd = [
        FLAGS.eksctl,
        'delete',
        'cluster',
        '--name',
        self.name,
        '--region',
        self.region,
    ]
    vm_util.IssueCommand(cmd, timeout=1800)  # pyrefly: ignore[bad-argument-type]

  def GetNodePoolFromNodeName(
      self, node_name: str
  ) -> container.BaseNodePoolConfig | None:
    """Gets the nodepool from the node name.

    This method assumes that the nodepool name is embedded in the node name.
    Better would be a lookup from the cloud provider.

    Args:
      node_name: The name of the node.

    Returns:
      The associated nodepool, or None if not found.
    """
    if node_name in self.node_to_nodepool:
      return self.node_to_nodepool[node_name]
    nodepool_name, err, code = kubectl.RunKubectlCommand(
        [
            'get',
            'node',
            node_name,
            '-o',
            'jsonpath="{.metadata.labels.pkb_nodepool}"',
        ],
        raise_on_failure=False,
    )
    if code:
      logging.warning(
          'Got error when trying to get nodepool name for node %s: %s',
          err,
          node_name,
      )
      nodepool = None
    else:
      nodepool_name = nodepool_name.strip().strip('"')
      if nodepool_name == 'default':
        nodepool = self.default_nodepool
      else:
        if nodepool_name not in self.nodepools:
          logging.warning(
              'Nodepool %s not found in nodepools %s',
              nodepool_name,
              self.nodepools,
          )
          nodepool = None
        else:
          nodepool = self.nodepools[nodepool_name]
    self.node_to_nodepool[node_name] = nodepool
    return nodepool

  def GetMachineTypeFromNodeName(self, node_name: str) -> str | None:
    """Gets the machine type from the node name."""
    if node_name in self.node_to_machine_type:
      return self.node_to_machine_type[node_name]
    out, _, _ = kubectl.RunKubectlCommand(
        [
            'get',
            'nodes',
            '-o',
            (
                "jsonpath='{range"
                r' .items[*]}{.metadata.name},{.metadata.labels.beta\.'
                r'kubernetes\.io/instance-type}{"\n"}{end}\''
            ),
        ],
    )
    for line in out.splitlines():
      pieces = line.split(',')
      if not pieces or len(pieces) != 2:
        continue
      node, machine_type = pieces
      node = node.strip("'")
      machine_type = machine_type.strip("'")
      self.node_to_machine_type[node] = machine_type
    if node_name not in self.node_to_machine_type:
      self.node_to_machine_type[node_name] = None
    return self.node_to_machine_type[node_name]

  def GetDefaultStorageClass(self) -> str:
    """Get the default storage class for the provider."""
    return aws_disk.GP2

  @property
  def _ingress_manifest_path(self) -> str:
    """The path to the ingress manifest template file."""
    return 'container/ingress.yaml.j2'

  def _WaitForIngress(self, name: str, namespace: str, port: int) -> str:
    """Waits for an Ingress resource to be deployed to the cluster."""
    del port
    kubernetes_commands.WaitForResource(
        'ingress',
        kubernetes_cluster.INGRESS_JSONPATH,
        namespace=namespace,
        condition_type='jsonpath=',
        extra_args=[name],
    )
    stdout, _, _ = kubectl.RunKubectlCommand([
        'get',
        'ingress',
        name,
        '-n',
        namespace,
        '-o',
        f'jsonpath={kubernetes_cluster.INGRESS_JSONPATH}',
    ])
    return self._GetAddressFromIngress(stdout)

  def GetNodePoolNames(self) -> list[str]:
    """Get node pool names for the cluster."""

    cmd = [
        FLAGS.eksctl,
        'get',
        'nodegroup',
        '--cluster',
        self.name,
        '--region',
        self.region,
        '-o',
        'json',
    ]
    stdout, stderr, retcode = vm_util.IssueCommand(cmd)  # pyrefly: ignore[bad-argument-type]
    if retcode:
      logging.warning('Failed to get nodegroups: %s, error: %s', stdout, stderr)
      return []
    nodegroups = json.loads(stdout)
    return [ng['Name'] for ng in nodegroups]


class EksCluster(BaseEksCluster):
  """Class representing an Elastic Kubernetes Service cluster."""

  CLOUD = provider_info.AWS

  def __init__(self, spec):
    self._explicit_volume_types: dict[str, str] = {}
    super().__init__(spec)
    # control_plane_zones must be a superset of the node zones
    for nodepool in self.nodepools.values():
      if nodepool.zone and nodepool.zone not in self.control_plane_zones:
        self.control_plane_zones.append(nodepool.zone)
    self._ChooseSecondZone()

  def InitializeNodePoolForCloud(
      self,
      vm_config: virtual_machine_spec.BaseVmSpec,
      nodepool_config: container.BaseNodePoolConfig,
  ):
    super().InitializeNodePoolForCloud(vm_config, nodepool_config)
    # Only explicitly configured types are sent to eksctl, so the eksctl
    # default volume type is unchanged when boot_disk_type is not set.
    if vm_config.boot_disk_type:
      self._explicit_volume_types[nodepool_config.name] = (
          vm_config.boot_disk_type
      )
    nodepool_config.disk_type = (
        vm_config.boot_disk_type
        or aws_virtual_machine.AwsVirtualMachine.DEFAULT_ROOT_DISK_TYPE
    )

  def GetResourceMetadata(self):
    """Returns a dict containing metadata about the cluster.

    Returns:
      dict mapping string property key to value.
    """
    result = super().GetResourceMetadata()
    result['boot_disk_type'] = self.default_nodepool.disk_type
    result['boot_disk_size'] = self.default_nodepool.disk_size
    return result

  def _Create(self):
    """Creates the control plane and worker nodes."""
    nodepool_jsons = [self._RenderNodeGroupJson(self.default_nodepool)]
    for _, node_group in self.nodepools.items():
      nodepool_jsons += [self._RenderNodeGroupJson(node_group)]
    create_json: dict[str, Any] = {
        'managedNodeGroups': nodepool_jsons,
        'vpc': {
            'nat': {'gateway': 'Disable'},
        },
    }
    self._EksCtlCreate(create_json)

    # EBS CSI driver is required for creating EBS volumes in version > 1.23
    # https://docs.aws.amazon.com/eks/latest/userguide/ebs-csi.html

    # Name must be unique.
    ebs_csi_driver_role = f'AmazonEKS_EBS_CSI_DriverRole_{self.name}'

    cmd = [
        FLAGS.eksctl,
        'create',
        'iamserviceaccount',
        '--name=ebs-csi-controller-sa',
        '--namespace=kube-system',
        f'--region={self.region}',
        f'--cluster={self.name}',
        '--attach-policy-arn=arn:aws:iam::aws:policy/service-role/AmazonEBSCSIDriverPolicy',
        '--approve',
        '--role-only',
        f'--role-name={ebs_csi_driver_role}',
    ]
    vm_util.IssueCommand(cmd)

    cmd = [
        FLAGS.eksctl,
        'create',
        'addon',
        '--name=aws-ebs-csi-driver',
        f'--region={self.region}',
        f'--cluster={self.name}',
        f'--service-account-role-arn=arn:aws:iam::{self.account}:role/{ebs_csi_driver_role}',
    ]
    vm_util.IssueCommand(cmd)

    if aws_flags.AWS_EKS_POD_IDENTITY_ROLE.value:
      cmd = util.AWS_PREFIX + [
          'eks',
          'create-addon',
          '--addon-name=eks-pod-identity-agent',
          f'--region={self.region}',
          f'--cluster-name={self.name}',
      ]
      vm_util.IssueCommand(cmd)
      cmd = util.AWS_PREFIX + [
          'eks',
          'create-pod-identity-association',
          '--role-arn',
          (
              f'arn:aws:iam::{self.account}:role/'
              + aws_flags.AWS_EKS_POD_IDENTITY_ROLE.value
          ),
          '--namespace=default',
          '--service-account=default',
          f'--region={self.region}',
          f'--cluster-name={self.name}',
      ]
      vm_util.IssueCommand(cmd)

  def _RenderNodeGroupJson(
      self, nodepool: container.BaseNodePoolConfig
  ) -> dict[str, Any]:
    """Constructs the node group json dictionary."""
    base_json = super()._RenderNodeGroupJson(nodepool)
    if nodepool.disk_size:
      base_json['volumeSize'] = nodepool.disk_size
    if nodepool.name in self._explicit_volume_types:
      base_json['volumeType'] = self._explicit_volume_types[nodepool.name]
    base_json.update({
        'ssh': {
            'allow': True,
            'publicKeyPath': (
                aws_virtual_machine.AwsKeyFileManager.GetKeyNameForRun()
            ),
        },
    })
    if self.control_plane_zones:
      # zones can be a comma separated list or simply a region
      if isinstance(nodepool.zone, str):
        zones = [nodepool.zone]
      else:
        zones = nodepool.zone
      base_json['availabilityZones'] = zones
    return base_json

  def _IsReady(self):
    """Returns True if the workers are ready, else False."""
    get_cmd = [
        FLAGS.kubectl,
        '--kubeconfig',
        FLAGS.kubeconfig,
        'get',
        'nodes',
    ]
    stdout, _, _ = vm_util.IssueCommand(get_cmd)
    ready_nodes = len(re.findall('Ready', stdout))
    return ready_nodes >= self.min_nodes

  def ResizeNodePool(
      self, new_size: int, node_pool: str = container_cluster.DEFAULT_NODEPOOL
  ):
    """Change the number of nodes in the node group."""
    cmd = [
        FLAGS.eksctl,
        'scale',
        'nodegroup',
        node_pool,
        f'--nodes={new_size}',
        f'--nodes-min={new_size}',
        f'--nodes-max={new_size}',
        f'--cluster={self.name}',
        f'--region={self.region}',
        '--wait',
    ]
    vm_util.IssueCommand(cmd)


class EksAutoCluster(BaseEksCluster):
  """Class representing an Elastic Kubernetes Service cluster with auto mode.

  Auto mode supports auto scaling & allows users to not specify nodepools nor
  select machine types if they so wish (but nodepools can still be used to
  specify these if desired). It also automatically creates some related
  resources like a load balancer & networks.
  """

  CLOUD = provider_info.AWS
  CLUSTER_TYPE = 'Auto'

  def __init__(self, spec):
    super().__init__(spec)
    self._ChooseSecondZone()
    is_rare_gpu = self.gpu_type in _RARE_GPU_TYPES
    self.use_spot: bool = aws_flags.USE_AWS_SPOT_INSTANCES.value or is_rare_gpu

  def _Create(self):
    """Creates the control plane and worker nodes."""
    if self.enable_network_policy:
      raise errors.Config.InvalidValue(
          'enable_network_policy is not supported on EKS Auto Mode clusters.'
      )
    self._EksCtlCreate({
        'autoModeConfig': {
            'enabled': True,
            'nodePools': ['general-purpose', 'system'],
        }
    })

    # Enable public and private access to the cluster.
    vpc_cmd = [
        FLAGS.eksctl,
        'utils',
        'update-cluster-vpc-config',
        f'--cluster={self.name}',
        f'--region={self.region}',
        '--private-access=true',
        '--public-access=true',
        '--approve',
    ]
    # Retry esp. "cluster currently has an update in progress" errors.
    vm_util.IssueRetryableCommand(vpc_cmd, timeout=900)

  def _PostCreate(self):
    """Performs post-creation steps for the cluster."""
    super()._PostCreate()
    if self.use_spot or self.gpu_type:
      # Non-rare GPU workloads (eg L4/g6) also need a custom NodePool.
      nodepool_name = 'gpu-nodepool'
      capacity_type = 'on-demand'
      if self.use_spot:
        nodepool_name = 'spot-nodepool'
        capacity_type = 'spot'
      kubernetes_commands.ApplyManifest(
          'container/auto/nodepool.yaml.j2',
          CLUSTER_NAME=self.name,
          NODEPOOL_NAME=nodepool_name,
          CAPACITY_TYPE=capacity_type,
      )
    if aws_flags.EKS_INSTALL_S3_CSI_ADDON.value:
      self._InstallS3CsiAddon()
    if aws_flags.EKS_INSTALL_NEURON_DEVICE_PLUGIN.value:
      self._InstallNeuronDevicePlugin()

  def SaveNodePoolManifest(self, nodepool_name: str, path: str) -> None:
    """Writes an EKS Auto Mode NodePool manifest for nodepool_name to path."""
    nodepool = self.nodepools.get(nodepool_name) or self.default_nodepool
    nodepool_families = (
        list(nodepool.machine_families)
        if nodepool is not None and nodepool.machine_families
        else []
    )
    default_mt = nodepool.machine_type if nodepool is not None else None
    parsed_family = util.GetMachineFamily(default_mt)
    is_gpu = bool((nodepool is not None and nodepool.gpu_type) or self.gpu_type)
    machine_type: str | None = None
    instance_families: list[str] = []
    if nodepool_families:
      instance_families = nodepool_families
    elif is_gpu:
      if default_mt and parsed_family in _EKS_AUTO_GPU_FAMILIES:
        machine_type = default_mt
      else:
        instance_families = ['g6', 'g6e', 'g5']
    elif default_mt:
      machine_type = default_mt
    else:
      instance_families = ['m8i']
    capacity_type = 'spot' if self.use_spot else 'on-demand'
    rendered = vm_util.ReadAndRenderJinja2Template(
        'container/karpenter/eks_auto_nodepool.yaml.j2',
        nodepool_name=nodepool_name,
        instance_families=instance_families,
        machine_type=machine_type,
        capacity_type=capacity_type,
    )
    with open(path, 'w') as f:
      f.write(rendered)

  # AWS-stable identifiers for the Mountpoint for S3 CSI driver:
  # https://docs.aws.amazon.com/eks/latest/userguide/s3-csi.html
  _S3_CSI_ADDON_NAME = 'aws-mountpoint-s3-csi-driver'
  _S3_CSI_SERVICE_ACCOUNT_NAME = 's3-csi-driver-sa'
  _S3_CSI_SERVICE_ACCOUNT_NAMESPACE = 'kube-system'
  # PKB-managed IAM resources reused across runs.
  _S3_CSI_ROLE_NAME = 'PkbS3CsiDriverRole'
  _S3_CSI_POLICY_NAME_PREFIX = 'PkbS3CsiDriverReadOnly'

  def _InstallS3CsiAddon(self):
    """Installs the S3 CSI Driver and the IAM glue (Role/Policy + PIA)."""
    bucket = aws_flags.K8S_INFERENCE_SERVER_S3_BUCKET.value
    if not bucket:
      raise errors.Config.InvalidValue(
          '--k8s_inference_server_s3_bucket is required when '
          '--eks_install_s3_csi_addon is enabled.'
      )
    policy_arn = self._EnsureS3CsiPolicy(bucket)
    role_arn = self._EnsureS3CsiRole(policy_arn)

    vm_util.IssueRetryableCommand(
        util.AWS_PREFIX
        + [
            'eks',
            'create-addon',
            '--region',
            self.region,
            '--cluster-name',
            self.name,
            '--addon-name',
            self._S3_CSI_ADDON_NAME,
            '--resolve-conflicts',
            'OVERWRITE',
        ]
    )
    vm_util.IssueRetryableCommand(
        util.AWS_PREFIX
        + [
            'eks',
            'wait',
            'addon-active',
            '--region',
            self.region,
            '--cluster-name',
            self.name,
            '--addon-name',
            self._S3_CSI_ADDON_NAME,
        ],
        timeout=900,
    )
    self._EnsureS3CsiPodIdentityAssociation(role_arn)
    logging.info('Successfully installed Mountpoint for S3 CSI Driver.')

  def _EnsureS3CsiPolicy(self, bucket: str) -> str:
    """Idempotently creates the read-only S3 policy; returns its ARN."""
    name = f'{self._S3_CSI_POLICY_NAME_PREFIX}-{bucket}'
    doc = {
        'Version': '2012-10-17',
        'Statement': [
            {
                'Effect': 'Allow',
                'Action': ['s3:ListBucket'],
                'Resource': [f'arn:aws:s3:::{bucket}'],
            },
            {
                'Effect': 'Allow',
                'Action': ['s3:GetObject'],
                'Resource': [f'arn:aws:s3:::{bucket}/*'],
            },
        ],
    }
    vm_util.IssueCommand(
        util.AWS_PREFIX
        + [
            'iam',
            'create-policy',
            '--policy-name',
            name,
            '--policy-document',
            json.dumps(doc),
        ],
        suppress_failure=lambda stdout, stderr, retcode: (
            'EntityAlreadyExists' in stderr
        ),
    )
    return f'arn:aws:iam::{self.account}:policy/{name}'

  def _EnsureS3CsiRole(self, policy_arn: str) -> str:
    """Idempotently creates the S3 CSI driver role; returns its ARN."""
    trust = {
        'Version': '2012-10-17',
        'Statement': [{
            'Effect': 'Allow',
            'Principal': {'Service': 'pods.eks.amazonaws.com'},
            'Action': ['sts:AssumeRole', 'sts:TagSession'],
        }],
    }
    vm_util.IssueCommand(
        util.AWS_PREFIX
        + [
            'iam',
            'create-role',
            '--role-name',
            self._S3_CSI_ROLE_NAME,
            '--assume-role-policy-document',
            json.dumps(trust),
        ],
        suppress_failure=lambda stdout, stderr, retcode: (
            'EntityAlreadyExists' in stderr
        ),
    )
    # attach-role-policy is idempotent at the AWS API level.
    vm_util.IssueCommand(
        util.AWS_PREFIX
        + [
            'iam',
            'attach-role-policy',
            '--role-name',
            self._S3_CSI_ROLE_NAME,
            '--policy-arn',
            policy_arn,
        ]
    )
    return f'arn:aws:iam::{self.account}:role/{self._S3_CSI_ROLE_NAME}'

  def _EnsureS3CsiPodIdentityAssociation(self, role_arn: str) -> None:
    """Idempotently binds the role to s3-csi-driver-sa via Pod Identity."""
    vm_util.IssueCommand(
        util.AWS_PREFIX  # pyrefly: ignore[bad-argument-type]
        + [
            'eks',
            'create-pod-identity-association',
            '--region',
            self.region,
            '--cluster-name',
            self.name,
            '--namespace',
            self._S3_CSI_SERVICE_ACCOUNT_NAMESPACE,
            '--service-account',
            self._S3_CSI_SERVICE_ACCOUNT_NAME,
            '--role-arn',
            role_arn,
        ],
        suppress_failure=lambda stdout, stderr, retcode: (
            'already exists' in stderr.lower()
        ),
    )

  def _InstallNeuronDevicePlugin(self):
    """Applies the AWS Neuron Device Plugin DaemonSet to the cluster."""
    # PKB only renders .j2 when ApplyManifest kwargs is non-empty
    # (vm_util.ReadAndRenderJinja2Template). With no kwargs the literal
    # "{{ neuron_device_plugin_image }}" would be sent to kubectl.
    default_image = 'public.ecr.aws/neuron/neuron-device-plugin:2.22.4.0'
    kubernetes_commands.ApplyManifest(
        'container/aws/neuron-device-plugin.yaml.j2',
        neuron_device_plugin_image=default_image,
    )
    logging.info('Successfully applied Neuron Device Plugin DaemonSet.')

  def _Delete(self):
    """Deletes the control plane and worker nodes."""
    super()._Delete()
    cmd = [
        FLAGS.eksctl,
        'delete',
        'cluster',
        '--name',
        self.name,
        '--region',
        self.region,
    ]
    vm_util.IssueCommand(cmd, timeout=1800)  # pyrefly: ignore[bad-argument-type]

  def _IsReady(self):
    """Returns True if cluster is running. Autopilot defaults to 0 nodes."""
    stdout, _, _ = kubectl.RunKubectlCommand(['cluster-info'])
    # These two strings are printed in sequence, but with ansi color code
    # escape characters in between.
    return 'Kubernetes control plane' in stdout and 'is running at' in stdout

  def GetDefaultStorageClass(self) -> str:
    """Get the default storage class for the provider."""
    return aws_disk.GP2

  def ResizeNodePool(
      self, new_size: int, node_pool: str = container_cluster.DEFAULT_NODEPOOL
  ):
    """Change the number of nodes in the node group."""
    # Autopilot does not support nodepools & manual resizes.
    pass

  def GetNodeSelectors(self, machine_type: str | None = None) -> dict[str, str]:
    """Get the node selectors section of a yaml for the provider."""
    del machine_type  # Unused.
    # Theoretically needed in mixed mode, but deployments fail without it:
    # https://docs.aws.amazon.com/eks/latest/userguide/associate-workload.html#_require_a_workload_is_deployed_to_eks_auto_mode_nodes
    selectors = {'eks.amazonaws.com/compute-type': 'auto'}
    if self.use_spot:
      selectors['karpenter.sh/capacity-type'] = 'spot'
    if self.gpu_type:
      selectors['eks.amazonaws.com/instance-gpu-name'] = self.gpu_type
    return selectors


_KARPENTER_NAMESPACE = 'kube-system'
_KARPENTER_VERSION = '1.8.1'
_DEFAULT_K8S_VERSION = '1.34'


class EksKarpenterCluster(BaseEksCluster):
  """Class representing an Elastic Kubernetes Service cluster with karpenter.

  Requires installation of helm: https://helm.sh/docs/intro/install/
  """

  CLOUD = provider_info.AWS
  CLUSTER_TYPE = 'Karpenter'

  def __init__(self, spec):
    super().__init__(spec)
    self._ChooseSecondZone()
    self.stack_name = f'Karpenter-{self.name}'
    self.cluster_version: str = self.cluster_version or _DEFAULT_K8S_VERSION
    # The AMI version for current kubernetes version.
    # See e.g. https://karpenter.sh/docs/tasks/managing-amis/ for not using
    # @latest.
    self.alias_version: str | None = None

  def _Create(self):
    """Creates the control plane and worker nodes."""
    template_filename = vm_util.PrependTempDir('cloud-formation-template.yaml')
    vm_util.IssueCommand([
        'curl',
        '-fsSL',
        f'https://raw.githubusercontent.com/aws/karpenter-provider-aws/v{_KARPENTER_VERSION}/website/content/en/preview/getting-started/getting-started-with-karpenter/cloudformation.yaml',
        '-o',
        template_filename,
    ])
    # key=value format differs from other service's Key=key,Value=value format
    formation_tags = [f'{k}={v}' for k, v in util.MakeDefaultTags().items()]
    vm_util.IssueCommand(
        [
            'aws',
            'cloudformation',
            'deploy',
            '--stack-name',
            self.stack_name,
            '--template-file',
            template_filename,
            '--capabilities',
            'CAPABILITY_NAMED_IAM',
            '--parameter-overrides',
            f'ClusterName={self.name}',
            '--region',
            f'{self.region}',
            '--tags',
        ]
        + formation_tags,
    )
    # The default control plane nodepool is only used for initial commands
    # to setup Karpenter. Karpenter will setup its own nodepools later.
    bootstrapping_nodepool = copy.copy(self.default_nodepool)
    bootstrapping_nodepool.num_nodes = 1
    bootstrapping_nodepool.min_nodes = 1
    bootstrapping_nodepool.max_nodes = 1
    bootstrapping_nodepool.machine_type = 'm7i.2xlarge'
    create_json: dict[str, Any] = {
        'metadata': {
            'tags': {'karpenter.sh/discovery': self.name},
        },
        'iam': {
            'podIdentityAssociations': [{
                'namespace': _KARPENTER_NAMESPACE,
                'serviceAccountName': 'karpenter',
                'roleName': f'{self.name}-karpenter',
                'permissionPolicyARNs': [
                    f'arn:aws:iam::{self.account}:policy/KarpenterControllerPolicy-{self.name}'
                ],
            }],
        },
        'iamIdentityMappings': [{
            'arn': (
                f'arn:aws:iam::{self.account}:role/KarpenterNodeRole-{self.name}'
            ),
            'username': 'system:node:{{EC2PrivateDNSName}}',
            'groups': ['system:bootstrappers', 'system:nodes'],
        }],
        'addons': [{'name': 'eks-pod-identity-agent'}],
        'managedNodeGroups': [
            self._RenderNodeGroupJson(bootstrapping_nodepool)
        ],
    }
    self._EksCtlCreate(create_json)

  def _InstallAwsLoadBalancerController(self) -> None:
    """Installs AWS Load Balancer Controller for the cluster."""
    # 1) Ensure OIDC provider (IRSA)
    vm_util.IssueCommand(
        [
            FLAGS.eksctl,
            'utils',
            'associate-iam-oidc-provider',
            f'--region={self.region}',
            f'--cluster={self.name}',
            '--approve',
        ],
        suppress_failure=lambda stdout, stderr, retcode: 'already associated'
        in stderr,
    )
    # 2) Ensure the IAM policy exists (reuse by name or create)
    list_cmd = util.AWS_PREFIX + [
        'iam',
        'list-policies',
        '--scope',
        'Local',
        '--query',
        "Policies[?PolicyName=='AWSLoadBalancerControllerIAMPolicy'].Arn | [0]",
        '--output',
        'text',
    ]
    stdout, _, _ = vm_util.IssueCommand(list_cmd)
    policy_arn = (stdout or '').strip()
    if not policy_arn or policy_arn == 'None':
      with vm_util.NamedTemporaryFile(dir=vm_util.GetTempDir(), mode='w') as tf:
        vm_util.IssueCommand([
            'curl',
            '-sSL',
            '-o',
            tf.name,
            (
                'https://raw.githubusercontent.com/kubernetes-sigs/aws-load-balancer-controller/'
                'v2.13.4/docs/install/iam_policy.json'
            ),
        ])
        stdout, _, _ = vm_util.IssueCommand(
            util.AWS_PREFIX
            + [
                'iam',
                'create-policy',
                '--policy-name',
                'AWSLoadBalancerControllerIAMPolicy',
                '--policy-document',
                f'file://{tf.name}',
                '--query',
                'Policy.Arn',
                '--output',
                'text',
            ]
        )
        policy_arn = (stdout or '').strip()
    # 3) Ensure ServiceAccount
    vm_util.IssueCommand(
        [  # pyrefly: ignore[bad-argument-type]
            FLAGS.eksctl,
            'create',
            'iamserviceaccount',
            '--cluster',
            self.name,
            '--region',
            self.region,
            '--namespace',
            'kube-system',
            '--name',
            'aws-load-balancer-controller',
            '--attach-policy-arn',
            policy_arn,
            '--approve',
            '--override-existing-serviceaccounts',
        ],
        suppress_failure=lambda stdout, stderr, retcode: 'already exists'
        in stderr,
    )
    # 4) Apply CRDs
    kubectl.RunKubectlCommand(
        [
            'apply',
            '-f',
            'https://raw.githubusercontent.com/aws/eks-charts/master/stable/aws-load-balancer-controller/crds/crds.yaml',
        ],
        suppress_failure=lambda stdout, stderr, retcode: 'already exists'
        in stderr,
    )
    # 5) Install via helm.
    vm_util.IssueCommand(
        ['helm', 'repo', 'add', 'eks', 'https://aws.github.io/eks-charts'],
        suppress_failure=lambda stdout, stderr, retcode: 'already exists'
        in stderr,
    )
    vm_util.IssueCommand(['helm', 'repo', 'update', 'eks'])
    vm_util.IssueCommand([
        'helm',
        'upgrade',
        '--install',
        'aws-load-balancer-controller',
        'eks/aws-load-balancer-controller',
        '-n',
        'kube-system',
        '--kubeconfig',
        FLAGS.kubeconfig,
        '--set',
        f'clusterName={self.name}',
        '--set',
        'serviceAccount.create=false',
        '--set',
        'serviceAccount.name=aws-load-balancer-controller',
        '--set',
        f'region={self.region}',
        '--set',
        'createIngressClassResource=true',
        '--set',
        'ingressClass=alb',
        '--set',
        'replicaCount=1',
    ])
    # 6) Wait for rollout
    kubectl.RunKubectlCommand([
        'rollout',
        'status',
        'deployment/aws-load-balancer-controller',
        '-n',
        'kube-system',
        '--timeout=180s',
    ])

  @property
  def _ingress_manifest_path(self) -> str:
    """The path to the ingress manifest template file.

    Has service + ingress with annotations for AWS Load Balancer Controller
    (without IngressClass).

    Returns:
      The path to the ingress manifest template file.
    """
    return 'container/karpenter/ingress_alb.yaml.j2'

  def _WaitForIngress(self, name: str, namespace: str, port: int) -> str:
    """Wait for the ingress & apply some additional networking fixes."""
    # Wait until the ingress resource gets an address (hostname or IP).
    kubernetes_commands.WaitForResource(
        'ingress',
        kubernetes_cluster.INGRESS_JSONPATH,
        namespace=namespace,
        condition_type='jsonpath=',
        extra_args=[name],
    )
    # Retrieve the ingress address to return it back.
    stdout, _, _ = kubectl.RunKubectlCommand([
        'get',
        'ingress',
        name,
        '-n',
        namespace,
        '-o',
        f'jsonpath={kubernetes_cluster.INGRESS_JSONPATH}',
    ])
    address = self._GetAddressFromIngress(stdout)

    # Networking fixups for ALB/NODE security groups.
    self._PostIngressNetworkingFixups(
        namespace=namespace, name=name, port=port, address=address
    )

    return address

  def _PostIngressNetworkingFixups(
      self, namespace: str, name: str, port: int, address: str
  ) -> None:
    """Fixs ALB -> nodes connectivity to prevent 504 errors from unhealthy targets."""

    # 1) Get ALB security group from address
    host = (
        parse.urlparse(address).hostname
        if address.startswith('http')
        else address
    )
    normalized = (host or '').replace('dualstack.', '')
    if not normalized:
      raise errors.Config.InvalidValue(
          f'No valid hostname in address: {address}'
      )
    out, _ = vm_util.IssueRetryableCommand(
        util.AWS_PREFIX
        + [
            'elbv2',
            'describe-load-balancers',
            '--region',
            self.region,
            '--query',
            (
                'LoadBalancers[?contains(DNSName,'
                f" '{normalized}')].SecurityGroups[0]"
            ),
            '--output',
            'text',
        ],
        timeout=120,
    )
    alb_sg = (out or '').strip()
    if not alb_sg or alb_sg == 'None':
      raise errors.Resource.GetError(
          f'ALB security group not found for {normalized}'
      )
    # 2) Get node security groups from actual running instances
    ids_out, _ = vm_util.IssueRetryableCommand(
        [
            FLAGS.kubectl,
            '--kubeconfig',
            FLAGS.kubeconfig,
            'get',
            'nodes',
            '-o',
            'jsonpath={.items[*].spec.providerID}',
        ],
        timeout=120,
    )
    if not ids_out.strip():
      raise errors.Resource.GetError('No nodes found in cluster')
    # 3) Extract instance IDs
    instance_ids = [
        pid.split('/')[-1]
        for pid in ids_out.split()
        if '/' in pid and pid.split('/')[-1].startswith('i-')
    ]
    if not instance_ids:
      raise errors.Resource.GetError('No valid instance IDs found from nodes')
    out, _, _ = vm_util.IssueCommand(
        util.AWS_PREFIX  # pyrefly: ignore[bad-argument-type]
        + [
            'ec2',
            'describe-instances',
            '--region',
            self.region,
            '--instance-ids',
            *instance_ids,
            '--query',
            'Reservations[].Instances[].SecurityGroups[].GroupId',
            '--output',
            'text',
        ]
    )
    if not out.strip():
      raise errors.Resource.GetError(
          f'No security groups found for instances: {instance_ids}'
      )
    node_sgs = set(out.split())
    # 4) CRITICAL: Allow ALB to reach nodes on app port (fixes 504 errors)
    for sg in node_sgs:
      vm_util.IssueCommand(
          util.AWS_PREFIX  # pyrefly: ignore[bad-argument-type]
          + [
              'ec2',
              'authorize-security-group-ingress',
              '--region',
              self.region,
              '--group-id',
              sg,
              '--protocol',
              'tcp',
              '--port',
              str(port),
              '--source-group',
              alb_sg,
          ],
          suppress_failure=lambda stdout, stderr, retcode: 'already exists'
          in stderr,
      )
    logging.info(
        '[PKB][EKS] Allowed ALB SG %s -> node SGs on port %s', alb_sg, port
    )

  def _PostCreate(self):
    """Performs post-creation steps for the cluster."""
    super()._PostCreate()
    if FLAGS.eks_tune_vpc_cni_for_scale:
      logging.info('Tuning aws-node (VPC CNI) for kubernetes_node_scale')
      kubectl.RunKubectlCommand([
          'set',
          'env',
          'daemonset/aws-node',
          '-n',
          'kube-system',
          'WARM_ENI_TARGET=0',
          'WARM_IP_TARGET=1',
          'MINIMUM_IP_TARGET=1',
      ])
      kubectl.RunRetryableKubectlCommand(
          [
              'rollout',
              'status',
              'daemonset/aws-node',
              '-n',
              'kube-system',
              '--timeout=%ds' % vm_util.DEFAULT_TIMEOUT,
          ],
          timeout=vm_util.DEFAULT_TIMEOUT,
      )
    # Karpenter controller resources: default 1/1Gi; scale up controller when
    # more nodes are expected.
    if self.max_total_nodes > 1000:
      controller_cpu, controller_memory = 4, '16Gi'
    elif self.max_total_nodes >= 500:
      controller_cpu, controller_memory = 2, '8Gi'
    else:
      controller_cpu, controller_memory = 1, '1Gi'
    vm_util.IssueCommand(
        [
            'helm',
            'upgrade',
            '--install',
            'karpenter',
            'oci://public.ecr.aws/karpenter/karpenter',
            '--version',
            str(_KARPENTER_VERSION),
            '--namespace',
            _KARPENTER_NAMESPACE,
            '--kubeconfig',
            FLAGS.kubeconfig,
            '--create-namespace',
            '--set',
            f'settings.clusterName={self.name}',
            '--set',
            f'settings.interruptionQueue={self.name}',
            # Not always needed but enable the feature.
            '--set',
            'settings.featureGates.staticCapacity=true',
            '--set',
            f'controller.resources.requests.cpu={controller_cpu}',
            '--set',
            f'controller.resources.requests.memory={controller_memory}',
            '--set',
            f'controller.resources.limits.cpu={controller_cpu}',
            '--set',
            f'controller.resources.limits.memory={controller_memory}',
            '--set',
            'logLevel=debug',
            '--wait',
            '--timeout',
            '30m0s',
        ],
        timeout=1800,
    )
    # Ensure ALB ingress support: installs AWS Load Balancer Controller.
    if FLAGS.eks_install_alb_controller:
      self._InstallAwsLoadBalancerController()
    if self.gpu_type:
      # Install NVIDIA drivers.
      vm_util.IssueCommand(
          [
              'helm',
              'repo',
              'add',
              'nvdp',
              'https://nvidia.github.io/k8s-device-plugin',
          ],
          suppress_failure=lambda stdout, stderr, retcode: 'already exists'
          in stderr,
      )
      vm_util.IssueCommand(['helm', 'repo', 'update', 'nvdp'])
      # Allow node discovery pod to schedule even over NoSchedule taint.
      if FLAGS.eks_nvdp_tolerate_pkb_nodepool_taint:
        tolerations_string = (
            'tolerations=[{"key":"nvidia.com/gpu","operator":'
            '"Exists","effect":"NoSchedule"},'
            '{"key":"pkb_nodepool","operator":"Exists","effect":"NoSchedule"}]'
        )
      else:
        tolerations_string = (
            'tolerations=[{"key":"nvidia.com/gpu","operator":'
            + '"Exists","effect":"NoSchedule"}]'
        )
      vm_util.IssueCommand([
          'helm',
          'upgrade',
          '--install',
          'nvdp',
          'nvdp/nvidia-device-plugin',
          '--namespace',
          'kube-system',
          '--kubeconfig',
          FLAGS.kubeconfig,
          '--set',
          'gfd.enabled=true',
          '--set',
          'node-feature-discovery.enabled=true',
          '--set-json',
          f'nfd.worker.{tolerations_string}',
          '--set-json',
          tolerations_string,
      ])
    # Get the AMI version for current kubernetes version.
    # See e.g. https://karpenter.sh/docs/tasks/managing-amis/ for not using
    # @latest.
    image_id, _, _ = vm_util.IssueCommand([  # pyrefly: ignore[bad-argument-type]
        'aws',
        'ssm',
        'get-parameter',
        '--name',
        f'/aws/service/eks/optimized-ami/{self.cluster_version}/amazon-linux-2023/x86_64/standard/recommended/image_id',
        '--region',
        self.region,
        '--query',
        'Parameter.Value',
    ])
    image_id = image_id.strip().strip('"')
    full_version, _, _ = vm_util.IssueCommand([  # pyrefly: ignore[bad-argument-type]
        'aws',
        'ec2',
        'describe-images',
        '--query',
        'Images[0].Name',
        '--image-ids',
        image_id,
        '--region',
        self.region,
    ])
    self.alias_version = (
        'v'
        + full_version.strip().strip('"').split(f'{self.cluster_version}-v')[1]
    )
    self._CreateKarpenterNodePool(self.default_nodepool)
    for nodepool in self.nodepools.values():
      self._CreateKarpenterNodePool(nodepool)

  def _BuildKarpenterNodePoolYaml(
      self, nodepool: container.BaseNodePoolConfig
  ) -> list[dict[str, Any]]:
    """Builds the Karpenter NodePool + EC2NodeClass YAML dicts for nodepool."""
    yaml_nodepool = kubernetes_commands.ConvertManifestToYamlDicts(
        'container/karpenter/nodepool.yaml.j2',
        NODEPOOL_NAME=nodepool.name,
        CLUSTER_NAME=self.name,
        ALIAS_VERSION=self.alias_version,
    )
    if nodepool.machine_families:
      machine_requirements = [
          {
              'key': 'karpenter.k8s.aws/instance-family',
              'operator': 'In',
              'values': nodepool.machine_families,
          },
          {
              'key': 'karpenter.k8s.aws/instance-generation',
              'operator': 'Gt',
              'values': ['2'],
          },
      ]
    else:
      machine_requirements = [{
          'key': 'node.kubernetes.io/instance-type',
          'operator': 'In',
          'values': [nodepool.machine_type],
      }]
    yaml_nodepool[0]['spec']['template']['spec']['requirements'].extend(
        machine_requirements
    )
    if nodepool.min_nodes == nodepool.max_nodes:
      # Not using autoscaling; set static replica count & don't consolidate.
      del yaml_nodepool[0]['spec']['disruption']
      yaml_nodepool[0]['spec']['replicas'] = nodepool.num_nodes
    else:
      # NodePool CPU limit: max nodes * vCPU + 5%, max 1000.
      vcpu_per_node = FLAGS.eks_karpenter_limits_vcpu_per_node
      cpu_limit = max(
          1000, math.ceil(nodepool.max_nodes * vcpu_per_node * 1.05)
      )
      yaml_nodepool[0]['spec']['limits'] = {'cpu': cpu_limit}
    return yaml_nodepool

  def _CreateKarpenterNodePool(self, nodepool: container.BaseNodePoolConfig):
    """Creates the Karpenter NodePool and EC2NodeClass."""
    kubernetes_commands.ApplyYaml(self._BuildKarpenterNodePoolYaml(nodepool))

  def SaveNodePoolManifest(self, nodepool_name: str, path: str) -> None:
    """Writes the Karpenter NodePool manifest for nodepool_name to path.

    The saved manifest can later be used to delete+recreate the NodePool for
    cold-start reset (see MakeKarpenterPoolReset in the benchmark).

    Args:
      nodepool_name: The name of the nodepool.
      path: The path to write the manifest to.
    """
    nodepool = self.nodepools.get(nodepool_name)
    if nodepool is None:
      raise ValueError(
          f'NodePool {nodepool_name!r} not found; available: '
          f'{list(self.nodepools)}'
      )
    # _BuildKarpenterNodePoolYaml returns RecursiveDict (defaultdict subclass)
    # which yaml.safe_dump_all cannot serialize; round-trip through JSON to
    # get plain dicts.
    plain_dicts = json.loads(
        json.dumps(self._BuildKarpenterNodePoolYaml(nodepool))
    )
    with open(path, 'w') as f:
      yaml.safe_dump_all(plain_dicts, f, default_flow_style=False)

  def _Delete(self):
    """Deletes the control plane and worker nodes."""
    self._DeleteIngresses()
    self._CleanupKarpenter()
    super()._Delete()
    vm_util.IssueCommand([
        'aws',
        'cloudformation',
        'delete-stack',
        '--stack-name',
        self.stack_name,
        '--region',
        f'{self.region}',
    ])

  def _DeleteDependencies(self):
    """Deletes the CloudFormation stack."""
    super()._DeleteDependencies()
    delete_stack_cmd = [
        'aws',
        'cloudformation',
        'delete-stack',
        '--stack-name',
        self.stack_name,
        '--region',
        f'{self.region}',
    ]
    # Start deleting the stack but likely to fail to delete this role.
    vm_util.IssueCommand(delete_stack_cmd)
    node_role = f'KarpenterNodeRole-{self.name}'
    out, _, retcode = vm_util.IssueCommand(
        [
            'aws',
            'iam',
            'list-instance-profiles-for-role',
            '--role-name',
            node_role,
            '--region',
            f'{self.region}',
        ],
        suppress_failure=lambda stdout, stderr, rc: (
            rc != 0
            and (
                'nosuchentity' in (stderr or '').lower()
                or 'cannot be found' in (stderr or '').lower()
            )
        ),
    )
    if retcode == 0 and out.strip():
      profiles_json = json.loads(out)
    else:
      logging.info(
          'Karpenter node role %s not found or empty response; skipping'
          ' instance profile cleanup',
          node_role,
      )
      profiles_json = {'InstanceProfiles': []}
    for profile in profiles_json.get('InstanceProfiles', []):
      profile_name = profile['InstanceProfileName']
      vm_util.IssueCommand([
          'aws',
          'iam',
          'remove-role-from-instance-profile',
          '--instance-profile-name',
          profile_name,
          '--role-name',
          node_role,
          '--region',
          f'{self.region}',
      ])
      vm_util.IssueCommand([
          'aws',
          'iam',
          'delete-instance-profile',
          '--instance-profile-name',
          profile_name,
          '--region',
          f'{self.region}',
      ])
    # Finish deleting the stack after deleting the role.
    vm_util.IssueCommand(delete_stack_cmd)

  def _DeleteIngresses(self):
    """Deletes all ingresses in all namespaces (to trigger ALB deletion)."""
    kubectl.RunKubectlCommand(
        [
            'delete',
            'ingress',
            '--all',
            '--all-namespaces',
            '--timeout=600s',
        ],
        timeout=660,
        raise_on_timeout=False,
        suppress_failure=lambda stdout, stderr, retcode: (
            'deleted' in stdout
            and 'timed out waiting for the condition' in stderr
        ),
    )

  def _CleanupKarpenter(self):
    """Cleanup Karpenter managed nodes before cluster deletion."""
    logging.info('Cleaning up Karpenter nodes...')
    # Delete NodePool resources - this will trigger node termination
    kubectl.RunRetryableKubectlCommand(
        [
            'delete',
            'nodepool,ec2nodeclass',
            '--all',
            '--timeout=120s',
        ],
        timeout=300,
        suppress_failure=lambda stdout, stderr, retcode: (
            'no resources found' in stderr.lower()
            or 'not found' in stderr.lower()
        ),
    )
    # Wait for all Karpenter nodes to be deleted
    kubectl.RunRetryableKubectlCommand(
        [
            'wait',
            '--for=delete',
            'node',
            '-l',
            'karpenter.sh/nodepool',
            '--timeout=120s',
        ],
        timeout=300,
        suppress_failure=lambda stdout, stderr, retcode: (
            'no matching resources found' in stderr.lower()
            or 'no resources found' in stderr.lower()
        ),
    )

    # Force terminate remaining EC2 instances
    stdout, _, _ = vm_util.IssueCommand(
        [  # pyrefly: ignore[bad-argument-type]
            'aws',
            'ec2',
            'describe-instances',
            '--region',
            self.region,
            '--filters',
            'Name=tag:karpenter.sh/nodepool,Values=*',
            f'Name=tag:kubernetes.io/cluster/{self.name},Values=owned',
            'Name=instance-state-name,Values=running,pending',
            '--query',
            'Reservations[].Instances[].InstanceId',
            '--output',
            'text',
        ],
    )
    instance_ids = stdout.strip().split() if stdout and stdout.strip() else []
    if instance_ids:
      logging.info('Terminating %d remaining instances', len(instance_ids))
      vm_util.IssueCommand(
          [  # pyrefly: ignore[bad-argument-type]
              'aws',
              'ec2',
              'terminate-instances',
              '--region',
              self.region,
              '--instance-ids',
              *instance_ids,
          ],
      )
      vm_util.IssueCommand(
          [  # pyrefly: ignore[bad-argument-type]
              'aws',
              'ec2',
              'wait',
              'instance-terminated',
              '--region',
              self.region,
              '--instance-ids',
              *instance_ids,
          ],
          timeout=180,
      )
    # Cleanup orphaned network interfaces
    stdout, _, _ = vm_util.IssueCommand(
        [  # pyrefly: ignore[bad-argument-type]
            'aws',
            'ec2',
            'describe-network-interfaces',
            '--region',
            self.region,
            '--filters',
            f'Name=tag:cluster.k8s.amazonaws.com/name,Values={self.name}',
            'Name=status,Values=available',
            '--query',
            'NetworkInterfaces[].NetworkInterfaceId',
            '--output',
            'text',
        ],
        suppress_failure=lambda stdout, stderr, retcode: (
            'not found' in stderr.lower()
        ),
    )
    eni_ids = stdout.strip().split() if stdout and stdout.strip() else []
    if eni_ids:
      logging.info('Deleting %d orphaned network interfaces', len(eni_ids))
      for eni_id in eni_ids:
        # Bind eni_id by default to avoid loop closure issues if
        # this is refactored.
        def _DeleteOneEni(eni_id=eni_id) -> None:
          _, stderr, retcode = vm_util.IssueCommand(
              [  # pyrefly: ignore[bad-argument-type]
                  'aws',
                  'ec2',
                  'delete-network-interface',
                  '--region',
                  self.region,
                  '--network-interface-id',
                  eni_id,
              ],
              raise_on_failure=False,
          )
          if retcode == 0:
            return
          stderr_lower = (stderr or '').lower()
          # ENI already deleted (e.g. by another process or previous attempt).
          if 'invalidnetworkinterfaceid.notfound' in stderr_lower:
            return
          # RequestLimitExceeded (throttle): retry via vm_util.Retry.
          if 'requestlimitexceeded' in stderr_lower:
            raise errors.Resource.RetryableDeletionError(stderr or '')
          raise errors.VmUtil.IssueCommandError(
              f'DeleteNetworkInterface failed: {stderr}'
          )

        # max_retries=5 yields 6 CLI attempts (tries > 5 on 6th failure).
        vm_util.Retry(
            poll_interval=10,
            max_retries=5,
            retryable_exceptions=(errors.Resource.RetryableDeletionError,),
        )(_DeleteOneEni)()

  def _IsReady(self):
    """Returns True if cluster is running. Autopilot defaults to 0 nodes."""
    stdout, _, _ = kubectl.RunKubectlCommand(['cluster-info'])
    # These two strings are printed in sequence, but with ansi color code
    # escape characters in between.
    return 'Kubernetes control plane' in stdout and 'is running at' in stdout

  def GetDefaultStorageClass(self) -> str:
    """Gets the default storage class for the provider."""
    return aws_disk.GP2

  def ResizeNodePool(
      self, new_size: int, node_pool: str = container_cluster.DEFAULT_NODEPOOL
  ):
    """Change the number of nodes in the node group."""
    raise NotImplementedError()

  def GetNodeSelectors(self, machine_type: str | None = None) -> dict[str, str]:
    """Gets the node selectors section of a yaml for the provider."""
    selectors = {}
    machine_family = util.GetMachineFamily(machine_type)
    if machine_family:
      selectors['karpenter.k8s.aws/instance-family'] = machine_family
    return selectors

  def GetNodePoolNames(self) -> list[str]:
    """Gets node pool names for the cluster.

    Returns:
      All CRD NodePool names created by Karpenter.
    """
    cmd = [
        FLAGS.kubectl,
        '--kubeconfig',
        FLAGS.kubeconfig,
        'get',
        'nodepool',
        '-o',
        'json',
    ]
    stdout, stderr, retcode = vm_util.IssueCommand(cmd)
    if retcode:
      logging.warning(
          'Failed to get Karpenter NodePools: %s, error: %s', stdout, stderr
      )
      return []
    nodepools = json.loads(stdout)
    return [item['metadata']['name'] for item in nodepools.get('items', [])]

  def AddNodepool(self, batch_name, pool_id):
    kubernetes_commands.ApplyManifest(
        'provision_node_pools/karpenter/nodepool.yaml.j2',
        batch_name=batch_name,
        pool_id=pool_id,
        cluster_name=self.name,
    )
