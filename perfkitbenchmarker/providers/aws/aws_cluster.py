"""Class to represent a AWS cluster."""

from collections.abc import Mapping
import json
import os
from typing import Any, Tuple

from absl import flags as absl_flags
from perfkitbenchmarker import background_tasks
from perfkitbenchmarker import cluster
from perfkitbenchmarker import data
from perfkitbenchmarker import errors
from perfkitbenchmarker import linux_packages
from perfkitbenchmarker import provider_info
from perfkitbenchmarker import regex_util
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.providers.aws import aws_capacity_reservation
from perfkitbenchmarker.providers.aws import aws_network
from perfkitbenchmarker.providers.aws import aws_placement_group
from perfkitbenchmarker.providers.aws import aws_virtual_machine
from perfkitbenchmarker.providers.aws import flags
from perfkitbenchmarker.providers.aws import util
from perfkitbenchmarker.resources.container_service import kubernetes_commands


FLAGS = absl_flags.FLAGS
_EKS_CREATE_TIMEOUT = 2700
_EKS_DELETE_TIMEOUT = 1800


def _NoReboot():
  """No-op function to override the Reboot function."""
  pass


class AWSClusterSpec(cluster.BaseClusterSpec):
  """Class to represent a AWS cluster."""

  CLOUD = provider_info.AWS


class AWSCluster(cluster.SlurmCluster):
  """Class to represent a AWS cluster."""

  CLOUD = provider_info.AWS
  DEFAULT_TEMPLATE = 'cluster/parallel_cluster.yaml.j2'

  def __init__(self, cluster_spec: AWSClusterSpec):
    super().__init__(cluster_spec)
    self._pub_key, _, _ = vm_util.IssueCommand(
        ['cat', vm_util.GetPublicKeyPath()]
    )
    self._key_manager = aws_virtual_machine.AwsKeyFileManager()
    # Headnode needs a public IP
    self._headnode_subnet_id = None
    self._worker_subnet_id = None
    self.region = util.GetRegionFromZone(self.zone)
    self._config_path = os.path.join(vm_util.GetTempDir(), self.name + '.yaml')
    self._network_stack = None
    self._vpc: aws_network.AwsVpc = None  # pyrefly: ignore[bad-assignment]
    self.nfs_path = '/opt/apps'

  def _CreateDependencies(self):
    """Create dependencies for parallel cluster.

    Dependencies includes key files, vpcs and cloudformation template.
    """
    # Create keypair, VPC & Subnet
    self._key_manager.ImportKeyfile(self.region)
    # Use pcluster to create and configure vpc & subnet
    # Headnode needs a public IP to be accessible and requires a public subnet.
    # Workers having more than 1 network interface needs to sit inside
    # private subnet and connect to public subnet with NAT.
    # TODO(yuyanting): Consider replicating with low level ec2 commands.
    # subnet_config_path points to a generic configuration that is only used
    # to create dependencies such as VPC and subnets.
    subnet_config_path = os.path.join(vm_util.GetTempDir(), 'subnet')
    stdout, _, _ = vm_util.IssueCommand([
        'bash',
        '-c',
        f'printf "{self.region}\n{self._key_manager.GetKeyNameForRun()}\n'
        # The follownig does not matter as this step only creates the network.
        'slurm\nalinux2\n\n1\nqueue1\n1\n\n1\ny\n'
        f'{self.zone}\n1\n" '
        f'| pcluster configure --config {subnet_config_path}',
    ])
    # Parse stack name: aws cloudformation delete-stack help
    self._network_stack = regex_util.ExtractAllMatches(
        r'Status: (parallelclusternetworking-pubpriv-\d+) ', stdout
    )[0]
    suffix = self._network_stack.split('-')[-1]
    stdout, _, _ = vm_util.IssueCommand([
        'aws',
        'ec2',
        'describe-vpcs',
        '--filters',
        f'Name=tag:Name,Values=ParallelClusterVPC-{suffix}',
        '--region',
        self.region,
    ])
    resources_to_tag = []
    vpc_id = json.loads(stdout)['Vpcs'][0]['VpcId']
    self._vpc = aws_network.AwsVpc(self.region, vpc_id)
    resources_to_tag.append(vpc_id)
    stdout, _, _ = vm_util.IssueCommand(['cat', subnet_config_path])
    subnet_ids = regex_util.ExtractAllMatches(r'(subnet-\w+)', stdout)
    self._headnode_subnet_id = subnet_ids[0]
    self._worker_subnet_id = subnet_ids[1]
    resources_to_tag.extend(subnet_ids)
    resources_to_tag.append(
        json.loads(
            vm_util.IssueCommand([
                'aws',
                'ec2',
                'describe-internet-gateways',
                '--filters',
                f'Name=attachment.vpc-id,Values={vpc_id}',
                '--region',
                self.region,
            ])[0]
        )['InternetGateways'][0]['InternetGatewayId']
    )
    route_tables = json.loads(
        vm_util.IssueCommand([
            'aws',
            'ec2',
            'describe-route-tables',
            '--filters',
            f'Name=vpc-id,Values={vpc_id}',
            '--region',
            self.region,
        ])[0]
    )['RouteTables']
    for table in route_tables:
      if not table['Associations'][0]['Main']:
        resources_to_tag.append(table['RouteTableId'])
    nat = json.loads(
        vm_util.IssueCommand([
            'aws',
            'ec2',
            'describe-nat-gateways',
            '--filter',
            f'Name=vpc-id,Values={vpc_id}',
            '--region',
            self.region,
        ])[0]
    )['NatGateways'][0]
    resources_to_tag.append(nat['NatGatewayId'])
    resources_to_tag.append(nat['NatGatewayAddresses'][0]['NetworkInterfaceId'])
    for resource_to_tag in resources_to_tag:
      util.AddDefaultTags(resource_to_tag, self.region)
    self._RenderClusterConfig()

  def _DeleteDependencies(self):
    """Deletes vpc and cloudformation template."""
    self._key_manager.DeleteKeyfile(self.region)
    vm_util.IssueCommand([  # pyrefly: ignore[bad-argument-type]
        'aws',
        'cloudformation',
        'delete-stack',
        '--stack-name',
        self._network_stack,
        '--region',
        self.region,
    ])
    # VPC is created outside of PKB scope as part of pcluster intiailization.
    # But the tool does not take care of vpc cleanup.
    self._vpc._Delete()  # pylint: disable=protected-access

  def _GetTemplateParameters(self) -> dict[str, Any]:
    """Returns the parameters to be used for rendering the cluster config."""
    return {
        'name': self.name,
        'os_type': self.os_type.replace('amazonlinux', 'alinux'),
        'region': self.region,
        'num_workers': self.num_workers,
        'worker_machine_type': self.worker_machine_type,
        'headnode_machine_type': self.headnode_machine_type,
        'headnode_subnet_id': self._headnode_subnet_id,
        'worker_subnet_id': self._worker_subnet_id,
        'ssh_key': self._key_manager.GetKeyNameForRun(),
        'tags': util.MakeDefaultTags(FLAGS.timeout_minutes),
        # boot disk of headnode is also mounted as NFS
        'nfs_size': self.headnode_spec.boot_disk_size,
        'efa_enabled': FLAGS.aws_efa,
        'enable_spot_vm': FLAGS.aws_spot_instances,
        # Expose enable_smt flag for consistency across clouds.
        'enable_smt': not FLAGS.disable_smt,
        'preprovisioned_bucket': FLAGS.aws_preprovisioned_data_bucket or '*'
    }

  def _Create(self):
    with open(self._config_path, 'w') as config_file:
      config_file.write(self._config)
    vm_util.IssueCommand([
        flags.PCLUSTER_PATH.value,
        'create-cluster',
        '--cluster-configuration',
        # Create actual cluster with rendered configuration.
        self._config_path,
        '--cluster-name',
        self.name,
    ])

  @vm_util.Retry(
      poll_interval=1,
      timeout=3600,
      log_errors=False,
      retryable_exceptions=(aws_virtual_machine.AwsUnknownStatusError,),
  )
  def _WaitUntilRunning(self):
    """Waits until the cluster is (or was) running."""
    stdout, _, _ = vm_util.IssueCommand([
        flags.PCLUSTER_PATH.value,
        'describe-cluster',
        '--cluster-name',
        self.name,
        '--region',
        self.region,
    ])
    status = json.loads(stdout)['clusterStatus']
    if status != 'CREATE_COMPLETE':
      raise aws_virtual_machine.AwsUnknownStatusError(
          f'Unknown status: {status}; retrying describe-instances command'
      )

  def _PostCreate(self):
    """Backfill VM object after cluster creation."""
    self.worker_vms = []
    stdout, _, _ = vm_util.IssueCommand([
        flags.PCLUSTER_PATH.value,
        'describe-cluster-instances',
        '--cluster-name',
        self.name,
        '--region',
        self.region,
    ])

    def _PopulateVM(vm, instance):
      """Extract VM id/ips."""
      vm.id = instance.get('instanceId')
      vm.created = True
      vm.ip_address = instance.get('publicIpAddress', None)
      vm.internal_ips = [instance.get('privateIpAddress')]
      vm.internal_ip = instance.get('privateIpAddress')

    # AWS VM class does a lot more than just parsing describe output
    # and backfill ip addresses.
    # E.g.
    # - installing & configuring EFA (not needed if created with pcluster)
    # - wait & configure public IP (not available for workers)

    # Create headnode object to avoid race condition
    for instance in json.loads(stdout)['instances']:
      if instance['nodeType'] == 'HeadNode':
        self.headnode_vm = self.InstantiateVm(self.headnode_spec)
        _PopulateVM(self.headnode_vm, instance)

    for instance in json.loads(stdout)['instances']:
      if instance['nodeType'] == 'HeadNode':
        continue
      vm = self.InstantiateVm(self.workers_spec)
      # IP may change for pcluster workers, use hostname instead.
      self.worker_vms.append(vm)
      _PopulateVM(vm, instance)
      vm.internal_ips = [
          f'queue1-st-{self.name}-{len(self.worker_vms)}'
      ] + vm.internal_ips
      vm.ip_address = vm.internal_ips[0]
      vm.proxy_jump = self.headnode_vm.name  # pyrefly: ignore[missing-attribute]
      vm.has_private_key = True
    self.vms = [self.headnode_vm] + self.worker_vms  # pyrefly: ignore[bad-assignment]
    self.headnode_vm.network.regional_network._reference_count += 1  # pyrefly: ignore[missing-attribute]

    vm_util.GenerateSSHConfig(
        self.vms, {'headnode': [self.headnode_vm], 'worker': self.worker_vms}
    )

    def _SetupEnvironment(vm):
      vm.WaitForBootCompletion()
      vm.RemoteCommand(
          f'sudo ln -s {self.nfs_path} {linux_packages.INSTALL_DIR}'
      )
      # Rebooting a cluster VM will reset it completely.
      vm.Reboot = _NoReboot
      vm.PrepareVMEnvironment()
      vm.RecordAdditionalMetadata()

    # Since worker uses headnode as proxy, setup headnode to avoid potential
    # race condition.
    _SetupEnvironment(self.headnode_vm)
    background_tasks.RunThreaded(_SetupEnvironment, self.worker_vms)
    super()._PostCreate()

  def _Delete(self):
    vm_util.IssueCommand([
        flags.PCLUSTER_PATH.value,
        'delete-cluster',
        '--cluster-name',
        self.name,
        '--region',
        self.region,
    ])

  def AuthenticateVM(self):
    """Authenticate a remote machine to access all vms."""
    # Already taken care of by pcluster
    pass


class AWSP6Cluster(AWSCluster):
  """Class representing a P6-B200 cluster."""

  DEFAULT_TEMPLATE = 'cluster/p6.yaml.j2'
  DEFAULT_JOB_ENV: Mapping[str, str] = {'FI_PROVIDER': 'efa'}
  TYPE = 'p6'
  gpus_per_node: int = 8

  def _PostCreate(self):
    super()._PostCreate()
    # https://docs.aws.amazon.com/parallelcluster/latest/ug/tutorials_11_running-containerized-jobs-with-pyxis.html

    def _PrepPyxis(vm):
      for f in ('/var/enroot', '/run/enroot', '/etc/enroot', '/run/pyxis'):
        vm.RemoteCommand(f'sudo mkdir -p {f};')
        vm.RemoteCommand(f'sudo chmod a=rwx,+t {f}')
      vm.RemoteCommand(
          'sudo mv /opt/parallelcluster/examples/enroot/enroot.conf '
          '/etc/enroot/enroot.conf'
      )
      vm.RemoteCommand('sudo chmod 0644 /etc/enroot/enroot.conf')
      vm.RemoteCommand(
          'echo "ENROOT_TEMP_PATH          /opt/apps/enroot" | '
          'sudo tee -a /etc/enroot/enroot.conf')

    background_tasks.RunThreaded(_PrepPyxis, self.vms)

    def _PrepWorker(vm):
      vm.Install('nvidia_container_toolkit')
      vm.RemoteCommand(
          'echo "kernel.apparmor_restrict_unprivileged_userns = 0" | sudo tee '
          '/etc/sysctl.d/99-pcluster-disable-apparmor-restrict-unprivileged-userns.conf'
      )
      vm.RemoteCommand('sudo sysctl --system')
      vm.RemoteCommand('sudo nvidia-smi -pm 1')

    background_tasks.RunThreaded(_PrepWorker, self.worker_vms)
    self.headnode_vm.PushFile(data.ResourcePath('docker_daemon.json'))  # pyrefly: ignore[missing-attribute]
    self.headnode_vm.RemoteCommand(  # pyrefly: ignore[missing-attribute]
        'echo "root = \\"/opt/apps/containerd\\"" | sudo tee -a '
        '/etc/containerd/config.toml'
    )
    self.headnode_vm.RemoteCommand(  # pyrefly: ignore[missing-attribute]
        'sudo mv docker_daemon.json /etc/docker/daemon.json')
    self.headnode_vm.RemoteCommand(  # pyrefly: ignore[missing-attribute]
        'sudo systemctl restart containerd')
    self.headnode_vm.RemoteCommand(  # pyrefly: ignore[missing-attribute]
        'sudo systemctl restart docker')

  def RemoteCommand(
      self,
      command: str,
      ignore_failure: bool = False,
      timeout: float | None = None,
      env: str = '',
      **kwargs,
  ) -> Tuple[str, str]:
    return super().RemoteCommand(
        command, ignore_failure, timeout,
        env + 'export FI_PROVIDER=efa; ', **kwargs)


class AWSOnDemandCapacityReservationCluster(AWSCluster):
  """Class representing a On-Demand Capacity Reservation cluster."""

  TYPE = 'on-demand-capacity-reservation'
  DEFAULT_TEMPLATE = 'cluster/aws_on_demand_capacity_reservation.yaml.j2'

  def __init__(self, cluster_spec: AWSClusterSpec):
    super().__init__(cluster_spec)
    self._reservation = None
    self._placement_group = None

  def _CreateDependencies(self):
    self._placement_group = aws_placement_group.AwsPlacementGroup(
        aws_placement_group.AwsPlacementGroupSpec(
            'AwsPlacementGroupSpec', flag_values=FLAGS, zone=self.zone
        )
    )
    self._placement_group.Create()
    reservation_spec = self.workers_spec
    reservation_spec.OS_TYPE = self.os_type  # pyrefly: ignore[missing-attribute]
    self._reservation = aws_capacity_reservation.AwsCapacityReservation(
        [reservation_spec] * self.num_workers,
        self._placement_group,
    )
    self._reservation.Create()
    super()._CreateDependencies()

  def _DeleteDependencies(self):
    if self._reservation:
      self._reservation.Delete()
    if self._placement_group:
      self._placement_group.Delete()
    super()._DeleteDependencies()

  def _GetTemplateParameters(self) -> dict[str, Any]:
    params = super()._GetTemplateParameters()
    if self._reservation:
      params.update({
          'capacity_reservation_id': self._reservation.capacity_reservation_id,
      })
    if self._placement_group:
      params.update({
          'placement_group_id': self._placement_group.name,
      })
    return params


class EksK8sCluster(cluster.K8sCluster):
  """Class representing an Amazon EKS cluster provisioned via eksctl."""

  CLOUD = provider_info.AWS
  DEFAULT_TEMPLATE = 'cluster/eks/eks_default.yaml.j2'

  def __init__(self, cluster_spec: AWSClusterSpec):
    super().__init__(cluster_spec)
    if not self.zone or util.IsRegion(self.zone):
      raise errors.Config.InvalidValue(
          f'EksK8sCluster requires a zone, got {self.zone!r}.'
      )
    self.region: str = util.GetRegionFromZone(self.zone)
    available_zones = sorted(util.GetZonesInRegion(self.region) - {self.zone})
    if not available_zones:
      raise errors.Config.InvalidValue(
          f'No second availability zone found in region {self.region!r} for'
          f' zone {self.zone!r}.'
      )
    self.control_plane_zones: list[str] = [self.zone, available_zones[0]]
    self.default_pool_vm_count: int = (
        cluster_spec.default_pool.vm_count
        if cluster_spec.default_pool and cluster_spec.default_pool.vm_count
        else 1
    )
    self.k8s_version = FLAGS.container_cluster_version
    self._config_path: str = os.path.join(
        vm_util.GetTempDir(), f'{self.name}_eks.yaml'
    )

  def _GetTemplateParameters(self) -> dict[str, Any]:
    return {
        'name': self.name,
        'region': self.region,
        'zone': self.zone,
        'control_plane_zones': self.control_plane_zones,
        'k8s_version': self.k8s_version,
        'num_workers': self.num_workers,
        'worker_machine_type': self.worker_machine_type,
        'default_pool_machine_type': self.default_pool_machine_type,
        'default_pool_vm_count': self.default_pool_vm_count,
        'enable_spot_vm': flags.USE_AWS_SPOT_INSTANCES.value,
        'tags': util.MakeDefaultTags(),
    }

  def _Create(self) -> None:
    """Creates the EKS cluster using eksctl."""
    with open(self._config_path, 'w') as config_file:
      config_file.write(self._config)
    cmd = [
        FLAGS.eksctl,
        'create',
        'cluster',
        '-f',
        self._config_path,
        '--write-kubeconfig=false',
    ]
    stdout, stderr, retcode = vm_util.IssueCommand(
        cmd, timeout=_EKS_CREATE_TIMEOUT, raise_on_failure=False
    )
    if retcode:
      combined_output = f'{stdout}\n{stderr}'
      if 'The maximum number of VPCs has been reached' in combined_output:
        raise errors.Benchmarks.QuotaFailure(combined_output)
      raise errors.Resource.CreationError(
          f'eksctl create cluster failed (exit {retcode}): {combined_output}'
      )

  def _PostCreate(self) -> None:
    """Configures kubeconfig and records the cluster's Kubernetes version."""
    super()._PostCreate()
    self._UpdateKubeconfig()
    self.k8s_version = kubernetes_commands.GetK8sVersion()

  def _UpdateKubeconfig(self) -> None:
    """Updates kubeconfig via `aws eks update-kubeconfig`."""
    cmd = util.AWS_PREFIX + [
        'eks',
        'update-kubeconfig',
        '--name',
        self.name,
        '--region',
        self.region,
    ]
    if self.kubeconfig:
      cmd.extend(['--kubeconfig', self.kubeconfig])
    vm_util.IssueRetryableCommand(cmd)

  def _Delete(self) -> None:
    """Deletes the EKS cluster using eksctl."""
    vm_util.IssueCommand(
        [
            FLAGS.eksctl,
            'delete',
            'cluster',
            '--name',
            self.name,
            '--region',
            self.region,
            '--wait',
        ],
        timeout=_EKS_DELETE_TIMEOUT,
    )

  def GetResourceMetadata(self) -> dict[str, Any]:
    metadata = super().GetResourceMetadata()
    metadata['region'] = self.region
    return metadata
