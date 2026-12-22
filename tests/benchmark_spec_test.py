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
"""Tests for perfkitbenchmarker.benchmark_spec."""

import inspect
import logging
import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from perfkitbenchmarker import background_tasks
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import context
from perfkitbenchmarker import errors
from perfkitbenchmarker import flag_alias
from perfkitbenchmarker import pkb  # pylint: disable=unused-import # noqa
from perfkitbenchmarker import provider_info
from perfkitbenchmarker import providers
from perfkitbenchmarker import static_virtual_machine as static_vm
from perfkitbenchmarker.configs import benchmark_config_spec
from perfkitbenchmarker.providers.aws import aws_virtual_machine as aws_vm
from perfkitbenchmarker.providers.gcp import gce_virtual_machine as gce_vm
from perfkitbenchmarker.providers.gcp import gcp_spanner
from perfkitbenchmarker.providers.gcp import gcp_spanner_omni_kubernetes_relational_db
from perfkitbenchmarker.resources.container_service import container_cluster
from tests import pkb_common_test_case

flags.DEFINE_integer('benchmark_spec_test_flag', 0, 'benchmark_spec_test flag.')

FLAGS = flags.FLAGS

NAME = 'cluster_boot'
UID = 'name0'
SIMPLE_CONFIG = """
cluster_boot:
  vm_groups:
    default:
      vm_spec:
        GCP:
          machine_type: n1-standard-4
          zone: us-central1-c
          project: my-project
"""
MULTI_CLOUD_CONFIG = """
cluster_boot:
  vm_groups:
    group1:
      cloud: AWS
      vm_spec:
        AWS:
          machine_type: c3.2xlarge
          zone: us-east-1a
    group2:
      cloud: GCP
      vm_spec:
        GCP:
          machine_type: n1-standard-4
          project: my-project
          zone: us-central1-c
"""
SPANNER_OMNI_CONFIG = """
cluster_boot:
  vm_groups:
    clients:
      vm_spec:
        GCP:
          machine_type: n2-standard-32
          zone: us-central1-a
          project: my-project
  relational_db:
    cloud: GCP
    engine: spanner-omni-k8s-postgres
    database_name: benchbase
"""
STATIC_VM_CONFIG = """
static_vms:
  - &vm1
    ip_address: 1.1.1.1
    ssh_private_key: /path/to/key1
    user_name: user1
cluster_boot:
  vm_groups:
    group1:
      vm_spec: *default_dual_core
    group2:
      vm_count: 3
      vm_spec: *default_dual_core
      static_vms:
       - *vm1
       - ip_address: 2.2.2.2
         os_type: ubuntu2404
         ssh_private_key: /path/to/key2
         user_name: user2
         disk_specs:
           - mount_point: /scratch
"""
VALID_CONFIG_WITH_DISK_SPEC = """
cluster_boot:
  vm_groups:
    default:
      disk_count: 3
      disk_spec:
        GCP:
          disk_type: pd-ssd
          disk_size: 75
      vm_count: 2
      vm_spec:
        GCP:
          machine_type: n1-standard-4
          zone: us-central1-c
"""

_SIMPLE_EDW_CONFIG = """
edw_benchmark:
  description: Sample edw benchmark
  edw_service:
    type: snowflake_aws
    cluster_identifier: _fake_cluster_id_
  vm_groups:
    client:
      vm_spec: *default_dual_core
"""


class _BenchmarkSpecTestCase(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    FLAGS.cloud = provider_info.GCP
    FLAGS.temp_dir = 'tmp'
    FLAGS.ignore_package_requirements = True
    self.addCleanup(context.SetThreadBenchmarkSpec, None)


class GenericTestCase(_BenchmarkSpecTestCase):

  def testGetSamples(self):
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml()
    test_resource = mock.MagicMock()
    fake_sample = mock.MagicMock()
    test_resource.GetSamples.return_value = [fake_sample]
    spec.resources = [test_resource]
    self.assertEqual(spec.GetSamples(), [fake_sample])


class _FakeResource(pkb_common_test_case.TestResource):

  def __init__(self, name: str, connection_msg: str = ''):
    super().__init__()
    self._name = name
    self._connection_msg = connection_msg

  def __repr__(self) -> str:
    return f'<{self._name}>'

  def GetConnectionMessage(self) -> str:
    return self._connection_msg


class _FakeVm(pkb_common_test_case.TestVirtualMachine):

  def __init__(self, name: str, connection_msg: str = ''):
    super().__init__(pkb_common_test_case.CreateTestVmSpec())
    self._name = name
    self._connection_msg = connection_msg

  def __repr__(self) -> str:
    return f'<{self._name}>'

  def GetConnectionMessage(self) -> str:
    return self._connection_msg


class PrintExistingResourcesTestCase(_BenchmarkSpecTestCase):

  @mock.patch.object(logging, 'info')
  def testPrintExistingResources_activeResourcesAndVms(
      self, mock_logging_info
  ):
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml()
    res_with_msg = _FakeResource('ResourceWithMsg', 'connect msg')
    res_no_msg = _FakeResource('ResourceNoMsg', '')
    vm_shared = _FakeVm('SharedVm', 'vm connect msg')
    vm_only = _FakeVm('VmOnly', 'vm only connect msg')

    spec.resources = [res_with_msg, res_no_msg, vm_shared]
    spec.vms = [vm_shared, vm_only]  # pyrefly: ignore[read-only]
    spec.PrintExistingResources()
    expected_output = '\n'.join([
        '<ResourceWithMsg>. Connect to it with: connect msg',
        '<ResourceNoMsg>',
        '<SharedVm>. Connect to it with: vm connect msg',
        '<VmOnly>. Connect to it with: vm only connect msg',
    ])
    mock_logging_info.assert_called_once_with(
        'The following resources are still active:\n%s', expected_output
    )

  @mock.patch.object(logging, 'info')
  def testPrintExistingResources_failedVm(self, mock_logging_info):
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml()
    vm_failed = _FakeVm('FailedVm', 'failed vm connect msg')
    vm_failed.created = False

    spec.vms = [vm_failed]  # pyrefly: ignore[read-only]
    spec.PrintExistingResources()
    mock_logging_info.assert_not_called()


class ConstructEdwServiceTestCase(_BenchmarkSpecTestCase):

  def testSimpleConfig(self):
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_string=_SIMPLE_EDW_CONFIG, benchmark_name='edw_benchmark'
    )
    spec.ConstructEdwService()
    self.assertEqual('snowflake_aws', spec.edw_service.SERVICE_TYPE)  # pyrefly: ignore[missing-attribute]
    self.assertIsInstance(
        spec.edw_service, providers.aws.snowflake_aws.Snowflake
    )


class ConstructSpannerTestCase(_BenchmarkSpecTestCase):

  def setUp(self):
    super().setUp()
    test_spec = inspect.cleandoc("""
    cloud_spanner_ycsb:
      description: Sample spanner benchmark
      relational_db:
        engine: spanner-googlesql
        spanner_description: test-description
        spanner_config: test-config
        spanner_nodes: 3
        enable_freeze_restore: True
        delete_on_freeze_error: True
        create_on_restore_error: True
    """)
    self.test_bm_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_string=test_spec, benchmark_name='cloud_spanner_ycsb'
    )

  @flagsaver.flagsaver(run_uri='test_uri')
  def testInitialization(self):
    self.test_bm_spec.ConstructRelationalDb()
    spanner_instance = self.test_bm_spec.relational_db
    self.assertIsInstance(
        spanner_instance, gcp_spanner.GoogleSqlGcpSpannerInstance
    )
    self.assertTrue(spanner_instance.enable_freeze_restore)
    self.assertTrue(spanner_instance.delete_on_freeze_error)
    self.assertTrue(spanner_instance.create_on_restore_error)
    self.assertEqual(spanner_instance._description, 'test-description')
    self.assertEqual(spanner_instance._config, 'test-config')
    self.assertEqual(spanner_instance.nodes, 3)
    self.assertFalse(spanner_instance.user_managed)

  @flagsaver.flagsaver(run_uri='test_uri')
  def testInitializationDefaults(self):
    test_spec = inspect.cleandoc("""
    cloud_spanner_ycsb:
      description: Sample spanner benchmark
      relational_db:
        engine: spanner-googlesql
    """)
    self.test_bm_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_string=test_spec, benchmark_name='cloud_spanner_ycsb'
    )

    self.test_bm_spec.ConstructRelationalDb()
    spanner_instance = self.test_bm_spec.relational_db
    self.assertIsInstance(
        spanner_instance, gcp_spanner.GoogleSqlGcpSpannerInstance
    )
    self.assertEqual(spanner_instance.instance_id, 'pkb-instance-test_uri')
    self.assertEqual(spanner_instance.database, 'pkb-database-test_uri')
    self.assertEqual(
        spanner_instance._description, gcp_spanner._DEFAULT_DESCRIPTION
    )
    self.assertEqual(
        spanner_instance._config, f'regional-{gcp_spanner._DEFAULT_REGION}'
    )
    self.assertEqual(spanner_instance.nodes, gcp_spanner._DEFAULT_NODES)
    self.assertFalse(spanner_instance.user_managed)

  @flagsaver.flagsaver(run_uri='test_uri')
  def testRestoreInstanceCopiedFromPreviousSpec(self):
    restore_spanner_spec = inspect.cleandoc("""
    cloud_spanner_ycsb:
      relational_db:
        spanner_nodes: 10
        engine: spanner-googlesql
    """)
    # Set up the restore spec Spanner instance
    self.test_bm_spec.restore_spec = (
        pkb_common_test_case.CreateBenchmarkSpecFromYaml(
            yaml_string=restore_spanner_spec,
            benchmark_name='cloud_spanner_ycsb',
        )
    )
    self.test_bm_spec.restore_spec.ConstructRelationalDb()

    self.test_bm_spec.ConstructRelationalDb()

    self.assertEqual(self.test_bm_spec.relational_db.nodes, 10)  # pyrefly: ignore[missing-attribute]


class ConstructSpannerOmniKubernetesRelationalDbTestCase(
    _BenchmarkSpecTestCase
):

  def setUp(self):
    super().setUp()
    FLAGS.run_uri = 'test-uri'

  def _CreateSpec(self):
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(SPANNER_OMNI_CONFIG)
    spec.ConstructVirtualMachines()
    spec.container_cluster = mock.create_autospec(
        container_cluster.BaseContainerCluster, instance=True, spec_set=True
    )
    spec.ConstructRelationalDb()
    return spec

  def testConstructSpannerOmniKubernetesRelationalDb(self):
    spec = self._CreateSpec()

    cluster = spec.relational_db
    self.assertIsInstance(
        cluster,
        gcp_spanner_omni_kubernetes_relational_db.GcpSpannerOmniKubernetesRelationalDb,
    )
    self.assertIs(cluster.container_cluster, spec.container_cluster)
    with self.assertRaises(errors.Resource.CreationError):
      _ = cluster.client_vm
    cluster.SetVms(spec.vm_groups)
    self.assertIs(cluster.client_vm, spec.vm_groups['clients'][0])
    self.assertEqual(cluster.database_name, 'benchbase')
    self.assertIn(cluster, spec.resources)

  def testConstructSpannerOmniKubernetesRelationalDbRejectsUnknownCloud(self):
    spec = self._CreateSpec()
    spec.config.relational_db.cloud = 'UnknownOmniCloud'
    with mock.patch.object(providers, 'LoadProvider', autospec=True):
      with self.assertRaises(errors.Resource.SubclassNotFoundError):
        spec.ConstructRelationalDb()

  def testCheckPrerequisitesRequiresClientVmGroup(self):
    for yaml_config in (
        SPANNER_OMNI_CONFIG.replace('    clients:', '    loaders:'),
        SPANNER_OMNI_CONFIG.replace(
            '    clients:\n', '    clients:\n      vm_count: 0\n'
        ),
    ):
      spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(yaml_config)
      spec.ConstructVirtualMachines()
      spec.container_cluster = mock.create_autospec(
          container_cluster.BaseContainerCluster, instance=True, spec_set=True
      )
      spec.ConstructRelationalDb()
      with self.assertRaisesRegex(
          errors.Config.InvalidValue,
          "GcpSpannerOmniKubernetesRelationalDb requires the 'clients'"
          ' vm_group',
      ):
        spec.CheckPrerequisites()

  def testCheckPrerequisitesWithoutRelationalDb(self):
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml('cluster_boot: {}')
    self.assertIsNone(spec.relational_db)
    spec.CheckPrerequisites()

  def testCheckPrerequisitesAcceptsNestedRelationalDbClientVmGroup(self):
    nested_config = """
cluster_boot:
  relational_db:
    cloud: GCP
    engine: spanner-omni-k8s-postgres
    database_name: benchbase
    license_uri: projects/my-project/secrets/my-secret/versions/latest
    vm_groups:
      clients:
        vm_spec:
          GCP:
            machine_type: n2-standard-32
            zone: us-central1-a
            project: my-project
"""
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(nested_config)
    spec.ConstructVirtualMachines()
    spec.container_cluster = mock.create_autospec(
        container_cluster.BaseContainerCluster, instance=True, spec_set=False
    )
    spec.container_cluster.zones = ['us-central1-a']
    spec.container_cluster.num_nodes = 1
    spec.ConstructRelationalDb()
    assert spec.relational_db is not None
    with mock.patch.object(
        spec.relational_db,
        'CheckPrerequisites',
        wraps=spec.relational_db.CheckPrerequisites,
    ) as mock_check:
      spec.CheckPrerequisites()
    mock_check.assert_called_once_with()

  def testCheckPrerequisitesRequiresContainerCluster(self):
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(SPANNER_OMNI_CONFIG)
    spec.ConstructVirtualMachines()
    spec.ConstructRelationalDb()
    with self.assertRaisesRegex(
        errors.Config.InvalidValue,
        'GcpSpannerOmniKubernetesRelationalDb requires a container_cluster',
    ):
      spec.CheckPrerequisites()

  def testNestedContainerClusterOwnedByRelationalDb(self):
    nested_config = """
cluster_boot:
  relational_db:
    cloud: GCP
    engine: spanner-omni-k8s-postgres
    container_cluster:
      type: Kubernetes
      vm_count: 3
      vm_spec:
        GCP:
          machine_type: c4-standard-8
          zone: us-central1-a
          project: my-project
    vm_groups:
      clients:
        vm_spec:
          GCP:
            machine_type: n2-standard-32
            zone: us-central1-a
            project: my-project
"""
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(nested_config)
    self.assertIsNone(spec.config.container_cluster)
    assert spec.config.relational_db is not None
    cluster_spec = spec.config.relational_db.container_cluster
    self.assertIsNotNone(cluster_spec)
    assert cluster_spec is not None
    self.assertEqual(cluster_spec.cloud, 'GCP')
    self.assertEqual(cluster_spec.vm_spec.machine_type, 'c4-standard-8')

    fake_cluster = mock.create_autospec(
        container_cluster.BaseContainerCluster, instance=True, spec_set=True
    )
    with mock.patch.object(
        container_cluster,
        'GetContainerClusterClass',
        return_value=mock.Mock(return_value=fake_cluster),
    ):
      spec.ConstructContainerCluster()
      spec.ConstructRelationalDb()
    self.assertIsNone(spec.container_cluster)
    assert spec.relational_db is not None
    self.assertIs(spec.relational_db.container_cluster, fake_cluster)

  def testNestedContainerClusterDroppedForNonKubernetes(self):
    managed_config = """
cluster_boot:
  relational_db:
    cloud: GCP
    engine: postgres
    db_spec:
      GCP:
        machine_type:
          cpus: 2
          memory: 8GiB
        zone: us-central1-a
    db_disk_spec:
      GCP:
        disk_size: 10
        disk_type: pd-ssd
    container_cluster:
      type: Kubernetes
      vm_count: 3
      vm_spec:
        AWS:
          machine_type: should-not-be-decoded
"""
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(managed_config)
    self.assertIsNone(spec.config.container_cluster)
    assert spec.config.relational_db is not None
    self.assertIsNone(spec.config.relational_db.container_cluster)

  def testTopLevelAndNestedContainerClustersConflictRaises(self):
    both_config = """
cluster_boot:
  container_cluster:
    cloud: GCP
    type: Kubernetes
    vm_count: 1
    vm_spec:
      GCP:
        machine_type: n2-standard-4
        zone: us-central1-a
        project: my-project
  relational_db:
    cloud: GCP
    engine: spanner-omni-k8s-postgres
    container_cluster:
      type: Kubernetes
      vm_count: 3
      vm_spec:
        GCP:
          machine_type: c4-standard-8
          zone: us-central1-a
          project: my-project
"""
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(both_config)
    top_cluster = mock.create_autospec(
        container_cluster.BaseContainerCluster, instance=True, spec_set=True
    )
    db_cluster = mock.create_autospec(
        container_cluster.BaseContainerCluster, instance=True, spec_set=True
    )
    with mock.patch.object(
        container_cluster,
        'GetContainerClusterClass',
        return_value=mock.Mock(side_effect=[top_cluster, db_cluster]),
    ):
      spec.ConstructContainerCluster()
      with self.assertRaisesRegex(
          errors.Config.InvalidValue, 'FLAGS.kubeconfig'
      ):
        spec.ConstructRelationalDb()
    self.assertIsNone(spec.relational_db)
    collector = pkb.publisher.SampleCollector()
    with mock.patch.object(
        collector, 'PublishSamples', autospec=True
    ) as mock_publish:
      pkb.PublishFailedRunSample(spec, 'conflict', 'provision', collector)
    mock_publish.assert_called_once_with()

  def testSharedTopLevelClusterAttachedWhenRelationalDbHasNoCluster(self):
    shared_config = """
cluster_boot:
  container_cluster:
    cloud: GCP
    type: Kubernetes
    vm_count: 1
    vm_spec:
      GCP:
        machine_type: n2-standard-4
        zone: us-central1-a
        project: my-project
  relational_db:
    cloud: GCP
    engine: spanner-omni-k8s-postgres
"""
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(shared_config)
    top_cluster = mock.create_autospec(
        container_cluster.BaseContainerCluster, instance=True, spec_set=True
    )
    with mock.patch.object(
        container_cluster,
        'GetContainerClusterClass',
        return_value=mock.Mock(return_value=top_cluster),
    ):
      spec.ConstructContainerCluster()
      spec.ConstructRelationalDb()
    self.assertIs(spec.container_cluster, top_cluster)
    assert spec.relational_db is not None
    self.assertIs(spec.relational_db.container_cluster, top_cluster)

  def testProvisionAttachesClientVmAndCreatesRelationalDb(self):
    spec = self._CreateSpec()
    with (
        mock.patch.object(
            spec.relational_db, 'Create', autospec=True
        ) as mock_create,
        mock.patch.object(background_tasks, 'RunThreaded', autospec=True),
        mock.patch.object(
            benchmark_spec.vm_util, 'GenerateSSHConfig', autospec=True
        ),
    ):
      spec.Provision()

    self.assertIs(spec.relational_db.client_vm, spec.vm_groups['clients'][0])
    mock_create.assert_called_once_with(restore=False)

  def testCheckPrerequisitesChecksRelationalDb(self):
    spec = self._CreateSpec()
    with mock.patch.object(
        spec.relational_db, 'CheckPrerequisites', autospec=True
    ) as mock_check:
      spec.CheckPrerequisites()
    mock_check.assert_called_once_with()

  def testDeleteDeletesRelationalDbBeforeContainerCluster(self):
    spec = self._CreateSpec()
    call_order = mock.Mock()
    with (
        mock.patch.object(
            spec.relational_db, 'Delete', autospec=True
        ) as mock_omni_delete,
        mock.patch.object(background_tasks, 'RunThreaded', autospec=True),
    ):
      call_order.attach_mock(mock_omni_delete, 'omni_delete')
      call_order.attach_mock(spec.container_cluster.Delete, 'cluster_delete')
      spec.Delete()
    self.assertEqual(
        [c[0] for c in call_order.mock_calls],
        ['omni_delete', 'cluster_delete'],
    )


class ConstructVmsTestCase(_BenchmarkSpecTestCase):

  def testSimpleConfig(self):
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(SIMPLE_CONFIG)
    spec.ConstructVirtualMachines()

    self.assertEqual(len(spec.vms), 1)
    vm = spec.vms[0]

    self.assertEqual(vm.machine_type, 'n1-standard-4')
    self.assertEqual(vm.zone, 'us-central1-c')
    self.assertEqual(vm.project, 'my-project')  # pyrefly: ignore[missing-attribute]
    self.assertEqual(vm.disk_specs, [])

  def testMultiCloud(self):
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(MULTI_CLOUD_CONFIG)
    spec.ConstructVirtualMachines()

    self.assertEqual(len(spec.vms), 2)
    self.assertIsInstance(spec.vm_groups['group1'][0], aws_vm.AwsVirtualMachine)
    self.assertIsInstance(spec.vm_groups['group2'][0], gce_vm.GceVirtualMachine)

  def testStaticVms(self):
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(STATIC_VM_CONFIG)
    spec.ConstructVirtualMachines()

    self.assertEqual(len(spec.vms), 4)

    vm0 = spec.vm_groups['group1'][0]
    vm1, vm2, vm3 = spec.vm_groups['group2']

    self.assertIsInstance(vm0, gce_vm.GceVirtualMachine)
    self.assertIsInstance(vm1, static_vm.StaticVirtualMachine)
    self.assertIsInstance(vm2, static_vm.Ubuntu2404BasedStaticVirtualMachine)
    self.assertIsInstance(vm3, gce_vm.GceVirtualMachine)

    self.assertEqual(vm2.disk_specs[0].mount_point, '/scratch')

  @flagsaver.flagsaver
  def testValidConfigWithDiskSpec(self):
    FLAGS.zone = ['asia-east1-a']
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        VALID_CONFIG_WITH_DISK_SPEC
    )
    spec.ConstructVirtualMachines()
    vms = spec.vm_groups['default']
    self.assertEqual(len(vms), 2)
    for vm in vms:
      self.assertEqual(len(vm.create_disk_strategy.remote_disk_groups), 3)  # pyrefly: ignore[missing-attribute]
      self.assertTrue(
          all(disk_spec.disk_size == 75 for disk_spec in vm.disk_specs)
      )

  @flagsaver.flagsaver
  def testZoneFlag(self):
    FLAGS.zone = ['us-east-1b', 'zone2']
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(MULTI_CLOUD_CONFIG)
    spec.ConstructVirtualMachines()
    self.assertEqual(len(spec.vms), 2)
    self.assertEqual(spec.vm_groups['group1'][0].zone, 'us-east-1b')
    self.assertEqual(spec.vm_groups['group2'][0].zone, 'zone2')

  @flagsaver.flagsaver
  def testZoneFlagWithZonesFlag(self):
    argv = ['./pkb.py', '--zone=us-east-1b', '--zones=us-west-2b']
    argv = flag_alias.AliasFlagsFromArgs(argv)
    pkb._ParseFlags(argv)
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(MULTI_CLOUD_CONFIG)
    spec.ConstructVirtualMachines()
    self.assertEqual(len(spec.vms), 2)
    self.assertEqual(spec.vm_groups['group1'][0].zone, 'us-east-1b')
    self.assertEqual(spec.vm_groups['group2'][0].zone, 'us-west-2b')


class RedirectGlobalFlagsTestCase(pkb_common_test_case.PkbCommonTestCase):

  def testNoFlagOverride(self):
    config_spec = benchmark_config_spec.BenchmarkConfigSpec(
        NAME, flag_values=FLAGS, vm_groups={}
    )
    spec = benchmark_spec.BenchmarkSpec(mock.MagicMock(), config_spec, UID)
    self.assertEqual(FLAGS.benchmark_spec_test_flag, 0)
    with spec.RedirectGlobalFlags():
      self.assertEqual(FLAGS.benchmark_spec_test_flag, 0)
    self.assertEqual(FLAGS.benchmark_spec_test_flag, 0)

  def testFlagOverride(self):
    config_spec = benchmark_config_spec.BenchmarkConfigSpec(
        NAME,
        flag_values=FLAGS,
        flags={'benchmark_spec_test_flag': 1},
        vm_groups={},
    )
    spec = benchmark_spec.BenchmarkSpec(mock.MagicMock(), config_spec, UID)
    self.assertEqual(FLAGS.benchmark_spec_test_flag, 0)
    with spec.RedirectGlobalFlags():
      self.assertEqual(FLAGS.benchmark_spec_test_flag, 1)
      FLAGS.benchmark_spec_test_flag = 2
      self.assertEqual(FLAGS.benchmark_spec_test_flag, 2)
    self.assertEqual(FLAGS.benchmark_spec_test_flag, 0)


UNMANAGED_DPB_WITH_MASTER_GROUP_CONFIG = """
cluster_boot:
  dpb_service:
    service_type: unmanaged_dpb_svc_yarn_cluster
    worker_count: 3
    worker_group:
      vm_spec:
        GCP:
          machine_type: z4d-highmem-384-standardlssd
      disk_spec:
        GCP:
          disk_type: local
          num_striped_disks: 24
    master_group:
      vm_spec:
        GCP:
          machine_type: c4-standard-32
      disk_spec:
        GCP:
          disk_type: hyperdisk-balanced
          disk_size: 200
"""


class ConstructDpbServiceTestCase(pkb_common_test_case.PkbCommonTestCase):

  @flagsaver.flagsaver(
      dpb_service_zone='us-east4-c', run_uri='fakeru', hadoop_version='3.4.3'
  )
  def testUnmanagedDpbHonorsExplicitMasterGroup(self):
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        UNMANAGED_DPB_WITH_MASTER_GROUP_CONFIG
    )
    spec.ConstructDpbService()

    worker_spec = spec.vms_to_boot['worker_group']
    master_spec = spec.vms_to_boot['master_group']
    self.assertEqual(
        worker_spec.vm_spec.machine_type, 'z4d-highmem-384-standardlssd'
    )
    self.assertEqual(worker_spec.vm_count, 3)
    self.assertEqual(master_spec.vm_spec.machine_type, 'c4-standard-32')
    self.assertEqual(master_spec.vm_spec.zone, 'us-east4-c')
    self.assertEqual(master_spec.vm_count, 1)
    self.assertEqual(master_spec.disk_spec.disk_type, 'hyperdisk-balanced')
    self.assertEqual(master_spec.disk_spec.disk_size, 200)


if __name__ == '__main__':
  unittest.main()
