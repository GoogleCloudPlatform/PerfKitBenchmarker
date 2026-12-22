"""Unit tests for the BaseRelationalDb class in relational_db."""

import datetime
import unittest
from unittest import mock

from absl import flags
from absl.testing import parameterized
from perfkitbenchmarker import errors
from perfkitbenchmarker import relational_db
from perfkitbenchmarker import relational_db_spec
from tests import pkb_common_test_case

FLAGS = flags.FLAGS


def _CreateTestVm(mock_id):
  vm = pkb_common_test_case.TestVirtualMachine(
      pkb_common_test_case.TestVmSpec('test_component_name')
  )
  vm.id = mock_id
  return vm


# Implements some abstract functions so we can instantiate BaseRelationalDb.
class TestBaseRelationalDb(relational_db.BaseRelationalDb):

  def _Create(self):
    pass

  def _Delete(self):
    pass

  def GetDefaultEngineVersion(self, engine):
    return 'test'


class RelationalDbTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    minimal_spec = {
        'cloud': 'GCP',
        'engine': 'mysql',
        'db_spec': {'GCP': {'machine_type': 'n1-standard-1'}},
        'db_disk_spec': {'GCP': {'disk_size': 500}},
    }
    self.spec = relational_db_spec.RelationalDbSpec(
        'test_component', flag_values=FLAGS, **minimal_spec
    )
    FLAGS['run_uri'].parse('test_uri')

  def test_client_vm_query_tools(self):
    test_db = TestBaseRelationalDb(self.spec)
    test_db._endpoint = 'test_endpoint'
    vm1 = _CreateTestVm('vm1')
    vm2 = _CreateTestVm('vm2')
    mock_vms = {'default': [vm1, vm2]}
    test_db.SetVms(mock_vms)

    self.assertLen(test_db.client_vms_query_tools, 2)
    self.assertEqual(test_db.client_vm_query_tools.vm.id, 'vm1')

  def test_client_vm_query_tools_correct(self):
    test_db = TestBaseRelationalDb(self.spec)
    test_db._endpoint = 'test_endpoint'
    vm1 = mock.Mock('vm1')
    vm2 = mock.Mock('vm2')
    test_db.SetVms({'default': [vm1]})

    test_db.SetVms({'default': [vm2]})

    self.assertEqual(test_db.client_vm_query_tools.vm, vm2)

  def test_format_metrics_time(self):
    tz_minus_5 = datetime.timezone(datetime.timedelta(hours=-5))
    dt = datetime.datetime(2025, 11, 26, 5, 30, 0, tzinfo=tz_minus_5)
    self.assertEqual(
        relational_db.FormatMetricsTime(dt), '2025-11-26T10:30:00Z'
    )

  def test_metadata_threads_per_core_unset(self):
    test_db = TestBaseRelationalDb(self.spec)
    metadata = test_db.GetResourceMetadata()
    self.assertNotIn('threads_per_core', metadata)
    self.assertNotIn('disable_smt', metadata)

  def test_metadata_threads_per_core_smt_disabled(self):
    test_db = TestBaseRelationalDb(self.spec)
    test_db.threads_per_core = 1
    metadata = test_db.GetResourceMetadata()
    self.assertEqual(metadata['threads_per_core'], 1)
    self.assertTrue(metadata['disable_smt'])

  def test_metadata_threads_per_core_smt_enabled(self):
    test_db = TestBaseRelationalDb(self.spec)
    test_db.threads_per_core = 2
    metadata = test_db.GetResourceMetadata()
    self.assertEqual(metadata['threads_per_core'], 2)
    self.assertNotIn('disable_smt', metadata)

  @parameterized.named_parameters(
      (
          'managed_db',
          relational_db.DeploymentType.MANAGED_DB,
          False,
          {'clients', 'default'},
      ),
      (
          'kubernetes',
          relational_db.DeploymentType.KUBERNETES,
          False,
          {'clients', 'default'},
      ),
      (
          'iaas',
          relational_db.DeploymentType.IAAS,
          True,
          {'clients', 'default', 'controller', 'servers', 'servers_replicas'},
      ),
  )
  def test_vms_to_boot_only_boots_server_vms_for_iaas(
      self, deployment_type, use_managed_db, expected
  ):
    vm_groups = {
        'clients': 'c',
        'default': 'd',
        'controller': 'ctrl',
        'servers': 's',
        'servers_replicas': 'sr',
        'other': 'o',
    }
    FLAGS['use_managed_db'].parse(use_managed_db)
    self.assertEqual(
        set(
            relational_db.VmsToBoot(vm_groups, deployment_type=deployment_type)
        ),
        expected,
    )

  def test_spec_rejects_conflicting_deployment_type_without_flag_values(self):
    with self.assertRaises(errors.Config.InvalidValue):
      relational_db_spec.RelationalDbSpec(
          'test',
          flag_values=None,
          cloud='GCP',
          engine='mysql',
          database_name='db',
          database_username='user',
          deployment_type='kubernetes',
          is_managed_db=True,
          db_spec={'GCP': {'machine_type': 'n1-standard-1'}},
          db_disk_spec={'GCP': {'disk_size': 500}},
      )

  @parameterized.named_parameters(
      ('k8s_with_managed_true', 'kubernetes', True),
      ('iaas_with_managed_true', 'iaas', True),
      ('managed_with_managed_false', 'managed_db', False),
  )
  def test_spec_rejects_conflicting_deployment_type_and_is_managed_db(
      self, deployment_type, is_managed_db
  ):
    with self.assertRaises(errors.Config.InvalidValue):
      self._CreateSpec(
          deployment_type=deployment_type, is_managed_db=is_managed_db
      )

  def test_spec_rejects_conflicting_deployment_type_and_use_managed_db_flag(
      self,
  ):
    FLAGS['use_managed_db'].parse(True)
    with self.assertRaises(errors.Config.InvalidValue):
      self._CreateSpec(deployment_type='kubernetes')

  def test_spec_rejects_subclass_deployment_type_and_use_managed_db_flag(self):
    class _K8sSpec(relational_db_spec.RelationalDbSpec):
      DEPLOYMENT_TYPE = relational_db.DeploymentType.KUBERNETES

    FLAGS['use_managed_db'].parse(True)
    with self.assertRaises(errors.Config.InvalidValue):
      _K8sSpec(
          'test',
          flag_values=FLAGS,
          cloud='GCP',
          engine='mysql',
          db_spec={'GCP': {'machine_type': 'n1-standard-1'}},
          db_disk_spec={'GCP': {'disk_size': 500}},
      )

  def test_spec_rejects_explicit_deployment_type_conflicting_with_subclass(
      self,
  ):
    class _K8sSpec(relational_db_spec.RelationalDbSpec):
      DEPLOYMENT_TYPE = relational_db.DeploymentType.KUBERNETES

    with self.assertRaises(errors.Config.InvalidValue):
      _K8sSpec(
          'test',
          flag_values=FLAGS,
          cloud='GCP',
          engine='mysql',
          deployment_type='managed_db',
          db_spec={'GCP': {'machine_type': 'n1-standard-1'}},
          db_disk_spec={'GCP': {'disk_size': 500}},
      )

  def test_spec_decodes_container_cluster_for_kubernetes(self):
    k8s_spec = self._CreateSpec(
        deployment_type='kubernetes',
        container_cluster={
            'type': 'Kubernetes',
            'vm_count': 3,
            'vm_spec': {'GCP': {'machine_type': 'c4-standard-8'}},
        },
    )
    self.assertIsNotNone(k8s_spec.container_cluster)
    assert k8s_spec.container_cluster is not None
    self.assertEqual(k8s_spec.container_cluster.cloud, 'GCP')
    self.assertEqual(k8s_spec.container_cluster.vm_count, 3)
    self.assertEqual(
        k8s_spec.container_cluster.vm_spec.machine_type, 'c4-standard-8'
    )

  def test_spec_allows_explicit_none_container_cluster_for_kubernetes(self):
    k8s_spec = self._CreateSpec(
        deployment_type='kubernetes',
        container_cluster=None,
    )
    self.assertIsNone(k8s_spec.container_cluster)

  def test_spec_drops_container_cluster_for_non_kubernetes(self):
    managed_spec = self._CreateSpec(
        container_cluster={
            'type': 'Kubernetes',
            'vm_count': 3,
            'vm_spec': {'AWS': {'machine_type': 'should-not-be-decoded'}},
        },
    )
    self.assertIsNone(managed_spec.container_cluster)

  def _CreateSpec(self, **overrides):
    kwargs = {
        'cloud': 'GCP',
        'engine': 'mysql',
        'db_spec': {'GCP': {'machine_type': 'n1-standard-1'}},
        'db_disk_spec': {'GCP': {'disk_size': 500}},
        **overrides,
    }
    return relational_db_spec.RelationalDbSpec(
        'test', flag_values=FLAGS, **kwargs
    )

  def test_spec_is_managed_db_fallback(self):
    iaas_spec = self._CreateSpec(is_managed_db=False)
    self.assertEqual(
        iaas_spec.deployment_type, relational_db.DeploymentType.IAAS
    )
    self.assertFalse(iaas_spec.is_managed_db)

  def test_spec_explicit_deployment_type(self):
    k8s_spec = self._CreateSpec(deployment_type='kubernetes')
    self.assertEqual(
        k8s_spec.deployment_type, relational_db.DeploymentType.KUBERNETES
    )
    self.assertFalse(k8s_spec.is_managed_db)

  def test_spec_subclass_deployment_type_default(self):
    class _K8sSpec(relational_db_spec.RelationalDbSpec):
      DEPLOYMENT_TYPE = relational_db.DeploymentType.KUBERNETES

    k8s_spec = _K8sSpec(
        'test',
        flag_values=FLAGS,
        cloud='GCP',
        engine='mysql',
        db_spec={'GCP': {'machine_type': 'n1-standard-1'}},
        db_disk_spec={'GCP': {'disk_size': 500}},
    )
    self.assertEqual(
        k8s_spec.deployment_type, relational_db.DeploymentType.KUBERNETES
    )
    self.assertFalse(k8s_spec.is_managed_db)

  def test_get_resource_metadata_includes_deployment_type(self):
    k8s_spec = self._CreateSpec(
        deployment_type=relational_db.DeploymentType.KUBERNETES
    )

    class _K8sDb(TestBaseRelationalDb):
      DEPLOYMENT_TYPE = relational_db.DeploymentType.KUBERNETES

    metadata = _K8sDb(k8s_spec).GetResourceMetadata()
    self.assertEqual(metadata['deployment_type'], 'kubernetes')
    self.assertFalse(metadata['use_managed_db'])


if __name__ == '__main__':
  unittest.main()
