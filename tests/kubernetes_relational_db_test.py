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

import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from perfkitbenchmarker import errors
from perfkitbenchmarker import kubernetes_relational_db
from perfkitbenchmarker import kubernetes_relational_db_spec
from perfkitbenchmarker import provider_info
from perfkitbenchmarker import providers
from perfkitbenchmarker import sample
from perfkitbenchmarker import sql_engine_utils
from perfkitbenchmarker.configs import container_spec
from perfkitbenchmarker.resources.container_service import container_cluster
from perfkitbenchmarker.resources.container_service import kubectl
from perfkitbenchmarker.resources.container_service import kubernetes_cluster
from tests import pkb_common_test_case

FLAGS = flags.FLAGS


class _FakeK8sDb(kubernetes_relational_db.KubernetesRelationalDb):

  @staticmethod
  def GetDefaultEngineVersion(engine: str) -> str:
    del engine
    return 'default'

  def _Create(self) -> None:
    pass

  def _PostCreate(self) -> None:
    pass

  def _Delete(self) -> None:
    pass


class KubernetesRelationalDbTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    FLAGS.mark_as_parsed()
    FLAGS.run_uri = 'test-uri'
    self.enter_context(
        mock.patch.object(providers, 'LoadProvider', autospec=True)
    )

  def _NewSpec(self, **kwargs):
    return kubernetes_relational_db_spec.KubernetesRelationalDbSpec(
        'test_component',
        flag_values=FLAGS,
        cloud=provider_info.UNIT_TEST,
        engine=sql_engine_utils.POSTGRES,
        **kwargs,
    )

  def testSpecMakesDbAndDiskSpecOptionalAndDropsDefaults(self):
    db_spec = self._NewSpec(
        db_spec={'GCP': {'machine_type': 'db-n1-standard-1'}},
        db_disk_spec={'GCP': {'disk_size': 10}},
    )
    self.assertIsNone(db_spec.db_spec)
    self.assertIsNone(db_spec.db_disk_spec)

  def testSpecRejectsUnsupportedDbFlags(self):
    for flag_name, flag_value in (
        ('db_machine_type', 'db-n1-standard-1'),
        ('db_disk_size', 100),
        ('db_zone', ['us-central1-a']),
        ('db_cpus', 4),
    ):
      for extra_kwargs in (
          {},
          {
              'db_spec': {provider_info.UNIT_TEST: {}},
              'db_disk_spec': {provider_info.UNIT_TEST: {}},
          },
      ):
        with self.subTest(flag_name=flag_name, has_spec=bool(extra_kwargs)):
          old_value = FLAGS[flag_name].value
          old_present = FLAGS[flag_name].present
          try:
            FLAGS[flag_name].value = flag_value
            FLAGS[flag_name].present = 1
            with self.assertRaisesRegex(
                errors.Config.InvalidValue, f'does not support --{flag_name}'
            ):
              self._NewSpec(**extra_kwargs)
          finally:
            FLAGS[flag_name].value = old_value
            FLAGS[flag_name].present = old_present

  def testContainerClusterRequiredUntilAttached(self):
    db = _FakeK8sDb(self._NewSpec())
    self.assertFalse(db.has_container_cluster)
    with self.assertRaisesRegex(
        errors.Config.InvalidValue, 'requires a container_cluster'
    ):
      db.CheckPrerequisites()

    cluster = mock.create_autospec(
        container_cluster.BaseContainerCluster, instance=True, spec_set=True
    )
    db.SetContainerCluster(cluster)
    self.assertTrue(db.has_container_cluster)
    self.assertIs(db.container_cluster, cluster)
    db.CheckPrerequisites()
    cluster.CheckPrerequisites.assert_not_called()

  def _NewOwnedClusterMock(self, *, user_managed=False):
    owned_cluster = mock.create_autospec(
        container_cluster.BaseContainerCluster, instance=True
    )
    owned_cluster.user_managed = user_managed
    owned_cluster.deleted = user_managed
    owned_cluster.Delete.side_effect = lambda: setattr(
        owned_cluster, 'deleted', True
    )
    return owned_cluster

  def testOwnedContainerClusterLifecycle(self):
    owned_cluster = self._NewOwnedClusterMock()
    cluster_sample = sample.Sample(
        'Time to Create',
        12.0,
        'seconds',
        {
            'cloud': 'GCP',
            'zone': 'us-central1-a',
            'machine_type': 'c4-standard-8',
            'name': 'pkb-test',
            'resource_type': 'BaseContainerCluster',
            'resource_class': 'GkeCluster',
        },
    )
    owned_cluster.GetSamples.return_value = [cluster_sample]
    owned_cluster.GetResourceMetadata.return_value = {
        'cloud': 'GCP',
        'size': 3,
    }
    cluster_ctor = mock.Mock(return_value=owned_cluster)
    with (
        flagsaver.flagsaver(zone=['us-east1-b']),
        mock.patch.object(
            container_cluster,
            'GetContainerClusterClass',
            return_value=cluster_ctor,
        ) as mock_get_class,
    ):
      db_spec = self._NewSpec(
          container_cluster={
              'type': 'Kubernetes',
              'vm_count': 3,
              'vm_spec': {
                  provider_info.UNIT_TEST: {
                      'machine_type': 'test-machine',
                      'zone': 'us-central1-a',
                  }
              },
          }
      )
      self.assertIsInstance(
          db_spec.container_cluster, container_spec.ContainerClusterSpec
      )
      assert db_spec.container_cluster is not None
      self.assertEqual(db_spec.container_cluster.cloud, provider_info.UNIT_TEST)
      db = _FakeK8sDb(db_spec)

    mock_get_class.assert_called_once_with(
        provider_info.UNIT_TEST, 'Kubernetes'
    )
    cluster_ctor.assert_called_once_with(db_spec.container_cluster)
    self.assertEqual(db_spec.container_cluster.vm_spec.zone, 'us-east1-b')
    self.assertTrue(db.has_container_cluster)
    self.assertIs(db.container_cluster, owned_cluster)

    db.CheckPrerequisites()
    owned_cluster.CheckPrerequisites.assert_called_once_with()

    db.Create()
    owned_cluster.Create.assert_called_once_with()

    cluster_samples = [
        s
        for s in db.GetSamples()
        if s.metric == 'Time to Create'
        and s.metadata.get('resource_type') == 'BaseContainerCluster'
    ]
    self.assertLen(cluster_samples, 1)
    self.assertEqual(
        cluster_samples[0].metadata,
        {
            'container_cluster_cloud': 'GCP',
            'container_cluster_zone': 'us-central1-a',
            'container_cluster_machine_type': 'c4-standard-8',
            'container_cluster_name': 'pkb-test',
            'resource_type': 'BaseContainerCluster',
            'resource_class': 'GkeCluster',
        },
    )
    metadata = db.GetResourceMetadata()
    self.assertEqual(metadata['container_cluster_cloud'], 'GCP')
    self.assertEqual(metadata['container_cluster_size'], 3)

    db.Delete()
    db.Delete()
    owned_cluster.DeleteServices.assert_called_once_with()
    owned_cluster.DeleteContainers.assert_called_once_with()
    owned_cluster.Delete.assert_called_once_with()

  def testOwnedContainerClusterDeletedWhenDbCreateFails(self):
    owned_cluster = self._NewOwnedClusterMock()
    owned_cluster.GetResourceMetadata.return_value = {}
    with mock.patch.object(
        container_cluster,
        'GetContainerClusterClass',
        return_value=mock.Mock(return_value=owned_cluster),
    ):
      db_spec = self._NewSpec(
          container_cluster={
              'type': 'Kubernetes',
              'vm_count': 1,
              'vm_spec': {provider_info.UNIT_TEST: {}},
          }
      )
      db = _FakeK8sDb(db_spec)

    with mock.patch.object(
        db, '_Create', side_effect=errors.Resource.CreationError('boom')
    ):
      with self.assertRaises(errors.Resource.CreationError):
        db.Create()

    self.assertFalse(db.created)
    db.Delete()
    db.Delete()
    owned_cluster.DeleteServices.assert_called_once_with()
    owned_cluster.DeleteContainers.assert_called_once_with()
    owned_cluster.Delete.assert_called_once_with()

  def testUserManagedOwnedContainerClusterSkippedOnDelete(self):
    owned_cluster = self._NewOwnedClusterMock(user_managed=True)
    owned_cluster.GetResourceMetadata.return_value = {}
    with mock.patch.object(
        container_cluster,
        'GetContainerClusterClass',
        return_value=mock.Mock(return_value=owned_cluster),
    ):
      db = _FakeK8sDb(
          self._NewSpec(
              container_cluster={
                  'type': 'Kubernetes',
                  'vm_count': 1,
                  'vm_spec': {provider_info.UNIT_TEST: {}},
              }
          )
      )

    db.Delete()
    owned_cluster.DeleteServices.assert_not_called()
    owned_cluster.DeleteContainers.assert_not_called()
    owned_cluster.Delete.assert_not_called()

  def testSharedContainerClusterNotManagedByDb(self):
    shared_cluster = mock.create_autospec(
        container_cluster.BaseContainerCluster, instance=True, spec_set=True
    )
    shared_cluster.GetSamples.return_value = [
        sample.Sample('Cluster Sample', 1.0, 'seconds', {})
    ]
    shared_cluster.GetResourceMetadata.return_value = {'cloud': 'GCP'}
    db = _FakeK8sDb(self._NewSpec())
    db.SetContainerCluster(shared_cluster)

    db.Create()
    shared_cluster.Create.assert_not_called()
    self.assertNotIn('container_cluster_cloud', db.GetResourceMetadata())
    self.assertEqual(
        [s.metric for s in db.GetSamples() if s.metric == 'Cluster Sample'], []
    )
    db.Delete()
    shared_cluster.Delete.assert_not_called()

  def testOwnedContainerClusterDeleteIsolatesStepFailures(self):
    owned_cluster = self._NewOwnedClusterMock()
    owned_cluster.DeleteServices.side_effect = RuntimeError('svc boom')
    owned_cluster.DeleteContainers.side_effect = RuntimeError('ctr boom')
    with mock.patch.object(
        container_cluster,
        'GetContainerClusterClass',
        return_value=mock.Mock(return_value=owned_cluster),
    ):
      db = _FakeK8sDb(
          self._NewSpec(
              container_cluster={
                  'type': 'Kubernetes',
                  'vm_count': 1,
                  'vm_spec': {provider_info.UNIT_TEST: {}},
              }
          )
      )
    with mock.patch.object(
        kubernetes_relational_db.relational_db.BaseRelationalDb,
        '_DeleteDependencies',
        autospec=True,
    ) as mock_super_delete:
      with self.assertRaisesRegex(RuntimeError, 'svc boom'):
        db._DeleteDependencies()
      owned_cluster.DeleteServices.assert_called_once_with()
      owned_cluster.DeleteContainers.assert_called_once_with()
      owned_cluster.Delete.assert_called_once_with()
      mock_super_delete.assert_called_once_with(db)

      # Retrying after cluster.Delete() already succeeded skips re-deleting it.
      db._DeleteDependencies()
      owned_cluster.Delete.assert_called_once_with()
      self.assertEqual(mock_super_delete.call_count, 2)

  def testUncreatedOwnedClusterDeleteIsIdempotent(self):
    owned_cluster = self._NewOwnedClusterMock()
    owned_cluster.deleted = False
    # Simulate BaseGkeCluster.Delete() when created=False (does not set
    # deleted=True).
    owned_cluster.Delete.side_effect = None
    with mock.patch.object(
        container_cluster,
        'GetContainerClusterClass',
        return_value=mock.Mock(return_value=owned_cluster),
    ):
      db = _FakeK8sDb(
          self._NewSpec(
              container_cluster={
                  'type': 'Kubernetes',
                  'vm_count': 1,
                  'vm_spec': {provider_info.UNIT_TEST: {}},
              }
          )
      )

    db.Delete()
    db.Delete()
    owned_cluster.DeleteServices.assert_called_once_with()
    owned_cluster.DeleteContainers.assert_called_once_with()
    owned_cluster.Delete.assert_called_once_with()

  def testKubernetesClusterPreDeleteSkipsKubectlWhenUncreated(self):
    class _FakeK8sCluster(kubernetes_cluster.KubernetesCluster):

      def _Create(self) -> None:
        pass

      def GetNodePoolNames(self) -> list[str]:
        return ['default']

    spec = container_spec.ContainerClusterSpec(
        'test',
        flag_values=FLAGS,
        cloud=provider_info.UNIT_TEST,
        type='Kubernetes',
        vm_count=1,
        vm_spec={provider_info.UNIT_TEST: {'machine_type': 'test-machine'}},
    )
    cluster = _FakeK8sCluster(spec)
    self.assertFalse(cluster.created)
    with mock.patch.object(
        kubectl, 'RunRetryableKubectlCommand', autospec=True
    ) as mock_kubectl:
      cluster.Delete()
    self.assertTrue(cluster.deleted)
    mock_kubectl.assert_not_called()

  def testCheckPrerequisitesValidatesClientVmGroupWhenVmsToBootAttached(self):
    cluster = mock.create_autospec(
        container_cluster.BaseContainerCluster, instance=True, spec_set=True
    )
    db = _FakeK8sDb(self._NewSpec())
    db.SetContainerCluster(cluster)

    for vms_to_boot in ({}, {'clients': mock.Mock(vm_count=0)}):
      db.SetVmsToBoot(vms_to_boot)
      with self.assertRaisesRegex(
          errors.Config.InvalidValue,
          "_FakeK8sDb requires the 'clients' vm_group",
      ):
        db.CheckPrerequisites()

    db.SetVmsToBoot({'clients': mock.Mock(vm_count=1)})
    db.CheckPrerequisites()

  def testCheckPrerequisitesSkipsClientVmGroupWhenUnset(self):
    cluster = mock.create_autospec(
        container_cluster.BaseContainerCluster, instance=True, spec_set=True
    )
    db = _FakeK8sDb(self._NewSpec(client_vm_group=''))
    db.SetContainerCluster(cluster)
    db.SetVmsToBoot({})
    db.CheckPrerequisites()


if __name__ == '__main__':
  unittest.main()
