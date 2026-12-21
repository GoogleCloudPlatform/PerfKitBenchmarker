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
from perfkitbenchmarker import errors
from perfkitbenchmarker import kubernetes_relational_db
from perfkitbenchmarker import kubernetes_relational_db_spec
from perfkitbenchmarker import provider_info
from perfkitbenchmarker import providers
from perfkitbenchmarker import sql_engine_utils
from perfkitbenchmarker.resources.container_service import container_cluster
from tests import pkb_common_test_case

FLAGS = flags.FLAGS


class _FakeK8sDb(kubernetes_relational_db.KubernetesRelationalDb):

  @staticmethod
  def GetDefaultEngineVersion(engine: str) -> str:
    del engine
    return 'default'

  def _Create(self) -> None:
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
    with self.assertRaisesRegex(
        errors.Config.InvalidValue, 'requires a container_cluster'
    ):
      db.CheckPrerequisites()

    cluster = mock.create_autospec(
        container_cluster.BaseContainerCluster, instance=True, spec_set=True
    )
    db.SetContainerCluster(cluster)
    self.assertIs(db.container_cluster, cluster)
    db.CheckPrerequisites()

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
