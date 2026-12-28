# Copyright 2023 PerfKitBenchmarker Authors. All rights reserved.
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
"""Tests for cloud_spanner_ycsb_benchmark."""
import textwrap
import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from perfkitbenchmarker.linux_benchmarks import cloud_spanner_ycsb_benchmark
from perfkitbenchmarker.linux_packages import ycsb
from perfkitbenchmarker.providers.gcp import gcp_spanner_omni_kubernetes_relational_db as gcp_omni
from tests import pkb_common_test_case

FLAGS = flags.FLAGS


class CloudSpannerYcsbBenchmarkTest(pkb_common_test_case.PkbCommonTestCase):

  def _CreateMockSpec(self, node_count, load_node_count):
    mock_spec = textwrap.dedent(f"""
    cloud_spanner_ycsb:
      relational_db:
        engine: spanner-googlesql
        spanner_nodes: {node_count}
        spanner_load_nodes: {load_node_count}
    """)
    self.mock_bm_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        mock_spec, 'cloud_spanner_ycsb'
    )
    self.mock_bm_spec.ConstructRelationalDb()
    self.mock_set_nodes = self.enter_context(
        mock.patch.object(self.mock_bm_spec.relational_db, '_SetNodes')
    )

  def setUp(self):
    super().setUp()
    FLAGS.run_uri = 'test_uri'
    self.executor = ycsb.YCSBExecutor('cloudspanner')
    self.mock_load = self.enter_context(
        mock.patch.object(self.executor, 'Load')
    )

  def testLoadDatabaseIncreasedCapacity(self):
    self._CreateMockSpec(3, 6)

    cloud_spanner_ycsb_benchmark._LoadDatabase(
        self.executor, self.mock_bm_spec.relational_db, [], {}  # pyrefly: ignore[bad-argument-type]
    )

    self.mock_set_nodes.assert_has_calls([mock.call(6), mock.call(3)])
    self.mock_load.assert_called_once()

  def testLoadDatabaseNotCalledRestored(self):
    self._CreateMockSpec(3, 6)
    self.mock_bm_spec.relational_db.restored = True  # pyrefly: ignore[missing-attribute]

    cloud_spanner_ycsb_benchmark._LoadDatabase(
        self.executor, self.mock_bm_spec.relational_db, [], {}  # pyrefly: ignore[bad-argument-type]
    )

    self.mock_set_nodes.assert_not_called()
    self.mock_load.assert_not_called()

  @flagsaver.flagsaver(ycsb_skip_load_stage=True)
  def testLoadDatabaseNotCalledSkipFlag(self):
    self._CreateMockSpec(3, 6)
    self.mock_bm_spec.relational_db.restored = True  # pyrefly: ignore[missing-attribute]

    cloud_spanner_ycsb_benchmark._LoadDatabase(
        self.executor, self.mock_bm_spec.relational_db, [], {}  # pyrefly: ignore[bad-argument-type]
    )

    self.mock_set_nodes.assert_not_called()
    self.mock_load.assert_not_called()

  @flagsaver.as_parsed(
      db_engine='spanner-omni-k8s-googlesql', ycsb_client_vms='3'
  )
  def testOmniOwnsClusterAndClients(self):
    config = cloud_spanner_ycsb_benchmark.GetConfig(
        {'relational_db': {'container_cluster': {'vm_count': 1}}}
    )
    spec = pkb_common_test_case.CreateBenchmarkSpecFromConfigDict(
        config, 'cloud_spanner_ycsb'
    )
    spec.ConstructRelationalDb()
    db = spec.relational_db
    assert db is not None
    self.assertEqual(str(db.deployment_type), 'kubernetes')
    self.assertEqual(db.container_cluster.num_nodes, 1)
    self.assertIsNone(spec.container_cluster)
    self.assertEqual(spec.vms_to_boot['clients'].vm_count, 3)
    self.assertEqual(
        config['flags']['ycsb_patch_file'], 'ycsb/spanner_omni_auth.diff'
    )

  @flagsaver.as_parsed(ycsb_client_vms='2')
  def testManagedSpannerKeepsDefaultClients(self):
    config = cloud_spanner_ycsb_benchmark.GetConfig({})
    db = config['relational_db']
    self.assertEqual(db['engine'], 'spanner-googlesql')
    self.assertEqual(db['vm_groups']['default']['vm_count'], 2)
    self.assertNotIn('container_cluster', db)
    self.assertNotIn('ycsb_patch_file', config['flags'])

  def testOmniRestoredDatabaseUsesNativeClientWithoutLoading(self):
    db = mock.create_autospec(
        gcp_omni.GcpSpannerOmniKubernetesRelationalDb, instance=True
    )
    db.engine = 'spanner-omni-k8s-googlesql'
    db.instance_id = 'default'
    db.database = 'ycsb'
    db.restored = False
    db.spanner_restored = True
    native_env = {'GOOGLE_SPANNER_EXPERIMENTAL_LOCATION_API': 'true'}
    db.GetNativeClientEnv.return_value = native_env
    native_args = {
        'cloudspanner.experimentalhost': 'https://spanner.spanner-ns.svc:15000',
        'cloudspanner.project': 'default',
        'cloudspanner.username': 'admin',
        'cloudspanner.passwordfile': '/tmp/omni_tls/admin_pw.txt',
        'jvm-args': (
            '"-Djavax.net.ssl.trustStore=/tmp/omni_tls/truststore.jks'
            ' -Djavax.net.ssl.trustStorePassword=changeit"'
        ),
    }
    db.GetNativeClientConnectionArgs.return_value = native_args
    spec = mock.MagicMock(relational_db=db, vms=[])
    cloud_spanner_ycsb_benchmark.Prepare(spec)
    db.CreateTables.assert_not_called()
    self.assertEqual(
        spec.executor.environment['GOOGLE_SPANNER_EXPERIMENTAL_LOCATION_API'],
        'true',
    )
    with (
        mock.patch.object(spec.executor, 'Load', autospec=True) as load,
        mock.patch.object(
            spec.executor, 'Run', autospec=True, return_value=[]
        ) as run,
    ):
      cloud_spanner_ycsb_benchmark.Run(spec)
    load.assert_not_called()
    db.RefreshConnection.assert_called_once_with()
    args = run.call_args.kwargs['run_kwargs']
    self.assertNotIn('cloudspanner.host', args)
    for k, v in native_args.items():
      self.assertEqual(args[k], v)


if __name__ == '__main__':
  unittest.main()
