from concurrent import futures
import os
import tempfile
import unittest
from unittest import mock

from absl import flags
from absl.testing import parameterized
from perfkitbenchmarker import errors
from perfkitbenchmarker import object_storage_service
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.resources.container_service import kubectl
from perfkitbenchmarker.resources.container_service import kubernetes_cluster
from perfkitbenchmarker.resources.container_service import kubernetes_commands
from perfkitbenchmarker.resources.kubernetes import wg_serving_inference_server
from tests import pkb_common_test_case

FLAGS = flags.FLAGS

_BENCHMARK_SPEC_YAML = """
cluster_boot:
  container_cluster:
    cloud: GCP
    type: Autopilot
    vm_count: 1
    vm_spec: *default_dual_core
    inference_server:
      model_server: vllm
      hf_token: gs://bucket/path/to/token
      model_name: llama3-8b
      catalog_components: 1-L4
      hpa_max_replicas: 10
      extra_deployment_args:
        container-image: vllm/vllm-openai:v0.8.5
"""

_INFERENCE_SERVER_MANIFEST = """
kind: Service
metadata:
  name: test-service
spec:
  selector:
    app: test-app
  ports:
  - port: 80
---
kind: Deployment
metadata:
  name: test-deployment
spec:
  replicas: 1
  template:
    spec:
      containers:
      - name: inference-server
        env:
        - name: MODEL_ID
          value: test-model
"""


class WgServingInferenceServerTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    self.mock_cluster = self.enter_context(
        mock.patch.object(
            kubernetes_cluster, 'KubernetesCluster', autospec=True
        )
    )
    self.mock_run_kubectl = self.enter_context(
        mock.patch.object(kubectl, 'RunKubectlCommand', autospec=True)
    )
    self.config_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        _BENCHMARK_SPEC_YAML
    )
    self.server = wg_serving_inference_server.WGServingInferenceServer(
        spec=self.config_spec.config.container_cluster.inference_server,  # pyrefly: ignore[missing-attribute]
        cluster=self.mock_cluster,
    )

  def _CreateServer(self, catalog_components: str):
    modified_spec = _BENCHMARK_SPEC_YAML.replace(
        'catalog_components: 1-L4', f'catalog_components: {catalog_components}'
    )
    config_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        modified_spec
    )
    return wg_serving_inference_server.WGServingInferenceServer(
        spec=config_spec.config.container_cluster.inference_server,  # pyrefly: ignore[missing-attribute]
        cluster=self.mock_cluster,
    )

  @parameterized.parameters(
      dict(
          catalog_components='v6e-2x2',
          expected_accelerator_type='v6e',
          expected_accelerator_count=4,
      ),
      dict(
          catalog_components='1-L4',
          expected_accelerator_type='L4',
          expected_accelerator_count=1,
      ),
      dict(
          catalog_components='gcsfuse,8-H100',
          expected_accelerator_type='H100',
          expected_accelerator_count=8,
      ),
      dict(
          catalog_components='gcsfuse',
          expected_accelerator_type='unknown',
          expected_accelerator_count=0,
      ),
      dict(
          catalog_components='1-Inf2',
          expected_accelerator_type='Inf2',
          expected_accelerator_count=1,
      ),
      dict(
          catalog_components='1-Inf2,s3',
          expected_accelerator_type='Inf2',
          expected_accelerator_count=1,
      ),
      dict(
          catalog_components='16-Trn2',
          expected_accelerator_type='Trn2',
          expected_accelerator_count=16,
      ),
  )
  def testMetadataAcceleratorType(
      self,
      catalog_components,
      expected_accelerator_type,
      expected_accelerator_count,
  ):
    self.server = self._CreateServer(catalog_components)
    metadata = self.server.GetResourceMetadata()
    self.assertEqual(metadata['accelerator_type'], expected_accelerator_type)
    self.assertEqual(metadata['accelerator_count'], expected_accelerator_count)

  def testDelete(self):
    self.mock_run_kubectl.return_value = ('', '', 0)
    # No assertions, but it runs without error.
    self.server.Delete()

  def testParseAndStoreInferenceServerDetails(self):
    self.server.deployment_metadata = None
    self.server._ParseAndStoreInferenceServerDetails(_INFERENCE_SERVER_MANIFEST)
    self.assertEqual(self.server.service_name, 'test-service')
    self.assertEqual(self.server.service_port, 80)
    self.assertEqual(self.server.app_selector, 'test-app')
    self.assertEqual(self.server.model_id, 'test-model')
    self.assertIsNotNone(self.server.deployment_metadata)

  @mock.patch.object(
      kubernetes_commands,
      'ApplyManifest',
      return_value=['job/test-job'],
  )
  @mock.patch.object(
      kubernetes_commands,
      'RetryableGetPodNameFromJob',
      return_value='test-pod',
  )
  @mock.patch.object(
      kubernetes_commands,
      'GetFileContentFromPod',
      return_value=(_INFERENCE_SERVER_MANIFEST),
  )
  @mock.patch.object(kubernetes_commands, 'DeleteResource')
  def testGetInferenceServerManifest(
      self,
      delete_resource_mock,
      get_file_content_from_pod_mock,
      retryable_get_pod_name_from_job_mock,
      apply_manifest_mock,
  ):
    self.server.spec.model_server = 'vllm'
    self.server.spec.model_name = 'model1'
    self.server.spec.cloud = 'gcp'
    self.server.spec.catalog_components = 'gcsfuse'
    self.server.spec.extra_deployment_args = {}
    self.server.spec.runtime_class_name = 'test-runtime'
    manifest = self.server._GetInferenceServerManifest()
    self.assertIn('runtimeClassName: test-runtime', manifest)
    self.assertIn('kind: Deployment', manifest)
    _, apply_kwargs = apply_manifest_mock.call_args
    self.assertIn('--provider gke', apply_kwargs['generate_args'])
    delete_resource_mock.assert_called_with(
        'job/test-job', ignore_not_found=True
    )

  @mock.patch.object(
      kubernetes_commands,
      'ApplyManifest',
      return_value=['job/test-job'],
  )
  @mock.patch.object(
      kubernetes_commands,
      'RetryableGetPodNameFromJob',
      return_value='test-pod',
  )
  @mock.patch.object(
      kubernetes_commands,
      'GetFileContentFromPod',
      return_value=(_INFERENCE_SERVER_MANIFEST),
  )
  @mock.patch.object(kubernetes_commands, 'DeleteResource')
  def testGetInferenceServerManifestCatalogProviderOverride(
      self,
      delete_resource_mock,
      get_file_content_from_pod_mock,
      retryable_get_pod_name_from_job_mock,
      apply_manifest_mock,
  ):
    """Neuron catalog uses aws-neuron overlay; GPU uses aws."""
    self.server.spec.model_server = 'vllm'
    self.server.spec.model_name = 'llama3-8b'
    self.server.spec.cloud = 'AWS'
    self.server.spec.catalog_provider = 'aws-neuron'
    self.server.spec.catalog_components = '1-Inf2,s3'
    self.server.spec.extra_deployment_args = {}
    self.server.spec.runtime_class_name = None
    self.server._GetInferenceServerManifest()
    _, apply_kwargs = apply_manifest_mock.call_args
    self.assertIn('--provider aws-neuron', apply_kwargs['generate_args'])

  @parameterized.parameters(
      dict(
          node_labels={
              'node.kubernetes.io/instance-type': 'g2-standard-8',
              'nvidia.com/gpu.product': 'L4',
          },
          expected_metadata={
              'node_name': 'test-node',
              'node_machine_type': 'g2-standard-8',
              'node_machine_family': 'g2',
              'gpu': 'L4',
          },
          description='GCP',
      ),
      dict(
          node_labels={
              'node.kubernetes.io/instance-type': 'g6.xlarge',
              'karpenter.k8s.aws/instance-family': 'g6',
              'nvidia.com/gpu.product': 'L4',
          },
          expected_metadata={
              'node_name': 'test-node',
              'node_machine_type': 'g6.xlarge',
              'node_machine_family': 'g6',
              'gpu': 'L4',
          },
          description='AWS',
      ),
      dict(
          node_labels={
              'beta.kubernetes.io/instance-type': 'Standard_NC6s_v3',
              'nvidia.com/gpu.product': 'T4',
          },
          expected_metadata={
              'node_name': 'test-node',
              'node_machine_type': 'Standard_NC6s_v3',
              'node_machine_family': 'Standard',
              'gpu': 'T4',
          },
          description='Azure',
      ),
  )
  @mock.patch.object(kubernetes_commands, 'GetResourceMetadataByName')
  def testMonitorPodStartupNodeMetadata(
      self, mock_grmbn, node_labels, expected_metadata, description
  ):
    """Tests node metadata collection in _MonitorPodStartup across clouds."""
    pod_name = 'test-pod'
    timestamp = '2024-01-01T00:00:00Z'

    pod_metadata = {
        'metadata': {'creationTimestamp': timestamp},
        'spec': {'nodeName': 'test-node'},
        'status': {
            'conditions': [
                {'type': 'PodScheduled', 'lastTransitionTime': timestamp},
                {
                    'type': 'Ready',
                    'status': 'True',
                    'lastTransitionTime': timestamp,
                },
            ],
            'containerStatuses': [{
                'name': 'inference-server',
                'state': {'running': {'startedAt': timestamp}},
            }],
        },
    }

    node_metadata = {'metadata': {'labels': node_labels}}

    mock_grmbn.return_value = node_metadata
    self.server.GetInferenceServerLogsFromPod = mock.Mock(return_value='logs')
    self.server.GetPodTimeZone = mock.Mock(return_value='UTC')
    self.server.timezone = None

    result = self.server._MonitorPodStartup(pod_name, pod_metadata)

    self.assertIsNotNone(result)
    for key, value in expected_metadata.items():
      self.assertEqual(
          result.metadata.get(key), value, f'{description}: {key} mismatch'
      )

  @parameterized.parameters(
      dict(catalog_components='gcsfuse,1-L4', expected='gcsfuse'),
      dict(catalog_components='1-Inf2,s3', expected='s3'),
      dict(catalog_components='1-L4', expected='huggingface'),
  )
  def testGetStorageType(self, catalog_components, expected):
    self.server.spec.catalog_components = catalog_components
    self.assertEqual(self.server.GetStorageType(), expected)

  @parameterized.parameters(
      dict(
          catalog_components='1-Inf2',
          nodepool_name='neuron',
          instance_families=['inf2'],
          taint_key='aws.amazon.com/neuron',
      ),
      dict(
          catalog_components='1-L4',
          nodepool_name='gpu',
          instance_families=['g6', 'p5'],
          taint_key='nvidia.com/gpu',
      ),
  )
  @mock.patch.object(kubernetes_commands, 'ApplyManifest')
  def testProvisionGPUNodePoolAws(
      self,
      apply_manifest_mock,
      catalog_components,
      nodepool_name,
      instance_families,
      taint_key,
  ):
    server = self._CreateServer(catalog_components)
    FLAGS.cloud = 'AWS'
    server._ProvisionGPUNodePool()
    apply_manifest_mock.assert_called_once()
    args, kwargs = apply_manifest_mock.call_args
    self.assertEqual(
        args[0],
        'container/kubernetes_ai_inference/aws-gpu-nodepool.yaml.j2',
    )
    self.assertEqual(kwargs['gpu_taint_key'], taint_key)
    self.assertEqual(kwargs['gpu_instance_families'], instance_families)
    self.assertEqual(kwargs['gpu_nodepool_name'], nodepool_name)

  @parameterized.parameters(
      dict(token='gs://bucket/path/to/token', expected_cloud='GCP'),
      dict(token='s3://bucket/path/to/token', expected_cloud='AWS'),
  )
  @mock.patch.object(kubernetes_commands, 'ApplyManifest', return_value=[])
  @mock.patch.object(object_storage_service, 'GetObjectStorageClass')
  def testInjectDefaultHuggingfaceTokenSelectsCloud(
      self,
      get_storage_class_mock,
      applymanifestmock,
      token,
      expected_cloud,
  ):
    tmp_dir = tempfile.mkdtemp()
    self.addCleanup(lambda: os.path.exists(tmp_dir) and None)
    secret_path = os.path.join(tmp_dir, 'hf_token.secret')
    self.enter_context(
        mock.patch.object(vm_util, 'PrependTempDir', return_value=secret_path)
    )

    storage_instance = mock.MagicMock()
    get_storage_class_mock.return_value = mock.MagicMock(
        return_value=storage_instance
    )

    def fakecopy(uri, dstpath):
      del uri
      with open(dstpath, 'w') as f:
        f.write('hf_secret_value')

    storage_instance.Copy.side_effect = fakecopy
    self.server.huggingface_token = token
    self.server._InjectDefaultHuggingfaceToken()
    get_storage_class_mock.assert_called_once_with(expected_cloud)

  @mock.patch.object(kubernetes_commands, 'ApplyManifest', return_value=[])
  @mock.patch.object(object_storage_service, 'GetObjectStorageClass')
  def testInjectDefaultHuggingfaceTokenRawTokenSkipsStorage(
      self, get_storage_class_mock, applymanifestmock
  ):
    """Regression: hf_xxx tokens never touch the object-storage path."""
    self.server.huggingface_token = 'hf_raw_token_value'
    self.server._InjectDefaultHuggingfaceToken()
    get_storage_class_mock.assert_not_called()

  def testGetStartupLogsFromPodReturnsNoneWhenUnavailable(self):
    """Late or unready/deleted HPA pods return None instead of KeyError."""
    self.assertIsNone(self.server.GetStartupLogsFromPod('late-hpa-pod'))

    failed_future = futures.Future()
    failed_future.set_result(None)
    self.server._monitor_future_map['failed-pod'] = failed_future
    self.assertIsNone(self.server.GetStartupLogsFromPod('failed-pod'))

    ready_future = futures.Future()
    ready_future.set_result(
        wg_serving_inference_server.PodStartupMetrics(
            pod_name='ready-pod',
            metadata={},
            pod_startup_logs='ready logs',
            pod_created_timestamp=1.0,
            pod_scheduled_timestamp=2.0,
            container_started_timestamp=3.0,
            workload_ready_timestamp=4.0,
        )
    )
    self.server._monitor_future_map['ready-pod'] = ready_future
    self.assertEqual(
        self.server.GetStartupLogsFromPod('ready-pod'), 'ready logs'
    )

  def testGetStartupLogsFromPodPropagatesMonitorException(self):
    """Exceptions raised inside _MonitorPodStartup still propagate."""
    quota_future = futures.Future()
    quota_future.set_exception(errors.Benchmarks.QuotaFailure('quota exceeded'))
    self.server._monitor_future_map['quota-pod'] = quota_future
    with self.assertRaises(errors.Benchmarks.QuotaFailure):
      self.server.GetStartupLogsFromPod('quota-pod')

  def testMonitorPodStartupWaitsWithQuotaCheckWhenNotReady(self):
    """_MonitorPodStartup treats Ready status!='True' as unready."""
    timestamp = '2024-01-01T00:00:00Z'
    unready_metadata = {
        'metadata': {'creationTimestamp': timestamp},
        'status': {
            'conditions': [
                {
                    'type': 'PodScheduled',
                    'status': 'True',
                    'lastTransitionTime': timestamp,
                },
                {
                    'type': 'Ready',
                    'status': 'False',
                    'lastTransitionTime': timestamp,
                },
            ],
        },
    }
    self.server.spec.deployment_timeout = 123
    with mock.patch.object(
        kubernetes_commands,
        'WaitForResource',
        side_effect=kubectl.RetryableKubectlError('timed out'),
    ) as mock_wait:
      result = self.server._MonitorPodStartup('late-pod', unready_metadata)

    self.assertIsNone(result)
    self.assertTrue(mock_wait.called)

  def testMonitorPodStartupNotFoundReturnsNone(self):
    """_MonitorPodStartup ignores NotFound when a transient pod disappears."""
    unready_metadata = {'status': {'conditions': []}}
    with mock.patch.object(
        kubernetes_commands,
        'WaitForResource',
        side_effect=errors.VmUtil.IssueCommandError(
            'Error from server (NotFound): pods "late-pod" not found'
        ),
    ):
      result = self.server._MonitorPodStartup('late-pod', unready_metadata)

    self.assertIsNone(result)

  def testMonitorPodStartupPropagatesOtherIssueCommandError(self):
    """_MonitorPodStartup re-raises non-NotFound kubectl errors."""
    unready_metadata = {'status': {'conditions': []}}
    with mock.patch.object(
        kubernetes_commands,
        'WaitForResource',
        side_effect=errors.VmUtil.IssueCommandError(
            'Error from server (Forbidden): pods "late-pod" is forbidden'
        ),
    ):
      with self.assertRaises(errors.VmUtil.IssueCommandError):
        self.server._MonitorPodStartup('late-pod', unready_metadata)


if __name__ == '__main__':
  unittest.main()
