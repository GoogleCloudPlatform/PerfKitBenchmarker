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

"""Run sysbench against MySQL on a K8s cluster."""

import base64
import copy
import os
import re
import shlex
import subprocess
import tempfile
from typing import Any

from absl import flags
from absl import logging
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import configs
from perfkitbenchmarker import errors
from perfkitbenchmarker import sample
from perfkitbenchmarker import vm_util

# Import sysbench_benchmark to reuse its flags
from perfkitbenchmarker.linux_benchmarks import sysbench_benchmark  # pylint: disable=unused-import
from perfkitbenchmarker.linux_packages import sysbench
from perfkitbenchmarker.resources.container_service import kubectl
from perfkitbenchmarker.resources.container_service import kubernetes_commands

FLAGS = flags.FLAGS


_FOUR_HOURS_TIMEOUT = 14400

# Errors raised while waiting for the sysbench Job: a failed or timed out
# `kubectl wait`, or the overall wait deadline being exceeded.
_SYSBENCH_JOB_WAIT_ERRORS = (
    errors.VmUtil.IssueCommandError,
    errors.VmUtil.IssueCommandTimeoutError,
    vm_util.TimeoutExceededRetryError,
)

flags.DEFINE_string(
    'kubernetes_mysql_sysbench_image',
    'sysbench',
    'The sysbench image to use for the client job.',
)

flags.DEFINE_string(
    'kubernetes_mysql_version',
    '8.0',
    'The MySQL version (tag) to use for the server.',
)

flags.DEFINE_string(
    'kubernetes_mysql_sysbench_namespace',
    None,
    'The namespace to use for the MySQL resources.',
)


flags.DEFINE_string(
    'kubernetes_mysql_sysbench_template_path',
    'container/kubernetes_mysql_sysbench/kubernetes_mysql_sysbench.yaml.j2',
    'Path to the MySQL Kubernetes manifest template file.',
)

_SYSBENCH_DB_PS_MODE = flags.DEFINE_enum(
    'kubernetes_mysql_sysbench_db_ps_mode',
    None,
    ['auto', 'disable'],
    'Optional --db-ps-mode flag passed to sysbench run (e.g., disable).',
)

_SYSBENCH_SKIP_TRX = flags.DEFINE_boolean(
    'kubernetes_mysql_sysbench_skip_trx',
    False,
    'If True, passes --skip-trx=on to sysbench run.',
)

_SYSBENCH_RAND_TYPE = flags.DEFINE_enum(
    'kubernetes_mysql_sysbench_rand_type',
    None,
    ['uniform', 'gaussian', 'special', 'pareto'],
    'Optional --rand-type flag passed to sysbench prepare and run '
    '(e.g., uniform).',
)

_SYSBENCH_MYSQL_IGNORE_ERRORS = flags.DEFINE_string(
    'kubernetes_mysql_sysbench_mysql_ignore_errors',
    None,
    'Optional --mysql-ignore-errors flag passed to sysbench run '
    '(e.g., all or comma-separated error codes).',
)
flags.register_validator(
    _SYSBENCH_MYSQL_IGNORE_ERRORS,
    lambda value: value is None or bool(re.fullmatch(r'all|\d+(,\d+)*', value)),
    '--kubernetes_mysql_sysbench_mysql_ignore_errors must be "all" or a '
    'comma-separated list of integer error codes.',
)

_STORAGE_PROVISIONED_IOPS = flags.DEFINE_integer(
    'kubernetes_mysql_sysbench_storage_provisioned_iops',
    None,
    'Optional provisioned-iops-on-create parameter for the GCP StorageClass '
    '(e.g., 160000 for hyperdisk-balanced).',
    lower_bound=1,
)

_STORAGE_THROUGHPUT_REGEX = re.compile(r'[1-9][0-9]*Mi', re.ASCII)

_STORAGE_PROVISIONED_THROUGHPUT = flags.DEFINE_string(
    'kubernetes_mysql_sysbench_storage_provisioned_throughput',
    None,
    'Optional provisioned-throughput-on-create parameter for the GCP '
    'StorageClass in MiB/s with the Mi suffix (e.g., 2400Mi for '
    'hyperdisk-balanced).',
)
flags.register_validator(
    _STORAGE_PROVISIONED_THROUGHPUT,
    lambda value: (
        value is None or bool(_STORAGE_THROUGHPUT_REGEX.fullmatch(value))
    ),
    '--kubernetes_mysql_sysbench_storage_provisioned_throughput must be a '
    'positive integer in MiB/s with the Mi suffix (e.g., 2400Mi).',
)


_CLOUD_TO_PROVISIONER = {
    'GCP': 'pd.csi.storage.gke.io',
    'AWS': 'ebs.csi.aws.com',
    'Azure': 'kubernetes.io/azure-disk',
}
_PROVISIONED_IOPS_STORAGE_TYPES = (
    'hyperdisk-balanced',
    'hyperdisk-balanced-high-availability',
    'hyperdisk-extreme',
    'pd-extreme',
)
_PROVISIONED_THROUGHPUT_STORAGE_TYPES = (
    'hyperdisk-balanced',
    'hyperdisk-balanced-high-availability',
    'hyperdisk-throughput',
)

BENCHMARK_NAME = 'kubernetes_mysql_sysbench'
BENCHMARK_CONFIG = """
kubernetes_mysql_sysbench:
  description: >
      Run sysbench against MySQL on Kubernetes.
  container_registry: {}
  container_cluster:
    cloud: GCP
    type: Kubernetes
    vm_count: 1
    vm_spec:
      GCP:
        machine_type: e2-medium
      AWS:
        machine_type: m6i.large
      Azure:
        machine_type: Standard_D2s_v5
    nodepools:
      servers:
        vm_spec:
          GCP:
            machine_type: c4-highmem-16
            boot_disk_type: hyperdisk-balanced
          AWS:
            machine_type: c6i.4xlarge
            boot_disk_type: gp3
          Azure:
            machine_type: Standard_D16s_v5
            boot_disk_type: Premium_LRS
        vm_count: 1
      clients:
        vm_spec:
          GCP:
            machine_type: c4-standard-32
          AWS:
            machine_type: c6i.8xlarge
          Azure:
            machine_type: Standard_D32s_v5
        vm_count: 1
"""

_BenchmarkSpec = benchmark_spec.BenchmarkSpec


def _GetPassword() -> str:
  """Generates a password for the benchmark run."""
  return (FLAGS.run_uri or 'test_uri') + '_P3rfk1tbenchm4rker#'


def _ValidateStorageProvisioningFlags() -> None:
  """Validates provisioned IOPS and throughput flag values at runtime."""
  iops = _STORAGE_PROVISIONED_IOPS.value
  if iops is not None and iops < 1:
    raise errors.Config.InvalidValue(
        '--kubernetes_mysql_sysbench_storage_provisioned_iops must be >= 1, '
        f'got {iops!r}.'
    )
  throughput = _STORAGE_PROVISIONED_THROUGHPUT.value
  if throughput is not None and not _STORAGE_THROUGHPUT_REGEX.fullmatch(
      throughput
  ):
    raise errors.Config.InvalidValue(
        '--kubernetes_mysql_sysbench_storage_provisioned_throughput must be a '
        'positive integer in MiB/s with the Mi suffix (e.g., 2400Mi), got '
        f'{throughput!r}.'
    )


def _ValidateStorageProvisioningStorageType(storage_type: str) -> None:
  """Validates that storage_type supports configured provisioning flags."""
  if (
      _STORAGE_PROVISIONED_IOPS.value is not None
      and storage_type not in _PROVISIONED_IOPS_STORAGE_TYPES
  ):
    raise errors.Config.InvalidValue(
        '--kubernetes_mysql_sysbench_storage_provisioned_iops is only '
        f'supported for {_PROVISIONED_IOPS_STORAGE_TYPES}, got '
        f'storage_type={storage_type!r}.'
    )
  if (
      _STORAGE_PROVISIONED_THROUGHPUT.value
      and storage_type not in _PROVISIONED_THROUGHPUT_STORAGE_TYPES
  ):
    raise errors.Config.InvalidValue(
        '--kubernetes_mysql_sysbench_storage_provisioned_throughput is only '
        f'supported for {_PROVISIONED_THROUGHPUT_STORAGE_TYPES}, got '
        f'storage_type={storage_type!r}.'
    )


def CheckPrerequisites(benchmark_config):
  """Verifies that benchmark setup is correct."""
  thread_counts = list(FLAGS.sysbench_run_threads)
  if not thread_counts:
    raise errors.Setup.InvalidFlagConfigurationError(
        '--sysbench_run_threads must not be empty.'
    )
  if any(t <= 0 for t in thread_counts):
    raise errors.Setup.InvalidFlagConfigurationError(
        '--sysbench_run_threads must contain only positive integers, got '
        f'{thread_counts}.'
    )
  if len(set(thread_counts)) != len(thread_counts):
    raise errors.Setup.InvalidFlagConfigurationError(
        '--sysbench_run_threads must not contain duplicate values, got '
        f'{thread_counts}.'
    )
  _ValidateStorageProvisioningFlags()
  if (
      _STORAGE_PROVISIONED_IOPS.value is not None
      or _STORAGE_PROVISIONED_THROUGHPUT.value
  ):
    container_cluster = getattr(benchmark_config, 'container_cluster', None)
    cloud = getattr(container_cluster, 'cloud', None)
    if cloud is not None and cloud != 'GCP':
      raise errors.Config.InvalidValue(
          '--kubernetes_mysql_sysbench_storage_provisioned_iops and '
          '--kubernetes_mysql_sysbench_storage_provisioned_throughput are '
          f'supported only on GCP, got cloud={cloud!r}.'
      )
    nodepools = getattr(container_cluster, 'nodepools', None)
    server_nodepool = (
        nodepools.get('servers') if isinstance(nodepools, dict) else None
    )
    server_vm_spec = getattr(server_nodepool, 'vm_spec', None)
    boot_disk_type = getattr(server_vm_spec, 'boot_disk_type', None)
    if not isinstance(boot_disk_type, str) or not boot_disk_type:
      default_vm_spec = getattr(container_cluster, 'vm_spec', None)
      boot_disk_type = getattr(default_vm_spec, 'boot_disk_type', None)
    if isinstance(boot_disk_type, str) and boot_disk_type:
      _ValidateStorageProvisioningStorageType(boot_disk_type)
  sysbench_version = sysbench.SYSBENCH_VERSION.value
  if sysbench_version != sysbench.DEFAULT_RELEASE_TAG and (
      not FLAGS.static_container_image
      or FLAGS.kubernetes_mysql_sysbench_image == 'sysbench'
  ):
    raise errors.Setup.InvalidFlagConfigurationError(
        '--sysbench_version other than the default '
        f'{sysbench.DEFAULT_RELEASE_TAG} requires '
        '--static_container_image=True and a prebuilt '
        '--kubernetes_mysql_sysbench_image, because '
        'container_registry.GetOrBuild does not forward Docker --build-arg.'
    )


def GetConfig(user_config: dict[str, Any]) -> dict[str, Any]:
  """Load and return benchmark config spec."""
  if (
      FLAGS.kubernetes_mysql_sysbench_image == 'sysbench'
      and not FLAGS['static_container_image'].present
  ):
    FLAGS.static_container_image = False
    FLAGS['static_container_image'].present = True
  return configs.LoadConfig(BENCHMARK_CONFIG, user_config, BENCHMARK_NAME)


def _GenerateCertificates() -> tuple[str, str, str, str, str]:
  """Generates CA, server, and client certificates/keys encoded in base64."""
  with tempfile.TemporaryDirectory() as tmpdir:
    ca_key = os.path.join(tmpdir, 'ca-key.pem')
    ca_cert = os.path.join(tmpdir, 'ca.pem')
    server_key = os.path.join(tmpdir, 'server-key.pem')
    server_req = os.path.join(tmpdir, 'server-req.pem')
    server_cert = os.path.join(tmpdir, 'server-cert.pem')
    client_key = os.path.join(tmpdir, 'client-key.pem')
    client_req = os.path.join(tmpdir, 'client-req.pem')
    client_cert = os.path.join(tmpdir, 'client-cert.pem')

    cnf_path = os.path.join(tmpdir, 'openssl.cnf')
    ns = FLAGS.kubernetes_mysql_sysbench_namespace or 'default'
    with open(cnf_path, 'w') as f:
      f.write(
          '[req]\n'
          'distinguished_name=req_distinguished_name\n'
          '[req_distinguished_name]\n'
          '[v3_req]\n'
          'subjectAltName=@alt_names\n'
          '[alt_names]\n'
          'DNS.1 = mysql-0.mysql-svc.default.svc.cluster.local\n'
          f'DNS.2 = mysql-0.mysql-svc.{ns}.svc.cluster.local\n'
          '[ca_ext]\n'
          'basicConstraints = critical,CA:TRUE\n'
          'keyUsage = critical,keyCertSign,cRLSign\n'
      )

    # Generate CA key & cert
    subprocess.run(['openssl', 'genrsa', '-out', ca_key, '2048'], check=True)
    subprocess.run(
        [
            'openssl',
            'req',
            '-x509',
            '-new',
            '-nodes',
            '-key',
            ca_key,
            '-sha256',
            '-days',
            '3650',
            '-out',
            ca_cert,
            '-config',
            cnf_path,
            '-extensions',
            'ca_ext',
            '-subj',
            '/CN=sysbench-ca',
        ],
        check=True,
    )

    # Generate Server key & cert
    subprocess.run(
        ['openssl', 'genrsa', '-out', server_key, '2048'], check=True
    )
    subprocess.run(
        [
            'openssl',
            'req',
            '-new',
            '-key',
            server_key,
            '-out',
            server_req,
            '-config',
            cnf_path,
            '-reqexts',
            'v3_req',
            '-subj',
            f'/CN=mysql-0.mysql-svc.{ns}.svc.cluster.local',
        ],
        check=True,
    )
    subprocess.run(
        [
            'openssl',
            'x509',
            '-req',
            '-in',
            server_req,
            '-CA',
            ca_cert,
            '-CAkey',
            ca_key,
            '-CAcreateserial',
            '-days',
            '365',
            '-sha256',
            '-out',
            server_cert,
            '-extfile',
            cnf_path,
            '-extensions',
            'v3_req',
        ],
        check=True,
    )

    # Generate Client key & cert
    subprocess.run(
        ['openssl', 'genrsa', '-out', client_key, '2048'], check=True
    )
    subprocess.run(
        [
            'openssl',
            'req',
            '-new',
            '-key',
            client_key,
            '-out',
            client_req,
            '-config',
            cnf_path,
            '-subj',
            '/CN=sysbench-client',
        ],
        check=True,
    )
    subprocess.run(
        [
            'openssl',
            'x509',
            '-req',
            '-in',
            client_req,
            '-CA',
            ca_cert,
            '-CAkey',
            ca_key,
            '-CAcreateserial',
            '-days',
            '365',
            '-sha256',
            '-out',
            client_cert,
        ],
        check=True,
    )

    # Read files & base64 encode
    def _ReadB64(path: str) -> str:
      with open(path, 'rb') as f:
        return base64.b64encode(f.read()).decode('utf-8')

    return (
        _ReadB64(ca_cert),
        _ReadB64(client_cert),
        _ReadB64(client_key),
        _ReadB64(server_cert),
        _ReadB64(server_key),
    )


def _LogDebugInfo(
    ns: str,
    label_selector: str,
    resource_name: str | None = None,
    log_tail: int = 100,
) -> None:
  """Logs debug information for a Kubernetes failure."""
  if resource_name:
    describe_cmd = [
        'describe',
        resource_name,
        '-n',
        ns,
    ]
    stdout, _, _ = kubectl.RunKubectlCommand(
        describe_cmd, raise_on_failure=False
    )
    logging.error('%s description:\n%s', resource_name, stdout)

  pod_describe_cmd = [
      'describe',
      'pod',
      '-n',
      ns,
      '-l',
      label_selector,
  ]
  stdout, _, _ = kubectl.RunKubectlCommand(
      pod_describe_cmd, raise_on_failure=False
  )
  logging.error('Pod description:\n%s', stdout)

  logs_cmd = [
      'logs',
      '-n',
      ns,
      '-l',
      label_selector,
      f'--tail={log_tail}',
  ]
  stdout, _, _ = kubectl.RunKubectlCommand(logs_cmd, raise_on_failure=False)
  logging.error('Pod logs:\n%s', stdout)


def Prepare(bm_spec: _BenchmarkSpec) -> None:
  """Prepares a cluster to run the MySQL benchmark."""
  if bm_spec.container_registry and not FLAGS.static_container_image:
    bm_spec.container_registry.GetOrBuild(FLAGS.kubernetes_mysql_sysbench_image)
  # Apply MySQL manifests
  password = _GetPassword()
  ca_pem, client_cert_pem, client_key_pem, server_cert_pem, server_key_pem = (
      _GenerateCertificates()
  )

  # Determine cloud-specific storage class parameters
  cloud = bm_spec.container_cluster.CLOUD
  if cloud not in _CLOUD_TO_PROVISIONER:
    raise errors.Benchmarks.RunError(f'Unsupported cloud provider: {cloud}')
  _ValidateStorageProvisioningFlags()
  if (
      _STORAGE_PROVISIONED_IOPS.value is not None
      or _STORAGE_PROVISIONED_THROUGHPUT.value
  ) and cloud != 'GCP':
    raise errors.Config.InvalidValue(
        '--kubernetes_mysql_sysbench_storage_provisioned_iops and '
        '--kubernetes_mysql_sysbench_storage_provisioned_throughput are '
        f'supported only on GCP, got cloud={cloud!r}.'
    )

  cluster = bm_spec.container_cluster
  nodepool_name = 'servers' if 'servers' in cluster.nodepools else 'default'
  nodepool = cluster.nodepools.get(nodepool_name, cluster.default_nodepool)

  storage_provisioner = _CLOUD_TO_PROVISIONER[cloud]
  storage_type = nodepool.disk_type
  if not storage_type:
    raise errors.Benchmarks.RunError(
        f'Storage type (boot_disk_type) must be configured for cloud: {cloud}'
    )
  _ValidateStorageProvisioningStorageType(storage_type)

  kubernetes_commands.ApplyManifest(
      FLAGS.kubernetes_mysql_sysbench_template_path,
      ca_pem=ca_pem,
      client_cert_pem=client_cert_pem,
      client_key_pem=client_key_pem,
      server_cert_pem=server_cert_pem,
      server_key_pem=server_key_pem,
      k8s_namespace=FLAGS.kubernetes_mysql_sysbench_namespace,
      mysql_version=FLAGS.kubernetes_mysql_version,
      create_storage_class=True,
      storage_class='fast-storageclass',
      storage_provisioner=storage_provisioner,
      storage_type=storage_type,
      storage_size='500Gi',
      storage_provisioned_iops=_STORAGE_PROVISIONED_IOPS.value,
      storage_provisioned_throughput=_STORAGE_PROVISIONED_THROUGHPUT.value,
      mysql_db='sbtest',
      mysql_user='bench_user',
      mysql_password=password,
      tcp_fin_timeout=5,
  )
  try:
    kubernetes_commands.WaitForRollout(
        'statefulset/mysql',
        namespace=FLAGS.kubernetes_mysql_sysbench_namespace,
        timeout=1200,
    )
  except Exception as e:
    logging.error('MySQL pod failed to become ready: %s', e)
    ns = FLAGS.kubernetes_mysql_sysbench_namespace or 'default'
    _LogDebugInfo(
        ns=ns,
        label_selector='app=mysql-app',
        log_tail=100,
    )
    raise


def _QuoteOrNone(value: str | None) -> str | None:
  """Returns the shell-quoted value, or None if the value is unset."""
  return shlex.quote(value) if value else None


def _RunSysbenchJob(
    full_image: str,
    thread_count: int,
    manifest_job_name: str,
    skip_prepare: bool,
    use_legacy_ssl: bool,
) -> str:
  """Runs one sysbench Job to completion and returns its logs.

  Args:
    full_image: The sysbench container image to run.
    thread_count: The number of sysbench threads for this run.
    manifest_job_name: The name to give the Kubernetes Job.
    skip_prepare: Whether to skip the sysbench prepare step because the dataset
      is already loaded.
    use_legacy_ssl: Whether to pass sysbench 1.0.x SSL flags.

  Returns:
    The logs of the completed sysbench Job.

  Raises:
    errors.Benchmarks.RunError: If the Job is not created or fails.
  """
  created_resources = kubernetes_commands.ApplyManifest(
      'container/kubernetes_mysql_sysbench/kubernetes_sysbench_job.yaml.j2',
      k8s_namespace=FLAGS.kubernetes_mysql_sysbench_namespace,
      job_name=manifest_job_name,
      skip_prepare=skip_prepare,
      image=full_image,
      tables=FLAGS.sysbench_tables,
      table_size=FLAGS.sysbench_table_size,
      threads=thread_count,
      prepare_threads=min(FLAGS.sysbench_tables, 128),
      time=FLAGS.sysbench_run_seconds,
      mysql_db='sbtest',
      mysql_user='bench_user',
      mysql_password=_GetPassword(),
      use_legacy_ssl=use_legacy_ssl,
      db_ps_mode=_QuoteOrNone(_SYSBENCH_DB_PS_MODE.value),
      skip_trx=_SYSBENCH_SKIP_TRX.value,
      rand_type=_QuoteOrNone(_SYSBENCH_RAND_TYPE.value),
      mysql_ignore_errors=_QuoteOrNone(_SYSBENCH_MYSQL_IGNORE_ERRORS.value),
  )

  job_name = None
  for resource in created_resources:
    if 'job' in resource.split('/')[0]:
      job_name = resource.split('/')[1]
      break
  if not job_name:
    raise errors.Benchmarks.RunError(
        f'Could not find sysbench Job resource in: {created_resources}'
    )

  logging.info(
      'Waiting for sysbench Job %s (threads=%d) to complete...',
      job_name,
      thread_count,
  )
  try:
    condition = kubernetes_commands.WaitForResourceForMultiConditions(
        f'jobs/{job_name}',
        ['condition=Complete', 'condition=Failed'],
        namespace=FLAGS.kubernetes_mysql_sysbench_namespace,
        timeout=FLAGS.sysbench_run_seconds + _FOUR_HOURS_TIMEOUT,
    )
  except _SYSBENCH_JOB_WAIT_ERRORS:
    logging.exception('Sysbench job wait timed out or failed')
    ns = FLAGS.kubernetes_mysql_sysbench_namespace or 'default'
    _LogDebugInfo(
        ns=ns,
        label_selector=f'job-name={job_name}',
        resource_name=f'job/{job_name}',
        log_tail=500,
    )
    raise

  kubectl_args = ['logs', f'jobs/{job_name}']
  if FLAGS.kubernetes_mysql_sysbench_namespace:
    kubectl_args.append(
        f'--namespace={FLAGS.kubernetes_mysql_sysbench_namespace}'
    )
  logs, _, _ = kubectl.RunKubectlCommand(kubectl_args, raise_on_failure=False)
  if condition == 'condition=Failed':
    # Output full logs at debug level to avoid overwhelming standard logs
    logging.debug('Sysbench job failed full logs: %s', logs)
    # Output a truncated tail for quick error inspection
    logging.error('Sysbench job failed. Tail: %s', logs[-2000:])
    raise errors.Benchmarks.RunError(f"Sysbench job '{job_name}' failed.")

  logging.info('Sysbench job %s completed successfully.', job_name)
  return logs


def _GetRunMetadata(thread_count: int) -> dict[str, Any]:
  """Returns the sample metadata for a sysbench run at thread_count."""
  metadata = sysbench_benchmark.CreateMetadataFromFlags()
  metadata.update({
      'sysbench_threads': thread_count,
      'kubernetes_mysql_sysbench_image': FLAGS.kubernetes_mysql_sysbench_image,
      'kubernetes_mysql_version': FLAGS.kubernetes_mysql_version,
      'kubernetes_mysql_sysbench_namespace': (
          FLAGS.kubernetes_mysql_sysbench_namespace
      ),
      'kubernetes_mysql_sysbench_template_path': (
          FLAGS.kubernetes_mysql_sysbench_template_path
      ),
  })
  if _SYSBENCH_DB_PS_MODE.value:
    metadata['sysbench_ps_mode'] = _SYSBENCH_DB_PS_MODE.value
  if _SYSBENCH_SKIP_TRX.value:
    metadata['sysbench_skip_trx'] = True
  if _SYSBENCH_RAND_TYPE.value:
    metadata['sysbench_rand_type'] = _SYSBENCH_RAND_TYPE.value
  else:
    metadata.pop('sysbench_rand_type', None)
  if _SYSBENCH_MYSQL_IGNORE_ERRORS.value:
    metadata['sysbench_mysql_ignore_errors'] = (
        _SYSBENCH_MYSQL_IGNORE_ERRORS.value
    )
  if _STORAGE_PROVISIONED_IOPS.value is not None:
    metadata['storage_provisioned_iops'] = _STORAGE_PROVISIONED_IOPS.value
  if _STORAGE_PROVISIONED_THROUGHPUT.value:
    metadata['storage_provisioned_throughput'] = (
        _STORAGE_PROVISIONED_THROUGHPUT.value
    )
  sysbench_version = sysbench.SYSBENCH_VERSION.value
  if sysbench_version:
    metadata['sysbench_version'] = sysbench_version
  return metadata


def Run(bm_spec: _BenchmarkSpec) -> list[sample.Sample]:
  """Run the benchmark."""
  if bm_spec.container_registry and not FLAGS.static_container_image:
    full_image = bm_spec.container_registry.GetFullRegistryTag(
        FLAGS.kubernetes_mysql_sysbench_image
    )
  else:
    full_image = FLAGS.kubernetes_mysql_sysbench_image

  # Check if the specified sysbench version is legacy (1.0.x)
  sysbench_version = sysbench.SYSBENCH_VERSION.value
  use_legacy_ssl = not sysbench_version or sysbench_version.startswith('1.0')

  samples = []
  max_transactions: dict[str, sample.Sample] = {}
  thread_counts = list(FLAGS.sysbench_run_threads)
  is_multi_thread = len(thread_counts) > 1

  for i, thread_count in enumerate(thread_counts):
    logs = _RunSysbenchJob(
        full_image=full_image,
        thread_count=thread_count,
        manifest_job_name=(
            f'sysbench-t{thread_count}' if is_multi_thread else 'sysbench'
        ),
        skip_prepare=i > 0,
        use_legacy_ssl=use_legacy_ssl,
    )
    metadata = _GetRunMetadata(thread_count)
    current_transactions = sysbench.ParseSysbenchTransactions(logs, metadata)
    samples.extend(current_transactions)
    samples.extend(sysbench.ParseSysbenchLatency([logs], metadata))
    for item in current_transactions:
      current_max = max_transactions.get(item.metric)
      if not current_max or current_max.value < item.value:
        max_transactions[item.metric] = item

  if is_multi_thread:
    for item in max_transactions.values():
      max_metadata = copy.deepcopy(item.metadata)
      max_metadata['searched_thread_counts'] = thread_counts
      samples.append(
          sample.Sample(
              'max_' + item.metric,
              item.value,
              item.unit,
              metadata=max_metadata,
          )
      )

  return samples


def Cleanup(_: _BenchmarkSpec) -> None:
  pass
