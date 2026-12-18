# Copyright 2024 PerfKitBenchmarker Authors. All rights reserved.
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
"""Package for downloading DLRMv2 data and models."""

from collections.abc import Mapping
import dataclasses
import re
import shlex
from absl import flags
from perfkitbenchmarker import errors
from perfkitbenchmarker import regex_util
from perfkitbenchmarker import sample

_ENV_KEY_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')

# "_" is not allowed in some cloud object storage services.
PACKAGE_NAME = 'dlrm'
PREPROVISIONED_DATA = {
    'day_23_dense.npy': (
        '127dadd27ec933c4fc16223fc54609478891b7a51cf6f4de3781543c36f6fcc2'
    ),
    'day_23_labels.npy': (
        'b650f2fd015b8e45461e82ada9ff5eb6e31bb918ddf4968e42aef4f7f5040aad'
    ),
    'day_23_sparse_multi_hot.npz': (
        '6d2afc30d35c16e8b98f1ef0531dd620b6a0f32072b3a1d1b4eb1badb2ac3d70'
    ),
    'weights.zip': (
        '6fe76b56c15fef16903ff4f6837e01581c8b033709286945d7bb62bf3d9ec262'
    ),
}
DLRM_DATA = (
    'day_23_dense.npy',
    'day_23_labels.npy',
    'day_23_sparse_multi_hot.npz',
)
DLRM_DOWNLOAD_TIMEOUT = 3600
REFERENCE_ROC_AUC = 80.31

MLPERF_ROOT = 'mlcommons'
MODEL_PATH = f'{MLPERF_ROOT}/model-terabyte'
DATA_PATH = f'{MLPERF_ROOT}/data-terabyte'
TARGET = flags.DEFINE_enum(
    'dlrm_target', '99.9', ['99', '99.9'],
    'Target accuracy to achieve relative to reference implementation.')
_BATCH_SIZE = flags.DEFINE_integer(
    'dlrm_batch_size',
    400,
    'Inference batch size per worker instance (BATCH_SIZE).',
    lower_bound=1,
)
_CPUS_PER_INSTANCE = flags.DEFINE_integer(
    'dlrm_cpus_per_instance',
    None,
    'Number of CPUs per DLRM inference instance (CPUS_PER_INSTANCE). When '
    'unset, each benchmark uses its default.',
    lower_bound=1,
)
_CPUS_FOR_LOADGEN = flags.DEFINE_integer(
    'dlrm_cpus_for_loadgen',
    1,
    'Number of CPUs reserved for MLPerf LoadGen (CPUS_FOR_LOADGEN).',
    lower_bound=1,
)
_PROCESSES_PER_SOCKET = flags.DEFINE_integer(
    'dlrm_processes_per_socket',
    1,
    'Number of DLRM worker processes per CPU socket. Sets '
    'CPUS_PER_PROCESS = cpus_per_socket // dlrm_processes_per_socket.',
    lower_bound=1,
)
_PRIMITIVE_CACHE_CAPACITY = flags.DEFINE_integer(
    'dlrm_primitive_cache_capacity',
    None,
    'Optional primitive cache capacity override '
    '(DNNL_PRIMITIVE_CACHE_CAPACITY or ZENDNN_PRIMITIVE_CACHE_CAPACITY) '
    'passed at run time.',
    lower_bound=0,
)
_KMP_BLOCKTIME = flags.DEFINE_integer(
    'dlrm_kmp_blocktime',
    None,
    'Optional KMP_BLOCKTIME (ms) override passed at run time.',
    lower_bound=0,
)
SKIP_ACCURACY_CHECK = flags.DEFINE_boolean(
    'dlrm_skip_accuracy_check',
    False,
    'If True, skips the MLPerf accuracy verification pass before the '
    'performance run. Leave False for standard benchmark runs.',
)


@dataclasses.dataclass(frozen=True)
class RuntimeConfig:
  """Validated runtime configuration for a DLRMv2 inference run."""

  cpus_per_process: int
  cpus_per_instance: int
  cpus_for_loadgen: int
  batch_size: int
  processes_per_socket: int
  primitive_cache_capacity: int | None = None
  kmp_blocktime: int | None = None


def ResolveRuntimeConfig(
    cpus_per_socket: int, default_cpus_per_instance: int
) -> RuntimeConfig:
  """Resolves and validates DLRMv2 runtime parameters from flags.

  Args:
    cpus_per_socket: Physical cores per socket on the target VM.
    default_cpus_per_instance: Benchmark-specific default for
      `CPUS_PER_INSTANCE` when `--dlrm_cpus_per_instance` is unset.

  Returns:
    A validated `RuntimeConfig` instance.

  Raises:
    errors.Config.InvalidValue: If the requested topology parameters are not
      evenly divisible or leave no worker cores after reserving LoadGen CPUs.
  """
  processes_per_socket = _PROCESSES_PER_SOCKET.value
  if cpus_per_socket % processes_per_socket != 0:
    raise errors.Config.InvalidValue(
        f'dlrm_processes_per_socket ({processes_per_socket}) must divide '
        f'cpus_per_socket ({cpus_per_socket}).'
    )
  cpus_per_process = cpus_per_socket // processes_per_socket
  cpus_per_instance = (
      _CPUS_PER_INSTANCE.value
      if _CPUS_PER_INSTANCE.value is not None
      else default_cpus_per_instance
  )
  if cpus_per_process % cpus_per_instance != 0:
    raise errors.Config.InvalidValue(
        f'dlrm_cpus_per_instance ({cpus_per_instance}) must divide '
        f'cpus_per_process ({cpus_per_process}).'
    )
  cpus_for_loadgen = _CPUS_FOR_LOADGEN.value
  if cpus_for_loadgen >= cpus_per_process:
    raise errors.Config.InvalidValue(
        f'dlrm_cpus_for_loadgen ({cpus_for_loadgen}) must be less than '
        f'cpus_per_process ({cpus_per_process}).'
    )
  return RuntimeConfig(
      cpus_per_process=cpus_per_process,
      cpus_per_instance=cpus_per_instance,
      cpus_for_loadgen=cpus_for_loadgen,
      batch_size=_BATCH_SIZE.value,
      processes_per_socket=processes_per_socket,
      primitive_cache_capacity=_PRIMITIVE_CACHE_CAPACITY.value,
      kmp_blocktime=_KMP_BLOCKTIME.value,
  )


def BuildRuntimeMetadata(
    num_sockets: int,
    cpus_per_socket: int,
    runtime_cfg: RuntimeConfig,
    scenario: str,
) -> dict[str, str | int | float | bool]:
  """Builds common sample metadata for a DLRMv2 inference run.

  Args:
    num_sockets: Number of CPU sockets on the VM.
    cpus_per_socket: Physical cores per socket on the VM.
    runtime_cfg: Validated runtime configuration from `ResolveRuntimeConfig`.
    scenario: MLPerf scenario name (e.g. `'offline'` or `'server'`).

  Returns:
    Dictionary of flat sample metadata keys.
  """
  metadata: dict[str, str | int | float | bool] = {
      'scenario': scenario,
      'num_sockets': num_sockets,
      'cpus_per_socket': cpus_per_socket,
      'cpus_per_process': runtime_cfg.cpus_per_process,
      'processes_per_socket': runtime_cfg.processes_per_socket,
      'cpus_for_loadgen': runtime_cfg.cpus_for_loadgen,
      'batch_size': runtime_cfg.batch_size,
      'cpus_per_instance': runtime_cfg.cpus_per_instance,
      'accuracy_checked': not SKIP_ACCURACY_CHECK.value,
      'target': TARGET.value,
  }
  if runtime_cfg.primitive_cache_capacity is not None:
    metadata['primitive_cache_capacity'] = runtime_cfg.primitive_cache_capacity
  if runtime_cfg.kmp_blocktime is not None:
    metadata['kmp_blocktime'] = runtime_cfg.kmp_blocktime
  return metadata


def BuildRuntimeEnv(
    num_sockets: int,
    cpus_per_socket: int,
    runtime_cfg: RuntimeConfig,
    cache_env_var: str,
) -> dict[str, int]:
  """Builds the runtime environment variable mapping for a DLRMv2 run.

  Args:
    num_sockets: Number of CPU sockets on the VM.
    cpus_per_socket: Physical cores per socket on the VM.
    runtime_cfg: Validated runtime configuration from `ResolveRuntimeConfig`.
    cache_env_var: Environment variable name for `primitive_cache_capacity`
      (e.g. `'DNNL_PRIMITIVE_CACHE_CAPACITY'` or
      `'ZENDNN_PRIMITIVE_CACHE_CAPACITY'`).

  Returns:
    Ordered mapping of environment variable names to integer values.
  """
  env = {
      'NUM_SOCKETS': num_sockets,
      'CPUS_PER_SOCKET': cpus_per_socket,
      'CPUS_PER_PROCESS': runtime_cfg.cpus_per_process,
      'CPUS_PER_INSTANCE': runtime_cfg.cpus_per_instance,
      'CPUS_FOR_LOADGEN': runtime_cfg.cpus_for_loadgen,
      'BATCH_SIZE': runtime_cfg.batch_size,
  }
  if runtime_cfg.primitive_cache_capacity is not None:
    env[cache_env_var] = runtime_cfg.primitive_cache_capacity
  if runtime_cfg.kmp_blocktime is not None:
    env['KMP_BLOCKTIME'] = runtime_cfg.kmp_blocktime
  return env


def BuildDockerEnvArgs(env: Mapping[str, int]) -> str:
  """Formats validated environment variables as `-e KEY=VALUE` docker flags.

  Args:
    env: Mapping of environment variable names to integer values.

  Returns:
    Space-separated `-e KEY=VALUE` arguments for `docker exec`.

  Raises:
    ValueError: If any key in `env` is not a valid shell identifier.
  """
  env_parts = []
  for key, value in env.items():
    if not _ENV_KEY_RE.fullmatch(key):
      raise ValueError(f'Invalid environment variable name: {key!r}')
    env_parts.append(f'-e {shlex.quote(f"{key}={value}")}')
  return ' '.join(env_parts)


def BuildShellExports(env: Mapping[str, int]) -> str:
  """Formats validated environment variables as shell `export` statements.

  Args:
    env: Mapping of environment variable names to integer values.

  Returns:
    Semicolon-terminated `export KEY=VALUE;` statements.

  Raises:
    ValueError: If any key in `env` is not a valid shell identifier.
  """
  export_parts = []
  for key, value in env.items():
    if not _ENV_KEY_RE.fullmatch(key):
      raise ValueError(f'Invalid environment variable name: {key!r}')
    export_parts.append(f'export {shlex.quote(f"{key}={value}")};')
  return ' '.join(export_parts)


def PrepareRunEnvAndMetadata(
    vm,
    default_cpus_per_instance: int,
    scenario: str,
    cache_env_var: str,
) -> tuple[dict[str, int], dict[str, str | int | float | bool]]:
  """Resolves runtime config and builds `(env, metadata)` for a DLRMv2 run.

  Args:
    vm: Target Linux VM whose CPU topology is queried via `CheckLsCpu()`.
    default_cpus_per_instance: Benchmark-specific default for
      `CPUS_PER_INSTANCE` when `--dlrm_cpus_per_instance` is unset.
    scenario: MLPerf scenario name (e.g. `'offline'` or `'server'`).
    cache_env_var: Environment variable name for `primitive_cache_capacity`
      (e.g. `'DNNL_PRIMITIVE_CACHE_CAPACITY'` or
      `'ZENDNN_PRIMITIVE_CACHE_CAPACITY'`).

  Returns:
    A `(env, metadata)` tuple where `env` maps runtime environment variables to
    integer values and `metadata` holds common flat `Sample.metadata` entries.
  """
  lscpu = vm.CheckLsCpu()
  num_sockets = lscpu.socket_count
  cpus_per_socket = lscpu.cores_per_socket
  runtime_cfg = ResolveRuntimeConfig(cpus_per_socket, default_cpus_per_instance)
  env = BuildRuntimeEnv(
      num_sockets, cpus_per_socket, runtime_cfg, cache_env_var=cache_env_var
  )
  metadata = BuildRuntimeMetadata(
      num_sockets, cpus_per_socket, runtime_cfg, scenario
  )
  return env, metadata


def Install(vm):
  """Download and configure the dlrm data on the VM."""
  vm.InstallPackages('unzip')
  vm.RemoteCommand(f'mkdir -p {DATA_PATH}')
  vm.InstallPreprovisionedPackageData(
      PACKAGE_NAME, DLRM_DATA, DATA_PATH, DLRM_DOWNLOAD_TIMEOUT
  )
  vm.InstallPreprovisionedPackageData(
      PACKAGE_NAME, ['weights.zip'], MLPERF_ROOT, DLRM_DOWNLOAD_TIMEOUT
  )
  vm.RemoteCommand(
      f'cd {MLPERF_ROOT}; unzip weights.zip -d .; '
      'mv model_weights model-terabyte'
  )


def CheckAccuracy(output, target='99.9'):
  """Check if reach target accuracy."""
  roc_auc = regex_util.ExtractFloat(
      r'roc_auc=(\d+\.\d+)%', output
  )
  if roc_auc / REFERENCE_ROC_AUC * 100 < float(target):
    raise ValueError(
        f'ROC_AUC is {roc_auc}%, '
        f'not reaching {target}% of target {REFERENCE_ROC_AUC}%.')


def ParseDlrmSummary(summary, metadata, scenario):
  """Parse MLPerf DLRM summary."""
  metadata['valid'] = 'Result is : VALID' in summary
  if not metadata['valid']:
    raise errors.Benchmarks.RunError(
        'Result is invalid. Please check the log for details.'
    )
  samples_per_sec_field = 'Samples per second: '
  if scenario == 'server':
    samples_per_sec_field = 'Completed samples per second    : '
  samples_per_sec = regex_util.ExtractFloat(
      samples_per_sec_field + f'({regex_util.FLOAT_REGEX})', summary
  )
  for percentile in ('50.00', '90.00', '95.00', '97.00', '99.00', '99.90'):
    latency = regex_util.ExtractFloat(
        percentile + r' percentile latency \(ns\)\s*: (\d+)', summary
    )
    metadata[f'p{percentile}'] = latency
  return [
      sample.Sample(
          'Samples per second', samples_per_sec, 'Samples/sec', metadata
      )
  ]
