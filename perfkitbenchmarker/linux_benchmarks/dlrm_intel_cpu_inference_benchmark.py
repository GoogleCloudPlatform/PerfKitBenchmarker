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
"""Run MLPerf Inference CPU benchmarks.

This benchmark measures the MLPerf inference performance of the CPU.
"""
import math
from typing import Any, Dict
from absl import flags
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import configs
from perfkitbenchmarker import data
from perfkitbenchmarker import errors
from perfkitbenchmarker.linux_packages import dlrm

FLAGS = flags.FLAGS

_BENCHMARK_SCENARIO = flags.DEFINE_enum(
    'dlrm_intel_cpu_benchmark_scenario',
    'offline',
    ['offline', 'server'],
    'The benchmark scenario to run. The default value is offline. The other'
    ' option is server.',
)

_SERVER_TARGET_QPS = flags.DEFINE_float(
    'dlrm_intel_cpu_server_target_qps',
    9750.0,
    'The Target QPS for the server scenario. The default value is 9750.0.',
    lower_bound=1.0,
)
_OFFLINE_TARGET_QPS = flags.DEFINE_float(
    'dlrm_intel_cpu_offline_target_qps',
    16000.0,
    'Target QPS for the offline scenario. Defaults to 16000.0 in PKB '
    '(overriding the upstream MLPerf user_default.conf default of 8600.0).',
    lower_bound=1.0,
)
_VERSION = flags.DEFINE_enum(
    'dlrm_intel_cpu_mlperf_version',
    '4.0',
    ['4.0', '3.1'],
    'Version of MLPerf Inference to use. 4.0 requires AMX.',
)

_DEFAULT_CPUS_PER_INSTANCE = 2


BENCHMARK_NAME = 'dlrm_intel_cpu_inference'
BENCHMARK_CONFIG = """
dlrm_intel_cpu_inference:
  description: Runs MLPerf Inference with DLRM reference implementation on CPU.
  vm_groups:
    default:
      vm_spec:
        GCP:
          machine_type: n4-highmem-80
          zone: us-central1-b
          boot_disk_size: 3000
        AWS:
          machine_type: m7i.48xlarge
          zone: us-east-1a
          boot_disk_size: 3000
        Azure:
          machine_type: Standard_E96s_v3
          zone: eastus
          boot_disk_size: 3000
  flags:
    disable_smt: True
    sar: True
"""
BENCHMARK_DATA = {
    'dlrm_int8.pt': (  # for intel dlrm inference only
        'c6a4580c396c5440d5e667cc6b9726735f583cfe37e48fce82e91c4e0ea0d4e5'
    ),
}


def GetConfig(user_config: Dict[str, Any]) -> Dict[str, Any]:
  """Loads and returns benchmark config.

  Args:
    user_config: user supplied configuration (flags and config file)

  Returns:
    loaded benchmark configuration
  """
  return configs.LoadConfig(BENCHMARK_CONFIG, user_config, BENCHMARK_NAME)


def _BuildDocker(vm):
  """Build dlrm docker image."""
  vm.RemoteCommand(
      'cd mlcommons/ && '
      'git clone https://github.com/mlcommons/'
      f'inference_results_v{_VERSION.value}.git'
  )
  cpus_per_socket = vm.CheckLsCpu().cores_per_socket
  number_cores = cpus_per_socket * vm.CheckLsCpu().socket_count
  if _VERSION.value == '4.0':
    vm.DownloadPreprovisionedData(
        dlrm.MODEL_PATH, 'dlrm', 'dlrm_int8.pt', dlrm.DLRM_DOWNLOAD_TIMEOUT
    )
    conda_licensing = (
        r'\/opt\/conda\/bin\/conda tos accept --override-channels --channel '
        r'https\:\/\/repo.anaconda.com\/pkgs\/main \&\& '
        r'\/opt\/conda\/bin\/conda tos accept --override-channels --channel '
        r'https\:\/\/repo.anaconda.com\/pkgs\/r'
    )
    # TODO(yuyanting) Consider checkin Dockerfile directly.
    vm.RemoteCommand(
        'cd mlcommons/inference_results_v4.0/closed/Intel/code/'
        f'dlrm-v2-{dlrm.TARGET.value}/pytorch-cpu-int8/docker && '
        'sed -i "s|docker build|docker build --network=host|g" '
        'build_dlrm-v2-99_int8_container.sh && '
        'sed -i "s|conda install -y -c intel|conda install -y -c '
        r'https\:\/\/software.repos.intel.com\/python\/conda\/|g" '
        'Dockerfile && '
        'sed -i "s|conda config --add channels intel|'
        'conda config --add channels '
        r'https\:\/\/software.repos.intel.com\/python\/conda\/|g" '
        'Dockerfile && '
        r'sed -i "s|\/opt\/conda\/bin\/conda install -y'
        r' python=\${PYTHON_VERSION}|'
        rf'{conda_licensing} \&\& '
        r'\/opt\/conda\/bin\/conda install -y python=\${PYTHON_VERSION} \&\& '
        # switch python version wipe out tos files
        rf'{conda_licensing}|g" Dockerfile && '
        'sed -i "s|Miniconda3-latest-Linux-x86_64.sh|'
        'Miniconda3-py39_25.9.1-3-Linux-x86_64.sh|g" Dockerfile && '
        'bash build_dlrm-v2-99_int8_container.sh'
    )
    vm.RemoteCommand(
        'cd mlcommons && docker run -td --privileged --net=host '
        '-v ./model-terabyte:/root/model '
        '-v ./data-terabyte:/root/data '
        '-e DATA_DIR=/root/data '
        '-e MODEL_DIR=/root/model '
        f'-e NUM_SOCKETS={vm.CheckLsCpu().socket_count} '
        f'-e CPUS_PER_SOCKET={cpus_per_socket} '
        f'-e CPUS_PER_PROCESS={cpus_per_socket} '
        f'-e number_cores={number_cores} '
        '-e CPUS_PER_INSTANCE=2 '
        '-e CPUS_FOR_LOADGEN=1 '
        '-e BATCH_SIZE=400 '
        '-e DNNL_MAX_CPU_ISA=AVX512_CORE_AMX '
        '--name=pkb-dlrm '
        'mlperf_inference_dlrm2:4.0'
    )
  elif _VERSION.value == '3.1':
    vm.DownloadPreprovisionedData(
        dlrm.MODEL_PATH, 'dlrm', 'dlrm_int8.pt.3.1', dlrm.DLRM_DOWNLOAD_TIMEOUT
    )
    vm.RemoteCommand(f'cd {dlrm.MODEL_PATH}; mv dlrm_int8.pt.3.1 dlrm_int8.pt')
    # Fix broken dependency
    # TODO(yuyanting): Consider make a patch for 4.0
    patch = 'dlrm_3.1.patch'
    vm.RemoteCopy(data.ResourcePath(patch))
    vm.RemoteCommand(
        'cd mlcommons/inference_results_v3.1/ && '
        f'git apply ~/{patch} && '
        'cd closed/Intel/code/dlrm-v2-99/pytorch-cpu-int8/docker/ && '
        'sed -i "s|Miniconda3-latest-Linux-x86_64.sh|'
        'Miniconda3-py39_25.9.1-3-Linux-x86_64.sh|g" Dockerfile && '
        'bash build_dlrm-v2-99_int8_container.sh'
    )
    vm.RemoteCommand(
        'cd mlcommons && docker run -td --privileged --net=host '
        '-v ./model-terabyte:/data/mlperf_data/dlrm_2/model/bf16 '
        '-v ./data-terabyte:/data/mlperf_data/dlrm_2/data_npy '
        '-e DATA_DIR=/data/mlperf_data/dlrm_2/data_npy '
        '-e MODEL_DIR=/data/mlperf_data/dlrm_2/model/bf16 '
        f'-e NUM_SOCKETS={vm.CheckLsCpu().socket_count} '
        f'-e CPUS_PER_SOCKET={cpus_per_socket} '
        f'-e CPUS_PER_PROCESS={cpus_per_socket} '
        f'-e number_cores={number_cores} '
        '-e CPUS_PER_INSTANCE=2 '
        '-e CPUS_FOR_LOADGEN=1 '
        '-e BATCH_SIZE=400 '
        '--name=pkb-dlrm '
        'mlperf_inference_dlrm2:3.1'
    )


def _ValidateTargetQps() -> None:
  """Ensures configured offline and server target QPS values are finite."""
  if not math.isfinite(_OFFLINE_TARGET_QPS.value):
    raise errors.Config.InvalidValue(
        f'dlrm_intel_cpu_offline_target_qps ({_OFFLINE_TARGET_QPS.value}) '
        'must be finite.'
    )
  if not math.isfinite(_SERVER_TARGET_QPS.value):
    raise errors.Config.InvalidValue(
        f'dlrm_intel_cpu_server_target_qps ({_SERVER_TARGET_QPS.value}) '
        'must be finite.'
    )


def Prepare(bm_spec: benchmark_spec.BenchmarkSpec) -> None:
  """Installs and sets up MLPerf Inference on the target vm.

  Args:
    bm_spec: The benchmark specification

  Raises:
    errors.Config.InvalidValue upon both GPUs and TPUs appear in the config
  """
  vm = bm_spec.vms[0]
  _ValidateTargetQps()
  dlrm.ResolveRuntimeConfig(
      vm.CheckLsCpu().cores_per_socket,  # pyrefly: ignore[missing-attribute]
      _DEFAULT_CPUS_PER_INSTANCE,
  )
  vm.Install('dlrm')
  vm.Install('docker')
  vm.RemoteCommand('sudo chmod 666 /var/run/docker.sock')
  _BuildDocker(vm)
  # The target qps is set with the assumption running on EMR hosts.
  # Increase to make sure we always generate enough load.
  vm.RemoteCommand(
      "docker exec pkb-dlrm bash -c 'cd"
      f' /opt/workdir/code/dlrm-v2-{dlrm.TARGET.value}/pytorch-cpu-int8; ln -s'
      ' $MODEL_DIR/dlrm_int8.pt dlrm_int8.pt; sed -i'
      ' "s/dlrm.Offline.target_qps = 8600.0/dlrm.Offline.target_qps ='
      ' 16000.0/g" user_default.conf; sed -i "s/dlrm.Server.target_qps ='
      f' 8200.0/dlrm.Server.target_qps = {_SERVER_TARGET_QPS.value}/g"'
      ' user_default.conf; '
      # run_local.sh depends on lscpu to find number of available cores, which
      # may break when cores are offline.
      # commenting out and setting number_cores explicitly as docker env.
      'sed -i "s/export/#export/g" run_local.sh\''
  )


def Run(bm_spec):
  """Runs DLRM inference intel implementation."""
  vm = bm_spec.vms[0]
  _ValidateTargetQps()
  lscpu = vm.CheckLsCpu()
  num_sockets = lscpu.socket_count
  cpus_per_socket = lscpu.cores_per_socket
  runtime_cfg = dlrm.ResolveRuntimeConfig(
      cpus_per_socket, _DEFAULT_CPUS_PER_INSTANCE
  )
  env = dlrm.BuildRuntimeEnv(
      num_sockets,
      cpus_per_socket,
      runtime_cfg,
      cache_env_var='DNNL_PRIMITIVE_CACHE_CAPACITY',
  )
  env['number_cores'] = num_sockets * cpus_per_socket
  docker_env = dlrm.BuildDockerEnvArgs(env)
  workdir = f'/opt/workdir/code/dlrm-v2-{dlrm.TARGET.value}/pytorch-cpu-int8'
  metadata = dlrm.BuildRuntimeMetadata(
      num_sockets, cpus_per_socket, runtime_cfg, _BENCHMARK_SCENARIO.value
  )
  metadata.update({
      'offline_target_qps': _OFFLINE_TARGET_QPS.value,
      'server_target_qps': _SERVER_TARGET_QPS.value,
      'version': _VERSION.value,
  })
  vm.RemoteCommand(
      f"docker exec pkb-dlrm bash -c 'cd {workdir}; "
      'sed -i -E '
      '"s/dlrm\\.Offline\\.target_qps = [^[:space:]]+/'
      f'dlrm.Offline.target_qps = {_OFFLINE_TARGET_QPS.value}/g; '
      's/dlrm\\.Server\\.target_qps = [^[:space:]]+/'
      f'dlrm.Server.target_qps = {_SERVER_TARGET_QPS.value}/g" '
      "user_default.conf'"
  )
  if not dlrm.SKIP_ACCURACY_CHECK.value:
    dlrm.CheckAccuracy(
        vm.RemoteCommand(
            f"docker exec {docker_env} pkb-dlrm bash -c 'cd {workdir};"
            f" bash run_main.sh {_BENCHMARK_SCENARIO.value} accuracy int8'"
        )[0],
        dlrm.TARGET.value,
    )
  summary_path = (
      f'output/pytorch-cpu/dlrm/{_BENCHMARK_SCENARIO.value.capitalize()}/'
      'performance/run_1/mlperf_log_summary.txt'
  )
  stdout, _ = vm.RemoteCommand(
      f'docker exec {docker_env} pkb-dlrm '
      'bash -c '
      f"'cd {workdir} && rm -f {summary_path} && "
      f'bash run_main.sh {_BENCHMARK_SCENARIO.value} int8 && '
      f"cat {summary_path}'"
  )
  return dlrm.ParseDlrmSummary(stdout, metadata, _BENCHMARK_SCENARIO.value)


def Cleanup(bm_spec):
  del bm_spec
