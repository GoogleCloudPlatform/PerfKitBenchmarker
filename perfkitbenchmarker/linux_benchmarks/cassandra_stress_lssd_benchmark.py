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

"""Cassandra stress benchmark on VMs with Local SSDs and FIO preconditioning.

This benchmark measures performance of Cassandra clusters backed by Local SSDs
using cassandra-stress, with parallel FIO preconditioning of server disks prior
to Cassandra configuration and preloading.
"""

from collections.abc import Mapping, Sequence
import logging
from typing import Any

from absl import flags
from perfkitbenchmarker import background_tasks
from perfkitbenchmarker import linux_virtual_machine
from perfkitbenchmarker.linux_benchmarks import cassandra_stress_benchmark as base_benchmark
from perfkitbenchmarker.linux_benchmarks import lssd_workloads_util
from perfkitbenchmarker.linux_packages import cassandra

FLAGS = flags.FLAGS

_PRELOAD_HEADROOM_PROBE_KEYS = 10_000
_PRELOAD_HEADROOM_PROBE_MAX_THREADS = 32

BENCHMARK_NAME = 'cassandra_stress_lssd'
BENCHMARK_CONFIG = """
cassandra_stress_lssd:
  description: >
    Benchmark Cassandra on Local SSDs using cassandra-stress with FIO
    preconditioning.
  vm_groups:
    workers:
      vm_spec:
        GCP:
          machine_type: z3-highmem-16-highlssd
          zone: us-central1-a
        Azure:
          machine_type: Standard_L16s_v3
          zone: eastus2
        AWS:
          machine_type: i4i.4xlarge
          zone: us-east-1a
      disk_spec:
        GCP:
          disk_type: local
          interface: NVME
          mount_point: /scratch
        Azure:
          disk_type: local
          num_striped_disks: 2
          mount_point: /scratch
        AWS:
          disk_type: local
          num_striped_disks: 1
          mount_point: /scratch
    client:
      vm_spec:
        GCP:
          machine_type: c4-standard-32
          zone: us-central1-a
        Azure:
          machine_type: Standard_D32s_v5
          zone: eastus2
        AWS:
          machine_type: m6i.8xlarge
          zone: us-east-1a
  flags:
    cassandra_stress_run_duration: 30m
    is_row_cache_enabled: false
    cassandra_replication_factor: 3
    cassandra_stress_consistency_level: LOCAL_QUORUM
    cassandra_client_zones: us-central1-a
    cassandra_server_zones: us-central1-a,us-central1-a,us-central1-a
    cassandra_stress_population_distribution: GAUSSIAN
    cassandra_yaml_template_path: cassandra/cassandra-lssd.yaml.j2
    db_machine_type: z3-highmem-16-highlssd
    disk_fs_type: ext4
    os_type: ubuntu2404
    openjdk_version: 17
    lssd_workload_precondition_disk: True
    cassandra_stress_publish_time_series: True
    cassandra_stress_publish_op_type_metrics: True
    iostat: True
    sar: False
"""


def GetConfig(user_config):
  """Returns the benchmark config, applying user and flag overrides."""
  return base_benchmark.GetConfig(
      user_config,
      benchmark_config=BENCHMARK_CONFIG,
      benchmark_name=BENCHMARK_NAME,
  )


def CheckPrerequisites(benchmark_config):
  """Verifies that required flags and template resources are present."""
  base_benchmark.CheckPrerequisites(benchmark_config)


def _VerifyEstimatedPreloadDiskHeadroom(
    cassandra_vms: Sequence[linux_virtual_machine.BaseLinuxVirtualMachine],
    client_vms: Sequence[linux_virtual_machine.BaseLinuxVirtualMachine],
    metadata: Mapping[str, Any],
    target_occupancy_percent: float | None = None,
) -> None:
  """Probes row size with a small load and fails fast if full load won't fit."""
  if (
      not base_benchmark.CASSANDRA_CREATE_SNAPSHOT.value
      and target_occupancy_percent is None
  ) or FLAGS.cassandra_stress_command == base_benchmark.USER_COMMAND:
    return
  num_preload_keys = metadata['num_preload_keys']
  if num_preload_keys <= _PRELOAD_HEADROOM_PROBE_KEYS:
    return
  probe_metadata = dict(metadata)
  probe_metadata['num_preload_keys'] = _PRELOAD_HEADROOM_PROBE_KEYS
  probe_metadata['population_size'] = _PRELOAD_HEADROOM_PROBE_KEYS
  probe_metadata['num_cassandra_stress_preload_threads'] = min(
      int(metadata['num_cassandra_stress_preload_threads']),
      _PRELOAD_HEADROOM_PROBE_MAX_THREADS,
  )
  logging.info(
      'Probing disk headroom with %d sample keys before %d-key preload.',
      _PRELOAD_HEADROOM_PROBE_KEYS,
      num_preload_keys,
  )
  base_benchmark.RunCassandraStressOnClient(
      client_vms[0],
      0,
      1,
      cassandra_vms,
      base_benchmark.GetPreloadCommand(),
      probe_metadata,
      is_preload=True,
      cassandra_stress_run_duration=None,
  )
  background_tasks.RunThreaded(cassandra.FlushKeyspace, cassandra_vms)
  scale = num_preload_keys / _PRELOAD_HEADROOM_PROBE_KEYS
  for vm in cassandra_vms:
    sample_dataset_bytes, used_bytes, avail_bytes = (
        cassandra.MeasureKeyspaceAndDiskUsage(vm)
    )
    if sample_dataset_bytes <= 0:
      logging.warning(
          'Skipping pre-preload disk headroom estimate on %s because sample'
          ' flush reported %d bytes.',
          vm.name,
          sample_dataset_bytes,
      )
      continue
    estimated_dataset_bytes = int(sample_dataset_bytes * scale)
    usable_bytes = used_bytes + avail_bytes
    projected_pre_pad_used = (
        max(0, used_bytes - sample_dataset_bytes) + estimated_dataset_bytes
    )
    cassandra.ValidateDiskHeadroom(
        vm,
        dataset_bytes=estimated_dataset_bytes,
        used_bytes=projected_pre_pad_used,
        usable_bytes=usable_bytes,
        compaction_strategy=base_benchmark.CASSANDRA_COMPACTION_STRATEGY.value,
        include_snapshot=base_benchmark.CASSANDRA_CREATE_SNAPSHOT.value,
        target_occupancy_percent=target_occupancy_percent,
        is_estimate=True,
    )


def _VerifyPostPreloadDiskHeadroom(
    cassandra_vms: Sequence[linux_virtual_machine.BaseLinuxVirtualMachine],
    target_occupancy_percent: float | None = None,
) -> None:
  """Verifies exact preloaded dataset + pad + headroom fits before FIO pad."""
  if (
      not base_benchmark.CASSANDRA_CREATE_SNAPSHOT.value
      and target_occupancy_percent is None
  ) or FLAGS.cassandra_stress_command == base_benchmark.USER_COMMAND:
    return
  for vm in cassandra_vms:
    dataset_bytes, used_bytes, avail_bytes = (
        cassandra.MeasureKeyspaceAndDiskUsage(vm)
    )
    cassandra.ValidateDiskHeadroom(
        vm,
        dataset_bytes=dataset_bytes,
        used_bytes=used_bytes,
        usable_bytes=used_bytes + avail_bytes,
        compaction_strategy=base_benchmark.CASSANDRA_COMPACTION_STRATEGY.value,
        include_snapshot=base_benchmark.CASSANDRA_CREATE_SNAPSHOT.value,
        target_occupancy_percent=target_occupancy_percent,
        is_estimate=False,
    )


def _CreateSnapshotsIfEnabled(
    cassandra_vms: Sequence[linux_virtual_machine.BaseLinuxVirtualMachine],
) -> None:
  """Captures clean post-preload snapshots across `cassandra_vms` if enabled."""
  if base_benchmark.CASSANDRA_CREATE_SNAPSHOT.value:
    # Snapshot SSTables are hardlinks whose disk space is not reclaimed by
    # compaction during subsequent `Run()` trials; `CreateSnapshot` verifies
    # sufficient free space headroom for the active compaction strategy.
    logging.info(
        'Capturing clean post-preload snapshot across %d Cassandra server VMs.',
        len(cassandra_vms),
    )
    background_tasks.RunThreaded(
        lambda vm: cassandra.CreateSnapshot(
            vm,
            compaction_strategy=(
                base_benchmark.CASSANDRA_COMPACTION_STRATEGY.value
            ),
        ),
        cassandra_vms,
    )


def Prepare(benchmark_spec):
  """Preconditions server Local SSDs, installs Cassandra, and loads keys.

  Local SSDs on Cassandra server VMs are preconditioned with FIO and
  reformatted before initializing the Cassandra cluster so that
  `cassandra.Configure` creates the data directory on the final filesystem.
  When `--lssd_occupancy_target_percent` is set, an occupancy pad file is
  written after preload, compaction, and disk-headroom verification settle
  (and before any clean snapshot is captured).

  Args:
    benchmark_spec: The benchmark specification.
  """
  cassandra_vms, _ = base_benchmark.ParseVmGroups(benchmark_spec.vm_groups)
  lssd_workloads_util.PreconditionServerDisksIfEnabled(cassandra_vms)
  cassandra_vms, client_vms, metadata = base_benchmark.InitializeCluster(
      benchmark_spec
  )
  target_occupancy_percent = (
      lssd_workloads_util.LSSD_OCCUPANCY_TARGET_PERCENT.value
  )
  _VerifyEstimatedPreloadDiskHeadroom(
      cassandra_vms, client_vms, metadata, target_occupancy_percent
  )
  base_benchmark.PreloadAndWait(cassandra_vms, client_vms, metadata)
  _VerifyPostPreloadDiskHeadroom(cassandra_vms, target_occupancy_percent)
  lssd_workloads_util.FillServerDisksToOccupancyIfEnabled(cassandra_vms)
  _CreateSnapshotsIfEnabled(cassandra_vms)


def Run(benchmark_spec):
  """Runs cassandra-stress and returns collected samples."""
  samples = base_benchmark.Run(benchmark_spec)
  target_percent = lssd_workloads_util.LSSD_OCCUPANCY_TARGET_PERCENT.value
  if target_percent is not None:
    for s in samples:
      s.metadata['lssd_occupancy_target_percent'] = target_percent
  return samples


def Cleanup(benchmark_spec):
  """Stops Cassandra and cleans server data directories."""
  cassandra_vms, _ = base_benchmark.ParseVmGroups(benchmark_spec.vm_groups)
  base_benchmark.Cleanup(benchmark_spec)
  lssd_workloads_util.CleanOccupancyPadIfEnabled(cassandra_vms)
