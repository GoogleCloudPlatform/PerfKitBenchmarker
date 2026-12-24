# Copyright 2014 PerfKitBenchmarker Authors. All rights reserved.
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

"""Runs cassandra-stress on a cluster of Cassandra servers.

Cassandra is a distributed, open source, NoSQL database management system
Cassandra homepage: http://cassandra.apache.org
cassandra-stress tool page:
http://docs.datastax.com/en/cassandra/2.1/cassandra/tools/toolsCStress_t.html

We are using cassandra-stress to test the performance of the cassandra cluster
for different workloads at varied load. The benchmark is run in two phases:
1. Preload phase: The cassandra cluster is preloaded with a set of keys.
2. Run phase: The cassandra cluster is run with a specified workload. Workload
can be of type read only, write only or mixed read and write. The benchmark can
be configured to run the test multiple times by using --optimize_performance
flag. We update the load for each test by updating the number of threads to get
max op rate.
"""

import collections
from collections.abc import Callable, Mapping, Sequence
import copy
import dataclasses
import logging
import math
import os
import posixpath
import re
import time
from typing import Any, Dict, List, Optional, Union

from absl import flags
import immutabledict
from perfkitbenchmarker import background_tasks
from perfkitbenchmarker import configs
from perfkitbenchmarker import data
from perfkitbenchmarker import errors
from perfkitbenchmarker import linux_virtual_machine
from perfkitbenchmarker import regex_util
from perfkitbenchmarker import sample
from perfkitbenchmarker import units
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.linux_packages import cassandra

NUM_KEYS_PER_CORE = 2000000
# Adding wait between prefill and the test workload to give some time
# for the data to propagate and for the cluster to stabilize.
PROPAGATION_WAIT_TIME = 300
WAIT_BETWEEN_COMPACTION_TASKS_CHECK = 300

# cassandra-stress command
WRITE_COMMAND = 'write'
COUNTER_WRITE_COMMAND = 'counter_write'
USER_COMMAND = 'user'

READ_COMMAND = 'read'
COUNTER_READ_COMMAND = 'counter_read'
MIXED_COMMAND = 'mixed'
PRELOAD_REQUIRED = (READ_COMMAND, COUNTER_READ_COMMAND, MIXED_COMMAND)

# cassandra-stress command [options]
flags.DEFINE_enum(
    'cassandra_stress_command',
    WRITE_COMMAND,
    [
        WRITE_COMMAND,
        COUNTER_WRITE_COMMAND,
        USER_COMMAND,
        READ_COMMAND,
        COUNTER_READ_COMMAND,
        MIXED_COMMAND,
    ],
    'cassandra-stress command to use.',
)

flags.DEFINE_integer(
    'cassandra_stress_preload_num_keys',
    None,
    'Number of keys to preload into cassandra database. '
    'Read/counter_read/mixed modes require preloading '
    'cassandra database. If not set, the number of the keys '
    'preloaded will be the same as --num_keys for '
    'read/counter_read/mixed mode, the same as the number of '
    'loaders for write/counter_write/user mode.',
)

# Options for cassandra-stress
CASSANDRA_STRESS_NUM_KEYS = flags.DEFINE_integer(
    'cassandra_stress_num_keys',
    0,
    'Number of keys used in cassandra-stress tool across all loader vms. If'
    ' unset, this benchmark will use %s * NumCpusForBenchmark() on data nodes'
    ' as the value. Ignored if --cassandra_stress_run_duration is set.'
    % NUM_KEYS_PER_CORE,
)

flags.DEFINE_integer(
    'cassandra_stress_replication_factor', 3, 'Number of replicas.'
)

flags.DEFINE_enum(
    'cassandra_stress_consistency_level',
    'QUORUM',
    ['ONE', 'QUORUM', 'LOCAL_ONE', 'LOCAL_QUORUM', 'EACH_QUORUM', 'ALL', 'ANY'],
    'Set the consistency level to use during cassandra-stress.',
)

flags.DEFINE_integer(
    'cassandra_stress_retries',
    1000,
    'Number of retries when error encountered during stress.',
)

CASSANDRA_STRESS_PRELOAD_THREADS = flags.DEFINE_integer(
    'cassandra_stress_preload_thead_count',
    300,
    'Number of threads to use for preloading.',
)
CASSANDRA_STRESS_RUN_DURATION = flags.DEFINE_string(
    'cassandra_stress_run_duration',
    None,
    'Duration of the cassandra-stress. Use m, s and h as units. Overrides'
    ' --num_keys.',
)
IS_ROW_CACHE_ENABLED = flags.DEFINE_bool(
    'is_row_cache_enabled',
    False,
    'Enable row cache for the cassandra server.',
)

CASSANDRA_SERVER_ZONES = flags.DEFINE_list(
    'cassandra_server_zones',
    [],
    'zones to launch the cassandra servers in. ',
)

CASSANDRA_CLIENT_ZONES = flags.DEFINE_list(
    'cassandra_client_zones',
    [],
    'zones to launch the clients for the benchmark in. ',
)
CASSANDRA_CPU_UTILIZATION_LIMIT = flags.DEFINE_integer(
    'cassandra_cpu_utilization_limit',
    None,
    'Maximum cpu utilization percentage for the benchmark. ',
)
CASSANDRA_STRESS_MAX_RUNS = flags.DEFINE_integer(
    'cassandra_stress_max_runs',
    6,
    'Max Number of times to run cassandra-stress to optimize performance.',
)

CASSANDRA_REPLICATION_FACTOR = flags.DEFINE_integer(
    'cassandra_replication_factor', 3, 'Num of replicas.'
)
CASSANDRA_CONCURRENT_READS = flags.DEFINE_integer(
    'cassandra_concurrent_reads',
    32,
    'Concurrent read requests each server accepts.',
)
CASSANDRA_CONCURRENT_WRITES = flags.DEFINE_integer(
    'cassandra_concurrent_writes',
    None,
    'Concurrent write requests each server accepts. Suggested number is'
    ' Number of CPUs in the VM * 8',
)

CASSANDRA_STRESS_THREADS = flags.DEFINE_list(
    'cassandra_stress_threads',
    [],
    'The list of threads to use for cassandra-stress. ',
)
# Use "./cassandra-stress help -pop" to get more details.
# [dist=DIST(?)]: Seeds are selected from this distribution
#  EXP(min..max):
#      An exponential distribution over the range [min..max]
#  EXTREME(min..max,shape):
#      An extreme value (Weibull) distribution over the range [min..max]
#  QEXTREME(min..max,shape,quantas):
#      An extreme value, split into quantas, within which the chance of
#      selection is uniform
#  GAUSSIAN(min..max,stdvrng):
#      A gaussian/normal distribution, where mean=(min+max)/2, and stdev
#      is (mean-min)/stdvrng
#  GAUSSIAN(min..max,mean,stdev):
#      A gaussian/normal distribution, with explicitly defined mean and stdev
#  UNIFORM(min..max):
#      A uniform distribution over the range [min, max]
#  Preceding the name with ~ will invert the distribution,
#  e.g. ~EXP(1..10) will yield 10 most, instead of least, often.
flags.DEFINE_enum(
    'cassandra_stress_population_distribution',
    None,
    [
        'EXP',
        'EXTREME',
        'QEXTREME',
        'GAUSSIAN',
        'UNIFORM',
        '~EXP',
        '~EXTREME',
        '~QEXTREME',
        '~GAUSSIAN',
        '~UNIFORM',
    ],
    'The population distribution cassandra-stress uses. '
    'By default, each loader vm is given a range of keys '
    '[min, max], and loaders will read/insert keys sequentially '
    'from min to max.',
)

flags.DEFINE_integer(
    'cassandra_stress_population_size',
    None,
    'The size of the population across all clients. '
    'By default, the size of the population equals to '
    'max(num_keys,cassandra_stress_preload_num_keys).',
)

flags.DEFINE_list(
    'cassandra_stress_population_parameters',
    [],
    'Additional parameters to use with distribution. '
    'This benchmark will calculate min, max for each '
    'distribution. Some distributions need more parameters. '
    'See: "./cassandra-stress help -pop" for more details. '
    'Comma-separated list.',
)

# Options to use with cassandra-stress mixed mode, below flags only matter if
# --cassandra_stress_command=mixed.
flags.DEFINE_string(
    'cassandra_stress_mixed_ratio',
    'write=1,read=1',
    'Read/write ratio of cassandra-stress. Only valid if '
    '--cassandra_stress_command=mixed. By default, '
    '50% read and 50% write.',
)

# Options to use with cassandra-stress user mode, below flags only matter if
# --cassandra_stress_command=user.
# http://www.datastax.com/dev/blog/improved-cassandra-2-1-stress-tool-benchmark-any-schema
flags.DEFINE_string(
    'cassandra_stress_profile',
    '',
    'Path to cassandra-stress profile file. '
    'Only valid if --cassandra_stress_command=user.',
)
flags.DEFINE_string(
    'cassandra_stress_operations',
    'insert=1',
    'Specify what operations (inserts and/or queries) to '
    'run and the ratio of each operation. '
    'Only valid if --cassandra_stress_command=user.',
)

CASSANDRA_COMPACTION_STRATEGY = flags.DEFINE_enum(
    'cassandra_compaction_strategy',
    'SizeTieredCompactionStrategy',  # Cassandra default.
    [
        'SizeTieredCompactionStrategy',
        'LeveledCompactionStrategy',
        'UnifiedCompactionStrategy',
    ],
    'Compaction strategy to use for the cassandra server.',
)

CASSANDRA_CONCURRENT_COMPACTORS = flags.DEFINE_integer(
    'cassandra_concurrent_compactors',
    None,
    'Number of concurrent compactors to use for the cassandra server.',
)

CASSANDRA_COMPACTION_THROUGHPUT_MB = flags.DEFINE_integer(
    'cassandra_compaction_throughput_mb',
    None,
    'Compaction throughput in MB/sec to use for the cassandra server.',
)

CASSANDRA_RECONFIGURE_ON_RUN = flags.DEFINE_bool(
    'cassandra_reconfigure_on_run',
    False,
    'When True, re-renders cassandra.yaml and jvm-server.options, restarts'
    ' the Cassandra cluster, and applies nodetool compaction settings at'
    ' the start of Run() while preserving preloaded SSTables on disk.',
)

# Because Cassandra snapshots create hardlinks to preloaded SSTables, compaction
# during write-heavy `Run()` trials cannot reclaim the snapshotted blocks; the
# data disk must be at least 3x the preloaded dataset size (1x hardlinked
# snapshot + 1x compacted SSTables + 1x compaction headroom).
CASSANDRA_CREATE_SNAPSHOT = flags.DEFINE_bool(
    'cassandra_create_snapshot',
    False,
    'When True, captures a hardlink snapshot of preloaded keyspace1 SSTables'
    ' at the end of Prepare() (verifying >= 3x dataset disk capacity).'
    ' Subsequent Run() invocations with --cassandra_reconfigure_on_run=True'
    ' automatically restore that clean snapshot when present.',
)

CASSANDRA_STRESS_PUBLISH_TIME_SERIES = flags.DEFINE_bool(
    'cassandra_stress_publish_time_series',
    False,
    'When True, parses per-interval progress rows from the pulled'
    ' cassandra-stress result log and publishes client_*_time_series samples'
    ' (op rate, latency percentiles, and errors) grouped by operation type.',
)

CASSANDRA_STRESS_PUBLISH_OP_TYPE_METRICS = flags.DEFINE_bool(
    'cassandra_stress_publish_op_type_metrics',
    False,
    'When True, also publishes separate per-operation-type summary metrics'
    ' (e.g. "read latency 99th percentile", "write op rate") parsed from the'
    ' bracketed [READ: ..., WRITE: ...] suffix in cassandra-stress Results.',
)

FLAGS = flags.FLAGS

BENCHMARK_NAME = 'cassandra_stress'
BENCHMARK_CONFIG = """
cassandra_stress:
  description: Benchmark Cassandra using cassandra-stress
  vm_groups:
    workers:
      vm_spec:
        GCP:
          machine_type: c3-standard-4
          zone: us-central1-a
        Azure:
          machine_type: Standard_D4_v5
          zone: eastus2
        AWS:
          machine_type: m6i.xlarge
          zone: us-east-1
      disk_spec: *default_500_gb
    client:
      vm_spec:
        GCP:
          machine_type: c3-standard-4
          zone: us-central1-a
        Azure:
          machine_type: Standard_D4_v5
          zone: eastus2
        AWS:
          machine_type: m6i.xlarge
          zone: us-east-1
  flags:
    cassandra_stress_run_duration: 30m
    is_row_cache_enabled: false
    cassandra_replication_factor: 3
    cassandra_stress_consistency_level: LOCAL_QUORUM
    cassandra_client_zones: us-central1-a
    cassandra_server_zones: us-central1-a,us-central1-b,us-central1-c
    cassandra_stress_population_distribution: GAUSSIAN
    client_vm_machine_type: c3-standard-4
    db_machine_type: c3-standard-4
    db_disk_type: hypderdisk-balanced
    db_disk_size: 350
    openjdk_version: 17
    sar: True
"""

CASSANDRA_GROUP = 'workers'
CLIENT_GROUP = 'client'

SLEEP_BETWEEN_CHECK_IN_SECONDS = 5
TEMP_PROFILE_PATH = posixpath.join(vm_util.VM_TMP_DIR, 'profile.yaml')

# Results documentation:
# http://docs.datastax.com/en/cassandra/2.1/cassandra/tools/toolsCStressOutput_c.html
RESULTS_METRICS = (
    'op rate',  # Number of operations per second performed during the run.
    'partition rate',  # Number of partition operations per second performed
    # during the run.
    'row rate',  # Number of row operations per second performed during the run.
    'latency mean',  # Average latency in milliseconds for each operation during
    # that run.
    'latency median',  # Median latency in milliseconds for each operation
    # during that run.
    'latency 95th percentile',  # 95% of the time the latency was less than
    # the number displayed in the column.
    'latency 99th percentile',  # 99% of the time the latency was less than
    # the number displayed in the column.
    'latency 99.9th percentile',  # 99.9% of the time the latency was less than
    # the number displayed in the column.
    'latency max',  # Maximum latency in milliseconds.
    'total partitions',  # Number of partitions.
    'total errors',  # Number of errors.
    'total operation time',
)  # Total operation time.

# Metrics are aggregated between client vms.
AGGREGATED_METRICS = frozenset({
    'op rate',
    'partition rate',
    'row rate',
    'Total partitions',
    'Total errors',
})
# Maximum value will be chosen between client vms.
MAXIMUM_METRICS = frozenset({'latency max'})
_AGGREGATED_METRICS_LOWER = frozenset({m.lower() for m in AGGREGATED_METRICS})
# Maps cassandra-stress progress CSV column headers to (metric_suffix, unit).
_TIME_SERIES_COLUMNS: Mapping[str, tuple[str, str]] = (
    immutabledict.immutabledict({
        'op/s': ('op_rate', 'operations per second'),
        'mean': ('latency_mean', 'ms'),
        'med': ('latency_median', 'ms'),
        '.95': ('latency_p95', 'ms'),
        '.99': ('latency_p99', 'ms'),
        '.999': ('latency_p999', 'ms'),
        'max': ('latency_max', 'ms'),
        'errors': ('errors', ''),
    })
)
_OP_TYPE_ENTRY_RE = re.compile(
    r'([A-Za-z0-9_-]+)\s*:\s*(\d{1,3}(?:,\d{3})*(?:\.\d+)?|\d+(?:\.\d+)?)'
)
THREAD_INCREMENT_COUNT = 50
MAX_MEDIAN_LATENCY_MS = 20
MAX_ACCEPTED_COMPACTION_TIME = 30
STARTING_THREAD_COUNT = 1
SAR_CPU_UTILIZATION_INTERVAL = 10
OP_RATE_VARIANCE_THRESHOLD = 0.01


class CassandraCompactionNotCompletedError(Exception):
  """Exception for cassandra compaction not complete."""


def GetConfig(
    user_config,
    benchmark_config=BENCHMARK_CONFIG,
    benchmark_name=BENCHMARK_NAME,
):
  """Customize the config for the benchmark based on flags."""
  cloud = FLAGS.cloud
  config = configs.LoadConfig(benchmark_config, user_config, benchmark_name)
  ConfigureVmSpec(
      config,
      CLIENT_GROUP,
      'vm_spec',
      'machine_type',
      FLAGS.client_vm_machine_type,
  )
  ConfigureVmSpec(
      config,
      CASSANDRA_GROUP,
      'vm_spec',
      'machine_type',
      FLAGS.db_machine_type,
  )
  server_zones = FLAGS.cassandra_server_zones or config['flags'][
      'cassandra_server_zones'
  ].split(',')
  client_zones = FLAGS.cassandra_client_zones or config['flags'][
      'cassandra_client_zones'
  ].split(',')
  ConfigureVmZones(config, server_zones, CASSANDRA_GROUP, cloud)
  ConfigureVmZones(config, client_zones, CLIENT_GROUP, cloud)
  return config


def ConfigureVmSpec(config, group_name, spec_type, property_name, value):
  if value is None:
    return
  spec = config['vm_groups'][group_name][spec_type]
  for cloud_value in spec:
    config['vm_groups'][group_name][spec_type][cloud_value][
        property_name
    ] = value


def ConfigureVmZones(config, flag, group_name, cloud):
  for index, zone in enumerate(flag):
    if index == 0:
      config['vm_groups'][group_name]['vm_spec'][cloud]['zone'] = zone
      continue
    node = copy.deepcopy(config['vm_groups'][group_name])
    node['vm_spec'][cloud]['zone'] = zone
    config['vm_groups'][f'{group_name}_{index}'] = node


def CheckPrerequisites(benchmark_config):
  """Verifies that the required resources are present.

  Raises:
    perfkitbenchmarker.data.ResourceNotFound: On missing resource.
  """
  if not CASSANDRA_SERVER_ZONES.value:
    raise errors.Setup.InvalidFlagConfigurationError(
        'Specify zones for cassandra servers in cassandra_server_zones flag'
    )
  if not CASSANDRA_CLIENT_ZONES.value:
    raise errors.Setup.InvalidFlagConfigurationError(
        'Specify zones for cassandra clients in cassandra_client_zones flag'
    )
  cassandra.CheckPrerequisites()
  if FLAGS.cassandra_stress_command == USER_COMMAND:
    data.ResourcePath(FLAGS.cassandra_stress_profile)


def CheckMetadata(metadata):
  """Verify that metadata is valid.

  Args:
    metadata: dict. Contains metadata for this benchmark.
  """
  if metadata['command'] in PRELOAD_REQUIRED:
    if metadata['population_size'] > metadata['num_preload_keys']:
      raise errors.Benchmarks.PrepareException(
          'For %s modes, number of preloaded keys must be larger than or '
          'equal to population size.',
          PRELOAD_REQUIRED,
      )


def GenerateMetadataFromFlags(benchmark_spec, cassandra_vms, client_vms):
  """Generate metadata from command-line flags.

  Args:
    benchmark_spec: The benchmark specification. Contains all data that is
      required to run the benchmark.
    cassandra_vms: cassandra server vms.
    client_vms: cassandra client vms.

  Returns:
    dict. Contains metadata for this benchmark.
  """
  vm_dict = benchmark_spec.vm_groups
  metadata = {}
  if not CASSANDRA_STRESS_NUM_KEYS.value:
    metadata['num_keys'] = (
        NUM_KEYS_PER_CORE * vm_dict[CASSANDRA_GROUP][0].NumCpusForBenchmark()
    )
  else:
    metadata['num_keys'] = CASSANDRA_STRESS_NUM_KEYS.value

  if FLAGS['cassandra_stress_preload_num_keys'].present:
    metadata['num_preload_keys'] = FLAGS.cassandra_stress_preload_num_keys
  elif FLAGS.cassandra_stress_command in PRELOAD_REQUIRED:
    metadata['num_preload_keys'] = metadata['num_keys']
  else:
    metadata['num_preload_keys'] = len(vm_dict[CLIENT_GROUP])

  metadata.update({
      'concurrent_reads': FLAGS.cassandra_concurrent_reads,
      'concurrent_writes': _GetConcurrentWrites(cassandra_vms[0]),
      'num_data_nodes': len(cassandra_vms),
      'num_client_vms': len(client_vms),
      'num_cassandra_stress_preload_threads': (
          CASSANDRA_STRESS_PRELOAD_THREADS.value
      ),
      'command': FLAGS.cassandra_stress_command,
      'consistency_level': FLAGS.cassandra_stress_consistency_level,
      'retries': FLAGS.cassandra_stress_retries,
      'population_size': (
          FLAGS.cassandra_stress_population_size
          or max(metadata['num_keys'], metadata['num_preload_keys'])
      ),
      'population_dist': FLAGS.cassandra_stress_population_distribution,
      'population_parameters': ','.join(
          FLAGS.cassandra_stress_population_parameters
      ),
      'duration': CASSANDRA_STRESS_RUN_DURATION.value,
      'cassandra_concurrent_compactors': _GetConcurrentCompactors(
          cassandra_vms[0]
      ),
      'cassandra_compaction_throughput_mb': (
          CASSANDRA_COMPACTION_THROUGHPUT_MB.value
      ),
      'compaction_strategy': CASSANDRA_COMPACTION_STRATEGY.value,
      'is_row_cache_enabled': IS_ROW_CACHE_ENABLED.value,
  })
  if (
      FLAGS['cassandra_row_cache_size'].present
      or cassandra.CASSANDRA_ROW_CACHE_SIZE.value
      != cassandra.CASSANDRA_ROW_CACHE_SIZE.default
  ):
    metadata['row_cache_size'] = cassandra.CASSANDRA_ROW_CACHE_SIZE.value
  if (
      FLAGS['cassandra_key_cache_size'].present
      or cassandra.CASSANDRA_KEY_CACHE_SIZE.value
      != cassandra.CASSANDRA_KEY_CACHE_SIZE.default
  ):
    metadata['key_cache_size'] = cassandra.CASSANDRA_KEY_CACHE_SIZE.value
  if cassandra.CASSANDRA_DISK_ACCESS_MODE.value:
    metadata['disk_access_mode'] = cassandra.CASSANDRA_DISK_ACCESS_MODE.value
  if cassandra.CASSANDRA_JVM_HEAP_SIZE.value:
    metadata['jvm_heap_size'] = cassandra.CASSANDRA_JVM_HEAP_SIZE.value
  metadata['commitlog_sync'] = cassandra.CASSANDRA_COMMITLOG_SYNC.value
  if cassandra.CASSANDRA_COMMITLOG_SYNC.value == 'periodic':
    metadata['commitlog_sync_period'] = (
        cassandra.CASSANDRA_COMMITLOG_SYNC_PERIOD.value
    )
  elif cassandra.CASSANDRA_COMMITLOG_SYNC.value == 'group':
    metadata['commitlog_sync_group_window'] = (
        cassandra.CASSANDRA_COMMITLOG_SYNC_GROUP_WINDOW.value
    )
  metadata['trickle_fsync_interval'] = (
      cassandra.CASSANDRA_TRICKLE_FSYNC_INTERVAL.value
  )
  if CASSANDRA_RECONFIGURE_ON_RUN.value:
    metadata['reconfigure_on_run'] = True
  if CASSANDRA_CREATE_SNAPSHOT.value:
    metadata['create_snapshot'] = True

  if FLAGS.cassandra_stress_command == USER_COMMAND:
    metadata.update({
        'profile': FLAGS.cassandra_stress_profile,
        'operations': FLAGS.cassandra_stress_operations,
    })
  else:
    if FLAGS.cassandra_stress_command == MIXED_COMMAND:
      metadata['mixed_ratio'] = FLAGS.cassandra_stress_mixed_ratio
    metadata['replication_factor'] = FLAGS.cassandra_stress_replication_factor
  logging.info('Metadata: %s', metadata)
  return metadata


def GetPreloadCommand() -> str:
  """Returns the `cassandra-stress` command used to preload keys."""
  if (
      FLAGS.cassandra_stress_command == 'read'
      or FLAGS.cassandra_stress_command == 'mixed'
  ):
    return 'write'
  if FLAGS.cassandra_stress_command == 'counter_read':
    return 'counter_write'
  return FLAGS.cassandra_stress_command


def PreloadCassandraServer(cassandra_vms, client_vms, metadata):
  """Preload cassandra cluster if necessary.

  Args:
    cassandra_vms: cassandra server vms.
    client_vms: client vms that run cassandra-stress.
    metadata: dict. Contains metadata for this benchmark.
  """
  cassandra_stress_command = GetPreloadCommand()
  logging.info(
      'Preloading cassandra database with %s %s operations.',
      metadata['num_preload_keys'],
      cassandra_stress_command,
  )
  RunCassandraStressTestOnClients(
      cassandra_vms,
      client_vms,
      cassandra_stress_command,
      metadata,
      is_preload=True,
  )
  logging.info('Waiting %s for keyspace to propagate.', PROPAGATION_WAIT_TIME)
  time.sleep(PROPAGATION_WAIT_TIME)


def ParseVmGroups(vm_dict):
  cassandra_vms = []
  client_vms = []
  for key, value in vm_dict.items():
    if key.startswith(CASSANDRA_GROUP):
      cassandra_vms.append(value[0])
    elif key.startswith(CLIENT_GROUP):
      client_vms.append(value[0])
  return cassandra_vms, client_vms


def InitializeCluster(benchmark_spec):
  """Installs, configures, and starts Cassandra, then creates the keyspace.

  Args:
    benchmark_spec: The benchmark specification. Contains all data that is
      required to run the benchmark.

  Returns:
    Tuple of `(cassandra_vms, client_vms, metadata)`.
  """
  vm_dict = benchmark_spec.vm_groups
  cassandra_vms, client_vms = ParseVmGroups(vm_dict)
  logging.info('VM dictionary %s', vm_dict)

  logging.info('Authorizing client[0] permission to access all other vms.')
  client_vms[0].AuthenticateVm()

  logging.info('Preparing data files and Java on all vms.')
  background_tasks.RunThreaded(
      lambda vm: vm.Install('cassandra'), cassandra_vms
  )

  background_tasks.RunThreaded(
      lambda vm: vm.Install('cassandra_stress'), client_vms
  )
  # needed to run sar
  background_tasks.RunThreaded(
      lambda vm: vm.InstallPackages('sysstat'), cassandra_vms + client_vms
  )
  seed_vm = cassandra_vms[0]
  ConfigureCassandra(seed_vm, cassandra_vms)
  cassandra.StartCluster(seed_vm, cassandra_vms[1:])
  if FLAGS.cassandra_stress_command == USER_COMMAND:
    for vm in client_vms:
      vm.PushFile(FLAGS.cassandra_stress_profile, GetCassandraTempProfilePath())
  metadata = GenerateMetadataFromFlags(
      benchmark_spec, cassandra_vms, client_vms
  )
  if metadata['num_preload_keys']:
    CheckMetadata(metadata)
  cassandra.CreateKeyspace(
      seed_vm,
      replication_factor=FLAGS.cassandra_replication_factor,
      is_row_cache_enabled=IS_ROW_CACHE_ENABLED.value,
      compaction_strategy=CASSANDRA_COMPACTION_STRATEGY.value,
  )
  _ApplyCompactionSettings(cassandra_vms)
  return cassandra_vms, client_vms, metadata


def PreloadAndWait(cassandra_vms, client_vms, metadata) -> None:
  """Preloads Cassandra and waits for pending compaction tasks to finish."""
  PreloadCassandraServer(cassandra_vms, client_vms, metadata)
  WaitForCompactionTasks(cassandra_vms)


def Prepare(benchmark_spec):
  """Install Cassandra and Java on target vms.

  Args:
    benchmark_spec: The benchmark specification. Contains all data that is
      required to run the benchmark.
  """
  cassandra_vms, client_vms, metadata = InitializeCluster(benchmark_spec)
  PreloadAndWait(cassandra_vms, client_vms, metadata)


def _ApplyCompactionSettings(
    cassandra_vms: Sequence[linux_virtual_machine.BaseLinuxVirtualMachine],
) -> None:
  """Applies runtime compaction settings on all Cassandra server VMs."""
  for vm in cassandra_vms:
    cassandra.UpdateCassandraConcurrentCompactorCount(
        vm, _GetConcurrentCompactors(vm)
    )
    if CASSANDRA_COMPACTION_THROUGHPUT_MB.value is not None:
      cassandra.UpdateCassandraCompactionThroughput(
          vm, CASSANDRA_COMPACTION_THROUGHPUT_MB.value
      )


def _GetConcurrentCompactors(vm):
  if CASSANDRA_CONCURRENT_COMPACTORS.value:
    return CASSANDRA_CONCURRENT_COMPACTORS.value
  return vm.NumCpusForBenchmark(report_only_physical_cpus=True)


def _GetConcurrentWrites(vm):
  # https://cassandra.apache.org/doc/3.11/cassandra/configuration/cass_yaml_file.html#concurrent_reads
  if FLAGS.cassandra_concurrent_writes:
    return FLAGS.cassandra_concurrent_writes
  return 8 * vm.NumCpusForBenchmark(report_only_physical_cpus=True)


def _ResultFilePath(vm):
  return posixpath.join(vm_util.VM_TMP_DIR, vm.hostname + '.stress_results.txt')


def ConfigureCassandra(
    seed_vm: linux_virtual_machine.BaseLinuxVirtualMachine,
    cassandra_vms: Sequence[linux_virtual_machine.BaseLinuxVirtualMachine],
    configure_fn: (
        Callable[
            [
                linux_virtual_machine.BaseLinuxVirtualMachine,
                Sequence[linux_virtual_machine.BaseLinuxVirtualMachine],
                Mapping[str, Any] | None,
            ],
            None,
        ]
        | None
    ) = None,
) -> None:
  """Configure cassandra configuration files."""
  if configure_fn is None:
    configure_fn = cassandra.Configure
  configure_tasks = []

  for vm in cassandra_vms:
    # Cassandra concurrent reads and writes are explained here:
    # https://cassandra.apache.org/doc/3.11/cassandra/configuration/cass_yaml_file.html#concurrent_reads
    custom_cassandra_conf = {
        'concurrent_reads': FLAGS.cassandra_concurrent_reads,
        'concurrent_writes': _GetConcurrentWrites(vm),
    }
    configure_tasks.append((
        configure_fn,
        [vm, [seed_vm], custom_cassandra_conf],
        {},
    ))
  background_tasks.RunParallelThreads(configure_tasks, max_concurrency=10)


def ReconfigureClusterForRun(
    cassandra_vms: Sequence[linux_virtual_machine.BaseLinuxVirtualMachine],
) -> bool:
  """Restores any clean snapshot and updates server configs before Run().

  Args:
    cassandra_vms: Cassandra server VMs in the cluster.

  Returns:
    True if a clean snapshot was found and restored across `cassandra_vms`.
  """
  if not CASSANDRA_RECONFIGURE_ON_RUN.value:
    return False
  seed_vm = cassandra_vms[0]
  logging.info(
      'Reconfiguring Cassandra cluster for Run() across %d server VMs.',
      len(cassandra_vms),
  )
  background_tasks.RunThreaded(cassandra.StopAndWait, cassandra_vms)
  has_snapshots = background_tasks.RunThreaded(
      cassandra.HasSnapshot, cassandra_vms
  )
  if any(has_snapshots) and not all(has_snapshots):
    snapshot_by_vm = {
        vm.name: present for vm, present in zip(cassandra_vms, has_snapshots)
    }
    raise errors.VirtualMachine.VmStateError(
        'Inconsistent Cassandra snapshot state across server VMs:'
        f' {snapshot_by_vm}'
    )
  restored_snapshot = all(has_snapshots)
  if restored_snapshot:
    logging.info(
        'Restoring clean snapshot (%s) across %d Cassandra server VMs.',
        cassandra.CLEAN_SNAPSHOT_TAG,
        len(cassandra_vms),
    )
    background_tasks.RunThreaded(cassandra.RestoreSnapshot, cassandra_vms)
  ConfigureCassandra(seed_vm, cassandra_vms, configure_fn=cassandra.Reconfigure)
  cassandra.StartCluster(seed_vm, cassandra_vms[1:])
  _ApplyCompactionSettings(cassandra_vms)
  WaitForCompactionTasks(cassandra_vms)
  return restored_snapshot


@dataclasses.dataclass
class CassandraStressCommandSpec:
  """Spec for a cassandra-stress command."""

  client_vm: Any
  client_index: int
  total_clients: int
  cassandra_vms: List[Any]
  command: str
  metadata: Dict[str, Any]
  duration: Optional[str]
  consistency_level: str
  retries: int
  mixed_ratio: Optional[str]
  replication_factor: int
  compaction_strategy: str
  is_preload: bool = False


def GenerateCassandraStressCommand(
    spec: CassandraStressCommandSpec,
):
  """Generates a cassandra-stress command."""
  num_keys = (
      spec.metadata['num_keys']
      if not spec.is_preload
      else spec.metadata['num_preload_keys']
  )
  user_operations = spec.metadata.get('operations') or 'insert=1'
  population_size = spec.metadata['population_size'] or num_keys
  population_dist = spec.metadata['population_dist']
  population_parameters = spec.metadata['population_parameters']
  data_node_ips = [vm.internal_ip for vm in spec.cassandra_vms]
  thread_count = (
      spec.metadata['num_cassandra_stress_threads']
      if not spec.is_preload
      else spec.metadata['num_cassandra_stress_preload_threads']
  )
  command = spec.command
  if command == USER_COMMAND:
    command += r' profile={profile} ops\({ops}\)'.format(
        profile=GetCassandraTempProfilePath(), ops=user_operations
    )
    schema_option = ''
  else:
    if command == MIXED_COMMAND:
      command += rf' ratio\({spec.mixed_ratio}\)'
    schema_option = (
        r'-schema replication\(factor={replication_factor}\)'
        r' compaction\(strategy={compaction_strategy}\)'.format(
            replication_factor=spec.replication_factor,
            compaction_strategy=spec.compaction_strategy,
        )
    )
  operations_per_vm = int(math.ceil(float(num_keys) / spec.total_clients))
  population_per_vm = int(population_size / spec.total_clients)
  if num_keys % spec.total_clients:
    logging.warning(
        'Total number of operations rounded to %s '
        '(%s operations per client vm).',
        operations_per_vm * spec.total_clients,
        operations_per_vm,
    )
  # If there are multiple client VMs, distribute the population size among them.
  population_range = '%s..%s' % (
      spec.client_index * population_per_vm + 1,
      (spec.client_index + 1) * population_per_vm,
  )
  if population_parameters:
    population_params = '%s,%s' % (population_range, population_parameters)
  else:
    population_params = population_range
  if not spec.is_preload and population_dist:
    population_dist = r'-pop dist=%s\(%s\)' % (
        population_dist,
        population_params,
    )
  else:
    # always use sequential distribution for preload.
    population_dist = '-pop seq=%s' % population_params
  duration = ''
  num_keys_parameter = 'n={num_keys}'.format(num_keys=operations_per_vm)
  # Duration specificies how long to run the test. If it is set, we don't need
  # to specify the number of keys.
  # Preload needs number of keys and not duration to make cassandra-stress
  # writes all the keys before the test starts.
  if not spec.is_preload and spec.duration:
    duration = r'duration={duration}'.format(duration=spec.duration)
    num_keys_parameter = ''
  command_string = (
      f'sudo {cassandra.GetCassandraStressPath(spec.client_vm)} {command}'
      f' {duration} cl={spec.consistency_level} {num_keys_parameter} -node'
      f' {",".join(data_node_ips)} {schema_option} {population_dist} -log'
      f' file={GetResultFilePath(spec.client_vm)} -rate'
      f' threads={int(thread_count)} -errors retries={spec.retries}'
  )
  return command_string


def RunCassandraStressTestOnClients(
    cassandra_vms,
    client_vms,
    command,
    metadata,
    is_preload=False,
):
  """Start all loader nodes as Cassandra clients and run stress test."""
  logging.info('Executing the benchmark.')
  tasks = []
  for i in range(0, len(client_vms)):
    tasks.append((
        RunCassandraStressOnClient,
        [
            client_vms[i],
            i,
            len(client_vms),
            cassandra_vms,
            command,
            metadata,
            is_preload,
            CASSANDRA_STRESS_RUN_DURATION.value,
        ],
        {},
    ))
  if not is_preload:
    for vm in cassandra_vms + client_vms:
      tasks.append((
          CPUUtilizationReporting,
          [vm, CASSANDRA_STRESS_RUN_DURATION.value],
          {},
      ))
  background_tasks.RunParallelThreads(tasks, max_concurrency=10)
  # uptime reports load average for the last 1, 5 and 15 minutes. It is
  # important to get the average the moment test is done to avoid errors.
  background_tasks.RunThreaded(
      CpuLoadReporting,
      cassandra_vms,
  )


def RunCassandraStressOnClient(
    client_vm,
    client_index,
    total_clients,
    cassandra_vms,
    command,
    metadata,
    is_preload,
    cassandra_stress_run_duration,
):
  """Run Cassandra-stress test on a client node."""
  spec = CassandraStressCommandSpec(
      client_vm=client_vm,
      client_index=client_index,
      total_clients=total_clients,
      cassandra_vms=cassandra_vms,
      command=command,
      metadata=metadata,
      duration=cassandra_stress_run_duration,
      consistency_level=FLAGS.cassandra_stress_consistency_level,
      retries=FLAGS.cassandra_stress_retries,
      mixed_ratio=FLAGS.cassandra_stress_mixed_ratio,
      replication_factor=FLAGS.cassandra_replication_factor,
      is_preload=is_preload,
      compaction_strategy=CASSANDRA_COMPACTION_STRATEGY.value,
  )
  client_vm.RobustRemoteCommand(GenerateCassandraStressCommand(spec))


def CPUUtilizationReporting(vm, duration):
  # command : sar -u <interval> <count>
  # we are collection the data every SAR_CPU_UTILIZATION_INTERVAL seconds for
  # the duration of the test
  vm.RobustRemoteCommand(
      f'sar -u {SAR_CPU_UTILIZATION_INTERVAL}'
      f' {CalculateNumberOfSarRequestsFromDuration(duration, SAR_CPU_UTILIZATION_INTERVAL)}'
      f' > {GenerateCpuUtilizationFileName(vm)}'
  )


def ParseAverageCpuUtilization(output) -> float:
  """Parses the output of the sar command."""
  average_cpu_utilization = re.findall(
      r'^Average.*$', output, flags=re.MULTILINE
  )
  if not average_cpu_utilization:
    logging.error('No average cpu utilization found in sar output.')
    return 0
  per_process_cpu_utilization = re.sub(
      ' +', ' ', average_cpu_utilization[0]
  ).split(' ')
  # 7th element idle percentage, return 100 - idle percentage for utilization.
  return round(100.0 - float(per_process_cpu_utilization[7].strip()), 2)


def ParseMaxCpuUtilization(output) -> float:
  """Parses the output of the sar command to find the max cpu utilization."""
  max_cpu_utilization = 0.0
  for line in output.splitlines():
    if (
        line.startswith('Average')
        or line.startswith('Linux')
        or not line.strip()
    ):
      continue
    try:
      # Example line: 12:00:11 AM     all      0.00      0.00      0.00
      # 0.00      0.00    100.00
      parts = re.sub(' +', ' ', line.strip()).split(' ')
      if len(parts) > 7:
        idle_percentage = float(parts[7])
        cpu_utilization = 100.0 - idle_percentage
        if cpu_utilization > max_cpu_utilization:
          max_cpu_utilization = cpu_utilization
    except (ValueError, IndexError) as e:
      logging.warning('Could not parse sar output line "%s": %s', line, e)
  return round(max_cpu_utilization, 2)


def CalculateNumberOfSarRequestsFromDuration(duration, freq):
  """Calculates the number of sar requests.

  Args:
    duration: The duration of the test as a string (e.g., '10m', '300s').
    freq: The frequency of sar requests in seconds.

  Returns:
    The number of sar requests to send.
  """
  if duration is None:
    # If duration is not set, we don't need to send sar requests.
    return 0
  duration = duration.replace('m', 'min')  # In units, m is meter
  quantity = units.ParseExpression(duration)
  seconds = quantity.m_as(units.second)
  return int(seconds / freq)


def ParseResp(resp) -> dict[str, Union[float, int]]:
  """Parses response from Cassandra stress test.

  Args:
    resp: metric data to parse

  Returns:
    dict of all the metrics and their values
  """
  all_rows = resp.split('\n')
  metric_values = {}
  for row in all_rows:
    if row.strip() == 'Results:' or not row.strip():
      continue
    metric_details = _ParseResultRow(row)
    if metric_details:
      metric_name, metric_value = metric_details
      metric_values[metric_name] = metric_value
  return metric_values


def _ParseResultRow(row: str) -> tuple[str, float] | None:
  """Parses a single row of the result file."""
  try:
    metric_name = regex_util.ExtractGroup('(.*) :', row, 1).lower().strip()
  except regex_util.NoMatchError:
    logging.error('Metric name not found in row: %s', row)
    return None
  if metric_name not in RESULTS_METRICS:
    return None
  try:
    metric_data = regex_util.ExtractGroup(
        r'(.*) :\s*(\d{1,3}(,\d{3})*(\.\d+)*)', row, 2
    ).strip()
  except regex_util.NoMatchError:
    logging.error('Invalid value for %s: %s', metric_name, row)
    return None
  if metric_name == 'total operation time':
    operation_time_values = regex_util.ExtractGroup(
        r'(.*) :\s*(\d{2}:\d{2}:\d{2})', row, 2
    ).split(':')
    metric_value = (
        int(operation_time_values[0].strip()) * 3600
        + int(operation_time_values[1].strip()) * 60
        + int(operation_time_values[2].strip())
    )
  else:
    metric_value = float(metric_data.strip().replace(',', ''))
  return (metric_name, metric_value)


def ParseOpTypeResp(resp: str) -> dict[str, dict[str, float]]:
  """Parses per-operation-type breakdowns from cassandra-stress Results lines.

  For example, ``Op rate : 24,155 op/s [READ: 18,116 op/s, WRITE: 6,039 op/s]``
  yields ``{'read': {'op rate': 18116.0}, 'write': {'op rate': 6039.0}}``.

  Args:
    resp: Text containing the cassandra-stress Results summary block.

  Returns:
    Mapping of lowercase operation type to ``{metric_name: value}``.
  """
  by_op: dict[str, dict[str, float]] = collections.defaultdict(dict)
  for row in resp.splitlines():
    if '[' not in row or ']' not in row:
      continue
    try:
      metric_name = regex_util.ExtractGroup('(.*) :', row, 1).lower().strip()
    except regex_util.NoMatchError:
      continue
    if metric_name not in RESULTS_METRICS:
      continue
    bracket = row[row.index('[') + 1 : row.rindex(']')]
    for match in _OP_TYPE_ENTRY_RE.finditer(bracket):
      op_type = match.group(1).lower()
      val = float(match.group(2).replace(',', ''))
      by_op[op_type][metric_name] = val
  return dict(by_op)


def ParseTimeSeries(content: str) -> dict[str, dict[str, list[float]]]:
  """Parses per-interval progress rows from a cassandra-stress log file.

  Column indices are discovered from the ``type, total ops, op/s, ...`` header
  row so differences across Cassandra versions are handled safely. Parsing stops
  once the final ``Results:`` summary block begins.

  Args:
    content: Full text of a cassandra-stress log file.

  Returns:
    Mapping of lowercase operation type (e.g. ``'total'``, ``'read'``,
    ``'write'``) to column-name -> ordered list of floats, including ``'time'``.
  """
  col_index: dict[str, int] | None = None
  series: dict[str, dict[str, list[float]]] = {}
  for raw_line in content.splitlines():
    line = raw_line.strip()
    if not line:
      continue
    if line == 'Results:':
      break
    parts = [p.strip() for p in line.split(',')]
    if parts[0].lower() == 'type' and 'op/s' in parts and 'time' in parts:
      col_index = {name.lower(): idx for idx, name in enumerate(parts)}
      continue
    if col_index is None or 'time' not in col_index:
      continue
    time_idx = col_index['time']
    if len(parts) <= time_idx:
      continue
    try:
      elapsed = float(parts[time_idx])
    except ValueError:
      continue
    if not math.isfinite(elapsed):
      continue
    op_type = parts[0].lower()
    if not op_type:
      continue
    parsed_vals: dict[str, float] = {}
    valid_row = True
    for col_name in _TIME_SERIES_COLUMNS:
      idx = col_index.get(col_name)
      if idx is None or idx >= len(parts):
        continue
      raw_val = parts[idx].replace(',', '')
      try:
        val = float(raw_val)
      except ValueError:
        valid_row = False
        break
      parsed_vals[col_name] = val if math.isfinite(val) else 0.0
    if not valid_row:
      continue
    op_bucket = series.setdefault(op_type, collections.defaultdict(list))
    op_bucket['time'].append(elapsed)
    for col_name, val in parsed_vals.items():
      op_bucket[col_name].append(val)
  return {op: dict(cols) for op, cols in series.items()}


def _BuildTimeSeriesSamples(
    ts_by_op: Mapping[str, Mapping[str, Sequence[float]]],
    end_timestamp: float,
    client_index: int,
    metadata: Mapping[str, Any],
) -> list[sample.Sample]:
  """Converts parsed per-interval progress rows into PKB time-series Samples."""
  samples: list[sample.Sample] = []
  for op_type, cols in sorted(ts_by_op.items()):
    elapsed = list(cols.get('time', ()))
    if not elapsed:
      continue
    max_elapsed = elapsed[-1]
    timestamps = [round(end_timestamp - max_elapsed + t, 3) for t in elapsed]
    if len(elapsed) >= 2:
      diffs = sorted(
          b - a for a, b in zip(elapsed, elapsed[1:]) if b > a
      )
      interval = round(diffs[len(diffs) // 2], 3) if diffs else 1.0
    else:
      interval = 1.0
    ts_metadata = dict(metadata)
    ts_metadata['role'] = f'client_{client_index}'
    ts_metadata['op_type'] = op_type
    for col_name, (suffix, unit) in _TIME_SERIES_COLUMNS.items():
      values = list(cols.get(col_name, ()))
      if len(values) != len(timestamps):
        continue
      samples.append(
          sample.CreateTimeSeriesSample(
              values=values,
              timestamps=timestamps,
              metric=f'client_{op_type}_{suffix}_time_series',
              units=unit,
              interval=interval,
              additional_metadata=ts_metadata,
          )
      )
  return samples


def CollectResultFile(vm, results):
  """Collect result file on vm.

  Args:
    vm: The target vm.
    results: A dictionary of lists. Each list contains results of a field
      defined in RESULTS_METRICS collected from each client machines.
  """
  result_path = GetResultFilePath(vm)
  vm.PullFile(vm_util.GetTempDir(), result_path)
  resp, _ = vm.RemoteCommand('tail -n 20 ' + result_path)
  metrics = ParseResp(resp)
  logging.info('Metrics: %s', metrics)
  for metric in RESULTS_METRICS:
    if metric not in metrics:
      raise ValueError(f'Metric {metric} not found in result file.')
    value = metrics[metric]
    results[metric].append(value)


def _CollectExtraClientMetrics(
    client_vms,
    end_timestamp: float,
    metadata: Mapping[str, Any],
) -> list[sample.Sample]:
  """Reads pulled stress logs for per-op summaries and per-interval series."""
  publish_op_type = CASSANDRA_STRESS_PUBLISH_OP_TYPE_METRICS.value
  publish_ts = CASSANDRA_STRESS_PUBLISH_TIME_SERIES.value
  if not publish_op_type and not publish_ts:
    return []
  op_type_results: dict[tuple[str, str], list[float]] = (
      collections.defaultdict(list)
  )
  extra_samples: list[sample.Sample] = []
  for idx, vm in enumerate(client_vms):
    local_path = os.path.join(
        vm_util.GetTempDir(), posixpath.basename(GetResultFilePath(vm))
    )
    if not os.path.exists(local_path):
      logging.warning(
          'Pulled cassandra-stress log not found at %s; skipping extra'
          ' client metrics.',
          local_path,
      )
      continue
    with open(local_path, 'r', encoding='utf-8', errors='replace') as f:
      content = f.read()
    if publish_op_type:
      for op_type, op_metrics in ParseOpTypeResp(content).items():
        for metric_name, val in op_metrics.items():
          op_type_results[(op_type, metric_name)].append(val)
    if publish_ts:
      ts_by_op = ParseTimeSeries(content)
      extra_samples.extend(
          _BuildTimeSeriesSamples(ts_by_op, end_timestamp, idx, metadata)
      )
  summary_samples: list[sample.Sample] = []
  for (op_type, metric), values in sorted(op_type_results.items()):
    if metric in MAXIMUM_METRICS:
      value = max(values)
    else:
      value = math.fsum(values)
      if metric.lower() not in _AGGREGATED_METRICS_LOWER:
        value = value / len(values)
    summary_samples.append(
        sample.Sample(
            f'{op_type} {metric}', value, _MetricUnit(metric), metadata
        )
    )
  return summary_samples + extra_samples


def _MetricUnit(metric: str) -> str:
  if metric.startswith('latency'):
    return 'ms'
  if metric.endswith('rate'):
    return 'operations per second'
  if metric.lower() == 'total operation time':
    return 'seconds'
  return ''


def CollectResults(client_vms, metadata):
  """Collect and parse test results.

  Args:
    client_vms: client vms.
    metadata: dict. Contains metadata for this benchmark.

  Returns:
    A list of sample.Sample objects.
  """
  logging.info('Gathering results.')
  end_timestamp = time.time()
  raw_results = collections.defaultdict(list)
  args = [((vm, raw_results), {}) for vm in client_vms]
  background_tasks.RunThreaded(CollectResultFile, args)
  results = []
  for metric in RESULTS_METRICS:
    if metric in MAXIMUM_METRICS:
      value = max(raw_results[metric])
    else:
      value = math.fsum(raw_results[metric])
      if metric not in AGGREGATED_METRICS:
        value = value / len(client_vms)
    results.append(sample.Sample(metric, value, _MetricUnit(metric), metadata))
  results.extend(
      _CollectExtraClientMetrics(client_vms, end_timestamp, metadata)
  )
  return results


def CpuLoadReporting(vm):
  vm.RemoteCommand(f'uptime > {GenerateCpuLoadFileName(vm)}')


def GetCpuAverageLoad(cassandra_vms):
  cpu_loads = []
  for vm in cassandra_vms:
    stdout, _ = vm.RemoteCommand(f'cat {GenerateCpuLoadFileName(vm)}')
    cpu_loads.append(ParseUptimeOutput(stdout))
  return cpu_loads


def GenerateCpuUtilizationFileName(vm):
  return f'{vm_util.VM_TMP_DIR}/{vm.name}-cpu_utilization.log'


def GenerateCpuLoadFileName(vm):
  return f'{vm_util.VM_TMP_DIR}/{vm.name}-cpu_load.log'


def Run(benchmark_spec):
  """Run Cassandra on target vms.

  Args:
    benchmark_spec: The benchmark specification. Contains all data that is
      required to run the benchmark.

  Returns:
    A list of sample.Sample objects.
  """
  cassandra_vms, client_vms = ParseVmGroups(benchmark_spec.vm_groups)
  restored_snapshot = ReconfigureClusterForRun(cassandra_vms)
  metadata = GenerateMetadataFromFlags(
      benchmark_spec, cassandra_vms, client_vms
  )
  if restored_snapshot:
    metadata['restored_clean_snapshot'] = True
  metadata['cassandra_version'] = cassandra.GetCassandraVersion(
      benchmark_spec.vm_groups[CASSANDRA_GROUP][0]
  )
  threads = (
      [int(t) for t in CASSANDRA_STRESS_THREADS.value]
      if CASSANDRA_STRESS_THREADS.value
      else [1] + list(range(100, 1001, 100))
  )
  samples = RunCassandraStressOnFixedThreads(
      client_vms, cassandra_vms, metadata, threads
  )
  samples.append(GenerateMaxOpRateSample(samples))
  return samples


def GenerateMaxOpRateSample(samples):
  """Parse the max op rate from the thread run data."""
  max_op_rate = 0
  max_op_rate_metadata = None
  for s in samples:
    if s.metric == 'op rate':
      if max_op_rate < s.value:
        max_op_rate = s.value
        max_op_rate_metadata = s.metadata
  return sample.Sample(
      'max_op_rate',
      max_op_rate,
      'operations per second',
      max_op_rate_metadata,
  )


def RunCassandraStressOnFixedThreads(
    client_vms,
    cassandra_vms,
    metadata,
    client_threads_array,
):
  """Run the cassandra stress test max_allowed_runs times.

  Args:
    client_vms: client vms.
    cassandra_vms: cassandra server vms.
    metadata: dict. Contains metadata for this benchmark.
    client_threads_array: array of client threads to run the test with.

  Returns:
    A list of sample.Sample objects.
  """
  samples = []
  thread_data = {}
  op_rate_arr = []
  sorted_client_threads_array = sorted(client_threads_array)
  for i, threads in enumerate(sorted_client_threads_array):
    if threads in thread_data:
      logging.info('thread count %s already tested', threads)
      continue
    current_samples = RunCassandraStress(
        client_vms,
        cassandra_vms,
        metadata,
        threads,
        thread_data,
    )
    op_rate = GetOperationRate(current_samples)
    samples.extend(current_samples)
    if not op_rate_arr or (
        op_rate > op_rate_arr[-1] * (1 + OP_RATE_VARIANCE_THRESHOLD)
    ):
      op_rate_arr.append(op_rate)
      continue
    else:
      # if the op rate is not increasing, we are very close to th max op rate.
      # Check reduced thread count (average of the last two thread counts) to
      # see op rate behavior, let's say previous run was at 400, this run was
      # at 500. now we will test 450.
      reduced_thread_samples = RunCassandraStress(
          client_vms,
          cassandra_vms,
          metadata,
          (sorted_client_threads_array[i - 1] + threads) // 2,
          thread_data,
      )
      new_op_rate = GetOperationRate(reduced_thread_samples)
      samples.extend(reduced_thread_samples)
      op_rate_arr.extend([new_op_rate, op_rate])
      break
  thread_run_data_metadata = copy.deepcopy(metadata or {})
  thread_run_data_metadata['thread_data'] = thread_data
  samples.append(
      sample.Sample(
          'thread_run_data',
          -1,
          '',
          thread_run_data_metadata,
      )
  )
  return samples


def RunCassandraStress(
    client_vms,
    cassandra_vms,
    metadata,
    threads,
    thread_data,
):
  """Runs the cassandra-stress test with a specified number of threads."""
  cassandra.GetNodetoolStatus(cassandra_vms)
  current_metadata = copy.deepcopy(metadata)
  current_metadata['num_cassandra_stress_threads'] = threads
  logging.info('running thread count: %s', threads)
  RunCassandraStressTestOnClients(
      cassandra_vms,
      client_vms,
      FLAGS.cassandra_stress_command,
      immutabledict.immutabledict(current_metadata),
      is_preload=False,
  )
  current_samples = CollectResults(client_vms, current_metadata)

  cpu_utilization_avg, cpu_utilization_max = GetCpuUtilization(
      cassandra_vms, CASSANDRA_STRESS_RUN_DURATION.value
  )
  cpu_utilization_client_avg, cpu_utilization_client_max = GetCpuUtilization(
      client_vms, CASSANDRA_STRESS_RUN_DURATION.value
  )
  if cpu_utilization_client_avg:
    cpu_utilization_client_avg_mean = round(
        sum(cpu_utilization_client_avg) / len(cpu_utilization_client_avg), 2
    )
    if cpu_utilization_client_avg_mean > 70:
      raise errors.Benchmarks.RunError(
          'average client cpu utilization is high:'
          f' {cpu_utilization_client_avg_mean}'
      )

  op_rate = GetOperationRate(current_samples)
  cluster_avg = (
      round(sum(cpu_utilization_avg) / len(cpu_utilization_avg), 2)
      if cpu_utilization_avg
      else 0.0
  )
  cluster_max = (
      round(sum(cpu_utilization_max) / len(cpu_utilization_max), 2)
      if cpu_utilization_max
      else 0.0
  )
  thread_data[threads] = {
      'operation_rate': op_rate,
      'median_latency': GetMedianLatency(current_samples),
      'cpu_load_servers': ParseLoadAsPercentage(
          cassandra_vms, GetCpuAverageLoad(cassandra_vms)
      ),
      'cpu_utilization_avg_servers': cpu_utilization_avg,
      'cpu_utilization_max_servers': cpu_utilization_max,
      'cpu_utilization_cluster_avg': cluster_avg,
      'cpu_utilization_cluster_max': cluster_max,
      'cpu_utilization_client_avg': cpu_utilization_client_avg,
      'cpu_utilization_client_max': cpu_utilization_client_max,
  }
  for s in current_samples:
    s.metadata.update(thread_data[threads])
  logging.info(
      'details for thread count %s are %s',
      threads,
      thread_data[threads],
  )
  LogMemoryUsage(cassandra_vms)
  WaitForCompactionTasks(cassandra_vms)
  return current_samples


@vm_util.Retry(
    max_retries=40,
    retryable_exceptions=(CassandraCompactionNotCompletedError,),
    poll_interval=WAIT_BETWEEN_COMPACTION_TASKS_CHECK,
    timeout=-1,
)
def WaitForCompactionTasks(cassandra_vms):
  """Waits for cassandra's pending compaction tasks to be completed."""
  pending_compaction_tasks = cassandra.GetPendingTaskCountFromCompactionStats(
      cassandra_vms
  )
  max_pending_compaction_tasks = max(pending_compaction_tasks)
  logging.info(
      'Remaining compaction tasks: %s',
      max_pending_compaction_tasks,
  )
  if max_pending_compaction_tasks > 0:
    raise CassandraCompactionNotCompletedError(
        f'{max_pending_compaction_tasks} compaction tasks not completed,'
        f' waiting for {WAIT_BETWEEN_COMPACTION_TASKS_CHECK} seconds'
    )


def ParseLoadAsPercentage(cassandra_vms, cpu_load):
  return [
      round(cpu_load[i] / cassandra_vms[i].num_cpus * 100, 2)
      for i in range(len(cassandra_vms))
  ]


def LogMemoryUsage(cassandra_vms):
  """Logs memory usage of cassandra nodes."""
  # Trackig disk and memory usage for auditing and debugging purposes.
  for vm in cassandra_vms:
    vm.RemoteCommand('df -H')
    vm.RemoteCommand('free -h')


def GetCpuUtilization(vms, run_duration) -> tuple[list[float], list[float]]:
  """Get cpu utilization during the test from sar output."""
  cpu_utilization_avg = []
  cpu_utilization_max = []
  if (
      CalculateNumberOfSarRequestsFromDuration(
          run_duration, SAR_CPU_UTILIZATION_INTERVAL
      )
      == 0
  ):
    return cpu_utilization_avg, cpu_utilization_max
  for vm in vms:
    stdout, _ = vm.RobustRemoteCommand(
        f'cat {GenerateCpuUtilizationFileName(vm)}'
    )
    cpu_utilization_avg.append(ParseAverageCpuUtilization(stdout))
    cpu_utilization_max.append(ParseMaxCpuUtilization(stdout))
  return cpu_utilization_avg, cpu_utilization_max


def ParseUptimeOutput(uptime_output) -> float:
  """Parses the output of the uptime command.

  Args:
    uptime_output: The output of the uptime command.

  Returns:
    The load average of the last 5 minutes.

  Sample uptime command output:
  20:11:37 up 172 days, 22 min, 4 users, load average: 0.23, 0.54, 0.31
  load average displays the load average of the last 1 minute, 5 minutes and 15
  minutes.
  """
  load_average_str = re.sub('.*(load average: )(.*)', r'\2', uptime_output)
  return float(load_average_str.split(', ')[1])


def GetOperationRate(samples):
  for s in samples:
    if s.metric == 'op rate':
      return s.value
  return -1


def GetMedianLatency(samples):
  for s in samples:
    if s.metric == 'latency median':
      return s.value
  return -1


def GetResultFilePath(vm):
  return posixpath.join(vm_util.VM_TMP_DIR, vm.hostname + '.stress_results.txt')


def GetCassandraTempProfilePath():
  return posixpath.join(vm_util.VM_TMP_DIR, 'profile.yaml')


def Cleanup(benchmark_spec):
  """Cleanup function.

  Args:
    benchmark_spec: The benchmark specification. Contains all data that is
      required to run the benchmark.
  """
  cassandra_vms, _ = ParseVmGroups(benchmark_spec.vm_groups)
  background_tasks.RunThreaded(cassandra.Stop, cassandra_vms)
  background_tasks.RunThreaded(cassandra.CleanNode, cassandra_vms)
