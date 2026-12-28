# Copyright 2016 PerfKitBenchmarker Authors. All rights reserved.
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
"""Install, execute, and parse results from YCSB.

YCSB (the Yahoo! Cloud Serving Benchmark) is a common method of comparing NoSQL
database performance.
https://github.com/brianfrankcooper/YCSB

For PerfKitBenchmarker, we wrap YCSB to:

  * Pre-load a database with a fixed number of records.
  * Execute a collection of workloads under a staircase load.
  * Parse the results into PerfKitBenchmarker samples.

The 'YCSBExecutor' class handles executing YCSB on a collection of client VMs.
Generally, clients just need this class. For example, to run against
HBase 1.0:

  >>> executor = ycsb.YCSBExecutor('hbase-10')
  >>> samples = executor.LoadAndRun(loader_vms)

By default, this runs YCSB workloads A and B against the database, 32 threads
per client VM, with an initial database size of 1GB (1k records).
Each workload runs for at most 30 minutes.
"""

from collections.abc import Mapping, Sequence
import copy
import datetime
import io
import logging
import os
import posixpath
import re
import time
from typing import Any
from absl import flags
from perfkitbenchmarker import background_tasks
from perfkitbenchmarker import data
from perfkitbenchmarker import errors
from perfkitbenchmarker import events
from perfkitbenchmarker import linux_packages
from perfkitbenchmarker import log_util
from perfkitbenchmarker import resource
from perfkitbenchmarker import sample
from perfkitbenchmarker import virtual_machine
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.linux_packages import maven
from perfkitbenchmarker.linux_packages import ycsb_stats

FLAGS = flags.FLAGS

GITHUB_URL = 'https://github.com/brianfrankcooper/YCSB'
YCSB_URL_TEMPLATE = f'{GITHUB_URL}/releases/download/{{0}}/ycsb-{{0}}.tar.gz'
YCSB_DIR = posixpath.join(linux_packages.INSTALL_DIR, 'ycsb')
YCSB_EXE = posixpath.join(YCSB_DIR, 'bin', 'ycsb')
HDRHISTOGRAM_DIR = posixpath.join(linux_packages.INSTALL_DIR, 'hdrhistogram')
HDRHISTOGRAM_TAR_URL = (
    'https://github.com/HdrHistogram/HdrHistogram/archive/'
    'HdrHistogram-2.1.10.tar.gz'
)

_YCSB_VERSION = flags.DEFINE_string(
    'ycsb_version',
    '0.17.0',
    'YCSB version to use. Defaults to version 0.17.0. If --ycsb_tar_url is not'
    ' specified, this will pull YCSB from GitHub. If pulling from a commit,'
    ' still provide this flag so that samples are labeled with the correct'
    ' version metadata.',
)
_YCSB_TAR_URL = flags.DEFINE_string(
    'ycsb_tar_url',
    None,
    'URL to a YCSB tarball to use instead of the releases located on GitHub.'
    ' Must match the version specified by --ycsb_version.',
)
_YCSB_COMMIT = flags.DEFINE_string(
    'ycsb_commit',
    None,
    'If supplied, pulls YCSB from GitHub using the specified commit SHA.',
)
_YCSB_BINDING = flags.DEFINE_string(
    'ycsb_binding',
    None,
    'Must be used with --ycsb_commit. If supplied, builds YCSB only with the'
    ' specified binding in order to speed up the build.',
)
_YCSB_PATCH_FILE = flags.DEFINE_string(
    'ycsb_patch_file',
    None,
    'Must be used with --ycsb_commit. Optional PKB data file path to a git'
    ' diff applied to the YCSB checkout before building.',
)
flags.DEFINE_enum(
    'ycsb_measurement_type',
    ycsb_stats.HISTOGRAM,
    ycsb_stats.YCSB_MEASUREMENT_TYPES,
    'Measurement type to use for ycsb. Defaults to histogram.',
)
flags.DEFINE_enum(
    'ycsb_measurement_interval',
    'op',
    ['op', 'intended', 'both'],
    'Measurement interval to use for ycsb. Defaults to op.',
)
flags.DEFINE_boolean(
    'ycsb_histogram',
    False,
    'Include individual '
    'histogram results from YCSB (will increase sample '
    'count).',
)
flags.DEFINE_boolean(
    'ycsb_load_samples', True, 'Include samples from pre-populating database.'
)
SKIP_LOAD_STAGE = flags.DEFINE_boolean(
    'ycsb_skip_load_stage',
    False,
    'If True, skip the data '
    'loading stage. It can be used when the database target '
    'already exists with pre-populated data.',
)
flags.DEFINE_boolean(
    'ycsb_skip_run_stage',
    False,
    'If True, skip the workload '
    'running stage. It can be used when you want to '
    'pre-populate a database target.',
)
flags.DEFINE_boolean(
    'ycsb_include_individual_results',
    False,
    'Include results from each client VM, rather than just combined results.',
)
flags.DEFINE_boolean(
    'ycsb_reload_database',
    True,
    'Reload database, otherwise skip load stage. '
    'Note, this flag is only used if the database '
    'is already loaded.',
)
flags.DEFINE_integer('ycsb_client_vms', 1, 'Number of YCSB client VMs.')
flags.DEFINE_list(
    'ycsb_workload_files',
    ['workloada', 'workloadb'],
    'Path to YCSB workload file to use during *run* '
    'stage only. Comma-separated list',
)
flags.DEFINE_list(
    'ycsb_load_parameters',
    [],
    'Passed to YCSB during the load stage. Comma-separated list '
    'of "key=value" pairs.',
)
flags.DEFINE_list(
    'ycsb_run_parameters',
    [],
    'Passed to YCSB during the run stage. Comma-separated list '
    'of "key=value" pairs.',
)
_STATUS = flags.DEFINE_bool(
    'ycsb_status',
    False,
    'If true, run prints status which includes a throughput and latency time'
    ' series and includes the results in the samples. Requires'
    ' --ycsb_measurement_type=HDRHISTOGRAM.',  # see line 646 below
)
_STATUS_INTERVAL_SEC = flags.DEFINE_integer(
    'ycsb_status_interval_sec',
    10,
    'The amount of time in between status printing.',
)
flags.DEFINE_list(
    'ycsb_threads_per_client',
    ['32'],
    'Number of threads per loader during the benchmark run. Specify a list to'
    ' vary the number of clients. For each thread count, optionally supply'
    ' target qps per client or ycsb_target_qps, which cause ycsb to'
    ' self-throttle.',
)
_TARGET_QPS = flags.DEFINE_integer(
    'ycsb_target_qps',
    None,
    'Total target QPS to use for the run. If there are multiple client VMs,'
    ' this target QPS will be divided among them if they are run in parallel.'
    ' TODO: switch burst load and incremental load use target QPS parsed from'
    ' run params, which should be switched to using this flag.',
)
flags.DEFINE_integer(
    'ycsb_preload_threads',
    None,
    'Number of threads per '
    'loader during the initial data population stage. '
    'Default value depends on the target DB.',
)
flags.DEFINE_integer(
    'ycsb_record_count',
    None,
    'Pre-load with a total '
    'dataset of records total. Overrides recordcount value in '
    'all workloads of this run. Defaults to None, where '
    'recordcount value in each workload is used. If neither '
    'is set, ycsb default of 0 is used.',
)
flags.DEFINE_integer(
    'ycsb_operation_count', None, 'Number of operations *per client VM*.'
)
flags.DEFINE_integer(
    'ycsb_timelimit',
    1800,
    'Maximum amount of time to run '
    'each workload / client count combination in seconds. '
    'Set to 0 for unlimited time.',
)
flags.DEFINE_integer(
    'ycsb_field_count',
    10,
    'Number of fields in a record. '
    'Defaults to 10, which is the default in ycsb v0.17.0.',
)
flags.DEFINE_integer(
    'ycsb_field_length',
    None,
    'Size of each field. Defaults to None which uses the ycsb default of 100.',
)
flags.DEFINE_enum(
    'ycsb_requestdistribution',
    None,
    ['uniform', 'zipfian', 'latest'],
    'Type of request distribution.  '
    'This will overwrite workload file parameter',
)
flags.DEFINE_float(
    'ycsb_readproportion',
    None,
    'The read proportion, Default is 0.5 in workloada and 0.95 in YCSB.',
)
flags.DEFINE_float(
    'ycsb_updateproportion',
    None,
    'The update proportion, Default is 0.5 in workloada and 0.05 in YCSB.',
)
flags.DEFINE_float(
    'ycsb_scanproportion',
    None,
    'The scan proportion, Default is 0 in workloada and 0 in YCSB.',
)
flags.DEFINE_boolean(
    'ycsb_dynamic_load',
    False,
    'Apply dynamic load to system under test and find out '
    'maximum sustained throughput (test length controlled by '
    'ycsb_operation_count and ycsb_timelimit) the '
    'system capable of handling. ',
)
flags.DEFINE_integer(
    'ycsb_dynamic_load_throughput_lower_bound',
    None,
    'Apply dynamic load to system under test. '
    'If not supplied, test will halt once reaching '
    'sustained load, otherwise, will keep running until '
    'reaching lower bound.',
)
flags.DEFINE_float(
    'ycsb_dynamic_load_sustain_throughput_ratio',
    0.95,
    'To consider throughput sustainable when applying '
    'dynamic load, the actual overall throughput measured '
    'divided by target throughput applied should exceed '
    'this ratio. If not, we will lower target throughput and '
    'retry.',
)
flags.DEFINE_integer(
    'ycsb_dynamic_load_sustain_timelimit',
    300,
    'Run duration in seconds for each throughput target '
    'if we have already reached sustained throughput.',
)
_DYNAMIC_LOAD_SLEEP_SEC = flags.DEFINE_integer(
    'ycsb_dynamic_load_sleep_sec',
    0,
    'Sleep duration in seconds between run stages after reaching sustained '
    'throughput.',
)
flags.DEFINE_integer(
    'ycsb_sleep_after_load_in_sec',
    0,
    'Sleep duration in seconds between load and run stage.',
)
YCSB_SLEEP_BETWEEN_THREAD_RUNS_SEC = flags.DEFINE_integer(
    'ycsb_sleep_between_thread_runs_sec',
    0,
    'Sleep duration in seconds between runs with different thread counts.',
)
_BURST_LOAD_MULTIPLIER = flags.DEFINE_integer(
    'ycsb_burst_load',
    None,
    'If set, applies burst load to the system, by running YCSB once, and then '
    'immediately running again with --ycsb_burst_load times the '
    'amount of load specified by the `target` parameter. Set to -1 for '
    'the max throughput from the client.',
)
_INCREMENTAL_TARGET_QPS = flags.DEFINE_integer(
    'ycsb_incremental_load',
    None,
    'If set, applies an incrementally increasing load until the target QPS is '
    'reached. This should be the aggregate load for all VMs. Running with '
    'this flag requires that there is not a QPS target passed in through '
    '--ycsb_run_parameters.',
)
_SHOULD_RECORD_COMMAND_LINE = flags.DEFINE_boolean(
    'ycsb_record_command_line',
    True,
    'Whether to record the command line used for kicking off the runs as part '
    'of metadata. When there are many VMs, this can get long and clutter the '
    'PKB log.',
)
_SHOULD_FAIL_ON_INCOMPLETE_LOADING = flags.DEFINE_boolean(
    'ycsb_fail_on_incomplete_loading',
    False,
    'Whether to fail the benchmarking if loading is not complete, '
    'e.g., there are insert failures. Takes precedence over any "insert" value'
    ' set in --ycsb_load_max_error_rates.',
)
_LOAD_MAX_ERROR_RATES = flags.DEFINE_list(
    'ycsb_load_max_error_rates',
    [],
    'Comma-separated list of "key=value" pairs, where the key is the operation'
    ' name and the value is the error rate threshold during the load stage.'
    ' A value of 1.0 will ignore all errors.'
    ' insert=0.0 will be set if --ycsb_fail_on_incomplete_loading is true.'
    ' Operations not specified will default to using --ycsb_max_error_rate.',
)
_RUN_MAX_ERROR_RATES = flags.DEFINE_list(
    'ycsb_run_max_error_rates',
    [],
    'Comma-separated list of "key=value" pairs, where the key is the operation'
    ' name and the value is the error rate threshold during the run stage.'
    ' A value of 1.0 will ignore all errors.'
    ' Operations not specified will default to using --ycsb_max_error_rate.',
)
_ERROR_RATE_THRESHOLD = flags.DEFINE_float(
    'ycsb_max_error_rate',
    1.00,
    'The maximum error rate allowed for the run for any operation not'
    ' specified in --ycsb_run_max_error_rates or '
    '--ycsb_load_max_error_rates. '
    'The default flag values allows any number of errors.',
)

# CPU optimization mode flags
CPU_OPTIMIZATION = flags.DEFINE_bool(
    'ycsb_cpu_optimization',
    False,
    'Whether to run in CPU-optimized mode. The test will increase QPS until '
    'CPU is over --ycsb_cpu_optimization_target.',
)
CPU_OPTIMIZATION_TARGET_MIN = flags.DEFINE_float(
    'ycsb_cpu_optimization_target_min',
    0.65,
    'CPU-optimized mode: minimum target CPU utilization. The end sample must be'
    ' between this number and --ycsb_cpu_optimization_target, else an exception'
    ' will be thrown.',
)
CPU_OPTIMIZATION_TARGET = flags.DEFINE_float(
    'ycsb_cpu_optimization_target',
    0.70,
    'CPU-optimized mode: maximum target CPU utilization at which to stop the'
    ' test. The test will continue to increment until the utilization level is'
    ' reached, and then return the maximum throughput for that usage level.',
)
_CPU_OPTIMIZATION_SLEEP_MINS = flags.DEFINE_integer(
    'ycsb_cpu_optimization_sleep_mins',
    0,
    'CPU-optimized mode: time in minutes to sleep between run steps when'
    ' increasing target QPS.',
)
CPU_OPTIMIZATION_INCREMENT_MINS = flags.DEFINE_integer(
    'ycsb_cpu_optimization_workload_mins',
    30,
    'CPU-optimized mode: length of time to run YCSB until incrementing QPS.',
)
CPU_OPTIMIZATION_MEASUREMENT_MINS = flags.DEFINE_integer(
    'ycsb_cpu_optimization_measurement_mins',
    5,
    'CPU-optimized mode: length of time to measure average CPU at the end of'
    ' each step. For example, the default 5 means that only the last 5 minutes'
    ' of the test will be used for representative CPU utilization. Must be '
    ' less than or equal to --ycsb_cpu_optimization_workload_mins. Note that '
    ' some APIs can have a delay in reporting results, so increase this'
    ' accordingly.',
)


def _ValidateCpuTargetFlags(flags_dict):
  return (
      flags_dict['ycsb_cpu_optimization_target']
      > flags_dict['ycsb_cpu_optimization_target_min']
  )


def _ValidateCpuMeasurementFlag(flags_dict):
  return (
      flags_dict['ycsb_cpu_optimization_measurement_mins']
      <= flags_dict['ycsb_cpu_optimization_workload_mins']
  )


flags.register_multi_flags_validator(
    ['ycsb_cpu_optimization_target', 'ycsb_cpu_optimization_target_min'],
    _ValidateCpuTargetFlags,
    'CPU optimization target must be greater than min target.',
)
flags.register_multi_flags_validator(
    [
        'ycsb_cpu_optimization_measurement_mins',
        'ycsb_cpu_optimization_workload_mins',
    ],
    _ValidateCpuMeasurementFlag,
    'CPU measurement minutes must be shorter than or equal to workload'
    ' duration.',
)

# Latency threshold mode flags
_LATENCY_THRESHOLD = flags.DEFINE_bool(
    'ycsb_latency_threshold_mode',
    False,
    'Whether to run in latency threshold mode. The test will report throughput'
    ' found where latency measured is between'
    ' --ycsb_latency_threshold_target_min and --ycsb_latency_threshold_target'
    ' with the goal of being as close to the target as possible. The benchmark'
    ' will raise if a target is not found.',
)
_LATENCY_THRESHOLD_TARGET_MIN = flags.DEFINE_float(
    'ycsb_latency_threshold_target_min',
    15.0,
    'Latency threshold mode: minimum ms latency. The end sample must be between'
    ' this number and --ycsb_latency_threshold_target, else an exception will'
    ' be thrown.',
)
_LATENCY_THRESHOLD_TARGET = flags.DEFINE_float(
    'ycsb_latency_threshold_target',
    20.0,
    'Latency threshold mode: maximum ms latency at which to stop the test. The'
    ' test will continue to search until the utilization level is reached,'
    ' and then return the maximum throughput for that usage level.',
)
_LATENCY_THRESHOLD_PERCENTILE = flags.DEFINE_string(
    'ycsb_latency_threshold_percentile',
    'p99',
    'Latency threshold mode: percentile to use for latency threshold.',
)
_LATENCY_THRESHOLD_SLEEP_MINS = flags.DEFINE_integer(
    'ycsb_latency_threshold_sleep_mins',
    3,
    'Latency threshold mode: time in minutes to sleep between run steps when'
    ' changing target QPS.',
)
_LATENCY_THRESHOLD_WARMUP_MINS = flags.DEFINE_integer(
    'ycsb_latency_threshold_warmup_mins',
    15,
    'Latency threshold mode: length of time to run YCSB for the warmup step.',
)
_LATENCY_THRESHOLD_INCREMENT_MINS = flags.DEFINE_integer(
    'ycsb_latency_threshold_workload_mins',
    15,
    'Latency threshold mode: length of time to run YCSB for each step.',
)


def _ValidateLatencyThresholdFlags(flags_dict):
  return (
      flags_dict['ycsb_latency_threshold_target']
      > flags_dict['ycsb_latency_threshold_target_min']
  )


flags.register_multi_flags_validator(
    ['ycsb_latency_threshold_target', 'ycsb_latency_threshold_target_min'],
    _ValidateLatencyThresholdFlags,
    'Latency threshold target must be greater than min target.',
)

# Lowest latency mode flags
_LOWEST_LATENCY = flags.DEFINE_bool(
    'ycsb_lowest_latency_load',
    False,
    'Finds the lowest latency the database can sustain and returns the relevant'
    ' samples.',
)
_LOWEST_LATENCY_TARGET_QPS = flags.DEFINE_integer(
    'ycsb_lowest_latency_target_qps',
    None,
    'Runs the lowest latency workload with a fixed QPS instead of searching.'
    ' Useful when the optimal throughput throughput is already known.',
)
_LOWEST_LATENCY_WARMUP = flags.DEFINE_bool(
    'ycsb_lowest_latency_warmup',
    False,
    'If true, runs a warmup before the actual load.',
)


# Status line pattern
_STATUS_PATTERN = r'(\d+) sec: \d+ operations; (\d+(\.\d+)?) current ops\/sec'
_STATUS_GROUPS_PATTERN = r'\[(.+?): (.+?)\]'

# Default loading thread count for non-batching backends.
DEFAULT_PRELOAD_THREADS = 32

# Customer YCSB tar url. If not set, the official YCSB release will be used.
_ycsb_tar_url = None

# Parameters for incremental workload. Can be made into flags in the future.
INCREMENTAL_STARTING_QPS = 500
INCREMENTAL_TIMELIMIT_SEC = 60 * 5

# The upper-bound number of milliseconds above the measured minimum after which
# to stop the test.
_LOWEST_LATENCY_BUFFER = 1
_LOWEST_LATENCY_STARTING_QPS = 100
_LOWEST_LATENCY_PERCENTILE = 'p95'
_LOWEST_LATENCY_CPU_MEASUREMENT_MINS = 20

_ThroughputTimeSeries = dict[int, float]
# Tuple of (percentile, latency, count)
_HdrHistogramTuple = tuple[float, float, int]


class RetriableCpuSearchBoundsError(Exception):
  """Raised when CPU mode can't find the requested utilization number."""


class RetriableLatencySearchBoundsError(Exception):
  """Raised when latency mode can't find the requested utilization number."""


def SetYcsbTarUrl(url):
  global _ycsb_tar_url
  _ycsb_tar_url = url


def _GetVersion(version_str: str) -> int:
  """Returns the version from ycsb version string.

  Args:
    version_str: ycsb version string with format '0.<version>.0'.

  Returns:
    (int) version.
  """
  return int(version_str.split('.')[1])


def _GetVersionFromUrl(url: str) -> int:
  """Returns the version from ycsb url string.

  Args:
    url: ycsb url string with format
      'https://github.com/brianfrankcooper/YCSB/releases/'
      'download/0.<version>.0/ycsb-0.<version>.0.tar.gz' OR
      'https://storage.googleapis.com/<ycsb_client_jar>/ycsb-0.<version>.0.tar.gz'
      OR
      'https://storage.googleapis.com/externally_shared_files/ycsb-0.<version>.0-SNAPSHOT.tar.gz'

  Returns:
    (int) version.
  """
  # matches ycsb-0.<version>.0
  match = re.search(r'ycsb-0\.\d{2}\.0', url)
  return _GetVersion(match.group(0).strip('ycsb-'))


def _GetThreadsQpsPerLoaderList(num_vms: int) -> list[list[int]]:
  """Returns the list of [client, qps] per VM to use in staircase load."""

  def _FormatThreadQps(thread_qps: str) -> list[int]:
    thread_qps_pair = thread_qps.split(':')
    if len(thread_qps_pair) == 1:
      target = int(_TARGET_QPS.value / num_vms) if _TARGET_QPS.value else 0
      thread_qps_pair.append(target)
    return [int(val) for val in thread_qps_pair]

  return [
      _FormatThreadQps(thread_qps)
      for thread_qps in FLAGS.ycsb_threads_per_client
  ]


def GetWorkloadFileList() -> list[str]:
  """Returns the list of workload files to run.

  Returns:
    In order of preference:
      * The argument to --ycsb_workload_files.
      * Bundled YCSB workloads A and B.
  """
  return [data.ResourcePath(workload) for workload in FLAGS.ycsb_workload_files]


def _GetRunParameters() -> dict[str, str]:
  """Returns a dict of params from the --ycsb_run_parameters flag."""
  result = {}
  for kv in FLAGS.ycsb_run_parameters:
    param, value = kv.split('=', 1)
    result[param] = value
  return result


def _GetLoadPerOpErrorRateThresholds() -> dict[str, float]:
  """Returns a dict of params from the --ycsb_load_max_error_rates flag."""
  result = {}
  for kv in _LOAD_MAX_ERROR_RATES.value:
    operation, value = kv.split('=', 1)
    result[operation.lower()] = float(value)

  if _SHOULD_FAIL_ON_INCOMPLETE_LOADING.value:
    result['insert'] = 0.0
  return result


def _GetRunPerOpErrorRateThresholds() -> dict[str, float]:
  """Returns a dict of params from the --ycsb_run_max_error_rates flag."""
  result = {}
  for kv in _RUN_MAX_ERROR_RATES.value:
    operation, value = kv.split('=', 1)
    result[operation.lower()] = float(value)
  return result


def CheckPrerequisites():
  """Verifies that the workload files are present and parameters are valid.

  Raises:
    IOError: On missing workload file.
    errors.Config.InvalidValue on unsupported YCSB version or configs.
  """
  for workload_file in GetWorkloadFileList():
    if not os.path.exists(workload_file):
      raise OSError('Missing workload file: {}'.format(workload_file))

  if _YCSB_COMMIT.value and _YCSB_TAR_URL.value:
    raise errors.Config.InvalidValue(
        'Only one of --ycsb_commit or --ycsb_tar_url should be set.'
    )

  if _YCSB_PATCH_FILE.value and not _YCSB_COMMIT.value:
    raise errors.Config.InvalidValue(
        '--ycsb_patch_file requires --ycsb_commit.'
    )

  if _ycsb_tar_url:
    ycsb_version = _GetVersionFromUrl(_ycsb_tar_url)
  elif _YCSB_TAR_URL.value:
    ycsb_version = _GetVersionFromUrl(_YCSB_TAR_URL.value)
  else:
    ycsb_version = _GetVersion(_YCSB_VERSION.value)

  if ycsb_version < 17:
    raise errors.Config.InvalidValue('must use YCSB version 0.17.0 or higher.')

  run_params = _GetRunParameters()

  # Following flags are mutully exclusive.
  run_target = 'target' in run_params
  per_thread_target = any(
      [':' in thread_qps for thread_qps in FLAGS.ycsb_threads_per_client]
  )
  flag_target = _TARGET_QPS.value is not None
  lowest_latency_target = _LOWEST_LATENCY_TARGET_QPS.value is not None
  dynamic_load = FLAGS.ycsb_dynamic_load

  if [
      flag_target,
      run_target,
      per_thread_target,
      dynamic_load,
      lowest_latency_target,
  ].count(True) > 1:
    raise errors.Config.InvalidValue(
        'Setting YCSB target in ycsb_target_qps, ycsb_threads_per_client,'
        ' ycsb_lowest_latency_target_qps, ycsb_run_parameters or applying'
        ' ycsb_dynamic_load_* flags are mutally exclusive.'
    )

  if FLAGS.ycsb_dynamic_load_throughput_lower_bound and not dynamic_load:
    raise errors.Config.InvalidValue(
        'To apply dynamic load, set --ycsb_dynamic_load.'
    )

  if _BURST_LOAD_MULTIPLIER.value and not run_target:
    raise errors.Config.InvalidValue(
        'Running in burst mode requires setting a target QPS using '
        '--ycsb_run_parameters=target=qps. Got None.'
    )

  if _INCREMENTAL_TARGET_QPS.value and run_target:
    raise errors.Config.InvalidValue(
        'Running in incremental mode requires setting a target QPS using '
        '--ycsb_incremental_load=target and not --ycsb_run_parameters.'
    )

  # Both HISTOGRAM and TIMESERIES do not output latencies on a per-interval
  # basis, so we use the more-detailed HDRHISTOGRAM.
  if _STATUS.value and FLAGS.ycsb_measurement_type != ycsb_stats.HDRHISTOGRAM:
    raise errors.Config.InvalidValue(
        'Showing status during run requires running with '
        '--ycsb_measurement_type=HDRHISTOGRAM. Other measurement types are '
        'unsupported unless additional parsing is added.'
    )

  if [
      dynamic_load,
      _BURST_LOAD_MULTIPLIER.value is not None,
      _INCREMENTAL_TARGET_QPS.value is not None,
      CPU_OPTIMIZATION.value,
      _LATENCY_THRESHOLD.value,
      _LOWEST_LATENCY.value,
  ].count(True) > 1:
    raise errors.Setup.InvalidFlagConfigurationError(
        '--ycsb_dynamic_load, --ycsb_burst_load, --ycsb_incremental_load,'
        ' --ycsb_lowest_latency_load, --ycsb_latency_threshold, and'
        ' --ycsb_cpu_optimization are mutually exclusive.'
    )


def _DownloadAndInstallTarball(vm, install_dir, url):
  """Downloads and installs a tarball to the VM."""
  if url.startswith('gs://'):
    download_cmd = 'gcloud storage cat'
  else:
    download_cmd = 'curl -L'
  install_cmd = (
      f'mkdir -p {install_dir} && {download_cmd} {url} | '
      f'tar -C {install_dir} --strip-components=1 -xzf - '
      # Log4j 2 < 2.16 is vulnerable to
      # https://cve.mitre.org/cgi-bin/cvename.cgi?name=CVE-2021-44228.
      # YCSB currently ships with a number of vulnerable jars. None are used by
      # PKB, so simply exclude them.
      # After https://github.com/brianfrankcooper/YCSB/pull/1583 is merged and
      # released, this will not be necessary.
      # TODO(user): Update minimum YCSB version and remove.
      "--exclude='**/log4j-core-2*.jar' "
  )
  vm.RemoteCommand(install_cmd)


@vm_util.Retry(poll_interval=1)
def Install(vm):
  """Installs the YCSB and, if needed, hdrhistogram package on the VM."""
  vm.Install('openjdk')
  # TODO(user): replace with Python 3 when
  # https://github.com/brianfrankcooper/YCSB/commit/f8e7c64 is released in a
  # version
  vm.InstallPackages('python2.7 curl')
  # ycsb.py uses /usr/bin/env python
  vm.RemoteCommand('sudo ln -sf /usr/bin/python2.7 /usr/local/bin/python')
  vm.Install('maven')

  if _YCSB_COMMIT.value:
    vm.RemoteCommand(
        f'mkdir -p {YCSB_DIR} && cd {YCSB_DIR} && git init && (git config'
        # Check to see if the origin remote already exists before adding. This
        # avoids a "remote already exists" error.
        f' remote.origin.url >&- || git remote add origin {GITHUB_URL}.git) &&'
        f' git fetch origin && git checkout -f {_YCSB_COMMIT.value};'
    )
    if _YCSB_PATCH_FILE.value:
      patch_filename = os.path.basename(_YCSB_PATCH_FILE.value)
      vm.PushDataFile(
          _YCSB_PATCH_FILE.value, posixpath.join(YCSB_DIR, patch_filename)
      )
      vm.RemoteCommand(f'cd {YCSB_DIR} && git apply {patch_filename}')
    build_cmd = f'{linux_packages.INSTALL_DIR}/maven/bin/mvn clean package'
    if _YCSB_BINDING.value:
      build_cmd = (
          f'{linux_packages.INSTALL_DIR}/maven/bin/mvn -pl'
          f' site.ycsb:{_YCSB_BINDING.value}-binding -am clean package'
      )
    vm.RemoteCommand(f'cd {YCSB_DIR} && {build_cmd}')
  else:
    ycsb_url = (
        _ycsb_tar_url
        or FLAGS.ycsb_tar_url
        or YCSB_URL_TEMPLATE.format(_YCSB_VERSION.value)
    )
    _DownloadAndInstallTarball(vm, YCSB_DIR, ycsb_url)
  _DownloadAndInstallTarball(vm, HDRHISTOGRAM_DIR, HDRHISTOGRAM_TAR_URL)
  # _JAVA_OPTIONS needed to work around this issue:
  # https://stackoverflow.com/questions/53010200/maven-surefire-could-not-find-forkedbooter-class
  # https://stackoverflow.com/questions/34170811/maven-connection-reset-error
  vm.RemoteCommand(
      'cd {hist_dir} && _JAVA_OPTIONS=-Djdk.net.URLClassPath.'
      'disableClassPathURLCheck=true,https.protocols=TLSv1.2 '
      '{mvn_cmd}'.format(
          hist_dir=HDRHISTOGRAM_DIR, mvn_cmd=maven.GetRunCommand('install')
      )
  )


def ParseWorkload(contents):
  """Parse a YCSB workload file.

  YCSB workloads are Java .properties format.
  http://en.wikipedia.org/wiki/.properties
  This function does not support all .properties syntax, in particular escaped
  newlines.

  Args:
    contents: str. Contents of the file.

  Returns:
    dict mapping from property key to property value for each property found in
    'contents'.
  """
  fp = io.StringIO(contents)
  result = {}
  for line in fp:
    if (
        line.strip()
        and not line.lstrip().startswith('#')
        and not line.lstrip().startswith('!')
    ):
      k, v = re.split(r'\s*[:=]\s*', line, maxsplit=1)
      result[k] = v.strip()
  return result


@vm_util.Retry(poll_interval=10, max_retries=10)
def PushWorkload(vm, workload_file, remote_path):
  """Pushes the workload file to the VM."""
  if os.path.basename(remote_path):
    vm.RemoteCommand('sudo rm -f ' + remote_path)
  vm.PushFile(workload_file, remote_path)


class YCSBExecutor:
  """Load data and run benchmarks using YCSB.

  See core/src/main/java/com/yahoo/ycsb/workloads/CoreWorkload.java for
  attribute descriptions.

  Attributes:
    database: str.
    loaded: boolean. If the database is already loaded.
    parameters: dict. May contain the following, plus database-specific fields
      (e.g., columnfamily for HBase).
      threads: int.
      target: int.
      fieldcount: int.
      fieldlengthdistribution: str.
      readallfields: boolean.
      writeallfields: boolean.
      readproportion: float.
      updateproportion: float.
      scanproportion: float.
      readmodifywriteproportion: float.
      requestdistribution: str.
      maxscanlength: int. Number of records to scan.
      scanlengthdistribution: str.
      insertorder: str.
      hotspotdatafraction: float.
      perclientparam: list.
      shardkeyspace: boolean. Default to False, indicates if clients should have
        their own keyspace.
    burst_time_offset_sec: When running with --ycsb_burst_load, the amount of
      seconds to offset time series measurements during the increased load.
    environment: Environment variables to set before running YCSB.
  """

  FLAG_ATTRIBUTES = 'cp', 'jvm-args', 'target', 'threads'

  def __init__(
      self,
      database,
      parameter_files=None,
      environment: dict[str, str] = None,
      **kwargs,
  ):
    self.database = database
    self.loaded = False
    self.measurement_type = FLAGS.ycsb_measurement_type
    self.hdr_dir = HDRHISTOGRAM_DIR

    self.parameter_files = parameter_files or []
    self.parameters = kwargs.copy()
    self.parameters['measurementtype'] = self.measurement_type
    self.parameters['measurement.interval'] = FLAGS.ycsb_measurement_interval

    # Self-defined parameters, pop them out of self.parameters, so they
    # are not passed to ycsb commands
    self.perclientparam = self.parameters.pop('perclientparam', None)
    self.shardkeyspace = self.parameters.pop('shardkeyspace', False)

    self.burst_time_offset_sec = 0

    self.environment = environment or {}

  def _BuildCommand(
      self,
      command_name,
      parameter_files=None,
      **kwargs,
  ):
    """Builds the YCSB command line."""
    command = []
    if self.environment:
      env_str = ' '.join([f'{k}={v}' for k, v in self.environment.items()])
      command = [env_str]
    command.extend([YCSB_EXE, command_name, self.database])

    parameters = self.parameters.copy()
    parameters.update(kwargs)

    # Adding -s prints status which includes average throughput per sec.
    if _STATUS.value and command_name == 'run':
      command.append('-s')
      parameters['status.interval'] = _STATUS_INTERVAL_SEC.value

    # These are passed as flags rather than properties, so they
    # are handled differently.
    for flag in self.FLAG_ATTRIBUTES:
      value = parameters.pop(flag, None)
      if value is not None:
        command.extend(('-{}'.format(flag), str(value)))

    for param_file in list(self.parameter_files) + list(parameter_files or []):
      command.extend(('-P', param_file))

    for parameter, value in parameters.items():
      command.extend(('-p', '{}={}'.format(parameter, value)))

    path = f'export PATH=$PATH:{maven.MVN_DIR}/bin'
    command = ' '.join(command)
    return f'{path} && cd {YCSB_DIR} && {command}'

  @property
  def _default_preload_threads(self):
    """The default number of threads to use for pre-populating the DB."""
    if FLAGS['ycsb_preload_threads'].present:
      return FLAGS.ycsb_preload_threads
    return DEFAULT_PRELOAD_THREADS

  def _Load(self, vm, **kwargs):
    """Execute 'ycsb load' on 'vm'."""
    kwargs.setdefault('threads', self._default_preload_threads)
    if FLAGS.ycsb_record_count:
      kwargs.setdefault('recordcount', FLAGS.ycsb_record_count)
    for pv in FLAGS.ycsb_load_parameters:
      param, value = pv.split('=', 1)
      kwargs[param] = value
    command = self._BuildCommand('load', **kwargs)
    start = round(time.time())
    stdout, stderr = vm.RobustRemoteCommand(command)
    try:
      return ycsb_stats.ParseResults(
          ycsb_result_string=str(stderr + stdout),
          data_type=self.measurement_type,
          default_error_rate_threshold=_ERROR_RATE_THRESHOLD.value,
          per_op_error_rate_thresholds=_GetLoadPerOpErrorRateThresholds(),
          timestamp_offset_sec=start,
      )
    except errors.Benchmarks.RunError:
      logging.error(
          'YCSB error rate too high for VM %s\n'
          'COMMAND: %s\nSTDOUT: %s\nSTDERR: %s',
          vm.name,
          command,
          stdout,
          stderr,
      )
      raise

  def _LoadThreaded(self, vms, workload_file, **kwargs):
    """Runs "Load" in parallel for each VM in VMs.

    Args:
      vms: List of virtual machine instances. client nodes.
      workload_file: YCSB Workload file to use.
      **kwargs: Additional key-value parameters to pass to YCSB.

    Returns:
      List of sample.Sample objects.
    Raises:
      IOError: If number of results is not equal to the number of VMs.
    """
    results = []

    kwargs.setdefault('threads', self._default_preload_threads)
    if FLAGS.ycsb_record_count:
      kwargs.setdefault('recordcount', FLAGS.ycsb_record_count)
    if FLAGS.ycsb_field_count:
      kwargs.setdefault('fieldcount', FLAGS.ycsb_field_count)
    if FLAGS.ycsb_field_length:
      kwargs.setdefault('fieldlength', FLAGS.ycsb_field_length)

    with open(workload_file) as fp:
      workload_meta = ParseWorkload(fp.read())
      workload_meta.update(kwargs)
      workload_meta.update(
          stage='load',
          clients=len(vms) * kwargs['threads'],
          threads_per_client_vm=kwargs['threads'],
          workload_name=os.path.basename(workload_file),
      )
      self.workload_meta = workload_meta
    record_count = int(workload_meta.get('recordcount', '1000'))
    n_per_client = int(record_count) // len(vms)
    loader_counts = [
        n_per_client + (1 if i < (record_count % len(vms)) else 0)
        for i in range(len(vms))
    ]

    remote_path = posixpath.join(
        linux_packages.INSTALL_DIR, os.path.basename(workload_file)
    )

    args = [((vm, workload_file, remote_path), {}) for vm in dict.fromkeys(vms)]
    background_tasks.RunThreaded(PushWorkload, args)

    kwargs['parameter_files'] = [remote_path]

    def _Load(loader_index):
      start = sum(loader_counts[:loader_index])
      kw = copy.deepcopy(kwargs)
      kw.update(insertstart=start, insertcount=loader_counts[loader_index])
      if self.perclientparam is not None:
        kw.update(self.perclientparam[loader_index])
      results.append(self._Load(vms[loader_index], **kw))
      logging.info('VM %d (%s) finished', loader_index, vms[loader_index])

    start = time.time()
    background_tasks.RunThreaded(_Load, list(range(len(vms))))
    events.record_event.send(
        type(self).__name__,
        event='load',
        start_timestamp=start,
        end_timestamp=time.time(),
        metadata=copy.deepcopy(kwargs),
    )

    if len(results) != len(vms):
      raise OSError(
          'Missing results: only {}/{} reported\n{}'.format(
              len(results), len(vms), results
          )
      )

    samples = []
    if FLAGS.ycsb_include_individual_results and len(results) > 1:
      for i, result in enumerate(results):
        samples.extend(
            ycsb_stats.CreateSamples(
                ycsb_result=result,
                ycsb_version=_YCSB_VERSION.value,
                ycsb_commit=_YCSB_COMMIT.value,
                include_command_line=_SHOULD_RECORD_COMMAND_LINE.value,
                result_type='individual',
                result_index=i,
                **workload_meta,
            )
        )

    # hdr histograms not collected upon load, only upon run
    combined = ycsb_stats.CombineResults(results, self.measurement_type, {})
    samples.extend(
        ycsb_stats.CreateSamples(
            ycsb_result=combined,
            ycsb_version=_YCSB_VERSION.value,
            ycsb_commit=_YCSB_COMMIT.value,
            include_histogram=FLAGS.ycsb_histogram,
            include_command_line=_SHOULD_RECORD_COMMAND_LINE.value,
            result_type='combined',
            **workload_meta,
        )
    )

    return samples

  def _Run(self, vm, **kwargs):
    """Run a single workload from a client vm."""
    for pv in FLAGS.ycsb_run_parameters:
      param, value = pv.split('=', 1)
      kwargs[param] = value
    command = self._BuildCommand('run', **kwargs)
    # YCSB version greater than 0.7.0 output some of the
    # info we need to stderr. So we have to combine these 2
    # output to get expected results.
    hdr_files_dir = kwargs.get('hdrhistogram.output.path', None)
    if hdr_files_dir:
      vm.RemoteCommand('mkdir -p {}'.format(hdr_files_dir))
    start = round(time.time())
    stdout, stderr = vm.RobustRemoteCommand(command)
    try:
      return ycsb_stats.ParseResults(
          ycsb_result_string=str(stderr + stdout),
          data_type=self.measurement_type,
          default_error_rate_threshold=_ERROR_RATE_THRESHOLD.value,
          per_op_error_rate_thresholds=_GetRunPerOpErrorRateThresholds(),
          timestamp_offset_sec=start,
      )
    except errors.Benchmarks.RunError:
      logging.error(
          'YCSB error rate too high for VM %s\n'
          'COMMAND: %s\nSTDOUT: %s\nSTDERR: %s',
          vm.name,
          command,
          stdout,
          stderr,
      )
      raise

  def _RunThreaded(self, vms, **kwargs):
    """Run a single workload using `vms`."""
    target = kwargs.pop('target', None)
    if target is not None:
      target_per_client = target // len(vms)
      targets = [
          target_per_client + (1 if i < (target % len(vms)) else 0)
          for i in range(len(vms))
      ]
    else:
      targets = [target for _ in vms]

    results = []

    if self.shardkeyspace:
      record_count = int(self.workload_meta.get('recordcount', '1000'))
      n_per_client = int(record_count) // len(vms)
      loader_counts = [
          n_per_client + (1 if i < (record_count % len(vms)) else 0)
          for i in range(len(vms))
      ]

    def _Run(loader_index):
      """Run YCSB on an individual VM."""
      vm = vms[loader_index]
      params = copy.deepcopy(kwargs)
      params['target'] = targets[loader_index]
      if self.perclientparam is not None:
        params.update(self.perclientparam[loader_index])
      if self.shardkeyspace:
        start = sum(loader_counts[:loader_index])
        end = start + loader_counts[loader_index]
        params.update(insertstart=start, recordcount=end)
      results.append(self._Run(vm, **params))
      logging.info('VM %d (%s) finished', loader_index, vm)

    background_tasks.RunThreaded(_Run, list(range(len(vms))))

    if len(results) != len(vms):
      raise OSError(
          'Missing results: only {}/{} reported\n{}'.format(
              len(results), len(vms), results
          )
      )

    return results

  def _GetRunLoadTarget(self, current_load, is_sustained=False):
    """Get load target.

    If service cannot sustain current load, adjust load applied to the serivce
    based on ycsb_dynamic_load_sustain_throughput_ratio.
    If service is capable of handling current load and we are still above
    ycsb_dynamic_load_throughput_lower_bound, keep reducing the load
    (step size=2*(1-ycsb_dynamic_load_sustain_throughput_ratio)) and
    run test for reduced duration based on ycsb_dynamic_load_sustain_timelimit.

    Args:
      current_load: float. Current client load (QPS) applied to system under
        test.
      is_sustained: boolean. Indicate if system is capable of sustaining the
        load.

    Returns:
      Total client load (QPS) to apply to system under test.
    """
    lower_bound = FLAGS.ycsb_dynamic_load_throughput_lower_bound
    step = (1 - FLAGS.ycsb_dynamic_load_sustain_throughput_ratio) * 2

    if (
        (not bool(lower_bound) and is_sustained)
        or (lower_bound and current_load < lower_bound)
        or (current_load is None)
    ):
      return None
    elif is_sustained:
      return current_load * (1 - step)
    else:
      return current_load / FLAGS.ycsb_dynamic_load_sustain_throughput_ratio

  def RunStaircaseLoads(self, vms, workloads, **kwargs):
    """Run each workload in 'workloads' in succession.

    A staircase load is applied for each workload file, for each entry in
    ycsb_threads_per_client.

    Args:
      vms: List of VirtualMachine objects to generate load from.
      workloads: List of workload file names.
      **kwargs: Additional parameters to pass to each run.  See constructor for
        options.

    Returns:
      List of sample.Sample objects.
    """
    if _LATENCY_THRESHOLD.value and len(workloads) > 1:
      logging.warning(
          'Latency threshold mode is not fully supported with multiple workload'
          ' files. Only the first workload file (%s) will be run in latency'
          ' threshold mode.',
          workloads[0],
      )
    all_results = []
    parameters = {}
    for workload_index, workload_file in enumerate(workloads):
      log_util.LogToShortLogAndRoot('Running workload file: %s', workload_file)
      if FLAGS.ycsb_operation_count:
        parameters = {'operationcount': FLAGS.ycsb_operation_count}
      if FLAGS.ycsb_record_count:
        parameters['recordcount'] = FLAGS.ycsb_record_count
      if FLAGS.ycsb_field_count:
        parameters['fieldcount'] = FLAGS.ycsb_field_count
      if FLAGS.ycsb_field_length:
        parameters['fieldlength'] = FLAGS.ycsb_field_length
      if FLAGS.ycsb_timelimit:
        parameters['maxexecutiontime'] = FLAGS.ycsb_timelimit
      hdr_files_dir = posixpath.join(self.hdr_dir, str(workload_index))
      if FLAGS.ycsb_measurement_type == ycsb_stats.HDRHISTOGRAM:
        parameters['hdrhistogram.fileoutput'] = True
        parameters['hdrhistogram.output.path'] = hdr_files_dir
      if FLAGS.ycsb_requestdistribution:
        parameters['requestdistribution'] = FLAGS.ycsb_requestdistribution
      if FLAGS.ycsb_readproportion is not None:
        parameters['readproportion'] = FLAGS.ycsb_readproportion
      if FLAGS.ycsb_updateproportion is not None:
        parameters['updateproportion'] = FLAGS.ycsb_updateproportion
      if FLAGS.ycsb_scanproportion is not None:
        parameters['scanproportion'] = FLAGS.ycsb_scanproportion
      parameters.update(kwargs)
      remote_path = posixpath.join(
          linux_packages.INSTALL_DIR, os.path.basename(workload_file)
      )

      with open(workload_file) as fp:
        workload_meta = ParseWorkload(fp.read())
        workload_meta.update(kwargs)
        workload_meta.update(
            workload_name=os.path.basename(workload_file),
            workload_index=workload_index,
            stage='run',
        )

      args = [
          ((vm, workload_file, remote_path), {}) for vm in dict.fromkeys(vms)
      ]
      background_tasks.RunThreaded(PushWorkload, args)

      parameters['parameter_files'] = [remote_path]

      # _GetThreadsQpsPerLoaderList() passes tuple of (client_count, target=0)
      # if no target is passed via flags.
      for client_count, target_qps_per_vm in _GetThreadsQpsPerLoaderList(
          len(vms)
      ):
        log_util.LogToShortLogAndRoot(
            'Running with thread count: %s and target QPS: %s',
            client_count,
            target_qps_per_vm,
        )

        @vm_util.Retry(
            retryable_exceptions=ycsb_stats.CombineHdrLogError,
            timeout=-1,
            max_retries=5,
        )
        def _DoRunStairCaseLoad(
            client_count: int,
            target_qps_per_vm: int,
            workload_meta: Mapping[str, Any],
            is_sustained: bool = False,
        ):
          # Create a copy of the parameters dictionary to avoid leaking state
          # from one iteration to another. Ex. running with multiple thread
          # counts
          iter_params = parameters.copy()
          iter_params['threads'] = client_count
          if target_qps_per_vm:
            # Threads should be less than the target QPS since YCSB throttles
            # weirdly when threads is much larger than target.
            iter_params['threads'] = min(client_count, target_qps_per_vm)
            iter_params['target'] = int(target_qps_per_vm * len(vms))
          if is_sustained:
            iter_params['maxexecutiontime'] = (
                FLAGS.ycsb_dynamic_load_sustain_timelimit
            )
          start = time.time()
          results = self._RunThreaded(vms, **iter_params)
          events.record_event.send(
              type(self).__name__,
              event='run',
              start_timestamp=start,
              end_timestamp=time.time(),
              metadata=copy.deepcopy(iter_params),
          )
          client_meta = workload_meta.copy()
          client_meta.update(parameters)
          client_meta.update(
              clients=len(vms) * client_count,
              threads_per_client_vm=client_count,
          )
          # Values passed in via this flag do not get recorded in metadata.
          # The target passed in is applied to each client VM, so multiply by
          # len(vms).
          for pv in FLAGS.ycsb_run_parameters:
            param, value = pv.split('=', 1)
            if param == 'target':
              value = int(value) * len(vms)
            client_meta[param] = value

          if FLAGS.ycsb_include_individual_results and len(results) > 1:
            for i, result in enumerate(results):
              all_results.extend(
                  ycsb_stats.CreateSamples(
                      ycsb_result=result,
                      ycsb_version=_YCSB_VERSION.value,
                      ycsb_commit=_YCSB_COMMIT.value,
                      include_histogram=FLAGS.ycsb_histogram,
                      include_command_line=_SHOULD_RECORD_COMMAND_LINE.value,
                      result_type='individual',
                      result_index=i,
                      **client_meta,
                  )
              )

          if self.measurement_type == ycsb_stats.HDRHISTOGRAM:
            combined_log = ycsb_stats.CombineHdrHistogramLogFiles(
                self.hdr_dir, parameters['hdrhistogram.output.path'], vms
            )
            parsed_hdr = ycsb_stats.ParseHdrLogs(combined_log)
            combined = ycsb_stats.CombineResults(
                results, self.measurement_type, parsed_hdr
            )
          else:
            combined = ycsb_stats.CombineResults(
                results, self.measurement_type, {}
            )
          run_samples = list(
              ycsb_stats.CreateSamples(
                  ycsb_result=combined,
                  ycsb_version=_YCSB_VERSION.value,
                  ycsb_commit=_YCSB_COMMIT.value,
                  include_command_line=_SHOULD_RECORD_COMMAND_LINE.value,
                  include_histogram=FLAGS.ycsb_histogram,
                  result_type='combined',
                  **client_meta,
              )
          )

          overall_throughput = 0
          for s in run_samples:
            if s.metric == 'overall Throughput':
              overall_throughput += s.value
          return overall_throughput, run_samples

        if target_qps_per_vm > 0 and parameters.get('target', 0) > 0:
          raise errors.Benchmarks.RunError(
              'Target QPS should only be passed in via one of'
              ' --ycsb_threads_per_client, --ycsb_target_qps, or parameters.'
          )
        if 'target' in parameters:
          target_qps_per_vm = int(parameters['target'] / len(vms))

        # Consider refactoring so that target_qps_per_vm doesn't need to be
        # passed in. Target should already be set in parameters.
        target_throughput, run_samples = _DoRunStairCaseLoad(
            client_count, target_qps_per_vm, workload_meta
        )

        # Uses 5 * unthrottled throughput as starting point.
        target_throughput *= 5
        all_results.extend(run_samples)
        is_sustained = False
        while FLAGS.ycsb_dynamic_load:
          actual_throughput, run_samples = _DoRunStairCaseLoad(
              client_count,
              int(target_throughput // len(vms)),
              workload_meta,
              is_sustained,
          )
          is_sustained = FLAGS.ycsb_dynamic_load_sustain_throughput_ratio < (
              actual_throughput / target_throughput
          )
          for s in run_samples:
            s.metadata['sustained'] = is_sustained
          all_results.extend(run_samples)
          target_throughput = self._GetRunLoadTarget(
              actual_throughput, is_sustained
          )
          if target_throughput is None:
            break
          if _DYNAMIC_LOAD_SLEEP_SEC.value > 0:
            log_util.LogToShortLogAndRoot(
                'Sleeping %s seconds after dynamic load.',
                _DYNAMIC_LOAD_SLEEP_SEC.value,
            )
            time.sleep(_DYNAMIC_LOAD_SLEEP_SEC.value)

        if YCSB_SLEEP_BETWEEN_THREAD_RUNS_SEC.value > 0:
          log_util.LogToShortLogAndRoot(
              'Finished run with thread count: %s. Sleeping for %s seconds.',
              client_count,
              YCSB_SLEEP_BETWEEN_THREAD_RUNS_SEC.value,
          )
          time.sleep(YCSB_SLEEP_BETWEEN_THREAD_RUNS_SEC.value)

    return all_results

  def Load(self, vms, workloads=None, load_kwargs=None):
    """Load data using YCSB."""
    if SKIP_LOAD_STAGE.value:
      return []

    workloads = workloads or GetWorkloadFileList()
    load_samples = []
    assert workloads, 'no workloads'

    if FLAGS.ycsb_reload_database or not self.loaded:
      load_samples += list(
          self._LoadThreaded(vms, workloads[0], **(load_kwargs or {}))
      )

      self.loaded = True
    if FLAGS.ycsb_sleep_after_load_in_sec > 0:
      log_util.LogToShortLogAndRoot(
          'Sleeping %s seconds after load stage.',
          FLAGS.ycsb_sleep_after_load_in_sec,
      )
      time.sleep(FLAGS.ycsb_sleep_after_load_in_sec)
    if FLAGS.ycsb_load_samples:
      return load_samples
    else:
      return []

  def Run(
      self, vms, workloads=None, run_kwargs=None, database=None
  ) -> list[sample.Sample]:
    """Runs each workload/client count combination."""
    if FLAGS.ycsb_skip_run_stage:
      return []
    workloads = workloads or GetWorkloadFileList()
    assert workloads, 'no workloads'
    if not run_kwargs:
      run_kwargs = {}
    if _BURST_LOAD_MULTIPLIER.value:
      samples = self._RunBurstMode(vms, workloads, run_kwargs)
    elif _INCREMENTAL_TARGET_QPS.value:
      samples = self._RunIncrementalMode(vms, workloads, run_kwargs)
    elif CPU_OPTIMIZATION.value:
      samples = self._RunCpuMode(vms, workloads, run_kwargs, database)
    elif _LATENCY_THRESHOLD.value:
      samples = self._RunLatencyThresholdMode(vms, workloads[0], run_kwargs)
    elif _LOWEST_LATENCY.value:
      samples = self._RunLowestLatencyMode(vms, workloads, run_kwargs, database)
    else:
      samples = list(self.RunStaircaseLoads(vms, workloads, **run_kwargs))

    if FLAGS.ycsb_sleep_after_load_in_sec > 0 and not SKIP_LOAD_STAGE.value:
      for s in samples:
        s.metadata['sleep_after_load_in_sec'] = (
            FLAGS.ycsb_sleep_after_load_in_sec
        )

    return samples

  def _SetRunParameters(self, params: Mapping[str, Any]) -> None:
    """Sets the --ycsb_run_parameters flag."""
    # Ideally YCSB should be refactored to include a function that just takes
    # commands for a run, but that will be a large refactor.
    FLAGS['ycsb_run_parameters'].unparse()
    FLAGS['ycsb_run_parameters'].parse([f'{k}={v}' for k, v in params.items()])

  def _RunBurstMode(self, vms, workloads, run_kwargs=None):
    """Runs YCSB in burst mode, where the second run has increased QPS."""
    run_params = _GetRunParameters()
    initial_qps = int(run_params.get('target', 0))

    samples = list(self.RunStaircaseLoads(vms, workloads, **run_kwargs))
    # Attach metadata for identifying pre burst load.
    for s in samples:
      s.metadata['ycsb_burst_multiplier'] = 1

    self.burst_time_offset_sec = FLAGS.ycsb_timelimit

    if _BURST_LOAD_MULTIPLIER.value == -1:
      run_params.pop('target')  # Set to unlimited
    else:
      run_params['target'] = initial_qps * _BURST_LOAD_MULTIPLIER.value
    self._SetRunParameters(run_params)
    burst_samples = list(self.RunStaircaseLoads(vms, workloads, **run_kwargs))
    for s in burst_samples:
      s.metadata['ycsb_burst_multiplier'] = _BURST_LOAD_MULTIPLIER.value

    return samples + burst_samples

  def GetIncrementalQpsTargets(self, target_qps: int) -> list[int]:
    """Returns incremental QPS targets."""
    qps = INCREMENTAL_STARTING_QPS
    result = []
    while qps < target_qps:
      result.append(qps)
      qps *= 1.5
    return result

  def _SetClientThreadCount(self, count: int) -> None:
    FLAGS['ycsb_threads_per_client'].unparse()
    FLAGS['ycsb_threads_per_client'].parse([str(count)])

  def _RunIncrementalMode(
      self,
      vms: Sequence[virtual_machine.VirtualMachine],
      workloads: Sequence[str],
      run_kwargs: Mapping[str, str] = None,
  ) -> list[sample.Sample]:
    """Runs YCSB by gradually incrementing target QPS.

    Note that this requires clients to be overprovisioned, as the target QPS
    for YCSB is generally a "throttling" mechanism where the threads try to send
    as much QPS as possible and then get throttled. If clients are
    underprovisioned then it's possible for the run to not hit the desired
    target, which may be undesired behavior.

    See
    https://cloud.google.com/datastore/docs/best-practices#ramping_up_traffic
    for an example of why this is needed.

    Args:
      vms: The client VMs to generate the load.
      workloads: List of workloads to run.
      run_kwargs: Extra run arguments.

    Returns:
      A list of samples of benchmark results.
    """
    run_params = _GetRunParameters()
    ending_qps = _INCREMENTAL_TARGET_QPS.value
    ending_length = FLAGS.ycsb_timelimit
    ending_threadcount = int(FLAGS.ycsb_threads_per_client[0])
    incremental_targets = self.GetIncrementalQpsTargets(ending_qps)
    log_util.LogToShortLogAndRoot(
        'Incremental targets: %s', incremental_targets
    )

    # Warm-up phase is shorter and doesn't need results parsing
    FLAGS['ycsb_timelimit'].parse(INCREMENTAL_TIMELIMIT_SEC)
    for target in incremental_targets:
      target /= len(vms)
      run_params['target'] = int(target)
      self._SetClientThreadCount(min(ending_threadcount, int(target)))
      self._SetRunParameters(run_params)
      self.RunStaircaseLoads(vms, workloads, **run_kwargs)

    # Reset back to the original workload args
    FLAGS['ycsb_timelimit'].parse(ending_length)
    ending_qps /= len(vms)
    run_params['target'] = int(ending_qps)
    self._SetClientThreadCount(ending_threadcount)
    self._SetRunParameters(run_params)
    return list(self.RunStaircaseLoads(vms, workloads, **run_kwargs))

  def _RunLowestLatencyMode(
      self,
      vms: Sequence[virtual_machine.VirtualMachine],
      workloads: Sequence[str],
      run_kwargs: Mapping[str, str] = None,
      database: resource.BaseResource = None,
  ) -> list[sample.Sample]:
    """Finds the lowest sustainable latency of the target.

    Args:
      vms: The client VMs to generate the load.
      workloads: List of workloads to run.
      run_kwargs: Extra run arguments.
      database: Database resource to run against.

    Returns:
      A list of samples of benchmark results.
    """

    def _RunWorkload(target_qps: int) -> list[sample.Sample]:
      """Runs the workload at the target throughput."""
      run_params = _GetRunParameters()
      run_params['target'] = target_qps
      self._SetClientThreadCount(
          min(target_qps, int(FLAGS.ycsb_threads_per_client[0]))
      )
      self._SetRunParameters(run_params)
      return self.RunStaircaseLoads([vms[0]], workloads, **run_kwargs)

    def _ProcessSamples(
        samples: list[sample.Sample], database: resource.BaseResource
    ) -> list[sample.Sample]:
      """Attaches useful metadata to the result samples."""
      end_timestamp = datetime.datetime.fromtimestamp(
          samples[0].timestamp, tz=datetime.timezone.utc
      )
      cpu_utilization = 0
      try:
        cpu_utilization = database.GetAverageCpuUsage(
            _LOWEST_LATENCY_CPU_MEASUREMENT_MINS, end_timestamp
        )
      except AttributeError:
        logging.exception(
            'Database %s does not have GetAverageCpuUsage()'
            ' implemented, skipping adding CPU metadata.',
            database,
        )
      for s in samples:
        s.metadata.update({
            'ycsb_lowest_latency_buffer': _LOWEST_LATENCY_BUFFER,
            'ycsb_lowest_latency_percentile': _LOWEST_LATENCY_PERCENTILE,
        })
        if cpu_utilization:
          s.metadata['ycsb_lowest_latency_cpu_utilization'] = cpu_utilization
          s.metadata['ycsb_lowest_latency_cpu_measurement_mins'] = (
              _LOWEST_LATENCY_CPU_MEASUREMENT_MINS
          )
        if _LOWEST_LATENCY_TARGET_QPS.value:
          s.metadata['ycsb_lowest_latency_fixed_qps'] = (
              _LOWEST_LATENCY_TARGET_QPS.value
          )
      return samples

    if _LOWEST_LATENCY_TARGET_QPS.value:
      if _LOWEST_LATENCY_WARMUP.value:
        _RunWorkload(_LOWEST_LATENCY_TARGET_QPS.value)
      return _ProcessSamples(
          _RunWorkload(_LOWEST_LATENCY_TARGET_QPS.value), database
      )

    target = _LOWEST_LATENCY_STARTING_QPS
    min_read_latency = float('inf')
    min_update_latency = float('inf')
    prev_result = ycsb_stats.ThroughputLatencyResult()
    while True:
      samples = _RunWorkload(target)
      result = ycsb_stats.ExtractStats(samples, _LOWEST_LATENCY_PERCENTILE)
      log_util.LogToShortLogAndRoot('Run stats: %s', result)
      if (
          result.read_latency > min_read_latency + _LOWEST_LATENCY_BUFFER
          or result.update_latency > min_update_latency + _LOWEST_LATENCY_BUFFER
      ):
        log_util.LogToShortLogAndRoot(
            'Found lowest latency at %s ops/s. Run had higher read and/or'
            ' update latency than threshold %s read %s ms, update %s ms.',
            prev_result.throughput,
            _LOWEST_LATENCY_PERCENTILE,
            prev_result.read_latency,
            prev_result.update_latency,
        )
        return _ProcessSamples(prev_result.samples, database)
      min_read_latency = min(min_read_latency, result.read_latency)
      min_update_latency = min(min_update_latency, result.update_latency)
      prev_result = result
      target += 100

  def _RunCpuMode(
      self,
      vms: list[virtual_machine.VirtualMachine],
      workloads: Sequence[str],
      run_kwargs: Mapping[str, Any],
      database: resource.BaseResource,
  ) -> list[sample.Sample]:
    """Runs YCSB until the CPU utilization is over the recommended amount.

    Args:
      vms: The client VMs that will be used to push the load.
      workloads: List of workloads to run.
      run_kwargs: A mapping of additional YCSB run args to pass to the test.
      database: This class must implement CalculateTheoreticalMaxThroughput and
        GetAverageCpuUsage.

    Returns:
      A list of samples from the YCSB test at the specified CPU utilization.
    """

    def _GetReadAndUpdateProportion(workload: str) -> tuple[float, float]:
      """Gets the starting throughput to start the test with."""
      with open(workload) as f:
        workload_args = ParseWorkload(f.read())
      return float(workload_args['readproportion']), float(
          workload_args['updateproportion']
      )

    def _ExecuteWorkload(target_qps: int) -> list[sample.Sample]:
      """Executes the workload after setting run-specific args."""
      run_kwargs['target'] = target_qps
      run_kwargs['maxexecutiontime'] = (
          CPU_OPTIMIZATION_INCREMENT_MINS.value * 60
      )
      return self.RunStaircaseLoads(vms, workloads=workloads, **run_kwargs)

    @vm_util.Retry(
        retryable_exceptions=RetriableCpuSearchBoundsError,
        timeout=-1,
        max_retries=3,
    )
    def _RunCpuModeSingleWorkload(workload: str) -> list[sample.Sample]:
      """Runs the CPU utilization test for a single workload."""
      read_percent, update_percent = _GetReadAndUpdateProportion(workload)
      theoretical_max_qps = database.CalculateTheoreticalMaxThroughput(
          read_percent, update_percent
      )

      # Execute an initial test to warm up the database.
      _ExecuteWorkload(theoretical_max_qps)
      time.sleep(_CPU_OPTIMIZATION_SLEEP_MINS.value * 60)

      lower_bound = 0
      upper_bound = theoretical_max_qps * 4
      while lower_bound <= upper_bound:
        if upper_bound - lower_bound <= theoretical_max_qps * 0.01:
          raise RetriableCpuSearchBoundsError(
              'Unable to find the requested CPU utilization, retrying.'
          )
        target_qps = int((upper_bound + lower_bound) / 2)
        run_samples = _ExecuteWorkload(target_qps)
        run_p50_stats = ycsb_stats.ExtractStats(run_samples, 'p50')
        run_p99_stats = ycsb_stats.ExtractStats(run_samples, 'p99')
        measured_qps = run_p50_stats.throughput
        end_timestamp = datetime.datetime.fromtimestamp(
            run_samples[0].timestamp, tz=datetime.timezone.utc
        )
        cpu_utilization = database.GetAverageCpuUsage(
            CPU_OPTIMIZATION_MEASUREMENT_MINS.value, end_timestamp
        )
        run_samples.append(
            sample.Sample(
                'CPU Normalized Throughput',
                measured_qps / cpu_utilization * CPU_OPTIMIZATION_TARGET.value,
                'ops/sec',
                copy.copy(run_samples[0].metadata),
            )
        )
        log_util.LogToShortLogAndRoot(
            'Run had throughput target %s and measured stats \n %s \n %s, '
            'with CPU utilization %s.',
            target_qps,
            run_p50_stats,
            run_p99_stats,
            cpu_utilization,
        )
        if cpu_utilization < CPU_OPTIMIZATION_TARGET_MIN.value:
          lower_bound = measured_qps
        elif cpu_utilization > CPU_OPTIMIZATION_TARGET.value:
          upper_bound = measured_qps
        else:
          log_util.LogToShortLogAndRoot(
              'Found CPU utilization percentage between target %s and %s',
              CPU_OPTIMIZATION_TARGET_MIN.value,
              CPU_OPTIMIZATION_TARGET.value,
          )
          for s in run_samples:
            s.metadata.update({
                'ycsb_cpu_optimization': True,
                'ycsb_cpu_utilization': cpu_utilization,
                'ycsb_cpu_target': CPU_OPTIMIZATION_TARGET.value,
                'ycsb_cpu_target_min': CPU_OPTIMIZATION_TARGET_MIN.value,
                'ycsb_cpu_increment_minutes': (
                    CPU_OPTIMIZATION_INCREMENT_MINS.value
                ),
            })
          return run_samples

        # Sleep between steps for some workloads.
        if _CPU_OPTIMIZATION_SLEEP_MINS.value:
          log_util.LogToShortLogAndRoot(
              'Run phase finished, sleeping for %s minutes before starting the '
              'next run.',
              _CPU_OPTIMIZATION_SLEEP_MINS.value,
          )
          time.sleep(_CPU_OPTIMIZATION_SLEEP_MINS.value * 60)

    results = []
    for workload in workloads:
      results += _RunCpuModeSingleWorkload(workload)
    return results

  def _RunLatencyThresholdMode(
      self,
      vms: list[virtual_machine.VirtualMachine],
      workload: str,
      run_kwargs: Mapping[str, Any],
  ) -> list[sample.Sample]:
    """Runs YCSB until client side latency is within the threshold.

    Args:
      vms: The client VMs that will be used to push the load.
      workload: List of workloads to run.
      run_kwargs: A mapping of additional YCSB run args to pass to the test.

    Returns:
      A list of samples from the YCSB test within the specified latency
      threshold.
    """

    def _ExecuteWorkload(
        target_qps: int, duration_mins: int
    ) -> list[sample.Sample]:
      """Executes the workload after setting run-specific args."""
      if target_qps > 0:
        run_kwargs['target'] = target_qps
      else:
        run_kwargs.pop('target', None)
      run_kwargs['maxexecutiontime'] = duration_mins * 60
      return self.RunStaircaseLoads(vms, workloads=[workload], **run_kwargs)

    def _AddMetadata(samples: list[sample.Sample]) -> list[sample.Sample]:
      for s in samples:
        s.metadata.update({
            'ycsb_latency_threshold': True,
            'ycsb_latency_threshold_operation': 'read',
            'ycsb_latency_threshold_target': _LATENCY_THRESHOLD_TARGET.value,
            'ycsb_latency_threshold_target_min': (
                _LATENCY_THRESHOLD_TARGET_MIN.value
            ),
            'ycsb_latency_threshold_increment_minutes': (
                _LATENCY_THRESHOLD_INCREMENT_MINS.value
            ),
            'ycsb_latency_threshold_percentile': (
                _LATENCY_THRESHOLD_PERCENTILE.value
            ),
            'ycsb_latency_threshold_sleep_mins': (
                _LATENCY_THRESHOLD_SLEEP_MINS.value
            ),
            'ycsb_latency_threshold_max_throughput_under_sla_sample': True,
        })
      return samples

    def _RunLatencyThresholdModeSingleWorkload() -> list[sample.Sample]:
      """Runs the latency threshold test for a single workload."""
      max_throughput_samples = _ExecuteWorkload(
          target_qps=0, duration_mins=_LATENCY_THRESHOLD_WARMUP_MINS.value
      )
      for s in max_throughput_samples:
        s.metadata['ycsb_latency_threshold_max_throughput_sample'] = True
      max_throughput = ycsb_stats.ExtractStats(
          max_throughput_samples,
          percentile=_LATENCY_THRESHOLD_PERCENTILE.value,
      ).throughput
      time.sleep(_LATENCY_THRESHOLD_SLEEP_MINS.value * 60)

      lower_bound = 0
      upper_bound = max_throughput
      current_max_stats = ycsb_stats.ThroughputLatencyResult()
      result_samples = []
      while (
          lower_bound < (upper_bound - 1)
          and upper_bound - lower_bound > max_throughput * 0.01
      ):
        target_qps = int((upper_bound + lower_bound) / 2)
        run_samples = _ExecuteWorkload(
            target_qps, _LATENCY_THRESHOLD_INCREMENT_MINS.value
        )
        stats = ycsb_stats.ExtractStats(
            run_samples, percentile=_LATENCY_THRESHOLD_PERCENTILE.value
        )
        log_util.LogToShortLogAndRoot(
            'Run had throughput target %s and measured stats %s',
            target_qps,
            stats,
        )

        if (
            stats.throughput > current_max_stats.throughput
            and stats.read_latency <= _LATENCY_THRESHOLD_TARGET.value
            and stats.read_latency >= _LATENCY_THRESHOLD_TARGET_MIN.value
        ):
          # Compute a normalized QPS to attempt to make subtle differences in
          # latency more even.
          read_latency_normalized_qps = (
              stats.throughput
              / stats.read_latency
              * _LATENCY_THRESHOLD_TARGET.value
          )
          run_samples.append(
              sample.Sample(
                  'Read Latency Normalized Throughput',
                  read_latency_normalized_qps,
                  'ops/sec',
                  copy.copy(run_samples[0].metadata),
              )
          )
          result_samples = run_samples
          current_max_stats = stats

        if stats.read_latency <= _LATENCY_THRESHOLD_TARGET.value:
          lower_bound = target_qps
        else:
          upper_bound = target_qps

        if _LATENCY_THRESHOLD_SLEEP_MINS.value:
          log_util.LogToShortLogAndRoot(
              'Run phase finished, sleeping for %s minutes before starting the '
              'next run.',
              _LATENCY_THRESHOLD_SLEEP_MINS.value,
          )
          time.sleep(_LATENCY_THRESHOLD_SLEEP_MINS.value * 60)

      if (
          not result_samples
          or current_max_stats.read_latency
          < _LATENCY_THRESHOLD_TARGET_MIN.value
      ):
        raise RetriableLatencySearchBoundsError(
            'Unable to find the requested latency - try modifying the min and'
            ' target latency.'
        )
      return _AddMetadata(result_samples) + max_throughput_samples

    return _RunLatencyThresholdModeSingleWorkload()

  def LoadAndRun(self, vms, workloads=None, load_kwargs=None, run_kwargs=None):
    """Load data using YCSB, then run each workload/client count combination.

    Loads data using the workload defined by 'workloads', then
    executes YCSB for each workload file in 'workloads', for each
    client count defined in FLAGS.ycsb_threads_per_client.

    Generally database benchmarks using YCSB should only need to call this
    method.

    Args:
      vms: List of virtual machines. VMs to use to generate load.
      workloads: List of strings. Workload files to use. If unspecified,
        GetWorkloadFileList() is used.
      load_kwargs: dict. Additional arguments to pass to the load stage.
      run_kwargs: dict. Additional arguments to pass to the run stage.

    Returns:
      List of sample.Sample objects.
    """
    load_samples = []
    if not SKIP_LOAD_STAGE.value:
      load_samples = self.Load(
          vms, workloads=workloads, load_kwargs=load_kwargs
      )
    run_samples = []
    if not FLAGS.ycsb_skip_run_stage:
      run_samples = self.Run(vms, workloads=workloads, run_kwargs=run_kwargs)
    return load_samples + run_samples
