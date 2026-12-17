# Copyright 2025 PerfKitBenchmarker Authors. All rights reserved.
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

"""Benchmark for creating a search index in an EDW service.

The benchmark first issues a command to create the search index on an existing
table in an
EDW service(BigQuery or Snowflake), then measures the time it takes for the
index to fully cover the table.

"""

import time
from typing import Any
from absl import flags
from perfkitbenchmarker import benchmark_spec as bm_spec
from perfkitbenchmarker import configs
from perfkitbenchmarker import errors
from perfkitbenchmarker import sample
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.resources.edw import edw_service


BENCHMARK_NAME = 'edw_create_index_benchmark'
BENCHMARK_CONFIG = """
edw_create_index_benchmark:
  description: Benchmark for creating an index in an EDW service.
  edw_service:
    type: bigquery
    cluster_identifier: _cluster_id_
  vm_groups:
    client:
      vm_spec: *default_dual_core
"""

FLAGS = flags.FLAGS


def GetConfig(user_config: dict[Any, Any]) -> dict[Any, Any]:
  """Load and return benchmark config.

  Args:
    user_config: user supplied configuration (flags and config file)

  Returns:
    loaded benchmark configuration
  """
  return configs.LoadConfig(BENCHMARK_CONFIG, user_config, BENCHMARK_NAME)


def Prepare(benchmark_spec: bm_spec.BenchmarkSpec) -> None:
  """Prepares the client VM to run the benchmark.

  Args:
    benchmark_spec: The benchmark specification.
  """
  benchmark_spec.always_call_cleanup = True
  edw_service_instance = benchmark_spec.edw_service

  edw_service_instance.GetClientInterface().SetProvisionedAttributes(
      benchmark_spec
  )
  edw_service_instance.GetClientInterface().Prepare('edw_common')


def WaitForIndexCompletion(
    service: edw_service.EdwService,
    search_table: str,
    index_name: str,
    timeout: int = 1200,
    poll_interval: int = 1,
) -> tuple[float, dict[str, Any]]:
  """Polls until the search index reaches 100% coverage.

  Args:
    service: The EDW service hosting the indexed table.
    search_table: The name of the table containing the index.
    index_name: The name of the index to monitor.
    timeout: Maximum time in seconds to wait for 100% coverage.
    poll_interval: Interval in seconds between completion checks.

  Returns:
    A tuple of (elapsed_seconds, final_query_metadata).

  Raises:
    vm_util.TimeoutExceededRetryError: If coverage does not reach 100% within
      timeout.
  """
  start_time = time.time()

  @vm_util.Retry(
      poll_interval=poll_interval,
      max_retries=-1,
      timeout=timeout,
      fuzz=0,
      retryable_exceptions=(errors.Resource.RetryableGetError,),
  )
  def _PollIndexComplete() -> dict[str, Any]:
    percentage, metadata = service.GetSearchIndexCompletionPercentage(
        search_table, index_name
    )
    if percentage != 100:
      raise errors.Resource.RetryableGetError(
          f'Search index {index_name} on {search_table} is at'
          f' {percentage}% coverage.'
      )
    return metadata

  metadata = _PollIndexComplete()
  return time.time() - start_time, metadata


def Run(benchmark_spec: bm_spec.BenchmarkSpec) -> list[sample.Sample]:
  """Runs the benchmark and returns a list of samples.

  Args:
    benchmark_spec: The benchmark specification. Contains all data that is
      required to run the benchmark.

  Returns:
    A list of sample.Sample objects.
  """
  edw_service_instance = benchmark_spec.edw_service
  base_metadata: dict[str, Any] = edw_service_instance.GetMetadata()
  search_table: str = edw_service.EDW_SEARCH_TABLE_NAME.value
  index_name: str = edw_service.EDW_SEARCH_INDEX_NAME.value

  # Ensure the index does not exist before starting the measurement.
  edw_service_instance.DropSearchIndex(search_table, index_name)

  edw_service_instance.CreateSearchIndex(search_table, index_name)

  time_elapsed, metadata = WaitForIndexCompletion(
      edw_service_instance, search_table, index_name
  )
  final_metadata = base_metadata.copy()
  final_metadata.update(metadata)
  return [
      sample.Sample(
          'search_index_available_time',
          time_elapsed,
          'seconds',
          final_metadata,
      )
  ]


def Cleanup(benchmark_spec: bm_spec.BenchmarkSpec) -> None:
  """Cleans up the benchmark resources.

  Args:
    benchmark_spec: The benchmark specification.
  """
  benchmark_spec.edw_service.Cleanup()

  edw_service_instance = benchmark_spec.edw_service
  search_table: str = edw_service.EDW_SEARCH_TABLE_NAME.value
  index_name: str = edw_service.EDW_SEARCH_INDEX_NAME.value
  edw_service_instance.DropSearchIndex(search_table, index_name)
