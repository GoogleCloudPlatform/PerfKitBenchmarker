# Copyright 2017 PerfKitBenchmarker Authors. All rights reserved.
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
"""Module containing pgbench installation, cleanup and run functions."""

import datetime
import socket
import statistics
import time
from absl import flags
from perfkitbenchmarker import publisher
from perfkitbenchmarker import sample
from perfkitbenchmarker import sql_engine_utils

_PGBENCH_OPEN_FILE_LIMIT = flags.DEFINE_integer(
    'pgbench_open_file_limit',
    None,
    'Override the default linux open file limit (ulimit -n) for pgbench'
    ' execution.',
)

APT_PACKAGES = (
    'postgresql-client-common',
    'postgresql-client',
    'postgresql-contrib',
)


def AptInstall(vm):
  """Installs pgbench on the Debian VM."""
  for package in APT_PACKAGES:
    vm.InstallPackages(package)


def YumInstall(vm):
  """Raises exception when trying to install on yum-based VMs."""
  raise NotImplementedError(
      'PKB currently only supports the installation of pgbench on '
      'Debian-based VMs'
  )


def AptUninstall(vm):
  """Removes pgbench from the Debian VM."""
  remove_str = 'sudo apt-get --purge autoremove -y '
  for package in APT_PACKAGES:
    vm.RemoteCommand(remove_str + package)


def MakeSamplesFromOutput(
    pgbench_stderr, num_clients, num_jobs, additional_metadata
):
  """Creates sample objects from the given pgbench output and metadata.

  Two samples will be returned, one containing a latency list and
  the other a tps (transactions per second) list. Each will contain
  N floating point samples, where N = FLAGS.pgbench_seconds_per_test.

  Args:
    pgbench_stderr: stderr from the pgbench run command
    num_clients: number of pgbench clients used
    num_jobs: number of pgbench jobs (threads) used
    additional_metadata: additional metadata to add to each sample

  Returns:
    A list containing a latency sample and a tps sample. Each sample
    consists of a list of floats, sorted by time that were collected
    by running pgbench with the given client and job counts.
  """
  lines = pgbench_stderr.splitlines()

  # Only parse line that starts with progress:
  lines = list(filter(lambda x: x.startswith('progress:'), lines))
  tps_numbers = [float(line.split(' ')[3]) for line in lines]
  latency_numbers = [float(line.split(' ')[6]) for line in lines]

  metadata = additional_metadata.copy()
  metadata.update({'clients': num_clients, 'jobs': num_jobs})
  tps_metadata = metadata.copy()
  tps_metadata.update({'tps': tps_numbers})
  latency_metadata = metadata.copy()
  latency_metadata.update({'latency': latency_numbers})

  tps_sample = sample.Sample('tps_array', -1, 'tps', tps_metadata)
  latency_sample = sample.Sample('latency_array', -1, 'ms', latency_metadata)
  return [tps_sample, latency_sample]


class PgBenchResults(sample.SampleGroupCollector):
  """Encapsulates pgbench samples grouped by client count."""

  def _GetMetricValue(
      self, samples: list[sample.Sample], metric: str
  ) -> float | None:
    """Returns the mean TPS from a pgbench tps_array sample, if present."""
    for s in samples:
      if s.metric == metric and 'tps' in s.metadata:
        tps_values = s.metadata['tps']
        if tps_values:
          return statistics.mean(tps_values)
    return None


def RunPgBench(
    benchmark_spec,
    relational_db,
    vm,
    test_db_name,
    client_counts,
    job_counts,
    seconds_to_pause,
    seconds_per_test,
    protocol,
    metadata,
    file=None,
    path=None,
) -> PgBenchResults:
  """Run Pgbench on the client VM.

  Args:
    benchmark_spec: Benchmark spec of the run
    relational_db: Relational database object
    vm: Client VM
    test_db_name: The name of the database
    client_counts: Number of client
    job_counts: Number of job
    seconds_to_pause: Seconds to pause between test
    seconds_per_test: Seconds per test
    protocol: Protocol to use for the benchmark
    metadata: Metadata of the benchmark
    file: Filename of the benchmark
    path: File path of the benchmar.

  Returns:
    A PgBenchResults containing all samples grouped by client count.
  """
  # AWS DNS sometimes timeout when running the benchmark
  # https://stackoverflow.com/questions/58179080/occasional-temporary-failure-in-name-resolution-while-connecting-to-aws-aurora
  # Resolve the address to ip address first to avoid DNS failure

  if relational_db.engine_type == sql_engine_utils.SPANNER_POSTGRES:
    connection_string = relational_db.client_vm_query_tools.GetConnectionString(
        database_name=relational_db.client_vm_query_tools.connection_properties.database_name,
    )
  elif relational_db.engine == sql_engine_utils.LAKEBASE_POSTGRES:
    # Lakebase requires the TLS SNI hostname in connections; connecting to a
    # resolved IP address fails with "FATAL: Connection does not have SNI".
    connection_string = relational_db.client_vm_query_tools.GetConnectionString(
        database_name=test_db_name,
    )
  else:
    endpoint = socket.getaddrinfo(
        relational_db.client_vm_query_tools.connection_properties.endpoint,
        relational_db.client_vm_query_tools.connection_properties.port,
    )[0][4][0]

    connection_string = relational_db.client_vm_query_tools.GetConnectionString(
        database_name=test_db_name, endpoint=endpoint
    )

  if file and path:
    metadata['pgbench_file'] = file

  extended_protocol = ''
  if protocol:
    extended_protocol = ' --protocol=' + protocol
  if relational_db.engine_type == sql_engine_utils.SPANNER_POSTGRES:
    extended_protocol = ' --protocol=extended'

  if job_counts and len(client_counts) != len(job_counts):
    raise ValueError('Length of clients and jobs must be the same.')

  results = PgBenchResults()
  for i in range(len(client_counts)):
    time.sleep(seconds_to_pause)
    client = client_counts[i]
    if job_counts:
      jobs = job_counts[i]
    else:
      jobs = min(client, 16)

    relational_db.LogDatabaseDebugInfo()
    start_time = datetime.datetime.now()
    ulimit_cmd = (
        f'ulimit -n {_PGBENCH_OPEN_FILE_LIMIT.value} && '
        if _PGBENCH_OPEN_FILE_LIMIT.value
        else ''
    )
    command = (
        f'{ulimit_cmd}pgbench {connection_string} --client={client} '
        f'--jobs={jobs} --time={seconds_per_test} --progress=1 '
        '-r'
        + extended_protocol
    )
    if file and path:
      command = f'cd {path} && {command} --file={file}'
    try:
      _, stderr = vm.RobustRemoteCommand(command)
    finally:
      end_time = datetime.datetime.now()
      relational_db.LogDatabaseDebugInfo()
    samples = MakeSamplesFromOutput(stderr, client, jobs, metadata)
    samples.extend(relational_db.CollectMetrics(start_time, end_time))
    publisher.PublishRunStageSamples(benchmark_spec, samples)
    results.Add(client, samples)
  return results
