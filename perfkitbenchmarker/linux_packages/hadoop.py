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
"""Module containing Hadoop installation and cleanup functions.

For documentation of commands to run at startup and shutdown, see:
http://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-common/ClusterSetup.html#Hadoop_Startup
"""

import functools
import logging
import os
import posixpath
import re
import time
from typing import Any
from xml.etree import ElementTree

from absl import flags
import bs4
from packaging import version
from perfkitbenchmarker import background_tasks
from perfkitbenchmarker import data
from perfkitbenchmarker import errors
from perfkitbenchmarker import linux_packages
from perfkitbenchmarker import regex_util
from perfkitbenchmarker import virtual_machine
from perfkitbenchmarker import vm_util
import requests

FLAGS = flags.FLAGS

_VERSION = flags.DEFINE_string(
    'hadoop_version',
    None,
    'Version of Hadoop. Defaults to latest. Can be a version prefix like 3.4.',
)
_URL_OVERRIDE = flags.DEFINE_string(
    'hadoop_bin_url', None, 'Specify to override url from HADOOP_URL_BASE.'
)

_BLOCKSIZE_OVERRIDE = flags.DEFINE_integer(
    'hadoop_hdfs_blocksize',
    128,
    'Blocksize in MiB to be used by the HDFS filesystem. '
    'This is the chunksize in which the HDFS file will be divided into.',
)

_CLIENT_READAHEAD_OVERRIDE = flags.DEFINE_integer(
    'hadoop_hdfs_client_readahead',
    None,
    'Client readahead in KiB to be used by the HDFS filesystem. '
    'This is the readahead size in KiB for the HDFS client.',
)

_DFS_REPLICATION_OVERRIDE = flags.DEFINE_integer(
    'hadoop_hdfs_replication',
    None,
    'Default block replication. The actual number of replications can be '
    'specified when the file is created. The default is used if replication is '
    'not specified in create time.',
)

_YARN_SCHEDULER = flags.DEFINE_string(
    'yarn_scheduler',
    None,
    'Override the default YARN Scheduler.',
)

_HADOOP_NAMENODE_OPTS = flags.DEFINE_string(
    'hadoop_namenode_opts',
    None,
    'Additional options to be passed to the HDFS NameNode.',
)

_HADOOP_DATANODE_OPTS = flags.DEFINE_string(
    'hadoop_datanode_opts',
    None,
    'Additional options to be passed to the HDFS DataNode (Hadoop 3+; sets '
    'HDFS_DATANODE_OPTS).',
)

_REDUCE_SLOWSTART_COMPLETEDMAPS = flags.DEFINE_float(
    'hadoop_mapreduce_reduce_slowstart_completedmaps',
    0.95,
    'Fraction of map tasks that must complete before reduce tasks start '
    '(mapreduce.job.reduce.slowstart.completedmaps).',
    lower_bound=0.0,
    upper_bound=1.0,
)

_MAPREDUCE_TASK_IO_SORT_MB = flags.DEFINE_integer(
    'hadoop_mapreduce_task_io_sort_mb',
    None,
    'Total amount of buffer memory in MiB to use while sorting files '
    '(mapreduce.task.io.sort.mb).',
    lower_bound=1,
    upper_bound=2047,
)

_MAPREDUCE_TASK_IO_SORT_FACTOR = flags.DEFINE_integer(
    'hadoop_mapreduce_task_io_sort_factor',
    None,
    'Number of streams to merge at once while sorting files '
    '(mapreduce.task.io.sort.factor).',
    lower_bound=1,
)

_MAPREDUCE_REDUCE_SHUFFLE_PARALLELCOPIES = flags.DEFINE_integer(
    'hadoop_mapreduce_reduce_shuffle_parallelcopies',
    None,
    'Number of parallel transfers run by reduce during the copy(shuffle) phase '
    '(mapreduce.reduce.shuffle.parallelcopies).',
    lower_bound=1,
)

_MAPREDUCE_MAP_OUTPUT_COMPRESS = flags.DEFINE_boolean(
    'hadoop_mapreduce_map_output_compress',
    None,
    'Whether to compress map outputs before sending them over the network '
    '(mapreduce.map.output.compress).',
)

_MAPREDUCE_MAP_OUTPUT_COMPRESS_CODEC = flags.DEFINE_string(
    'hadoop_mapreduce_map_output_compress_codec',
    None,
    'Compression codec class for map outputs '
    '(mapreduce.map.output.compress.codec), e.g. '
    'org.apache.hadoop.io.compress.Lz4Codec. Only takes effect when '
    '--hadoop_mapreduce_map_output_compress=true.',
)

_IO_FILE_BUFFER_SIZE = flags.DEFINE_integer(
    'hadoop_io_file_buffer_size',
    None,
    'Size of buffer in bytes for use in sequence files (io.file.buffer.size).',
    lower_bound=1,
)

_DFS_DATANODE_MAX_TRANSFER_THREADS = flags.DEFINE_integer(
    'hadoop_hdfs_datanode_max_transfer_threads',
    None,
    'Maximum number of threads to use for transferring data in and out of the '
    'DataNode (dfs.datanode.max.transfer.threads).',
    lower_bound=1,
)

_DFS_NAMENODE_HANDLER_COUNT = flags.DEFINE_integer(
    'hadoop_hdfs_namenode_handler_count',
    None,
    'Number of server threads for the NameNode (dfs.namenode.handler.count).',
    lower_bound=1,
)

# Schedule slightly more tasks than vCPUs. This was found to be optimal for
# sorting 240 GB using standard GCE virtual machines with sufficient disk.
# Using a grid seach.
# TODO(pclay): Confirm results generalize to larger data sizes.
_MAP_SLOTS_PER_CORE = flags.DEFINE_float(
    'hadoop_map_slots_per_core',
    1.5,
    'Number of map tasks to schedule per core.',
)
_REDUCE_SLOTS_PER_CORE = flags.DEFINE_float(
    'hadoop_reduce_slots_per_core',
    4 / 3,
    'Number of reduce tasks to schedule per core.',
)

DATA_FILES = [
    'hadoop/core-site.xml.j2',
    'hadoop/yarn-site.xml.j2',
    'hadoop/hdfs-site.xml.j2',
    'hadoop/mapred-site.xml.j2',
    'hadoop/hadoop-env.sh.j2',
    'hadoop/workers.j2',
]
START_HADOOP_SCRIPT = 'hadoop/start-hadoop.sh.j2'

HADOOP_URL_BASE = 'https://dlcdn.apache.org/hadoop/common'
HADOOP_VERSION_DIR_PATTERN = re.compile(r'hadoop-([0-9.]+)/')
MAVEN_CENTRAL_BASE = 'https://repo1.maven.org/maven2'
# Starting in Hadoop 3.4.3, Apache distributes binary tarballs as lean archives
# that exclude the AWS SDK v2 bundle JAR required by hadoop-aws (S3A).
HADOOP_LEAN_TARBALL_MIN_VERSION = version.Version('3.4.3')

HADOOP_DIR = posixpath.join(linux_packages.INSTALL_DIR, 'hadoop')
HADOOP_BIN = posixpath.join(HADOOP_DIR, 'bin')
HADOOP_SBIN = posixpath.join(HADOOP_DIR, 'sbin')
HADOOP_CONF_DIR = posixpath.join(HADOOP_DIR, 'etc', 'hadoop')
HADOOP_PRIVATE_KEY = posixpath.join(HADOOP_CONF_DIR, 'hadoop_keyfile')
HADOOP_LIB_DIR = posixpath.join(HADOOP_DIR, 'share', 'hadoop', 'common', 'lib')
HADOOP_TOOLS_DIR = posixpath.join(HADOOP_DIR, 'share', 'hadoop', 'tools', 'lib')

HADOOP_CMD = posixpath.join(HADOOP_BIN, 'hadoop')
HDFS_CMD = posixpath.join(HADOOP_BIN, 'hdfs')
YARN_CMD = posixpath.join(HADOOP_BIN, 'yarn')


@functools.lru_cache()
def HadoopVersion() -> version.Version:
  """Get provided or latest stable HadoopVersion."""
  requested_version = None
  if _VERSION.value:
    requested_version = version.Version(str(_VERSION.value))
    if len(requested_version.release) >= 3:
      return requested_version
  if _URL_OVERRIDE.value:
    extracted_version = re.search(
        r'[0-9]+\.[0-9]+\.[0-9]+', _URL_OVERRIDE.value
    )
    if extracted_version:
      return version.Version(extracted_version.group(0))
    else:
      raise errors.Config.InvalidValue(
          'Cannot parse version out of --hadoop_bin_url please pass '
          '--hadoop_version as well.'
      )
  response = requests.get(HADOOP_URL_BASE)
  if not response.ok:
    raise errors.Setup.MissingExecutableError(
        'Could not load ' + HADOOP_URL_BASE
    )
  soup = bs4.BeautifulSoup(response.content, 'html.parser')
  found_versions = []
  for link in soup.find_all('a', href=HADOOP_VERSION_DIR_PATTERN):
    match = re.match(HADOOP_VERSION_DIR_PATTERN, link.get('href'))  # pyrefly: ignore[missing-attribute]
    if match:
      found_version = version.Version(match.group(1))
      if (
          requested_version is None
          or found_version.release[: len(requested_version.release)]
          == requested_version.release
      ):
        found_versions.append(found_version)
  if not found_versions:
    raise errors.Setup.MissingExecutableError(
        'Could not find valid hadoop versions at ' + HADOOP_URL_BASE
    )
  return max(found_versions)


def _GetHadoopURL():
  """Gets the Hadoop download url based on flags.

  The default is to look for the version `--hadoop_version` to download.

  Returns:
    The Hadoop download url.
  """

  return '{0}/hadoop-{1}/hadoop-{1}.tar.gz'.format(
      HADOOP_URL_BASE, HadoopVersion()
  )


def CheckPrerequisites():
  """Verifies that the required resources are present.

  Raises:
    perfkitbenchmarker.data.ResourceNotFound: On missing resource.
  """
  for resource in DATA_FILES + [START_HADOOP_SCRIPT]:
    data.ResourcePath(resource)


@vm_util.Retry(poll_interval=10)
def _Install(vm):
  """Installs Hadoop on the VM."""
  # Not all benhmarks know they are installing Hadooop so re-validate here.
  CheckPrerequisites()
  vm.Install('openjdk')
  vm.Install('curl')
  hadoop_url = FLAGS.hadoop_bin_url or _GetHadoopURL()

  vm.RemoteCommand(
      (
          'mkdir -p {0} && curl -L {1} | tar -C {0} --strip-components=1 -xzf -'
      ).format(HADOOP_DIR, hadoop_url)
  )


def YumInstall(vm):
  """Installs Hadoop on the VM."""
  vm.InstallPackages('snappy')
  _Install(vm)


def AptInstall(vm):
  """Installs Hadoop on the VM."""
  vm.InstallPackages('libsnappy1v5')
  _Install(vm)


def InstallGcsConnector(vm, install_dir=HADOOP_LIB_DIR):
  """Install the GCS connector for Hadoop, which allows I/O to GCS."""
  if HadoopVersion() >= version.Version('3.5'):
    # Hadoop 3.5+ bundles hadoop-gcp in share/hadoop/common/lib, which conflicts
    # with the standalone gcs-connector jar.
    logging.info(
        'Hadoop %s or higher is installed, skipping GCS connector'
        ' installation.',
        HadoopVersion(),
    )
    return
  connector_url = (
      'https://storage.googleapis.com/hadoop-lib/gcs/'
      'gcs-connector-hadoop{}-latest.jar'.format(HadoopVersion().major)
  )
  vm.RemoteCommand('cd {} && curl -O {}'.format(install_dir, connector_url))


@functools.lru_cache()
def _AwsSdkBundleVersion(hadoop_version: version.Version) -> str:
  """Gets the AWS SDK v2 bundle version for the given Hadoop release."""
  pom_url = (
      f'{MAVEN_CENTRAL_BASE}/org/apache/hadoop/hadoop-project/'
      f'{hadoop_version}/hadoop-project-{hadoop_version}.pom'
  )
  response = requests.get(pom_url, timeout=30)
  if not response.ok:
    raise errors.Setup.MissingExecutableError('Could not load ' + pom_url)
  try:
    root = ElementTree.fromstring(response.content)
  except ElementTree.ParseError as e:
    raise errors.Setup.MissingExecutableError(
        f'Could not parse POM at {pom_url}'
    ) from e
  sdk_version = root.findtext('.//{*}properties/{*}aws-java-sdk-v2.version')
  if not sdk_version or not sdk_version.strip():
    raise errors.Setup.MissingExecutableError(
        f'Could not find aws-java-sdk-v2.version in {pom_url}'
    )
  return sdk_version.strip()


@vm_util.Retry(
    poll_interval=10,
    retryable_exceptions=(
        errors.VirtualMachine.RemoteCommandError,
        requests.RequestException,
    ),
)
def InstallAwsSdkBundle(vm: virtual_machine.BaseVirtualMachine) -> None:
  """Installs the AWS SDK v2 bundle JAR for Hadoop 3.4.3+ lean tarballs."""
  hadoop_version = HadoopVersion()
  if hadoop_version < HADOOP_LEAN_TARBALL_MIN_VERSION:
    logging.info(
        'Hadoop %s already bundles the AWS SDK, skipping AWS SDK bundle'
        ' installation.',
        hadoop_version,
    )
    return
  sdk_version = _AwsSdkBundleVersion(hadoop_version)
  bundle_url = (
      f'{MAVEN_CENTRAL_BASE}/software/amazon/awssdk/bundle/'
      f'{sdk_version}/bundle-{sdk_version}.jar'
  )
  vm.RemoteCommand(f'cd {HADOOP_LIB_DIR} && curl -fsSL -O {bundle_url}')


# Scheduling constants.
# Give 90% of VM memory to YARN for scheduling.
# This is roguhly consistent with Dataproc 2.0+
YARN_MEMORY_FRACTION = 0.9
# Give 80% of the memory YARN schedules to the JVM Heap space.
# This is probably conservative on more memory mahcines, but is a traditonal
# rule of thumb.
HEAP_MEMORY_RATIO = 0.8


def _RenderConfig(
    vm,
    master,
    workers,
    memory_fraction=YARN_MEMORY_FRACTION,
    configure_s3=False,
):
  """Load Hadoop Condfiguration on VM."""
  # Use first worker to get worker configuration
  worker = workers[0]
  num_workers = len(workers)
  worker_cores = worker.NumCpusForBenchmark()
  yarn_memory_mb = int((worker.total_memory_kb / 1024) * memory_fraction)
  # Reserve 1 GB per worker for AppMaster containers.
  usable_memory_mb = yarn_memory_mb - 1024

  # YARN generally schedules based on memory (and ignores cores). We invert this
  # by calculating memory in terms of cores. This means that changing
  # machine memory will not change scheduling simply change the memory given to
  # each task.
  maps_per_node = int(worker_cores * _MAP_SLOTS_PER_CORE.value)
  map_memory_mb = usable_memory_mb // maps_per_node
  map_heap_mb = int(map_memory_mb * HEAP_MEMORY_RATIO)

  reduces_per_node = int(worker_cores * _REDUCE_SLOTS_PER_CORE.value)
  reduce_memory_mb = usable_memory_mb // reduces_per_node
  reduce_heap_mb = int(reduce_memory_mb * HEAP_MEMORY_RATIO)

  # This property is only used for generating data like teragen.
  # Divide 2 to avoid tiny files on large clusters.
  num_map_tasks = maps_per_node * num_workers
  # This determines the number of reduce tasks in Terasort and is critical to
  # scale with the cluster.
  num_reduce_tasks = reduces_per_node * num_workers
  block_size = _BLOCKSIZE_OVERRIDE.value * 1024 * 1024

  dfs_data_paths = None
  mapreduce_cluster_local_paths = None

  if vm.scratch_disks:
    scratch_dir = posixpath.join(vm.GetScratchDir(), 'hadoop')
    dfs_data_paths = ','.join([
        'file://' + posixpath.join(vm.GetScratchDir(i), 'hadoop', 'dfs', 'data')
        for i in range(len(vm.scratch_disks))
    ])
    mapreduce_cluster_local_paths = ','.join([
        posixpath.join(vm.GetScratchDir(i), 'hadoop', 'mapred', 'local')
        for i in range(len(vm.scratch_disks))
    ])
    # according to mapred-default.xml, the paths for mapreduce.cluster.local.dir
    # need to be existing, otherwise they will be ignored.
    _MakeFolders(
        mapreduce_cluster_local_paths,
        vm,
    )
  else:
    scratch_dir = posixpath.join('/tmp/pkb/local_scratch', 'hadoop')

  optional_tools = None
  if configure_s3:
    optional_tools = 'hadoop-aws'

  context = {
      'master_ip': master.internal_ip,
      'worker_ips': [vm.internal_ip for vm in workers],
      'scratch_dir': scratch_dir,
      'worker_vcpus': worker_cores,
      'hadoop_private_key': HADOOP_PRIVATE_KEY,
      'user': vm.user_name,
      'yarn_memory_mb': yarn_memory_mb,
      'map_memory_mb': map_memory_mb,
      'map_heap_mb': map_heap_mb,
      'num_map_tasks': num_map_tasks,
      'reduce_memory_mb': reduce_memory_mb,
      'reduce_heap_mb': reduce_heap_mb,
      'num_reduce_tasks': num_reduce_tasks,
      'configure_s3': configure_s3,
      'optional_tools': optional_tools,
      'block_size': block_size,
      'dfs_data_paths': dfs_data_paths,
      'mapreduce_cluster_local_paths': mapreduce_cluster_local_paths,
      'hadoop_namenode_opts': _HADOOP_NAMENODE_OPTS.value,
      'hadoop_datanode_opts': _HADOOP_DATANODE_OPTS.value,
      'dfs_replication': _DFS_REPLICATION_OVERRIDE.value,
      'yarn_scheduler': _YARN_SCHEDULER.value,
      'client_readahead': _CLIENT_READAHEAD_OVERRIDE.value,
      'reduce_slowstart_completedmaps': _REDUCE_SLOWSTART_COMPLETEDMAPS.value,
      'mapreduce_task_io_sort_mb': _MAPREDUCE_TASK_IO_SORT_MB.value,
      'mapreduce_task_io_sort_factor': _MAPREDUCE_TASK_IO_SORT_FACTOR.value,
      'mapreduce_reduce_shuffle_parallelcopies': (
          _MAPREDUCE_REDUCE_SHUFFLE_PARALLELCOPIES.value
      ),
      'mapreduce_map_output_compress': _MAPREDUCE_MAP_OUTPUT_COMPRESS.value,
      'mapreduce_map_output_compress_codec': (
          _MAPREDUCE_MAP_OUTPUT_COMPRESS_CODEC.value
      ),
      'io_file_buffer_size': _IO_FILE_BUFFER_SIZE.value,
      'dfs_datanode_max_transfer_threads': (
          _DFS_DATANODE_MAX_TRANSFER_THREADS.value
      ),
      'dfs_namenode_handler_count': _DFS_NAMENODE_HANDLER_COUNT.value,
  }

  for file_name in DATA_FILES:
    file_path = data.ResourcePath(file_name)
    if file_name == 'hadoop/workers.j2' and HadoopVersion() < version.Version(
        '3'
    ):
      file_name = 'hadoop/slaves.j2'
    remote_path = posixpath.join(HADOOP_CONF_DIR, os.path.basename(file_name))
    if file_name.endswith('.j2'):
      vm.RenderTemplate(file_path, os.path.splitext(remote_path)[0], context)
    else:
      vm.RemoteCopy(file_path, remote_path)


def _MakeFolders(paths_split_by_comma, vm):
  vm.RemoteCommand(
      ('mkdir -p {}').format(' '.join(paths_split_by_comma.split(',')))
  )


def _GetHDFSOnlineNodeCount(master):
  cmd = HDFS_CMD + ' dfsadmin -report'
  stdout = master.RemoteCommand(cmd)[0]
  avail_str = regex_util.ExtractGroup(r'Live datanodes\s+\((\d+)\):', stdout)
  return int(avail_str)


def _GetYARNOnlineNodeCount(master):
  cmd = YARN_CMD + ' node -list -all'
  stdout = master.RemoteCommand(cmd)[0]
  return len(re.findall(r'RUNNING', stdout))


def ConfigureAndStart(master, workers, start_yarn=True, configure_s3=False):
  """Configure hadoop on a cluster.

  Args:
    master: VM. Master VM - will be the HDFS NameNode, YARN ResourceManager.
    workers: List of VMs. Each VM will run an HDFS DataNode, YARN node.
    start_yarn: bool. Start YARN and JobHistory server? Set to False if HDFS is
      the only service required. Default: True.
    configure_s3: Whether to configure Hadoop to access S3.
  """
  vms = [master] + workers
  # If there are no workers set up in pseudo-distributed mode, where the master
  # node runs the worker daemons.
  workers = workers or [master]
  fn = functools.partial(
      _RenderConfig, master=master, workers=workers, configure_s3=configure_s3
  )
  background_tasks.RunThreaded(fn, vms)

  master.RemoteCommand(
      "rm -f {0} && ssh-keygen -q -t rsa -N '' -f {0}".format(
          HADOOP_PRIVATE_KEY
      )
  )

  public_key = master.RemoteCommand('cat {}.pub'.format(HADOOP_PRIVATE_KEY))[0]

  def AddKey(vm):
    vm.RemoteCommand('echo "{}" >> ~/.ssh/authorized_keys'.format(public_key))

  # Add unmanaged Hadoop bin path to the environment PATH so that
  # hadoop/yarn/hdfs commands can be ran without specifying the full path.
  def ExportHadoopBinPath(vm):
    vm.RemoteCommand(
        'echo "export PATH=$PATH:{}" >> ~/.bashrc && source ~/.bashrc'.format(
            HADOOP_BIN
        )
    )

  background_tasks.RunThreaded(AddKey, vms)
  background_tasks.RunThreaded(ExportHadoopBinPath, vms)

  context = {
      'hadoop_dir': HADOOP_DIR,
      'vm_ips': [vm.internal_ip for vm in vms],
      'start_yarn': start_yarn,
  }

  # HDFS setup and formatting, YARN startup
  script_path = posixpath.join(HADOOP_DIR, 'start-hadoop.sh')
  master.RenderTemplate(
      data.ResourcePath(START_HADOOP_SCRIPT), script_path, context=context
  )
  master.RemoteCommand('bash {}'.format(script_path))

  logging.info('Sleeping 10s for Hadoop nodes to join.')
  time.sleep(10)

  logging.info('Checking HDFS status.')
  hdfs_online_count = _GetHDFSOnlineNodeCount(master)
  if hdfs_online_count != len(workers):
    raise ValueError(
        'Not all nodes running HDFS: {} < {}'.format(
            hdfs_online_count, len(workers)
        )
    )
  else:
    logging.info('HDFS running on all %d workers', len(workers))

  if start_yarn:
    logging.info('Checking YARN status.')
    yarn_online_count = _GetYARNOnlineNodeCount(master)
    if yarn_online_count != len(workers):
      raise ValueError(
          'Not all nodes running YARN: {} < {}'.format(
              yarn_online_count, len(workers)
          )
      )
    else:
      logging.info('YARN running on all %d workers', len(workers))


def GetHadoopData() -> dict[str, Any]:
  """Returns Hadoop tuning flag metadata for configured non-default options."""
  metadata = {}
  if _HADOOP_NAMENODE_OPTS.value:
    metadata['hadoop_namenode_opts'] = _HADOOP_NAMENODE_OPTS.value
  if _HADOOP_DATANODE_OPTS.value:
    metadata['hadoop_datanode_opts'] = _HADOOP_DATANODE_OPTS.value
  if (
      _REDUCE_SLOWSTART_COMPLETEDMAPS.value
      != _REDUCE_SLOWSTART_COMPLETEDMAPS.default
  ):
    metadata[_REDUCE_SLOWSTART_COMPLETEDMAPS.name] = (
        _REDUCE_SLOWSTART_COMPLETEDMAPS.value
    )
  for flag_holder in (
      _MAPREDUCE_TASK_IO_SORT_MB,
      _MAPREDUCE_TASK_IO_SORT_FACTOR,
      _MAPREDUCE_REDUCE_SHUFFLE_PARALLELCOPIES,
      _MAPREDUCE_MAP_OUTPUT_COMPRESS,
      _MAPREDUCE_MAP_OUTPUT_COMPRESS_CODEC,
      _IO_FILE_BUFFER_SIZE,
      _DFS_DATANODE_MAX_TRANSFER_THREADS,
      _DFS_NAMENODE_HANDLER_COUNT,
  ):
    if flag_holder.value is not None:
      metadata[flag_holder.name] = flag_holder.value
  return metadata
