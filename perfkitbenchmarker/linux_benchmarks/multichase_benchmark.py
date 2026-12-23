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
"""Runs a benchmark from the multichase benchmark suite.

multichase is a pointer chaser benchmark. It measures the average latency of
pointer-chase operations.

multichase codebase: https://github.com/google/multichase
"""

import itertools
import logging
import posixpath
import re
from absl import flags
from perfkitbenchmarker import configs
from perfkitbenchmarker import errors
from perfkitbenchmarker import flag_util
from perfkitbenchmarker import sample
from perfkitbenchmarker import units
from perfkitbenchmarker.linux_packages import multichase
from perfkitbenchmarker.linux_packages import numactl

_CHASES_WITHOUT_ARGS = (
    'simple',
    'incr',
    't0',
    't1',
    't2',
    'nta',
    'movdqa',
    'movntdqa',
    'parallel2',
    'parallel3',
    'parallel4',
    'parallel5',
    'parallel6',
    'parallel7',
    'parallel8',
    'parallel9',
    'parallel10',
)
_CHASES_WITH_ARGS = 'critword', 'critword2', 'work'

# Dict mapping possible chase types accepted by the multichase -c flag to a
# boolean indicating whether the chase requires an integer argument. For
# example, the 'simple' chase type does not require an argument and is specified
# as `multichase -c simple`, but the 'work' chase type requires an argument and
# is specified as `multichase -c work:N`.
_CHASES = {
    c: c in _CHASES_WITH_ARGS for c in _CHASES_WITHOUT_ARGS + _CHASES_WITH_ARGS
}

_BENCHMARK_SPECIFIC_VM_STATE_ATTR = 'multichase_vm_state'
_NOT_ENOUGH_CPUS = 'error: more threads than cpus available'

BENCHMARK_NAME = 'multichase'
BENCHMARK_CONFIG = """
multichase:
  description: >
      Run a benchmark from the multichase benchmark suite.
  vm_groups:
    default:
      vm_spec: *default_dual_core
  flags:
    enable_transparent_hugepages: True
"""

FLAGS = flags.FLAGS


class _MemorySizeParser(flag_util.UnitsParser):
  syntactic_help = (
      'An explicit memory size that must be convertible to an integer number '
      "of bytes (e.g. '7.5 MiB') or a percentage of the total memory rounded "
      "down to the next integer byte (e.g. '97.5%', which translates to "
      '1046898278 bytes if a total of 1 GiB memory is available).'
  )

  def __init__(self):
    super().__init__(convertible_to=(units.byte, units.percent))

  def parse(self, inp):
    """Parse the input.

    Args:
      inp: string or units.Quantity.

    Returns:
      A units.Quantity.

    Raises:
      ValueError: If the input cannot be parsed, or if it parses to a value that
          does not meet the requirements described in self.syntactic_help.
    """
    size = super().parse(inp)
    if size.units != units.percent:
      size_byte_count = size.to(units.byte).magnitude
      if size_byte_count != int(size_byte_count):
        raise ValueError(
            'Expression {!r} parses to memory size {!r}, which is not '
            'convertible to an integer number of bytes.'.format(inp, str(size))
        )
    return size


_MEMORY_SIZE_PARSER = _MemorySizeParser()
_UNITS_SERIALIZER = flag_util.UnitsSerializer()
_DEFAULT_MEMORY_SIZE_MIN = units.Quantity('1 KiB')
# Multichase will OOM on long chases with more than 25% of total RAM.
_DEFAULT_MEMORY_SIZE_MAX = units.Quantity('25%')
_DEFAULT_STRIDE_SIZE = units.Quantity('1 KiB')


def _DefineMemorySizeFlag(name, default, help, flag_values=FLAGS, **kwargs):
  flags.DEFINE(
      _MEMORY_SIZE_PARSER,
      name,
      default,
      help,
      flag_values,
      _UNITS_SERIALIZER,
      **kwargs,
  )


_MULTICHASE = 'multichase'
_MULTILOAD = 'multiload'
MULTICHASE_BENCHMARKS = [_MULTICHASE, _MULTILOAD]
flags.DEFINE_list(
    'multichase_benchmarks',
    MULTICHASE_BENCHMARKS,
    'The multichase benchmark(s) to run.',
)


flags.DEFINE_enum(
    'multichase_chase_type',
    'simple',
    sorted(_CHASES),
    'Chase type to use when executing multichase. Passed to multichase via its '
    '-c flag.',
)
flags.DEFINE_integer(
    'multichase_chase_arg',
    1,
    'Argument to refine the chase type specified with --multichase_chase_type. '
    'Applicable for the following types: {}.'.format(
        ', '.join(_CHASES_WITH_ARGS)
    ),
)
flag_util.DEFINE_integerlist(
    'multichase_thread_count',
    flag_util.IntegerList([1]),
    'Number of threads (one per core), to use when executing multichase. '
    'Passed to multichase via its -t flag.',
    module_name=__name__,
)

# TODO(user): Unitfy multiload_thread_count with multichase_thread_count.
flags.DEFINE_integer(
    'multiload_thread_count',
    None,
    'Number of threads to use when executing multiload. Different from '
    'multichase_thread_count, and is passed to multiload via its -t flag. '
    'When unset use the number of vCPUs on the machine.',
)
flags.DEFINE_integer(
    'multiload_num_samples',
    50,
    'Multiload -n parameter',
)
flags.DEFINE_string(
    'multiload_buffer_size',
    '1G',
    'Multiload -m parameter',
)
flags.DEFINE_integer(
    'multiload_delay',
    1,
    'Multiload -d parameter',
)
flags.DEFINE_string(
    'multiload_traffic_pattern',
    'stream-triad',
    'Multiload -l parameter',
)
_DefineMemorySizeFlag(
    'multichase_memory_size_min',
    _DEFAULT_MEMORY_SIZE_MIN,
    'Memory size to use when executing multichase. Passed to multichase via '
    'its -m flag. If it differs from multichase_memory_size_max, then '
    'multichase is executed multiple times, starting with a memory size equal '
    'to the min and doubling while the memory size does not exceed the max. '
    'Can be specified as a percentage of the total memory on the machine.',
)
_DefineMemorySizeFlag(
    'multichase_memory_size_max',
    _DEFAULT_MEMORY_SIZE_MAX,
    'Memory size to use when executing multichase. Passed to multichase via '
    'its -m flag. If it differs from multichase_memory_size_min, then '
    'multichase is executed multiple times, starting with a memory size equal '
    'to the min and doubling while the memory size does not exceed the max. '
    'Can be specified as a percentage of the total memory on the machine.',
)
_DefineMemorySizeFlag(
    'multichase_stride_size_min',
    _DEFAULT_STRIDE_SIZE,
    'Stride size to use when executing multichase. Passed to multichase via '
    'its -s flag. If it differs from multichase_stride_size_max, then '
    'multichase is executed multiple times, starting with a stride size equal '
    'to the min and doubling while the stride size does not exceed the max. '
    'Can be specified as a percentage of the maximum memory (-m flag) of each '
    'multichase execution.',
)
_DefineMemorySizeFlag(
    'multichase_stride_size_max',
    _DEFAULT_STRIDE_SIZE,
    'Stride size to use when executing multichase. Passed to multichase via '
    'its -s flag. If it differs from multichase_stride_size_min, then '
    'multichase is executed multiple times, starting with a stride size equal '
    'to the min and doubling while the stride size does not exceed the max. '
    'Can be specified as a percentage of the maximum memory (-m flag) of each '
    'multichase execution.',
)
flags.DEFINE_string(
    'multichase_numactl_options',
    '--localalloc',
    'If provided, numactl is used to control memory placement and process '
    'CPU affinity. Examples: "--membind=0" or "--cpunodebind=0".',
)
_NUMA_BIND_LOCAL = 'local'
_NUMA_BIND_MAX_DISTANCE = 'max_distance'
_NUMA_BIND_MODE = flags.DEFINE_enum(
    'multichase_numa_bind_mode',
    None,
    [_NUMA_BIND_LOCAL, _NUMA_BIND_MAX_DISTANCE],
    'If set, overrides --multichase_numactl_options with options derived from '
    'the NUMA distance matrix the VM reports, so that a single config gives a '
    'meaningful answer on any shape without hard-coding node indices. CPUs are '
    'always bound to the lowest-numbered node with CPUs (the node multichase '
    'pins itself to anyway). "local" binds memory to that same node and gives '
    'the best-case latency; "max_distance" binds memory to the node furthest '
    'from it and gives the worst-case (typically cross-socket) latency. Note '
    'that --membind is strict, so pair this with a '
    '--multichase_memory_size_max that fits in a single node.',
)
_MULTILOAD_NUMACTL_OPTIONS = flags.DEFINE_string(
    'multiload_numactl_options',
    '',
    'If provided, numactl is used to control memory placement and process '
    'CPU affinity when executing multiload. Examples: "--localalloc" or '
    '"--cpunodebind=0 --membind=1". If CPU affinity is restricted, pair '
    'with --multiload_thread_count (or use --multiload_numa_bind_mode).',
)
_MULTILOAD_NUMA_BIND_MODE = flags.DEFINE_enum(
    'multiload_numa_bind_mode',
    None,
    [_NUMA_BIND_LOCAL, _NUMA_BIND_MAX_DISTANCE],
    'If set, overrides --multiload_numactl_options with options derived from '
    'the NUMA distance matrix the VM reports, matching '
    '--multichase_numa_bind_mode semantics ("local" or "max_distance"). '
    'When --multiload_thread_count is unset, defaults to the number of vCPUs '
    'on the bound CPU node. Note that --membind is strict and multiload '
    'allocates --multiload_buffer_size per thread, so ensure '
    '(threads * buffer_size) fits in a single NUMA node.',
)
flags.DEFINE_string(
    'multichase_additional_flags',
    '-T 8m -L',
    "Additional flags to use when executing multichase. Example: '-O 16 -y'.",
)
flags.DEFINE_bool(
    'skip_default_multiload_run',
    False,
    'If true, skip the default run of multiload with the'
    ' stream-triad-nontemporal-injection-delay traffic pattern.',
)
_WARMUP_ITERATIONS = flags.DEFINE_integer(
    'multiload_warmup_iterations',
    100,
    'If set, add an initial default run of multiload with this many iterations'
    ' and thestream-triad-nontemporal-injection-delay traffic pattern. '
    ' The results of this run are not recorded.',
)


def _TranslateMemorySize(get_total_memory, size):
  """Translates a value parsed from a memory size flag to a byte count.

  Args:
    get_total_memory: Function that accepts no arguments and returns an integer
      specifying the total amount of memory available in bytes.
    size: units.Quantity specifying either an explicit memory size in a unit
      convertible to bytes or a percentage of the total memory.

  Returns:
    int expressing the specified memory size in bytes.
  """
  if size.units == units.percent:
    return int(get_total_memory() * size.magnitude / 100.0)
  return int(size.to(units.byte).magnitude)


def _IterMemorySizes(get_total_memory, min_size, max_size):
  """Iterates over a range of memory sizes determined by a min and max.

  Args:
    get_total_memory: Function that accepts no arguments and returns an integer
      specifying the total amount of memory available.
    min_size: units.Quantity specifying either an explicit memory size in a unit
      convertible to bytes or a percentage of the total memory.
    max_size: units.Quantity specifying either an explicit memory size in a unit
      convertible to bytes or a percentage of the total memory.

  Yields:
    int expressing memory sizes in bytes. The first yielded value is the
    specified minimum size, each subsequent yielded value is twice the previous,
    and no yielded values are greater than the specified maximum size. If
    max_size specifies a size that is less than min_size, no values are yielded.
  """
  min_bytes = _TranslateMemorySize(get_total_memory, min_size)
  max_bytes = _TranslateMemorySize(get_total_memory, max_size)
  size = min_bytes
  while size <= max_bytes:
    yield size
    size *= 2


def GetConfig(user_config):
  return configs.LoadConfig(BENCHMARK_CONFIG, user_config, BENCHMARK_NAME)


def CheckPrerequisites(benchmark_config):
  """Performs input verification checks.

  Raises:
    ValueError: If an invalid combination of flag values is specified.
  """
  chase_type = FLAGS.multichase_chase_type
  if not _CHASES[chase_type] and FLAGS['multichase_chase_arg'].present:
    raise ValueError(
        'Cannot use --multichase_chase_arg with chase type {0!r}. Chase type '
        '{0!r} does not require an argument.'.format(chase_type)
    )


class _MultichaseSpecificState:
  """State specific to this benchmark that must be preserved between PKB stages.

  An instance of this class is attached to the VM as an attribute and is
  therefore preserved as part of the pickled BenchmarkSpec between PKB stages.

  Attributes:
    dir: Optional string. Path of a directory on the remote machine where files
      files related to this benchmark are stored.
    multichase_dir: Optional string. Path of a directory on the remote machine
      where multichase files are stored. A subdirectory within dir.
  """

  def __init__(self):
    self.dir = None
    self.multichase_dir = None


def Prepare(benchmark_spec):
  """Install multichase on the VM.

  Args:
    benchmark_spec: BenchmarkSpec.
  """
  vm = benchmark_spec.vms[0]
  vm_state = _MultichaseSpecificState()
  setattr(vm, _BENCHMARK_SPECIFIC_VM_STATE_ATTR, vm_state)
  vm.Install('multichase')
  vm.Install('numactl')
  remote_benchmark_dir = '_'.join(('pkb', FLAGS.run_uri, benchmark_spec.uid))
  vm.RemoteCommand('mkdir ' + remote_benchmark_dir)
  vm_state.dir = remote_benchmark_dir
  vm_state.multichase_dir = posixpath.join(vm_state.dir, 'multichase')
  vm.RemoteCommand(
      'cp -ar {} {}'.format(multichase.INSTALL_PATH, vm_state.multichase_dir)
  )


def Run(benchmark_spec):
  """Run multichase and multiload benchmarks on the VM.

  Args:
    benchmark_spec: BenchmarkSpec.

  Returns:
    A list of sample.Sample objects.
  """
  samples = []
  if _MULTICHASE in FLAGS.multichase_benchmarks:
    samples.extend(RunMultichase(benchmark_spec))
  # TODO(user): Split multiload into a separate benchmark so multichase
  # and multiload can share placement flags instead of duplicating them.
  if _MULTILOAD in FLAGS.multichase_benchmarks:
    if _WARMUP_ITERATIONS.value:
      RunMultiload(
          benchmark_spec,
          num_samples=_WARMUP_ITERATIONS.value,
          buffer_size=FLAGS.multiload_buffer_size,
      )
    samples.extend(
        RunMultiload(
            benchmark_spec,
            FLAGS.multiload_num_samples,
            FLAGS.multiload_buffer_size,
            FLAGS.multiload_delay,
            FLAGS.multiload_traffic_pattern,
        )
    )
    if not FLAGS.skip_default_multiload_run:
      samples.extend(
          RunMultiload(
              benchmark_spec,
              buffer_size=FLAGS.multiload_buffer_size,
          )
      )
  return samples


def _ResolveNumactlOptions(
    vm,
    bind_mode_flag: flags.FlagHolder[str | None] = _NUMA_BIND_MODE,
    raw_options: str | None = None,
) -> str:
  """Returns the numactl options to prefix multichase/multiload with.

  Honors `bind_mode_flag` when set, otherwise passes `raw_options` (defaulting
  to `--multichase_numactl_options`) straight through.

  Args:
    vm: VirtualMachine the benchmark runs on.
    bind_mode_flag: Enum flag holder specifying `'local'` or `'max_distance'`.
    raw_options: Explicit `numactl` option string to use when `bind_mode_flag`
      is unset, or `None` to fall back to `FLAGS.multichase_numactl_options`.

  Returns:
    The `numactl` option string, or `''` for no `numactl` at all.

  Raises:
    errors.Benchmarks.RunError: If the VM reports no NUMA nodes with available
      CPUs, or if `max_distance` cannot find any NUMA node with memory in the
      distance matrix.
  """
  bind_mode = bind_mode_flag.value
  if not bind_mode:
    return (
        FLAGS.multichase_numactl_options
        if raw_options is None
        else raw_options.strip()
    )

  numa_cpus = {node: cpus for node, cpus in numactl.GetNuma(vm).items() if cpus}
  if not numa_cpus:
    raise errors.Benchmarks.RunError(
        f'Cannot honor --{bind_mode_flag.name}={bind_mode}: the VM reports no'
        ' NUMA nodes with available CPUs.'
    )
  # multichase/multiload pin thread N to the Nth CPU they are allowed to run on,
  # so with no further restriction thread 0 always lands on the lowest-numbered
  # node that has CPUs. Make that explicit so the memory binding below is
  # relative to a known node.
  cpu_node = min(numa_cpus)
  if bind_mode == _NUMA_BIND_LOCAL:
    memory_node = cpu_node
  else:
    distances = numactl.GetNumaDistances(vm).get(cpu_node, {})
    # Only nodes that actually have memory are valid --membind targets, and a
    # strict --membind to a memoryless node would fail the run outright.
    memory_sizes = numactl.GetNumaMemory(vm)
    candidates = [node for node in distances if memory_sizes.get(node)]
    if not candidates:
      raise errors.Benchmarks.RunError(
          f'Cannot honor --{bind_mode_flag.name}=max_distance: the VM reports'
          ' no NUMA distance matrix or no nodes with memory.'
      )
    # Ties are common (AMD reports one flat distance for every remote node);
    # break them on the highest node index for a stable, reproducible choice.
    memory_node = max(candidates, key=lambda node: (distances[node], node))
  return f'--cpunodebind={cpu_node} --membind={memory_node}'


def RunMultichase(benchmark_spec):
  """Run multichase on the VM.

  Args:
    benchmark_spec: BenchmarkSpec.

  Returns:
    A list of sample.Sample objects.
  """
  samples = []
  base_metadata = {
      'additional_flags': FLAGS.multichase_additional_flags,
      'chase_type': FLAGS.multichase_chase_type,
      'multichase_version': multichase.GIT_VERSION,
  }
  vm = benchmark_spec.vms[0]
  vm_state = getattr(vm, _BENCHMARK_SPECIFIC_VM_STATE_ATTR)
  max_thread_count = float('inf')

  base_cmd = []
  numactl_options = _ResolveNumactlOptions(vm)
  if numactl_options:
    base_cmd.extend(('numactl', numactl_options))
    base_metadata['numactl_options'] = numactl_options
  distances = numactl.GetNumaDistances(vm)
  if distances:
    first_node = min(distances)
    base_metadata['numa_node0_distances'] = numactl.FormatNumaDistances(
        distances[first_node]
    )

  multichase_path = posixpath.join(vm_state.multichase_dir, 'multichase')
  base_cmd.extend((multichase_path, '-a', '-v', '-H'))

  chase_type = FLAGS.multichase_chase_type
  if _CHASES[chase_type]:
    chase_type = '{}:{}'.format(chase_type, FLAGS.multichase_chase_arg)
    base_metadata['chase_arg'] = FLAGS.multichase_chase_arg
  base_cmd.extend(('-c', chase_type))

  for thread_count in FLAGS.multichase_thread_count:
    if thread_count > vm.NumCpusForBenchmark():
      continue
    memory_size_iterator = _IterMemorySizes(
        lambda: vm.total_memory_kb * 1024,
        FLAGS.multichase_memory_size_min,
        FLAGS.multichase_memory_size_max,
    )
    for memory_size in memory_size_iterator:
      stride_size_iterator = _IterMemorySizes(
          lambda: memory_size,
          FLAGS.multichase_stride_size_min,
          FLAGS.multichase_stride_size_max,
      )
      for stride_size in stride_size_iterator:
        if thread_count >= max_thread_count:
          continue
        cmd = ' '.join(
            str(s)
            for s in itertools.chain(
                base_cmd,
                (
                    '-m',
                    memory_size,
                    '-s',
                    stride_size,
                    '-t',
                    thread_count,
                    FLAGS.multichase_additional_flags,
                ),
            )
        )

        stdout, stderr, retcode = vm.RemoteCommandWithReturnCode(
            cmd, ignore_failure=True
        )
        if retcode:
          if _NOT_ENOUGH_CPUS in stderr:
            logging.warning(
                'Not enough CPUs to run %s threads. If you have more than that '
                'number of CPUs on the system, it could be due to process '
                'CPU affinity.',
                thread_count,
            )
            max_thread_count = min(max_thread_count, thread_count)
            continue
          else:
            raise errors.VirtualMachine.RemoteCommandError(
                'Multichase failed.\nSTDOUT: %s\nSTDERR: %s' % (stdout, stderr)
            )

        # Latency is printed in ns in the last line.
        latency_ns = float(stdout.split()[-1])

        # Generate one sample from one run of multichase.
        metadata = base_metadata.copy()
        metadata.update({
            'memory_size_bytes': memory_size,
            'stride_size_bytes': stride_size,
            'thread_count': thread_count,
        })
        samples.append(sample.Sample('latency', latency_ns, 'ns', metadata))

  return samples


def RunMultiload(
    benchmark_spec,
    num_samples=50,
    buffer_size='1G',
    delay=0,
    traffic_pattern='stream-triad-nontemporal-injection-delay',
):
  """Run multiload on the VM.

  Args:
    benchmark_spec: BenchmarkSpec.
    num_samples: Number of multiload samples to collect.
    buffer_size: Memory buffer size.
    delay: Time delay.
    traffic_pattern: Memory traffic pattern.

  Returns:
    A list of sample.Sample objects.
  """
  samples = []
  vm = benchmark_spec.vms[0]
  vm_state = getattr(vm, _BENCHMARK_SPECIFIC_VM_STATE_ATTR)

  numactl_options = _ResolveNumactlOptions(
      vm, _MULTILOAD_NUMA_BIND_MODE, _MULTILOAD_NUMACTL_OPTIONS.value
  )
  multiload_path = posixpath.join(vm_state.multichase_dir, 'multiload')
  num_threads = FLAGS.multiload_thread_count
  if not num_threads:
    if _MULTILOAD_NUMA_BIND_MODE.value:
      numa_cpus = {n: c for n, c in numactl.GetNuma(vm).items() if c}
      num_threads = numa_cpus[min(numa_cpus)]
    else:
      num_threads = vm.NumCpusForBenchmark()

  run_cmd = (
      f'{multiload_path} -t {num_threads} -n {num_samples} -m {buffer_size} -d'
      f' {delay} -l {traffic_pattern}'
  )
  if numactl_options:
    run_cmd = f'numactl {numactl_options} {run_cmd}'
  stdout, _ = vm.RemoteCommand(run_cmd)
  lines = stdout.strip().splitlines()
  header = [h.strip() for h in re.split(r',\s*', lines[0])]
  data = [d.strip() for d in re.split(r',\s*', lines[1])]
  result_dict = {k: v for k, v in zip(header, data)}
  load_avg_mibs = int(result_dict['LdAvgMibs'])
  load_max_mibs = int(result_dict['LdMaxMibs'])
  metadata = {
      'multichase_version': multichase.GIT_VERSION,
      'numactl_options': numactl_options or None,
      'num_samples': num_samples,
      'buffer_size': buffer_size,
      'delay': delay,
      'traffic_pattern': traffic_pattern,
  }
  distances = numactl.GetNumaDistances(vm)
  if distances:
    first_node = min(distances)
    metadata['numa_node0_distances'] = numactl.FormatNumaDistances(
        distances[first_node]
    )
  metadata.update(result_dict)
  samples.append(
      sample.Sample('LdAvgMibs', load_avg_mibs, 'Mibs', metadata.copy())
  )
  samples.append(
      sample.Sample('LdMaxMibs', load_max_mibs, 'Mibs', metadata.copy())
  )
  return samples


def Cleanup(benchmark_spec):
  """Remove multichase from the VM.

  Args:
    benchmark_spec: BenchmarkSpec.
  """
  vm = benchmark_spec.vms[0]
  vm_state = getattr(vm, _BENCHMARK_SPECIFIC_VM_STATE_ATTR)
  if vm_state.dir:
    # Directory has been created on the VM. Delete it.
    vm.RemoteCommand('rm -rf ' + vm_state.dir)
