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

import os
import pathlib
import subprocess
import tempfile
import threading
import time
import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from absl.testing import parameterized
import jinja2
from perfkitbenchmarker import benchmark_spec as bm_spec
from perfkitbenchmarker import configs
from perfkitbenchmarker import errors
from perfkitbenchmarker import flag_util
from perfkitbenchmarker.configs import benchmark_config_spec
from perfkitbenchmarker.linux_benchmarks import cassandra_stress_benchmark
from perfkitbenchmarker.linux_benchmarks import cassandra_stress_lssd_benchmark
from perfkitbenchmarker.linux_benchmarks import lssd_workloads_util
from perfkitbenchmarker.linux_packages import cassandra
from tests import pkb_common_test_case
import yaml

FLAGS = flags.FLAGS


def _render_jinja_file(template_path: str, context: dict[str, object]) -> str:
  with open(template_path, encoding='utf-8') as f:
    template = jinja2.Template(f.read(), undefined=jinja2.StrictUndefined)
  return template.render(context)


class CassandraStressLssdBenchmarkTest(pkb_common_test_case.PkbCommonTestCase):

  def _CreateTestVm(self, name: str, ip: str):
    vm = mock.create_autospec(
        pkb_common_test_case.TestLinuxVirtualMachine, instance=True
    )
    vm.name = name
    vm.hostname = name
    vm.internal_ip = ip
    vm.NumCpusForBenchmark.return_value = 16
    vm.GetScratchDir.return_value = '/scratch'
    vm.RemoteCommandWithReturnCode.return_value = ('', '', 1)
    return vm

  def _CreateBenchmarkSpec(self):
    server_vm_0 = self._CreateTestVm('server-0', '10.0.0.1')
    server_vm_1 = self._CreateTestVm('server-1', '10.0.0.2')
    client_vm = self._CreateTestVm('client-0', '10.0.0.3')
    spec = mock.create_autospec(bm_spec.BenchmarkSpec, instance=True)
    spec.vm_groups = {
        'workers': [server_vm_0],
        'workers_1': [server_vm_1],
        'client': [client_vm],
    }
    return spec, [server_vm_0, server_vm_1], client_vm

  def _StubPrepareCollaborators(
      self,
      measure_return_value: tuple[int, int, int] = (
          10 * 1024**2,
          100 * 1024**2,
          5000 * 1024**3,
      ),
  ):
    mock_precondition = self.enter_context(
        mock.patch.object(
            lssd_workloads_util,
            'PreconditionDisk',
            autospec=True,
            spec_set=True,
        )
    )
    mock_create_fs = self.enter_context(
        mock.patch.object(
            lssd_workloads_util,
            'CreateFileSystemAndMount',
            autospec=True,
            spec_set=True,
        )
    )
    mock_configure = self.enter_context(
        mock.patch.object(cassandra, 'Configure', autospec=True, spec_set=True)
    )
    self.enter_context(
        mock.patch.object(
            cassandra, 'StartCluster', autospec=True, spec_set=True
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra, 'CreateKeyspace', autospec=True, spec_set=True
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra,
            'UpdateCassandraConcurrentCompactorCount',
            autospec=True,
            spec_set=True,
        )
    )
    mock_pending = self.enter_context(
        mock.patch.object(
            cassandra,
            'GetPendingTaskCountFromCompactionStats',
            autospec=True,
            spec_set=True,
        )
    )
    mock_pending.return_value = [0, 0]
    self.enter_context(
        mock.patch.object(
            cassandra, 'FlushKeyspace', autospec=True, spec_set=True
        )
    )
    mock_measure = self.enter_context(
        mock.patch.object(
            cassandra,
            'MeasureKeyspaceAndDiskUsage',
            autospec=True,
            spec_set=True,
        )
    )
    mock_measure.return_value = measure_return_value
    self.enter_context(
        mock.patch.object(
            cassandra_stress_benchmark,
            'RunCassandraStressOnClient',
            autospec=True,
            spec_set=True,
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra_stress_benchmark,
            'RunCassandraStressTestOnClients',
            autospec=True,
            spec_set=True,
        )
    )
    self.enter_context(
        mock.patch.object(time, 'sleep', autospec=True, spec_set=True)
    )
    return mock_precondition, mock_create_fs, mock_configure

  def test_get_config_loads_lssd_defaults_and_constructs_spec(self):
    config = cassandra_stress_lssd_benchmark.GetConfig({})

    for group_name in ('workers', 'workers_1', 'workers_2'):
      gcp_disk_spec = config['vm_groups'][group_name]['disk_spec']['GCP']
      self.assertEqual(gcp_disk_spec['disk_type'], 'local')
      self.assertEqual(gcp_disk_spec['interface'], 'NVME')
      self.assertEqual(gcp_disk_spec['mount_point'], '/scratch')
    self.assertEqual(
        config['vm_groups']['workers']['vm_spec']['Azure']['machine_type'],
        'Standard_L16s_v3',
    )
    self.assertEqual(
        config['vm_groups']['workers']['vm_spec']['AWS']['machine_type'],
        'i4i.4xlarge',
    )
    self.assertEqual(
        config['flags']['db_machine_type'], 'z3-highmem-16-highlssd'
    )
    self.assertNotIn('client_vm_machine_type', config['flags'])
    self.assertNotIn('data_disk_type', config['flags'])
    self.assertEqual(
        config['flags']['cassandra_yaml_template_path'],
        'cassandra/cassandra-lssd.yaml.j2',
    )
    self.assertTrue(config['flags']['lssd_workload_precondition_disk'])
    self.assertTrue(config['flags']['iostat'])
    self.assertFalse(config['flags']['sar'])

    spec = benchmark_config_spec.BenchmarkConfigSpec(
        cassandra_stress_lssd_benchmark.BENCHMARK_NAME,
        flag_values=FLAGS,
        **config,
    )
    for group_name in ('workers', 'workers_1', 'workers_2'):
      self.assertEqual(
          spec.vm_groups[group_name].disk_spec.num_striped_disks, 2
      )

  @parameterized.named_parameters(
      ('single_lssd_c4d', 'c4d-highmem-16-lssd', 1),
      ('five_lssd_c4', 'c4-standard-32-lssd', 5),
      ('ten_lssd_c4a', 'c4a-highmem-48-lssd', 10),
  )
  def test_get_config_stripes_all_bundled_gcp_local_ssds(
      self, db_machine_type, expected_striped_disks
  ):
    FLAGS['db_machine_type'].parse(db_machine_type)
    config = cassandra_stress_lssd_benchmark.GetConfig({})
    spec = benchmark_config_spec.BenchmarkConfigSpec(
        cassandra_stress_lssd_benchmark.BENCHMARK_NAME,
        flag_values=FLAGS,
        **config,
    )

    for group_name in ('workers', 'workers_1', 'workers_2'):
      self.assertEqual(
          spec.vm_groups[group_name].vm_spec.machine_type,
          db_machine_type,
      )
      self.assertEqual(
          spec.vm_groups[group_name].disk_spec.num_striped_disks,
          expected_striped_disks,
      )

  def test_get_config_preserves_explicit_num_striped_disks_override(self):
    user_config = {
        'vm_groups': {
            'workers': {'disk_spec': {'GCP': {'num_striped_disks': 1}}}
        }
    }
    FLAGS['db_machine_type'].parse('c4-standard-32-lssd')
    config = cassandra_stress_lssd_benchmark.GetConfig(user_config)
    spec = benchmark_config_spec.BenchmarkConfigSpec(
        cassandra_stress_lssd_benchmark.BENCHMARK_NAME,
        flag_values=FLAGS,
        **config,
    )

    for group_name in ('workers', 'workers_1', 'workers_2'):
      self.assertEqual(
          spec.vm_groups[group_name].disk_spec.num_striped_disks,
          1,
      )

  def test_default_benchmark_config_lssd_entry_constructs_spec(self):
    default_configs = configs.GetDefaultAndUserConfig()
    user_config = default_configs['cassandra_stress_mixed_workload_lssd']

    with flag_util.OverrideFlags(FLAGS, user_config.get('flags')):
      config_dict = cassandra_stress_lssd_benchmark.GetConfig(user_config)
      spec = benchmark_config_spec.BenchmarkConfigSpec(
          cassandra_stress_lssd_benchmark.BENCHMARK_NAME,
          flag_values=FLAGS,
          **config_dict,
      )

    self.assertEqual(spec.flags['cassandra_stress_command'], 'mixed')
    self.assertEqual(
        spec.flags['cassandra_stress_mixed_ratio'], 'write=3,read=1'
    )

  @flagsaver.flagsaver(lssd_workload_precondition_disk=False)
  def test_prepare_skips_preconditioning_when_disabled(self):
    spec, server_vms, client_vm = self._CreateBenchmarkSpec()
    mock_precondition, mock_create_fs, _ = self._StubPrepareCollaborators()

    cassandra_stress_lssd_benchmark.Prepare(spec)

    mock_precondition.assert_not_called()
    mock_create_fs.assert_not_called()
    for vm in server_vms + [client_vm]:
      vm.InstallPackages.assert_called_once_with('sysstat')

  @flagsaver.flagsaver(
      lssd_workload_precondition_disk=True, disk_fs_type='ext4'
  )
  def test_prepare_preconditions_server_disks_before_configure(self):
    spec, server_vms, client_vm = self._CreateBenchmarkSpec()
    mock_precondition, mock_create_fs, mock_configure = (
        self._StubPrepareCollaborators()
    )
    lock = threading.Lock()
    events = []

    def record_precondition(vm):
      with lock:
        events.append(('precondition', vm.name))

    def record_create_fs(vm, fs_type='xfs'):
      with lock:
        events.append(('create_fs', vm.name, fs_type))

    def record_configure(vm, seed_vms, custom_cassandra_conf=None):
      del seed_vms, custom_cassandra_conf
      with lock:
        events.append(('configure', vm.name))

    mock_precondition.side_effect = record_precondition
    mock_create_fs.side_effect = record_create_fs
    mock_configure.side_effect = record_configure

    cassandra_stress_lssd_benchmark.Prepare(spec)

    self.assertCountEqual(
        [call.args[0] for call in mock_precondition.call_args_list],
        server_vms,
    )
    self.assertCountEqual(
        [call.args[0] for call in mock_create_fs.call_args_list],
        server_vms,
    )
    for server_vm in server_vms:
      server_vm.InstallPackages.assert_any_call('fio')
      precondition_idx = events.index(('precondition', server_vm.name))
      create_fs_idx = events.index(('create_fs', server_vm.name, 'ext4'))
      self.assertLess(precondition_idx, create_fs_idx)
    client_vm.InstallPackages.assert_called_once_with('sysstat')
    max_create_fs_idx = max(
        idx for idx, event in enumerate(events) if event[0] == 'create_fs'
    )
    min_configure_idx = min(
        idx for idx, event in enumerate(events) if event[0] == 'configure'
    )
    self.assertLess(max_create_fs_idx, min_configure_idx)

  def test_cleanup_stops_and_cleans_all_server_nodes(self):
    spec, server_vms, _ = self._CreateBenchmarkSpec()
    mock_stop = self.enter_context(
        mock.patch.object(cassandra, 'Stop', autospec=True, spec_set=True)
    )
    mock_clean = self.enter_context(
        mock.patch.object(cassandra, 'CleanNode', autospec=True, spec_set=True)
    )

    cassandra_stress_lssd_benchmark.Cleanup(spec)

    self.assertCountEqual(
        [call.args[0] for call in mock_stop.call_args_list], server_vms
    )
    self.assertCountEqual(
        [call.args[0] for call in mock_clean.call_args_list], server_vms
    )

  @flagsaver.flagsaver(
      cassandra_yaml_template_path='cassandra/cassandra-lssd.yaml.j2'
  )
  def test_configure_renders_default_lssd_yaml_without_jvm_override(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    rendered_files = {}

    def capture_render(template_path, remote_path, context):
      rendered_files[remote_path] = _render_jinja_file(template_path, context)

    server_vm.RenderTemplate.side_effect = capture_render

    cassandra.Configure(
        server_vm,
        [server_vm],
        custom_cassandra_conf={'concurrent_reads': 32, 'concurrent_writes': 64},
    )

    parsed_yaml = yaml.safe_load(rendered_files['~/cassandra.yaml'])
    self.assertEqual(parsed_yaml['row_cache_size'], '0MiB')
    self.assertEqual(parsed_yaml['key_cache_size'], '0MiB')
    self.assertNotIn('disk_access_mode', parsed_yaml)
    self.assertEqual(parsed_yaml['concurrent_reads'], 32)
    self.assertEqual(parsed_yaml['concurrent_writes'], 64)
    server_vm.RemoteCommand.assert_any_call(
        'sudo cp ~/cassandra.yaml'
        f' {cassandra.CASSANDRA_DIR}/conf/cassandra.yaml'
    )
    for call in server_vm.RemoteCommand.call_args_list:
      self.assertNotIn('jvm-server.options', call.args[0])

  def test_default_flags_do_not_impact_existing_pd_benchmark(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    rendered_files = {}

    def capture_render(template_path, remote_path, context):
      rendered_files[remote_path] = _render_jinja_file(template_path, context)

    server_vm.RenderTemplate.side_effect = capture_render

    cassandra.Configure(
        server_vm,
        [server_vm],
        custom_cassandra_conf={'concurrent_reads': 32, 'concurrent_writes': 64},
    )
    cassandra.CreateKeyspace(
        server_vm,
        replication_factor=3,
        is_row_cache_enabled=True,
        compaction_strategy=FLAGS.cassandra_compaction_strategy,
    )

    parsed_yaml = yaml.safe_load(rendered_files['~/cassandra.yaml'])
    self.assertEqual(parsed_yaml['row_cache_size'], '0MiB')
    self.assertIsNone(parsed_yaml['key_cache_size'])
    self.assertNotIn('disk_access_mode', parsed_yaml)
    self.assertEqual(parsed_yaml['commitlog_sync'], 'periodic')
    self.assertEqual(parsed_yaml['commitlog_sync_period'], '10000ms')
    self.assertNotIn('commitlog_sync_group_window', parsed_yaml)
    self.assertEqual(parsed_yaml['trickle_fsync_interval'], '10240KiB')
    for call in server_vm.RemoteCommand.call_args_list:
      self.assertNotIn('jvm-server.options', call.args[0])
    self.assertIn(
        "WITH compaction = {'class': 'SizeTieredCompactionStrategy'};",
        rendered_files['~/enable-row-caching.cql'],
    )
    spec, server_vms, client_vm = self._CreateBenchmarkSpec()
    metadata = cassandra_stress_benchmark.GenerateMetadataFromFlags(
        spec, server_vms, [client_vm]
    )
    self.assertNotIn('row_cache_size', metadata)
    self.assertNotIn('key_cache_size', metadata)
    self.assertNotIn('disk_access_mode', metadata)
    self.assertNotIn('jvm_heap_size', metadata)
    self.assertEqual(metadata['commitlog_sync'], 'periodic')
    self.assertEqual(metadata['commitlog_sync_period'], '10000ms')
    self.assertNotIn('commitlog_sync_group_window', metadata)
    self.assertEqual(metadata['trickle_fsync_interval'], '10240KiB')

  @flagsaver.flagsaver(
      cassandra_yaml_template_path='cassandra/cassandra-lssd.yaml.j2',
      cassandra_row_cache_size='4096MiB',
      cassandra_key_cache_size='256MiB',
      cassandra_disk_access_mode='standard',
      cassandra_jvm_heap_size='16G',
  )
  def test_configure_renders_tuning_flags_and_jvm_heap(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    rendered_files = {}

    def capture_render(template_path, remote_path, context):
      rendered_files[remote_path] = _render_jinja_file(template_path, context)

    server_vm.RenderTemplate.side_effect = capture_render

    cassandra.Configure(
        server_vm,
        [server_vm],
        custom_cassandra_conf={'concurrent_reads': 32, 'concurrent_writes': 64},
    )

    parsed_yaml = yaml.safe_load(rendered_files['~/cassandra.yaml'])
    self.assertEqual(parsed_yaml['row_cache_size'], '4096MiB')
    self.assertEqual(parsed_yaml['key_cache_size'], '256MiB')
    self.assertEqual(parsed_yaml['disk_access_mode'], 'standard')
    jvm_options_path = f'{cassandra.CASSANDRA_DIR}/conf/jvm-server.options'
    server_vm.RemoteCommand.assert_any_call(
        f"sudo sed -i '/^-Xm[sx]/d' {jvm_options_path}"
    )
    server_vm.RemoteCommand.assert_any_call(
        "printf '\\n-Xms16G\\n-Xmx16G\\n' |"
        f' sudo tee -a {jvm_options_path} >/dev/null'
    )

  def test_create_keyspace_with_row_cache_applies_compaction_strategy(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    rendered_files = {}

    def capture_render(template_path, remote_path, context):
      rendered_files[remote_path] = _render_jinja_file(template_path, context)

    server_vm.RenderTemplate.side_effect = capture_render

    cassandra.CreateKeyspace(
        server_vm,
        replication_factor=3,
        is_row_cache_enabled=True,
        compaction_strategy='UnifiedCompactionStrategy',
    )

    self.assertIn(
        "WITH compaction = {'class': 'UnifiedCompactionStrategy'};",
        rendered_files['~/enable-row-caching.cql'],
    )

  @flagsaver.flagsaver(
      cassandra_compaction_strategy='UnifiedCompactionStrategy',
      is_row_cache_enabled=True,
      cassandra_row_cache_size='4096MiB',
      cassandra_key_cache_size='256MiB',
      cassandra_disk_access_mode='mmap',
      cassandra_jvm_heap_size='32G',
  )
  def test_generate_metadata_records_tuning_flags(self):
    spec, server_vms, client_vm = self._CreateBenchmarkSpec()

    metadata = cassandra_stress_benchmark.GenerateMetadataFromFlags(
        spec, server_vms, [client_vm]
    )

    self.assertEqual(
        metadata['compaction_strategy'], 'UnifiedCompactionStrategy'
    )
    self.assertTrue(metadata['is_row_cache_enabled'])
    self.assertEqual(metadata['row_cache_size'], '4096MiB')
    self.assertEqual(metadata['key_cache_size'], '256MiB')
    self.assertEqual(metadata['disk_access_mode'], 'mmap')
    self.assertEqual(metadata['jvm_heap_size'], '32G')

  @flagsaver.flagsaver(
      cassandra_yaml_template_path='cassandra/cassandra-lssd.yaml.j2',
      cassandra_key_cache_size='512MiB',
      cassandra_disk_access_mode='mmap_index_only',
      cassandra_jvm_heap_size=None,
  )
  def test_reconfigure_updates_yaml_and_clears_jvm_heap_without_wiping_data(
      self,
  ):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    rendered_files = {}

    def capture_render(template_path, remote_path, context):
      rendered_files[remote_path] = _render_jinja_file(template_path, context)

    server_vm.RenderTemplate.side_effect = capture_render

    cassandra.Reconfigure(
        server_vm,
        [server_vm],
        custom_cassandra_conf={
            'concurrent_reads': 128,
            'concurrent_writes': 256,
        },
    )

    parsed_yaml = yaml.safe_load(rendered_files['~/cassandra.yaml'])
    self.assertEqual(parsed_yaml['key_cache_size'], '512MiB')
    self.assertEqual(parsed_yaml['disk_access_mode'], 'mmap_index_only')
    self.assertEqual(parsed_yaml['concurrent_reads'], 128)
    self.assertEqual(parsed_yaml['concurrent_writes'], 256)
    jvm_options_path = f'{cassandra.CASSANDRA_DIR}/conf/jvm-server.options'
    commands = [call.args[0] for call in server_vm.RemoteCommand.call_args_list]
    self.assertIn(f"sudo sed -i '/^-Xm[sx]/d' {jvm_options_path}", commands)
    for cmd in commands:
      self.assertNotIn('-Xms', cmd)
      self.assertNotIn('mkdir ', cmd)
      self.assertNotIn('apt ', cmd)

  def test_start_passes_pidfile_flag(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')

    cassandra.Start(server_vm)

    server_vm.RemoteCommand.assert_called_once_with(
        f'{cassandra.GetCassandraPath()} -p {cassandra.CASSANDRA_PID}'
    )

  def test_stop_and_wait_drains_and_waits_for_daemon_exit(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    server_vm.RemoteCommandWithReturnCode.side_effect = [
        ('1234\n', '', 0),
        ('', '', 1),
    ]
    mock_sleep = self.enter_context(
        mock.patch.object(time, 'sleep', autospec=True, spec_set=True)
    )

    cassandra.StopAndWait(server_vm)

    self.assertLen(server_vm.RemoteCommand.call_args_list, 3)
    self.assertEqual(
        server_vm.RemoteCommand.call_args_list[0].args[0],
        f'{cassandra.GetNodetoolPath()} drain',
    )
    self.assertIn(
        cassandra.DAEMON_PATTERN,
        server_vm.RemoteCommand.call_args_list[1].args[0],
    )
    self.assertEqual(
        server_vm.RemoteCommand.call_args_list[2].args[0],
        f'rm -f {cassandra.CASSANDRA_PID}',
    )
    self.assertEqual(server_vm.RemoteCommandWithReturnCode.call_count, 2)
    mock_sleep.assert_called_once_with(1)

  def test_stop_and_wait_escalates_to_sigkill_after_graceful_timeout(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    server_vm.RemoteCommandWithReturnCode.side_effect = [('1234\n', '', 0)] * (
        cassandra.STOP_TIMEOUT_SECONDS + 1
    ) + [('', '', 1)]
    self.enter_context(
        mock.patch.object(time, 'sleep', autospec=True, spec_set=True)
    )

    cassandra.StopAndWait(server_vm)

    commands = [call.args[0] for call in server_vm.RemoteCommand.call_args_list]
    self.assertIn(
        f"sudo pkill -9 -f '{cassandra.DAEMON_PATTERN}'",
        commands,
    )
    self.assertEqual(commands[-1], f'rm -f {cassandra.CASSANDRA_PID}')

  def test_stop_and_wait_raises_when_daemon_survives_sigkill(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    server_vm.RemoteCommandWithReturnCode.return_value = ('1234\n', '', 0)
    self.enter_context(
        mock.patch.object(time, 'sleep', autospec=True, spec_set=True)
    )

    with self.assertRaises(errors.VirtualMachine.VmStateError):
      cassandra.StopAndWait(server_vm)

    commands = [call.args[0] for call in server_vm.RemoteCommand.call_args_list]
    self.assertNotIn(f'rm -f {cassandra.CASSANDRA_PID}', commands)

  @flagsaver.flagsaver(
      cassandra_reconfigure_on_run=True,
      cassandra_concurrent_reads=128,
      cassandra_concurrent_writes=256,
      cassandra_concurrent_compactors=8,
      cassandra_compaction_throughput_mb=0,
      cassandra_stress_threads=['200'],
      cassandra_stress_run_duration=None,
  )
  def test_run_with_reconfigure_on_run_restarts_cluster_and_applies_settings(
      self,
  ):
    spec, server_vms, _ = self._CreateBenchmarkSpec()
    for server_vm in server_vms:
      server_vm.num_cpus = 16
      server_vm.RemoteCommand.return_value = (
          '20:11:37 up 1 day, 1 user, load average: 1.00, 2.00, 1.50',
          '',
      )
    mock_stop_and_wait = self.enter_context(
        mock.patch.object(
            cassandra, 'StopAndWait', autospec=True, spec_set=True
        )
    )
    mock_reconfigure = self.enter_context(
        mock.patch.object(
            cassandra, 'Reconfigure', autospec=True, spec_set=True
        )
    )
    mock_start_cluster = self.enter_context(
        mock.patch.object(
            cassandra, 'StartCluster', autospec=True, spec_set=True
        )
    )
    mock_update_compactors = self.enter_context(
        mock.patch.object(
            cassandra,
            'UpdateCassandraConcurrentCompactorCount',
            autospec=True,
            spec_set=True,
        )
    )
    mock_update_throughput = self.enter_context(
        mock.patch.object(
            cassandra,
            'UpdateCassandraCompactionThroughput',
            autospec=True,
            spec_set=True,
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra,
            'GetPendingTaskCountFromCompactionStats',
            autospec=True,
            spec_set=True,
            return_value=[0, 0],
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra,
            'GetCassandraVersion',
            autospec=True,
            spec_set=True,
            return_value='5.0.0',
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra, 'GetNodetoolStatus', autospec=True, spec_set=True
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra_stress_benchmark,
            'RunCassandraStressOnClient',
            autospec=True,
            spec_set=True,
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra_stress_benchmark,
            'CollectResultFile',
            autospec=True,
            spec_set=True,
            side_effect=lambda vm, results: results.update({
                metric: [100.0]
                for metric in cassandra_stress_benchmark.RESULTS_METRICS
            }),
        )
    )

    samples = cassandra_stress_lssd_benchmark.Run(spec)

    self.assertEqual(mock_stop_and_wait.call_count, 2)
    self.assertEqual(mock_reconfigure.call_count, 2)
    mock_reconfigure.assert_any_call(
        server_vms[0],
        [server_vms[0]],
        {'concurrent_reads': 128, 'concurrent_writes': 256},
    )
    mock_start_cluster.assert_called_once_with(server_vms[0], [server_vms[1]])
    mock_update_compactors.assert_any_call(server_vms[0], 8)
    mock_update_throughput.assert_any_call(server_vms[0], 0)
    max_op_sample = next(s for s in samples if s.metric == 'max_op_rate')
    self.assertTrue(max_op_sample.metadata['reconfigure_on_run'])
    self.assertEqual(
        max_op_sample.metadata['num_cassandra_stress_threads'], 200
    )

  @flagsaver.flagsaver(
      cassandra_reconfigure_on_run=False,
      cassandra_stress_threads=['100', '200', '1000'],
      cassandra_stress_run_duration=None,
  )
  def test_run_without_reconfigure_skips_restart_and_sorts_threads_numerically(
      self,
  ):
    spec, server_vms, _ = self._CreateBenchmarkSpec()
    for server_vm in server_vms:
      server_vm.num_cpus = 16
      server_vm.RemoteCommand.return_value = (
          '20:11:37 up 1 day, 1 user, load average: 1.00, 2.00, 1.50',
          '',
      )
    mock_stop_and_wait = self.enter_context(
        mock.patch.object(
            cassandra, 'StopAndWait', autospec=True, spec_set=True
        )
    )
    mock_reconfigure = self.enter_context(
        mock.patch.object(
            cassandra, 'Reconfigure', autospec=True, spec_set=True
        )
    )
    mock_start_cluster = self.enter_context(
        mock.patch.object(
            cassandra, 'StartCluster', autospec=True, spec_set=True
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra,
            'GetPendingTaskCountFromCompactionStats',
            autospec=True,
            spec_set=True,
            return_value=[0, 0],
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra,
            'GetCassandraVersion',
            autospec=True,
            spec_set=True,
            return_value='5.0.0',
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra, 'GetNodetoolStatus', autospec=True, spec_set=True
        )
    )
    recorded_threads = []
    self.enter_context(
        mock.patch.object(
            cassandra_stress_benchmark,
            'RunCassandraStressOnClient',
            autospec=True,
            spec_set=True,
            side_effect=lambda *args: recorded_threads.append(
                args[5]['num_cassandra_stress_threads']
            ),
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra_stress_benchmark,
            'CollectResultFile',
            autospec=True,
            spec_set=True,
            side_effect=lambda vm, results: results.update({
                metric: [100.0]
                for metric in cassandra_stress_benchmark.RESULTS_METRICS
            }),
        )
    )

    cassandra_stress_lssd_benchmark.Run(spec)

    mock_stop_and_wait.assert_not_called()
    mock_reconfigure.assert_not_called()
    mock_start_cluster.assert_not_called()
    # 100 -> 200 plateaus (op rate 100.0), so midpoint (100+200)//2=150 runs
    # rather than crashing on str // int or sorting '1000' before '200'.
    self.assertEqual(recorded_threads, [100, 200, 150])

  def test_create_snapshot_checks_headroom_clears_tag_and_snapshots(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    server_vm.RemoteCommand.side_effect = [
        (
            (
                '10737418240\t/scratch/cassandra/data/keyspace1\n'
                'Avail\n'
                '53687091200\n'
            ),
            '',
        ),
        ('', ''),
    ]

    cassandra.CreateSnapshot(server_vm)

    nodetool = cassandra.GetNodetoolPath()
    self.assertLen(server_vm.RemoteCommand.call_args_list, 2)
    self.assertEqual(
        server_vm.RemoteCommand.call_args_list[0].args[0],
        'du -sb /scratch/cassandra/data/keyspace1 &&'
        ' df -B1 --output=avail /scratch/cassandra/data/keyspace1',
    )
    self.assertEqual(
        server_vm.RemoteCommand.call_args_list[1],
        mock.call(
            f'{nodetool} clearsnapshot -t pkb_clean -- keyspace1',
            ignore_failure=True,
        ),
    )
    server_vm.RobustRemoteCommand.assert_called_once_with(
        f'{nodetool} snapshot -t pkb_clean -- keyspace1'
    )

  def test_create_snapshot_fails_fast_when_disk_space_below_3x_dataset(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    # 140 GiB dataset with only 210 GiB free (< 280 GiB required for 3x total).
    gib = 1024**3
    server_vm.RemoteCommand.return_value = (
        f'{140 * gib}\t/scratch/cassandra/data/keyspace1\nAvail\n{210 * gib}\n',
        '',
    )

    with self.assertRaisesRegex(
        errors.Benchmarks.PrepareException,
        r'dataset is 140\.0 GiB.*280\.0 GiB free',
    ):
      cassandra.CreateSnapshot(server_vm)

    server_vm.RobustRemoteCommand.assert_not_called()

  @parameterized.parameters(
      ('', 'keyspace1'),
      ('.', 'keyspace1'),
      ('..', 'keyspace1'),
      ('-flag', 'keyspace1'),
      ('bad;tag', 'keyspace1'),
      ('pkb_clean', '.'),
      ('pkb_clean', '..'),
      ('pkb_clean', '-flag'),
      ('pkb_clean', 'bad keyspace'),
  )
  def test_snapshot_helpers_reject_unsafe_tokens(
      self, snapshot_tag: str, keyspace: str
  ):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')

    with self.assertRaises(ValueError):
      cassandra.CreateSnapshot(
          server_vm, snapshot_tag=snapshot_tag, keyspace=keyspace
      )
    with self.assertRaises(ValueError):
      cassandra.HasSnapshot(
          server_vm, snapshot_tag=snapshot_tag, keyspace=keyspace
      )
    with self.assertRaises(ValueError):
      cassandra.RestoreSnapshot(
          server_vm, snapshot_tag=snapshot_tag, keyspace=keyspace
      )
    server_vm.RemoteCommand.assert_not_called()
    server_vm.RobustRemoteCommand.assert_not_called()

  def test_has_snapshot_detects_complete_missing_and_partial_snapshots(self):
    with tempfile.TemporaryDirectory() as scratch_dir:
      server_vm = self._CreateTestVm('server-0', '10.0.0.1')
      server_vm.GetScratchDir.return_value = scratch_dir

      def run_local(cmd: str, ignore_failure: bool = False):
        result = subprocess.run(
            ['bash', '-c', cmd], capture_output=True, text=True, check=False
        )
        if result.returncode != 0 and not ignore_failure:
          raise errors.VirtualMachine.RemoteCommandError(result.stderr)
        return (result.stdout, result.stderr)

      server_vm.RemoteCommand.side_effect = run_local
      keyspace_dir = (
          pathlib.Path(scratch_dir) / 'cassandra' / 'data' / 'keyspace1'
      )
      self.assertFalse(cassandra.HasSnapshot(server_vm))

      table_a = keyspace_dir / 'standard1-aaa'
      table_b = keyspace_dir / 'standard2-bbb'
      table_a.mkdir(parents=True, exist_ok=True)
      table_b.mkdir(parents=True, exist_ok=True)
      self.assertFalse(cassandra.HasSnapshot(server_vm))

      # Snapshot on only 1 of 2 tables must raise VmStateError.
      (table_a / 'snapshots' / 'pkb_clean').mkdir(parents=True, exist_ok=True)
      with self.assertRaisesRegex(
          errors.VirtualMachine.VmStateError, 'Partial snapshot'
      ):
        cassandra.HasSnapshot(server_vm)

      (table_b / 'snapshots' / 'pkb_clean').mkdir(parents=True, exist_ok=True)
      self.assertTrue(cassandra.HasSnapshot(server_vm))

  def test_restore_snapshot_replaces_mutated_sstables_and_preserves_snapshot(
      self,
  ):
    with tempfile.TemporaryDirectory() as scratch_dir:
      server_vm = self._CreateTestVm('server-0', '10.0.0.1')
      server_vm.GetScratchDir.return_value = scratch_dir
      scratch_path = pathlib.Path(scratch_dir)
      table_dir = (
          scratch_path / 'cassandra' / 'data' / 'keyspace1' / 'standard1-abc123'
      )
      snap_dir = table_dir / 'snapshots' / 'pkb_clean'
      commitlog_dir = scratch_path / 'cassandra' / 'commitlog'
      saved_caches_dir = scratch_path / 'cassandra' / 'saved_caches'
      hints_dir = scratch_path / 'hints with spaces'
      for directory in (snap_dir, commitlog_dir, saved_caches_dir, hints_dir):
        directory.mkdir(parents=True, exist_ok=True)

      clean_data = snap_dir / 'nb-1-big-Data.db'
      clean_index = snap_dir / 'nb-1-big-Index.db'
      clean_data.write_text('clean-preload-sstable', encoding='utf-8')
      clean_index.write_text('clean-preload-index', encoding='utf-8')
      (snap_dir / 'manifest.json').write_text('{}', encoding='utf-8')
      (snap_dir / 'schema.cql').write_text('CREATE TABLE ...', encoding='utf-8')

      # Simulate post-trial mutated SSTables, txn logs, commitlog, caches, hints
      (table_dir / 'nb-99-big-Data.db').write_text('mutated', encoding='utf-8')
      (table_dir / 'nb_txn_compaction_1.log').write_text('tx', encoding='utf-8')
      (commitlog_dir / 'CommitLog-7-1.log').write_text('wal', encoding='utf-8')
      (saved_caches_dir / 'KeyCache-g.db').write_text('cache', encoding='utf-8')
      (hints_dir / 'hint-1.crc32').write_text('hint', encoding='utf-8')

      remote_cmds = []
      robust_cmds = []

      def run_remote(cmd: str, ignore_failure: bool = False):
        remote_cmds.append(cmd)
        if cmd == 'sync':
          return ('', '')
        result = subprocess.run(
            ['bash', '-c', cmd], capture_output=True, text=True, check=False
        )
        if result.returncode != 0 and not ignore_failure:
          raise errors.VirtualMachine.RemoteCommandError(result.stderr)
        return (result.stdout, result.stderr)

      def run_robust(cmd: str):
        robust_cmds.append(cmd)
        subprocess.run(['bash', '-c', cmd], check=True)
        return ('', '')

      server_vm.RemoteCommand.side_effect = run_remote
      server_vm.RobustRemoteCommand.side_effect = run_robust

      cassandra.RestoreSnapshot(server_vm, hints_dir=str(hints_dir))

      self.assertEqual(remote_cmds[-1], 'sync')
      self.assertLen(robust_cmds, 4)
      server_vm.DropCaches.assert_called_once_with()
      restored_files = sorted(
          p.name for p in table_dir.iterdir() if p.is_file()
      )
      self.assertEqual(
          restored_files, ['nb-1-big-Data.db', 'nb-1-big-Index.db']
      )
      self.assertEqual(
          os.stat(table_dir / 'nb-1-big-Data.db').st_ino,
          os.stat(clean_data).st_ino,
      )
      # Snapshot remains intact for subsequent trials.
      self.assertTrue(clean_data.is_file())
      self.assertEqual(list(commitlog_dir.iterdir()), [])
      self.assertEqual(list(saved_caches_dir.iterdir()), [])
      self.assertEqual(list(hints_dir.iterdir()), [])

  def test_restore_snapshot_fails_fast_without_wiping_data_if_snapshot_missing(
      self,
  ):
    with tempfile.TemporaryDirectory() as scratch_dir:
      server_vm = self._CreateTestVm('server-0', '10.0.0.1')
      server_vm.GetScratchDir.return_value = scratch_dir
      table_dir = (
          pathlib.Path(scratch_dir)
          / 'cassandra'
          / 'data'
          / 'keyspace1'
          / 'standard1-abc123'
      )
      table_dir.mkdir(parents=True, exist_ok=True)
      existing_sstable = table_dir / 'nb-1-big-Data.db'
      existing_sstable.write_text('keep-me', encoding='utf-8')

      def run_local(cmd: str, ignore_failure: bool = False):
        result = subprocess.run(
            ['bash', '-c', cmd], capture_output=True, text=True, check=False
        )
        if result.returncode != 0 and not ignore_failure:
          raise errors.VirtualMachine.RemoteCommandError(result.stderr)
        return (result.stdout, result.stderr)

      server_vm.RemoteCommand.side_effect = run_local

      with self.assertRaisesRegex(
          errors.VirtualMachine.VmStateError, 'Snapshot .* missing'
      ):
        cassandra.RestoreSnapshot(server_vm)

      self.assertTrue(existing_sstable.is_file())
      server_vm.RobustRemoteCommand.assert_not_called()
      server_vm.DropCaches.assert_not_called()

  @flagsaver.flagsaver(
      lssd_workload_precondition_disk=False,
      cassandra_create_snapshot=True,
  )
  def test_prepare_captures_clean_snapshot_after_compaction_when_enabled(self):
    spec, server_vms, _ = self._CreateBenchmarkSpec()
    self._StubPrepareCollaborators()
    events = []
    lock = threading.Lock()
    mock_wait_compaction = self.enter_context(
        mock.patch.object(
            cassandra_stress_benchmark,
            'WaitForCompactionTasks',
            autospec=True,
            spec_set=True,
            side_effect=lambda vms: events.append(
                ('wait_compaction', len(vms))
            ),
        )
    )
    mock_create_snapshot = self.enter_context(
        mock.patch.object(
            cassandra,
            'CreateSnapshot',
            autospec=True,
            spec_set=True,
        )
    )

    def record_snapshot(vm, compaction_strategy='SizeTieredCompactionStrategy'):
      with lock:
        events.append(('snapshot', vm.name, compaction_strategy))

    mock_create_snapshot.side_effect = record_snapshot

    cassandra_stress_lssd_benchmark.Prepare(spec)

    mock_wait_compaction.assert_called_once_with(server_vms)
    self.assertCountEqual(
        [call.args[0] for call in mock_create_snapshot.call_args_list],
        server_vms,
    )
    self.assertEqual(events[0], ('wait_compaction', 2))
    self.assertCountEqual(
        events[1:],
        [
            ('snapshot', 'server-0', 'SizeTieredCompactionStrategy'),
            ('snapshot', 'server-1', 'SizeTieredCompactionStrategy'),
        ],
    )

  @flagsaver.flagsaver(
      cassandra_reconfigure_on_run=True,
      cassandra_stress_threads=['200'],
      cassandra_stress_run_duration=None,
  )
  def test_run_reconfigure_auto_restores_snapshot_when_present(self):
    spec, server_vms, _ = self._CreateBenchmarkSpec()
    for server_vm in server_vms:
      server_vm.num_cpus = 16
      server_vm.RemoteCommand.return_value = (
          '20:11:37 up 1 day, 1 user, load average: 1.00, 2.00, 1.50',
          '',
      )
    events = []
    lock = threading.Lock()

    def record(stage: str):
      def _fn(vm, *unused_args, **unused_kwargs):
        with lock:
          events.append((stage, vm.name))

      return _fn

    self.enter_context(
        mock.patch.object(
            cassandra,
            'StopAndWait',
            autospec=True,
            spec_set=True,
            side_effect=record('stop'),
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra,
            'HasSnapshot',
            autospec=True,
            spec_set=True,
            return_value=True,
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra,
            'RestoreSnapshot',
            autospec=True,
            spec_set=True,
            side_effect=record('restore'),
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra,
            'Reconfigure',
            autospec=True,
            spec_set=True,
            side_effect=record('reconfigure'),
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra,
            'StartCluster',
            autospec=True,
            spec_set=True,
            side_effect=lambda seed_vm, rest: events.append(
                ('start_cluster', seed_vm.name)
            ),
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra,
            'UpdateCassandraConcurrentCompactorCount',
            autospec=True,
            spec_set=True,
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra,
            'GetPendingTaskCountFromCompactionStats',
            autospec=True,
            spec_set=True,
            return_value=[0, 0],
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra,
            'GetCassandraVersion',
            autospec=True,
            spec_set=True,
            return_value='5.0.0',
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra, 'GetNodetoolStatus', autospec=True, spec_set=True
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra_stress_benchmark,
            'RunCassandraStressOnClient',
            autospec=True,
            spec_set=True,
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra_stress_benchmark,
            'CollectResultFile',
            autospec=True,
            spec_set=True,
            side_effect=lambda vm, results: results.update({
                metric: [100.0]
                for metric in cassandra_stress_benchmark.RESULTS_METRICS
            }),
        )
    )

    samples = cassandra_stress_lssd_benchmark.Run(spec)

    stop_indices = [i for i, e in enumerate(events) if e[0] == 'stop']
    restore_indices = [i for i, e in enumerate(events) if e[0] == 'restore']
    reconfig_indices = [
        i for i, e in enumerate(events) if e[0] == 'reconfigure'
    ]
    start_idx = next(i for i, e in enumerate(events) if e[0] == 'start_cluster')
    self.assertLen(stop_indices, 2)
    self.assertLen(restore_indices, 2)
    self.assertLen(reconfig_indices, 2)
    self.assertLess(max(stop_indices), min(restore_indices))
    self.assertLess(max(restore_indices), min(reconfig_indices))
    self.assertLess(max(reconfig_indices), start_idx)
    max_op_sample = next(s for s in samples if s.metric == 'max_op_rate')
    self.assertTrue(max_op_sample.metadata['restored_clean_snapshot'])
    self.assertTrue(max_op_sample.metadata['reconfigure_on_run'])

  @flagsaver.flagsaver(cassandra_reconfigure_on_run=True)
  def test_run_reconfigure_raises_on_inconsistent_snapshot_across_nodes(self):
    _, server_vms, _ = self._CreateBenchmarkSpec()
    self.enter_context(
        mock.patch.object(
            cassandra, 'StopAndWait', autospec=True, spec_set=True
        )
    )
    self.enter_context(
        mock.patch.object(
            cassandra,
            'HasSnapshot',
            autospec=True,
            spec_set=True,
            side_effect=lambda vm: vm.name == 'server-0',
        )
    )
    mock_restore = self.enter_context(
        mock.patch.object(
            cassandra, 'RestoreSnapshot', autospec=True, spec_set=True
        )
    )

    with self.assertRaisesRegex(
        errors.VirtualMachine.VmStateError, 'Inconsistent Cassandra snapshot'
    ):
      cassandra_stress_benchmark.ReconfigureClusterForRun(server_vms)

    mock_restore.assert_not_called()

  def test_precondition_disk_unmounts_stacked_mounts_before_blkdiscard(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    scratch_disk = mock.MagicMock()
    scratch_disk.mount_point = '/scratch'
    scratch_disk.GetDevicePath.return_value = '/dev/nvme0n1'
    server_vm.scratch_disks = [scratch_disk]
    server_vm.RemoteCommandWithReturnCode.side_effect = [
        ('', '', 0),
        ('', '', 0),
        ('', '', 0),
        ('', '', 1),
    ]
    server_vm.RobustRemoteCommand.return_value = ('fio summary', '')

    lssd_workloads_util.PreconditionDisk(server_vm)

    self.assertEqual(
        server_vm.RemoteCommandWithReturnCode.call_args_list,
        [
            mock.call('sudo mountpoint -q /scratch', ignore_failure=True),
            mock.call('sudo mountpoint -q /scratch', ignore_failure=True),
            mock.call('sudo mountpoint -q /scratch', ignore_failure=True),
            mock.call('sudo mountpoint -q /scratch', ignore_failure=True),
        ],
    )
    self.assertEqual(
        server_vm.RemoteCommand.call_args_list,
        [
            mock.call('sudo umount -l /scratch'),
            mock.call('sudo umount -l /scratch'),
            mock.call('sudo umount -l /scratch'),
            mock.call('sudo umount -l /dev/nvme0n1', ignore_failure=True),
            mock.call('sudo blkdiscard -f /dev/nvme0n1'),
        ],
    )
    server_vm.RobustRemoteCommand.assert_called_once_with(
        'sudo fio --ioengine=libaio --direct=1 --rw=write --bs=1M '
        '--iodepth=64 --size=100% --group_reporting '
        '--name=precondition --filename=/dev/nvme0n1'
    )

  def test_precondition_disk_skips_mount_point_loop_when_mount_point_none(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    scratch_disk = mock.MagicMock()
    scratch_disk.mount_point = None
    scratch_disk.GetDevicePath.return_value = '/dev/nvme0n1'
    server_vm.scratch_disks = [scratch_disk]
    server_vm.RobustRemoteCommand.return_value = ('fio summary', '')

    lssd_workloads_util.PreconditionDisk(server_vm)

    server_vm.RemoteCommandWithReturnCode.assert_not_called()
    self.assertEqual(
        server_vm.RemoteCommand.call_args_list,
        [
            mock.call('sudo umount -l /dev/nvme0n1', ignore_failure=True),
            mock.call('sudo blkdiscard -f /dev/nvme0n1'),
        ],
    )

  def test_fill_disk_to_occupancy_writes_aligned_fio_pad_file(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    scratch_disk = mock.MagicMock()
    scratch_disk.mount_point = '/scratch'
    server_vm.scratch_disks = [scratch_disk]
    gib = 1024**3
    # 5700 GiB usable (380 GiB used + 5320 GiB avail, plus 512 KiB unaligned
    # tail) -> 80% target (4560 GiB) needs 4180 GiB - 1 MiB aligned.
    used_bytes = 380 * gib + 512 * 1024
    avail_bytes = 5320 * gib - 512 * 1024
    expected_pad_bytes = 4180 * gib - 1024 * 1024
    server_vm.RemoteCommand.side_effect = [
        ('', ''),
        (f'Used Avail\n{used_bytes} {avail_bytes}\n', ''),
    ]
    server_vm.RobustRemoteCommand.return_value = ('fio summary', '')

    with flagsaver.flagsaver(lssd_occupancy_target_percent=80.0):
      lssd_workloads_util.FillServerDisksToOccupancyIfEnabled([server_vm])

    self.assertEqual(
        server_vm.RemoteCommand.call_args_list,
        [
            mock.call('sudo rm -f /scratch/lssd_occupancy_pad.bin'),
            mock.call('df -B1 --output=used,avail /scratch'),
        ],
    )
    server_vm.InstallPackages.assert_called_once_with('fio')
    server_vm.RobustRemoteCommand.assert_called_once_with(
        'sudo fio --ioengine=libaio --direct=1 --rw=write --bs=1M '
        f'--iodepth=64 --randrepeat=0 --size={expected_pad_bytes} '
        '--group_reporting --name=occupancy_pad '
        '--filename=/scratch/lssd_occupancy_pad.bin'
    )

  def test_fill_disk_to_occupancy_skips_when_already_at_target(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    scratch_disk = mock.MagicMock()
    scratch_disk.mount_point = '/scratch'
    server_vm.scratch_disks = [scratch_disk]
    gib = 1024**3
    server_vm.RemoteCommand.side_effect = [
        ('', ''),
        (f'Used Avail\n{310 * gib} {45 * gib}\n', ''),
    ]

    with flagsaver.flagsaver(lssd_occupancy_target_percent=80.0):
      lssd_workloads_util.FillServerDisksToOccupancyIfEnabled([server_vm])

    server_vm.InstallPackages.assert_not_called()
    server_vm.RobustRemoteCommand.assert_not_called()

  def test_fill_disk_to_occupancy_handles_99_percent_of_usable_space(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    scratch_disk = mock.MagicMock()
    scratch_disk.mount_point = '/scratch'
    server_vm.scratch_disks = [scratch_disk]
    gib = 1024**3
    # 350 GiB usable (100 GiB used + 250 GiB avail, excluding ext4 reserved)
    # -> 99% target (346.5 GiB) needs 246.5 GiB pad (< 250 GiB avail).
    used_bytes = 100 * gib
    avail_bytes = 250 * gib
    expected_pad_bytes = int(246.5 * gib)
    server_vm.RemoteCommand.side_effect = [
        ('', ''),
        (f'Used Avail\n{used_bytes} {avail_bytes}\n', ''),
    ]
    server_vm.RobustRemoteCommand.return_value = ('fio summary', '')

    with flagsaver.flagsaver(lssd_occupancy_target_percent=99.0):
      lssd_workloads_util.FillServerDisksToOccupancyIfEnabled([server_vm])

    server_vm.RobustRemoteCommand.assert_called_once_with(
        'sudo fio --ioengine=libaio --direct=1 --rw=write --bs=1M '
        f'--iodepth=64 --randrepeat=0 --size={expected_pad_bytes} '
        '--group_reporting --name=occupancy_pad '
        '--filename=/scratch/lssd_occupancy_pad.bin'
    )

  @parameterized.parameters(
      0.0, -10.0, 100.0, 105.5, float('nan'), float('inf')
  )
  def test_occupancy_target_percent_flag_rejects_invalid_values(
      self, bad_value: float
  ):
    with self.assertRaises(flags.IllegalFlagValueError):
      with flagsaver.flagsaver(lssd_occupancy_target_percent=bad_value):
        pass

  @flagsaver.flagsaver(
      lssd_workload_precondition_disk=False,
      lssd_occupancy_target_percent=80.0,
      cassandra_compaction_strategy='UnifiedCompactionStrategy',
      cassandra_create_snapshot=True,
  )
  def test_prepare_fills_occupancy_after_compaction_and_before_snapshot(self):
    spec, server_vms, _ = self._CreateBenchmarkSpec()
    self._StubPrepareCollaborators()
    events = []
    lock = threading.Lock()
    self.enter_context(
        mock.patch.object(
            cassandra_stress_benchmark,
            'WaitForCompactionTasks',
            autospec=True,
            spec_set=True,
            side_effect=lambda vms: events.append(
                ('wait_compaction', len(vms))
            ),
        )
    )
    self.enter_context(
        mock.patch.object(
            lssd_workloads_util,
            '_FillDiskToOccupancy',
            autospec=True,
            spec_set=True,
            side_effect=lambda vm, target_percent: events.append(
                ('fill_occupancy', vm.name, target_percent)
            ),
        )
    )

    def record_snapshot(vm, compaction_strategy='SizeTieredCompactionStrategy'):
      with lock:
        events.append(('snapshot', vm.name, compaction_strategy))

    self.enter_context(
        mock.patch.object(
            cassandra,
            'CreateSnapshot',
            autospec=True,
            spec_set=True,
            side_effect=record_snapshot,
        )
    )

    cassandra_stress_lssd_benchmark.Prepare(spec)

    self.assertEqual(events[0], ('wait_compaction', 2))
    fill_indices = [
        i for i, e in enumerate(events) if e[0] == 'fill_occupancy'
    ]
    snap_indices = [i for i, e in enumerate(events) if e[0] == 'snapshot']
    self.assertLen(fill_indices, 2)
    self.assertLen(snap_indices, 2)
    self.assertLess(max(fill_indices), min(snap_indices))
    self.assertCountEqual(
        [events[i] for i in fill_indices],
        [
            ('fill_occupancy', 'server-0', 80.0),
            ('fill_occupancy', 'server-1', 80.0),
        ],
    )
    self.assertCountEqual(
        [events[i] for i in snap_indices],
        [
            ('snapshot', 'server-0', 'UnifiedCompactionStrategy'),
            ('snapshot', 'server-1', 'UnifiedCompactionStrategy'),
        ],
    )
    self.assertLen(server_vms, 2)

  @flagsaver.flagsaver(lssd_occupancy_target_percent=80.0)
  def test_run_exposes_occupancy_target_metadata_and_cleanup_removes_pad(self):
    spec, server_vms, _ = self._CreateBenchmarkSpec()
    for vm in server_vms:
      scratch_disk = mock.MagicMock()
      scratch_disk.mount_point = '/scratch'
      vm.scratch_disks = [scratch_disk]
    fake_sample = mock.MagicMock()
    fake_sample.metadata = {}
    self.enter_context(
        mock.patch.object(
            cassandra_stress_benchmark,
            'Run',
            autospec=True,
            spec_set=True,
            return_value=[fake_sample],
        )
    )
    self.enter_context(
        mock.patch.object(cassandra, 'Stop', autospec=True, spec_set=True)
    )
    self.enter_context(
        mock.patch.object(cassandra, 'CleanNode', autospec=True, spec_set=True)
    )

    samples = cassandra_stress_lssd_benchmark.Run(spec)
    self.assertEqual(samples[0].metadata['lssd_occupancy_target_percent'], 80.0)

    cassandra_stress_lssd_benchmark.Cleanup(spec)
    for vm in server_vms:
      vm.RemoteCommand.assert_called_once_with(
          'sudo rm -f /scratch/lssd_occupancy_pad.bin', ignore_failure=True
      )

  @flagsaver.flagsaver(
      cassandra_yaml_template_path='cassandra/cassandra-lssd.yaml.j2',
      cassandra_commitlog_sync='batch',
      cassandra_trickle_fsync_interval='1024KiB',
  )
  def test_configure_renders_batch_commitlog_sync_without_period(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    rendered_files = {}

    def capture_render(template_path, remote_path, context):
      rendered_files[remote_path] = _render_jinja_file(template_path, context)

    server_vm.RenderTemplate.side_effect = capture_render

    cassandra.Configure(
        server_vm,
        [server_vm],
        custom_cassandra_conf={'concurrent_reads': 32, 'concurrent_writes': 64},
    )

    parsed_yaml = yaml.safe_load(rendered_files['~/cassandra.yaml'])
    self.assertEqual(parsed_yaml['commitlog_sync'], 'batch')
    self.assertNotIn('commitlog_sync_period', parsed_yaml)
    self.assertNotIn('commitlog_sync_group_window', parsed_yaml)
    self.assertEqual(parsed_yaml['trickle_fsync_interval'], '1024KiB')

  @flagsaver.flagsaver(
      cassandra_yaml_template_path='cassandra/cassandra-lssd.yaml.j2',
      cassandra_commitlog_sync='group',
      cassandra_commitlog_sync_group_window='5ms',
  )
  def test_configure_renders_group_commitlog_sync_window_only(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    rendered_files = {}

    def capture_render(template_path, remote_path, context):
      rendered_files[remote_path] = _render_jinja_file(template_path, context)

    server_vm.RenderTemplate.side_effect = capture_render

    cassandra.Configure(
        server_vm,
        [server_vm],
        custom_cassandra_conf={'concurrent_reads': 32, 'concurrent_writes': 64},
    )

    parsed_yaml = yaml.safe_load(rendered_files['~/cassandra.yaml'])
    self.assertEqual(parsed_yaml['commitlog_sync'], 'group')
    self.assertEqual(parsed_yaml['commitlog_sync_group_window'], '5ms')
    self.assertNotIn('commitlog_sync_period', parsed_yaml)

  @flagsaver.flagsaver(
      cassandra_commitlog_sync='group',
      cassandra_commitlog_sync_group_window='5ms',
      cassandra_trickle_fsync_interval='2048KiB',
  )
  def test_generate_metadata_includes_write_sync_flags_when_configured(self):
    spec, server_vms, client_vm = self._CreateBenchmarkSpec()
    metadata = cassandra_stress_benchmark.GenerateMetadataFromFlags(
        spec, server_vms, [client_vm]
    )
    self.assertEqual(metadata['commitlog_sync'], 'group')
    self.assertEqual(metadata['commitlog_sync_group_window'], '5ms')
    self.assertNotIn('commitlog_sync_period', metadata)
    self.assertEqual(metadata['trickle_fsync_interval'], '2048KiB')

  @flagsaver.flagsaver(
      cassandra_commitlog_sync='periodic',
      cassandra_commitlog_sync_period='500ms',
  )
  def test_generate_metadata_includes_periodic_commitlog_sync_period(self):
    spec, server_vms, client_vm = self._CreateBenchmarkSpec()
    metadata = cassandra_stress_benchmark.GenerateMetadataFromFlags(
        spec, server_vms, [client_vm]
    )
    self.assertEqual(metadata['commitlog_sync_period'], '500ms')
    self.assertNotIn('commitlog_sync_group_window', metadata)

  @flagsaver.flagsaver(
      cassandra_commitlog_sync='batch',
      cassandra_trickle_fsync_interval='2048KiB',
  )
  def test_configure_renders_write_sync_flags_in_default_cassandra_yaml(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    rendered_files = {}

    def capture_render(template_path, remote_path, context):
      rendered_files[remote_path] = _render_jinja_file(template_path, context)

    server_vm.RenderTemplate.side_effect = capture_render

    cassandra.Configure(
        server_vm,
        [server_vm],
        custom_cassandra_conf={'concurrent_reads': 32, 'concurrent_writes': 64},
    )

    parsed_yaml = yaml.safe_load(rendered_files['~/cassandra.yaml'])
    self.assertEqual(parsed_yaml['commitlog_sync'], 'batch')
    self.assertNotIn('commitlog_sync_period', parsed_yaml)
    self.assertNotIn('commitlog_sync_group_window', parsed_yaml)
    self.assertEqual(parsed_yaml['trickle_fsync_interval'], '2048KiB')

  @parameterized.parameters(
      ('cassandra_commitlog_sync_period', '0ms'),
      ('cassandra_commitlog_sync_period', '100'),
      ('cassandra_commitlog_sync_group_window', '0ms'),
      ('cassandra_commitlog_sync_group_window', '2h'),
      ('cassandra_trickle_fsync_interval', '0KiB'),
      ('cassandra_trickle_fsync_interval', '10MB'),
  )
  def test_write_sync_flags_reject_invalid_values(
      self, flag_name: str, bad_value: str
  ):
    with self.assertRaises(flags.IllegalFlagValueError):
      with flagsaver.flagsaver(**{flag_name: bad_value}):
        pass

  def test_create_snapshot_ucs_uses_lower_compaction_headroom_multiplier(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    gib = 1024**3
    # 140 GiB dataset + 180 GiB free (>= 175 GiB for UCS 1.25x, < 280 GiB
    # for STCS 2x).
    server_vm.RemoteCommand.return_value = (
        f'{140 * gib}\t/scratch/cassandra/data/keyspace1\nAvail\n{180 * gib}\n',
        '',
    )

    cassandra.CreateSnapshot(
        server_vm, compaction_strategy='UnifiedCompactionStrategy'
    )

    nodetool = f'{cassandra.CASSANDRA_DIR}/bin/nodetool'
    server_vm.RobustRemoteCommand.assert_called_once_with(
        f'{nodetool} snapshot -t pkb_clean -- keyspace1'
    )

  def test_create_snapshot_ucs_fails_fast_below_2_25x_total_capacity(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    gib = 1024**3
    # 140 GiB dataset + 170 GiB free (< 175 GiB required for UCS 1.25x).
    server_vm.RemoteCommand.return_value = (
        f'{140 * gib}\t/scratch/cassandra/data/keyspace1\nAvail\n{170 * gib}\n',
        '',
    )

    with self.assertRaisesRegex(
        errors.Benchmarks.PrepareException,
        r'dataset is 140\.0 GiB.*175\.0 GiB free \(>= 2\.25x',
    ):
      cassandra.CreateSnapshot(
          server_vm, compaction_strategy='UnifiedCompactionStrategy'
      )

    server_vm.RobustRemoteCommand.assert_not_called()

  def test_measure_keyspace_and_disk_usage_parses_du_and_df_output(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    gib = 1024**3
    server_vm.RemoteCommand.return_value = (
        f'{30 * gib}\t/scratch/cassandra/data/keyspace1\n'
        f'Used Avail\n{35 * gib} {65 * gib}\n',
        '',
    )

    dataset_bytes, used_bytes, avail_bytes = (
        cassandra.MeasureKeyspaceAndDiskUsage(server_vm)
    )

    self.assertEqual(dataset_bytes, 30 * gib)
    self.assertEqual(used_bytes, 35 * gib)
    self.assertEqual(avail_bytes, 65 * gib)

  def test_measure_keyspace_and_disk_usage_raises_on_malformed_output(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    server_vm.RemoteCommand.return_value = ('unexpected output\n', '')

    with self.assertRaises(errors.Benchmarks.PrepareException):
      cassandra.MeasureKeyspaceAndDiskUsage(server_vm)

  def test_validate_disk_headroom_rejects_stcs_exceeding_compaction_headroom(
      self,
  ):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    gib = 1024**3
    # 100 GiB usable, 30 GiB dataset, 80% occupancy -> 20 GiB free < 30 GiB
    # (1.0x required for STCS compaction without snapshot).
    with self.assertRaisesRegex(
        errors.Benchmarks.PrepareException,
        r'dataset is 30\.0 GiB.*after 80\.0% occupancy padding is 20\.0 GiB.*'
        r'SizeTieredCompactionStrategy requires at least 30\.0 GiB free'
        r' \(1x dataset\)',
    ):
      cassandra.ValidateDiskHeadroom(
          server_vm,
          dataset_bytes=30 * gib,
          used_bytes=30 * gib,
          usable_bytes=100 * gib,
          compaction_strategy='SizeTieredCompactionStrategy',
          include_snapshot=False,
          target_occupancy_percent=80.0,
      )

  def test_validate_disk_headroom_allows_ucs_within_compaction_headroom(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    gib = 1024**3
    # Same 100 GiB usable, 30 GiB dataset, 80% occupancy -> 20 GiB free >=
    # 7.5 GiB (0.25x required for UCS compaction without snapshot).
    cassandra.ValidateDiskHeadroom(
        server_vm,
        dataset_bytes=30 * gib,
        used_bytes=30 * gib,
        usable_bytes=100 * gib,
        compaction_strategy='UnifiedCompactionStrategy',
        include_snapshot=False,
        target_occupancy_percent=80.0,
    )

  def test_validate_disk_headroom_rejects_ucs_with_snapshot_when_tight(self):
    server_vm = self._CreateTestVm('server-0', '10.0.0.1')
    gib = 1024**3
    # 350 GiB usable, 129 GiB dataset, 80% occupancy -> 70 GiB free < 161.2 GiB
    # (1.25x required for UCS + snapshot).
    with self.assertRaisesRegex(
        errors.Benchmarks.PrepareException,
        r'estimated dataset is 129\.0 GiB.*after 80\.0% occupancy padding is'
        r' 70\.0 GiB.*UnifiedCompactionStrategy \+ snapshot requires at least'
        r' 161\.2 GiB free \(1\.25x dataset\)',
    ):
      cassandra.ValidateDiskHeadroom(
          server_vm,
          dataset_bytes=129 * gib,
          used_bytes=130 * gib,
          usable_bytes=350 * gib,
          compaction_strategy='UnifiedCompactionStrategy',
          include_snapshot=True,
          target_occupancy_percent=80.0,
          is_estimate=True,
      )

  @flagsaver.flagsaver(
      lssd_workload_precondition_disk=False,
      lssd_occupancy_target_percent=80.0,
      cassandra_compaction_strategy='SizeTieredCompactionStrategy',
      cassandra_create_snapshot=False,
      cassandra_stress_command='mixed',
      cassandra_stress_num_keys=100_000_000,
  )
  def test_prepare_fails_fast_on_pre_preload_probe_before_full_preload(self):
    spec, _, _ = self._CreateBenchmarkSpec()
    gib = 1024**3
    # 10k sample keys -> 3 MiB on disk -> extrapolates to ~30 GiB for 100M keys
    # on a 100 GiB usable disk; with 80% occupancy (20 GiB free), STCS needs
    # 30 GiB free and must fail before full preload starts.
    self._StubPrepareCollaborators(
        measure_return_value=(3 * 1024**2, 5 * 1024**2, 100 * gib - 5 * 1024**2)
    )
    mock_preload = self.enter_context(
        mock.patch.object(
            cassandra_stress_benchmark,
            'PreloadCassandraServer',
            autospec=True,
            spec_set=True,
        )
    )
    mock_fill = self.enter_context(
        mock.patch.object(
            lssd_workloads_util,
            '_FillDiskToOccupancy',
            autospec=True,
            spec_set=True,
        )
    )

    with self.assertRaisesRegex(
        errors.Benchmarks.PrepareException, r'estimated dataset'
    ):
      cassandra_stress_lssd_benchmark.Prepare(spec)

    mock_preload.assert_not_called()
    mock_fill.assert_not_called()

  @flagsaver.flagsaver(
      lssd_workload_precondition_disk=False,
      lssd_occupancy_target_percent=80.0,
      cassandra_compaction_strategy='SizeTieredCompactionStrategy',
      cassandra_create_snapshot=True,
      cassandra_stress_preload_num_keys=5_000,
  )
  def test_prepare_fails_fast_on_post_preload_check_before_occupancy_pad(self):
    spec, _, _ = self._CreateBenchmarkSpec()
    gib = 1024**3
    # Preload <= 10k skips the probe, then post-preload exact check sees 30 GiB
    # dataset on a 100 GiB usable disk with 80% pad + snapshot (needs 60 GiB).
    self._StubPrepareCollaborators(
        measure_return_value=(30 * gib, 30 * gib, 70 * gib)
    )
    mock_fill = self.enter_context(
        mock.patch.object(
            lssd_workloads_util,
            '_FillDiskToOccupancy',
            autospec=True,
            spec_set=True,
        )
    )
    mock_snapshot = self.enter_context(
        mock.patch.object(
            cassandra, 'CreateSnapshot', autospec=True, spec_set=True
        )
    )

    with self.assertRaisesRegex(
        errors.Benchmarks.PrepareException,
        r'Insufficient disk headroom.*SizeTieredCompactionStrategy \+ snapshot',
    ):
      cassandra_stress_lssd_benchmark.Prepare(spec)

    mock_fill.assert_not_called()
    mock_snapshot.assert_not_called()


if __name__ == '__main__':
  unittest.main()
