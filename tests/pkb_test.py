# Copyright 2018 PerfKitBenchmarker Authors. All rights reserved.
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

import json
import textwrap
import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from absl.testing import parameterized
from perfkitbenchmarker import benchmark_status
from perfkitbenchmarker import errors
from perfkitbenchmarker import linux_virtual_machine
from perfkitbenchmarker import pkb
from perfkitbenchmarker import providers
from perfkitbenchmarker import publisher
from perfkitbenchmarker import sample
from perfkitbenchmarker import stages
from perfkitbenchmarker import test_util
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.linux_packages import linux_boot
from perfkitbenchmarker.providers.gcp import gce_network
from perfkitbenchmarker.providers.gcp import gce_virtual_machine
from perfkitbenchmarker.providers.gcp import util as gcp_utils
from tests import pkb_common_test_case

FLAGS = flags.FLAGS
FLAGS.mark_as_parsed()

test_machine_type = ['n1-standard-2', 'n1-standard-4']


class TestCreateFailedRunSampleFlag(unittest.TestCase):

  def PatchPkbFunction(self, function_name):
    patcher = mock.patch(pkb.__name__ + '.' + function_name)
    mock_function = patcher.start()
    self.addCleanup(patcher.stop)
    return mock_function

  def setUp(self):
    super().setUp()
    self.flags_mock = self.PatchPkbFunction('FLAGS')
    self.provision_mock = self.PatchPkbFunction('DoProvisionPhase')
    self.prepare_mock = self.PatchPkbFunction('DoPreparePhase')
    self.run_mock = self.PatchPkbFunction('DoRunPhase')
    self.cleanup_mock = self.PatchPkbFunction('DoCleanupPhase')
    self.teardown_mock = self.PatchPkbFunction('DoTeardownPhase')
    self.publish_failed_run_sample_mock = self.PatchPkbFunction(
        'PublishFailedRunSample'
    )

    self.flags_mock.skip_pending_runs_file = None
    self.flags_mock.run_stage = [
        stages.PROVISION,
        stages.PREPARE,
        stages.RUN,
        stages.CLEANUP,
        stages.TEARDOWN,
    ]

    self.spec = mock.MagicMock()
    self.collector = mock.MagicMock()

  def testCreateProvisionFailedSample(self):
    self.flags_mock.create_failed_run_samples = True
    error_msg = 'error'
    self.provision_mock.side_effect = Exception(error_msg)

    self.assertRaises(
        Exception, pkb.RunBenchmark, self.spec, self.collector, False
    )
    self.publish_failed_run_sample_mock.assert_called_once_with(
        self.spec, error_msg, stages.PROVISION, self.collector
    )

  def testCreateScriptRetrievalFailedSample(self):
    self.flags_mock.create_failed_run_samples = True
    error_msg = 'error'
    self.run_mock.side_effect = linux_boot.StartupScriptRetrievalError(
        error_msg
    )

    self.assertRaises(
        Exception, pkb.RunBenchmark, self.spec, self.collector, False
    )
    self.assertEqual(
        self.spec.failed_substatus,
        benchmark_status.FailedSubstatus.VM_NOT_READY,
    )

  def testCreatePrepareFailedSample(self):
    self.flags_mock.create_failed_run_samples = True
    error_msg = 'error'
    self.prepare_mock.side_effect = Exception(error_msg)

    self.assertRaises(
        Exception, pkb.RunBenchmark, self.spec, self.collector, False
    )
    self.publish_failed_run_sample_mock.assert_called_once_with(
        self.spec, error_msg, stages.PREPARE, self.collector
    )

  def testCreateRunFailedSample(self):
    self.flags_mock.create_failed_run_samples = True
    error_msg = 'error'
    self.run_mock.side_effect = Exception(error_msg)

    self.assertRaises(
        Exception, pkb.RunBenchmark, self.spec, self.collector, False
    )
    self.publish_failed_run_sample_mock.assert_called_once_with(
        self.spec, error_msg, stages.RUN, self.collector
    )

  def testCreateCleanupFailedSample(self):
    self.flags_mock.create_failed_run_samples = True
    error_msg = 'error'
    self.cleanup_mock.side_effect = Exception(error_msg)

    self.assertRaises(
        Exception, pkb.RunBenchmark, self.spec, self.collector, False
    )
    self.publish_failed_run_sample_mock.assert_called_once_with(
        self.spec, error_msg, stages.CLEANUP, self.collector
    )

  def testCreateTeardownFailedSample(self):
    self.flags_mock.create_failed_run_samples = True
    error_msg = 'error'
    self.teardown_mock.side_effect = Exception(error_msg)

    self.assertRaises(
        Exception, pkb.RunBenchmark, self.spec, self.collector, False
    )
    self.publish_failed_run_sample_mock.assert_called_once_with(
        self.spec, error_msg, stages.TEARDOWN, self.collector
    )

  def testDontCreateFailedRunSample(self):
    self.flags_mock.create_failed_run_samples = False
    self.run_mock.side_effect = Exception('error')

    self.assertRaises(
        Exception, pkb.RunBenchmark, self.spec, self.collector, False
    )
    self.publish_failed_run_sample_mock.assert_not_called()


class TestPublishStageStartedSamples(unittest.TestCase):

  def setUp(self):
    super().setUp()
    self.addCleanup(mock.patch.stopall)
    self.collector = (
        mock.patch.object(publisher, 'SampleCollector', autospec=True)
        .start()
        .return_value
    )
    self.benchmark_spec = mock.create_autospec(
        'perfkitbenchmarker.benchmark_spec.BenchmarkSpec', instance=True
    )
    self.benchmark_spec.name = 'fake_benchmark'

  @mock.patch('time.time', return_value=123.45)
  def testProvisionStageDefault(self, _):
    pkb._PublishStageStartedSamples(
        stages.PROVISION, benchmark_spec=self.benchmark_spec
    )
    self.collector.PublishSamples.assert_not_called()

  @flagsaver.flagsaver(create_started_run_sample=True)
  @flagsaver.flagsaver(create_started_stage_samples=True)
  @mock.patch('time.time', return_value=123.45)
  def testProvisionStageFlags(self, _):
    pkb._PublishStageStartedSamples(
        stages.PROVISION, benchmark_spec=self.benchmark_spec
    )
    self.collector.AddSamples.assert_has_calls([
        mock.call(
            [sample.Sample('Run Started', 123.45, 'seconds', {'flags': '{}'})],
            'fake_benchmark',
            self.benchmark_spec,
        ),
        mock.call(
            [sample.Sample('Provision Stage Started', 123.45, 'seconds', {})],
            'fake_benchmark',
            self.benchmark_spec,
        ),
    ])
    self.collector.PublishSamples.assert_called()


class TestPublishFailedRunSample(pkb_common_test_case.PkbCommonTestCase):

  def _CreateUncreatedGceSpotVm(self):
    self.enter_context(
        mock.patch.object(gce_network.GceNetwork, 'GetNetwork')
    )
    self.enter_context(
        mock.patch.object(gce_network.GceFirewall, 'GetFirewall')
    )
    self.enter_context(
        mock.patch.object(vm_util, 'GetTempDir', return_value='/tmp/pkb')
    )
    vm_spec = gce_virtual_machine.GceVmSpec(
        'test_component',
        machine_type='n1-standard-2',
        preemptible=True,
        project='fakeproject',
        zone='us-central1-a',
    )
    return gce_virtual_machine.Debian12BasedGceVirtualMachine(vm_spec)

  @mock.patch('time.time', return_value=123.45)
  @mock.patch('perfkitbenchmarker.sample.Sample')
  def testPublishFailedRunSample(self, sample_mock, _):
    error_msg = 'error'
    spec = mock.MagicMock()
    spec.vms = []
    spec.failed_substatus = None
    pkb.PublishFailedRunSample(
        spec, error_msg, stages.PROVISION, collector=mock.Mock()
    )

    sample_mock.assert_called_once_with(
        'Run Failed',
        123.45,
        'seconds',
        {
            'error_message': error_msg,
            'run_stage': stages.PROVISION,
            'flags': '{}',
        },
    )

  @mock.patch('time.time', return_value=123.45)
  @mock.patch('perfkitbenchmarker.sample.Sample')
  def testPublishFailedRunSampleWithTruncation(self, sample_mock, _):
    error_msg = 'This is a long error message that should be truncated.'
    spec = mock.MagicMock()
    spec.vms = []
    spec.failed_substatus = 'QuotaExceeded'
    pkb.FLAGS.failed_run_samples_error_length = 7

    pkb.PublishFailedRunSample(
        spec, error_msg, stages.PROVISION, collector=mock.Mock()
    )

    sample_mock.assert_called_once_with(
        'Run Failed',
        123.45,
        'seconds',
        {
            'error_message': 'This is',
            'run_stage': stages.PROVISION,
            'flags': '{}',
            'failed_substatus': 'QuotaExceeded',
        },
    )

  @mock.patch('time.time', return_value=123.45)
  @mock.patch('perfkitbenchmarker.sample.Sample')
  def testPublishFailedRunSampleUncreatedSpotVm(self, sample_mock, _):
    vm = self._CreateUncreatedGceSpotVm()
    self.assertFalse(vm.created)
    spec = mock.MagicMock()
    spec.vms = [vm]
    spec.failed_substatus = (
        benchmark_status.FailedSubstatus.INSUFFICIENT_CAPACITY
    )

    with mock.patch.object(
        vm_util, 'IssueCommand', return_value=('[]', '', 0)
    ) as mock_issue:
      pkb.PublishFailedRunSample(
          spec, 'Zone stockout', stages.PROVISION, collector=mock.Mock()
      )
      mock_issue.assert_called_once()

    sample_mock.assert_called_once_with(
        'Run Failed',
        123.45,
        'seconds',
        {
            'error_message': 'Zone stockout',
            'run_stage': stages.PROVISION,
            'flags': '{}',
            'failed_substatus': (
                benchmark_status.FailedSubstatus.INSUFFICIENT_CAPACITY
            ),
            'interruptible_vms': 1,
            'interrupted_vms': 0,
            'vm_status_codes': [],
        },
    )

  @mock.patch('time.time', return_value=123.45)
  @mock.patch('perfkitbenchmarker.sample.Sample')
  def testPublishFailedRunSamplePreemptedDuringCreateSpotVm(
      self, sample_mock, _
  ):
    vm = self._CreateUncreatedGceSpotVm()
    self.assertFalse(vm.created)
    spec = mock.MagicMock()
    spec.vms = [vm]
    spec.failed_substatus = (
        benchmark_status.FailedSubstatus.INSUFFICIENT_CAPACITY
    )

    with mock.patch.object(
        vm_util,
        'IssueCommand',
        return_value=(
            '[{"operationType": "compute.instances.preempted"}]',
            '',
            0,
        ),
    ) as mock_issue:
      pkb.PublishFailedRunSample(
          spec, 'Preempted on start', stages.PROVISION, collector=mock.Mock()
      )
      mock_issue.assert_called_once()

    sample_mock.assert_called_once_with(
        'Run Failed',
        123.45,
        'seconds',
        {
            'error_message': 'Preempted on start',
            'run_stage': stages.PROVISION,
            'flags': '{}',
            'failed_substatus': benchmark_status.FailedSubstatus.INTERRUPTED,
            'interruptible_vms': 1,
            'interrupted_vms': 1,
            'vm_status_codes': [],
        },
    )

  @flagsaver.flagsaver(
      create_failed_run_samples=True,
      capture_vm_logs=True,
      run_stage=[stages.PROVISION],
  )
  def testRunBenchmarkPublishesFailedSampleForUncreatedSpotVm(self):
    vm = self._CreateUncreatedGceSpotVm()
    test_bm_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        pkb_common_test_case.SIMPLE_CONFIG, 'cluster_boot'
    )
    test_bm_spec.unmanaged_vm_groups = {'default': [vm]}
    self.enter_context(mock.patch.object(test_bm_spec, 'Pickle'))
    self.enter_context(
        mock.patch.object(
            pkb,
            'DoProvisionPhase',
            side_effect=errors.Benchmarks.InsufficientCapacityCloudFailure(
                'Spot stockout'
            ),
        )
    )
    collector = mock.create_autospec(publisher.SampleCollector, instance=True)

    with mock.patch.object(
        vm_util, 'IssueCommand', return_value=('[]', '', 0)
    ) as mock_issue:
      with self.assertRaises(
          errors.Benchmarks.InsufficientCapacityCloudFailure
      ):
        pkb.RunBenchmark(test_bm_spec, collector, False)
      mock_issue.assert_called_once()

    added_samples = []
    for call in collector.AddSamples.call_args_list:
      added_samples += list(call.args[0])
    run_failed_samples = [s for s in added_samples if s.metric == 'Run Failed']
    self.assertLen(run_failed_samples, 1)
    self.assertEqual(
        run_failed_samples[0].metadata['failed_substatus'],
        benchmark_status.FailedSubstatus.INSUFFICIENT_CAPACITY,
    )
    self.assertEqual(run_failed_samples[0].metadata['interruptible_vms'], 1)
    self.assertEqual(run_failed_samples[0].metadata['interrupted_vms'], 0)


class TestMiscFunctions(
    pkb_common_test_case.PkbCommonTestCase, test_util.SamplesTestMixin
):
  """Testing for various functions in pkb.py."""

  OS_TYPE = 'debian12'

  def _MockVm(
      self, name: str, remote_command_text: str
  ) -> linux_virtual_machine.BaseLinuxVirtualMachine:
    vm_spec = pkb_common_test_case.CreateTestVmSpec()
    vm = pkb_common_test_case.TestLinuxVirtualMachine(vm_spec=vm_spec)
    vm.OS_TYPE = self.OS_TYPE
    vm.name = name
    vm.RemoteCommand = mock.Mock(return_value=(remote_command_text, ''))
    return vm

  def _MockVmWithVuln(
      self, name: str, cpu_vuln: linux_virtual_machine.CpuVulnerabilities
  ) -> mock.Mock:
    vm = mock.Mock(OS_TYPE=self.OS_TYPE)
    vm.name = name
    type(vm).cpu_vulnerabilities = mock.PropertyMock(return_value=cpu_vuln)
    return vm

  def testGatherCpuVulnerabilitiesNonLinux(self):
    # Windows VMs do not currently have code to detect CPU vulnerabilities
    vuln = linux_virtual_machine.CpuVulnerabilities()
    vuln.mitigations['a'] = 'b'
    vm = self._MockVmWithVuln('vm1', vuln)
    vm.OS_TYPE = 'windows'
    self.assertLen(pkb._CreateCpuVulnerabilitySamples([vm]), 0)

  def testGatherCpuVulnerabilitiesEmpty(self):
    # Even if CpuVulnerabilities is empty a sample is created
    vm = self._MockVmWithVuln('vm1', linux_virtual_machine.CpuVulnerabilities())
    samples = pkb._CreateCpuVulnerabilitySamples([vm])
    self.assertEqual({'vm_name': 'vm1'}, samples[0].metadata)
    self.assertLen(samples, 1)

  def testGatherCpuVulnerabilities(self):
    prefix = '/sys/devices/system/cpu/vulnerabilities'
    vm0 = self._MockVm('vm0', f"""{prefix}/itlb_multihit:KVM: Vulnerable""")
    vm1 = self._MockVm('vm1', f"""{prefix}/l1tf:Mitigation: PTE Inversion""")
    samples = pkb._CreateCpuVulnerabilitySamples([vm0, vm1])
    self.assertEqual('cpu_vuln', samples[0].metric)
    expected_metadata0 = {
        'vm_name': 'vm0',
        'vulnerabilities': 'itlb_multihit',
        'vulnerability_itlb_multihit': 'KVM',
    }
    expected_metadata1 = {
        'vm_name': 'vm1',
        'mitigations': 'l1tf',
        'mitigation_l1tf': 'PTE Inversion',
    }
    self.assertEqual(expected_metadata0, samples[0].metadata)
    self.assertEqual(expected_metadata1, samples[1].metadata)
    self.assertLen(samples, 2)

  def testParseMeminfo(self):
    meminfo_text = textwrap.dedent("""
    MemTotal:       16429552 kB
    MemFree:        13772912 kB
    HugePages_Free: 0
    BadValue1:      a
    BadValue2:      1 mB
    BadValue3:      1 kB extra""").strip()

    parsed, unparsed = pkb._ParseMeminfo(meminfo_text)

    expected_parsed = {
        'HugePages_Free': 0,
        'MemFree': 13772912,
        'MemTotal': 16429552,
    }
    expected_unparsed = [
        'BadValue1:      a',
        'BadValue2:      1 mB',
        'BadValue3:      1 kB extra',
    ]
    self.assertEqual(expected_parsed, parsed)
    self.assertEqual(expected_unparsed, unparsed)

  def testCollectMeminfoHandlerDefault(self):
    # must set --collect_meminfo to collect samples
    vm = mock.Mock()
    benchmark_spec = mock.Mock(vms=[vm])
    samples = []

    pkb._CollectMeminfoHandler(None, benchmark_spec, samples)

    self.assertEmpty(samples)
    vm.RemoteCommand.assert_not_called()

  @flagsaver.flagsaver(collect_meminfo=True)
  def testCollectMeminfoHandlerIgnoreWindows(self):
    vm = mock.Mock()
    vm.OS_TYPE = 'windows2019_desktop'
    benchmark_spec = mock.Mock(vms=[vm])
    samples = []

    pkb._CollectMeminfoHandler(None, benchmark_spec, samples)

    self.assertEmpty(samples)

  @flagsaver.flagsaver(collect_meminfo=True)
  def testCollectMeminfoHandler(self):
    vm = mock.Mock()
    vm.RemoteCommand.return_value = 'b: 100\na: 10\nbadline', ''
    vm.name = 'pkb-1234-0'
    vm.OS_TYPE = 'ubuntu2004'
    vm.machine_type = 'n1-standard-2'
    benchmark_spec = mock.Mock(vms=[vm])
    samples = []

    pkb._CollectMeminfoHandler(None, benchmark_spec, samples)

    expected_metadata = {
        'a': 10,
        'b': 100,
        'meminfo_keys': 'a,b',
        'meminfo_malformed': 'badline',
        'meminfo_machine_type': 'n1-standard-2',
        'meminfo_os_type': 'ubuntu2004',
        'meminfo_vmname': 'pkb-1234-0',
    }
    expected_sample = sample.Sample('meminfo', 0, '', expected_metadata)
    self.assertSampleListsEqualUpToTimestamp([expected_sample], samples)
    vm.RemoteCommand.assert_called_with('cat /proc/meminfo')

  def testCollectLsmemHandlerDefault(self):
    # must set --collect_lsmem to collect samples
    vm = mock.Mock()
    benchmark_spec = mock.Mock(vms=[vm])
    samples = []

    pkb._CollectLsmemHandler(None, benchmark_spec, samples)

    self.assertEmpty(samples)
    vm.RemoteCommand.assert_not_called()

  @flagsaver.flagsaver(collect_lsmem=True)
  def testCollectLsmemHandlerIgnoreWindows(self):
    vm = mock.Mock()
    vm.OS_TYPE = 'windows2019_desktop'
    benchmark_spec = mock.Mock(vms=[vm])
    samples = []

    pkb._CollectLsmemHandler(None, benchmark_spec, samples)

    self.assertEmpty(samples)
    vm.RemoteCommand.assert_not_called()

  @flagsaver.flagsaver(collect_lsmem=True)
  def testCollectLsmemHandler(self):
    vm = mock.Mock()
    vm.RemoteCommand.return_value = (
        """{
           "memory": [
              {
                 "size": 3221225472
              },{
                 "size": 134217728000
              }
           ]
        }
        """,
        '',
    )
    vm.name = 'pkb-1234-0'
    vm.OS_TYPE = 'ubuntu2004'
    vm.machine_type = 'n1-standard-2'
    benchmark_spec = mock.Mock(vms=[vm])
    samples = []

    pkb._CollectLsmemHandler(None, benchmark_spec, samples)

    expected_metadata = {
        'lsmem_machine_type': 'n1-standard-2',
        'lsmem_os_type': 'ubuntu2004',
        'lsmem_vmname': 'pkb-1234-0',
    }
    expected_sample = sample.Sample(
        'lsmem_memory_size',
        3221225472 + 134217728000,
        'bytes',
        expected_metadata,
    )
    self.assertSampleListsEqualUpToTimestamp([expected_sample], samples)
    vm.RemoteCommand.assert_called_with('lsmem -b -J -o SIZE')

  @parameterized.named_parameters(
      dict(
          testcase_name='x86_with_pci_hole_and_children',
          iomem_output=textwrap.dedent("""\
              00000000-00000fff : Reserved
              00001000-0009ffff : System RAM
              000a0000-000bffff : PCI Bus 0000:00
              000f0000-000fffff : System ROM
              00100000-bff7bfff : System RAM
                01000000-026b4fff : Kernel code
                026b5000-034a0fff : Kernel rodata
                03600000-03b5ffff : Kernel data
              bff7c000-bfffffff : Reserved
              c0000000-ffffffff : PCI Bus 0000:00
              100000000-fffffffff : System RAM
          """),
          expected=pkb._IomemSystemRam(
              total_bytes=(
                  (0x0009FFFF - 0x00001000 + 1)
                  + (0xBFF7BFFF - 0x00100000 + 1)
                  + (0xFFFFFFFFF - 0x100000000 + 1)
              ),
          ),
      ),
      dict(
          testcase_name='high_reserved_carveout',
          iomem_output=textwrap.dedent("""\
              00000000-00000fff : Reserved
              00001000-0009ffff : System RAM
              00100000-bc100fff : System RAM
              bc101000-bc102fff : ACPI Tables
              100000000-235ffffff : System RAM
              236000000-23fffffff : Reserved
          """),
          expected=pkb._IomemSystemRam(
              total_bytes=(
                  (0x0009FFFF - 0x00001000 + 1)
                  + (0xBC100FFF - 0x00100000 + 1)
                  + (0x235FFFFFF - 0x100000000 + 1)
              ),
          ),
      ),
      dict(
          testcase_name='indented_virtio_mem_under_parent',
          iomem_output=textwrap.dedent("""\
              00100000-7fffffff : System RAM
                01000000-026b4fff : Kernel code
              100000000-2ffffffff : virtio0
                100000000-17fffffff : System RAM (virtio_mem)
                  100000000-1000fffff : Kernel data
                180000000-1ffffffff : System RAM (virtio_mem)
          """),
          expected=pkb._IomemSystemRam(
              total_bytes=(
                  (0x7FFFFFFF - 0x00100000 + 1)
                  + (0x17FFFFFFF - 0x100000000 + 1)
                  + (0x1FFFFFFFF - 0x180000000 + 1)
              ),
              driver_managed_or_nested_bytes=(
                  (0x17FFFFFFF - 0x100000000 + 1)
                  + (0x1FFFFFFFF - 0x180000000 + 1)
              ),
              driver_managed_or_nested_labels=('System RAM (virtio_mem)',),
          ),
      ),
      dict(
          testcase_name='nested_dax_kmem_under_cxl_window',
          iomem_output=textwrap.dedent("""\
              00100000-7fffffff : System RAM
              2000000000-2fffffffff : CXL Window 0
                2000000000-2fffffffff : dax0.0
                  2000000000-2fffffffff : System RAM (kmem)
          """),
          expected=pkb._IomemSystemRam(
              total_bytes=(
                  (0x7FFFFFFF - 0x00100000 + 1)
                  + (0x2FFFFFFFFF - 0x2000000000 + 1)
              ),
              driver_managed_or_nested_bytes=0x2FFFFFFFFF - 0x2000000000 + 1,
              driver_managed_or_nested_labels=('System RAM (kmem)',),
          ),
      ),
      dict(
          testcase_name='indented_system_ram_under_cxl_window',
          iomem_output=textwrap.dedent("""\
              00100000-7fffffff : System RAM
              2000000000-2fffffffff : CXL Window 0
                2000000000-27ffffffff : System RAM
          """),
          expected=pkb._IomemSystemRam(
              total_bytes=(
                  (0x7FFFFFFF - 0x00100000 + 1)
                  + (0x27FFFFFFFF - 0x2000000000 + 1)
              ),
              driver_managed_or_nested_bytes=0x27FFFFFFFF - 0x2000000000 + 1,
              driver_managed_or_nested_labels=('System RAM',),
          ),
      ),
      dict(
          testcase_name='nested_child_under_system_ram_not_double_counted',
          iomem_output=textwrap.dedent("""\
              00100000-7fffffff : System RAM
                10000000-1fffffff : System RAM (nested)
                20000000-2fffffff : System RAM
          """),
          expected=pkb._IomemSystemRam(
              total_bytes=0x7FFFFFFF - 0x00100000 + 1,
          ),
      ),
      dict(
          testcase_name='unprivileged_zeroed_ranges_ignored',
          iomem_output=textwrap.dedent("""\
              00000000-00000000 : System RAM
                00000000-00000000 : Kernel code
              00000000-00000000 : virtio0
                00000000-00000000 : System RAM (virtio_mem)
          """),
          expected=pkb._IomemSystemRam(total_bytes=0),
      ),
  )
  def testParseIomemSystemRam(
      self, iomem_output: str, expected: pkb._IomemSystemRam
  ):
    self.assertEqual(expected, pkb._ParseIomemSystemRam(iomem_output))

  def testCollectIomemHandlerDefault(self):
    # Must set --collect_iomem to collect samples.
    vm = mock.create_autospec(
        linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
    )
    benchmark_spec = mock.create_autospec(
        pkb.bm_spec.BenchmarkSpec, instance=True
    )
    benchmark_spec.vms = [vm]
    samples = []

    pkb._CollectIomemHandler(None, benchmark_spec, samples)

    self.assertEmpty(samples)
    vm.RemoteCommand.assert_not_called()

  @flagsaver.flagsaver(collect_iomem=True)
  def testCollectIomemHandlerIgnoreWindows(self):
    vm = mock.create_autospec(
        linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
    )
    vm.OS_TYPE = 'windows2019_desktop'
    benchmark_spec = mock.create_autospec(
        pkb.bm_spec.BenchmarkSpec, instance=True
    )
    benchmark_spec.vms = [vm]
    samples = []

    pkb._CollectIomemHandler(None, benchmark_spec, samples)

    self.assertEmpty(samples)
    vm.RemoteCommand.assert_not_called()

  @flagsaver.flagsaver(collect_iomem=True)
  def testCollectIomemHandler(self):
    vm = mock.create_autospec(
        linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
    )
    vm.RemoteCommand.return_value = (
        (
            '00100000-bfffffff : System RAM\n'
            'c0000000-ffffffff : PCI Bus 0000:00\n'
            '100000000-fffffffff : System RAM\n'
        ),
        '',
    )
    vm.name = 'pkb-1234-0'
    vm.OS_TYPE = 'ubuntu2404'
    vm.machine_type = 'c4d-highmem-8'
    benchmark_spec = mock.create_autospec(
        pkb.bm_spec.BenchmarkSpec, instance=True
    )
    benchmark_spec.vms = [vm]
    samples = []

    pkb._CollectIomemHandler(None, benchmark_spec, samples)

    expected_metadata = {
        'iomem_machine_type': 'c4d-highmem-8',
        'iomem_os_type': 'ubuntu2404',
        'iomem_vmname': 'pkb-1234-0',
    }
    expected_sample = sample.Sample(
        'iomem_system_ram_size',
        (0xBFFFFFFF - 0x00100000 + 1) + (0xFFFFFFFFF - 0x100000000 + 1),
        'bytes',
        expected_metadata,
    )
    self.assertSampleListsEqualUpToTimestamp([expected_sample], samples)
    vm.RemoteCommand.assert_called_with('sudo cat /proc/iomem')

  @flagsaver.flagsaver(collect_iomem=True)
  def testCollectIomemHandlerDetectsDriverManagedAndWarns(self):
    vm = mock.create_autospec(
        linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
    )
    vm.RemoteCommand.return_value = (
        (
            '00100000-7fffffff : System RAM\n'
            '100000000-2ffffffff : virtio0\n'
            '  100000000-17fffffff : System RAM (virtio_mem)\n'
        ),
        '',
    )
    vm.name = 'pkb-1234-0'
    vm.OS_TYPE = 'ubuntu2404'
    vm.machine_type = 'n2-standard-8'
    benchmark_spec = mock.create_autospec(
        pkb.bm_spec.BenchmarkSpec, instance=True
    )
    benchmark_spec.vms = [vm]
    samples = []

    with self.assertLogs(level='WARNING') as log_context:
      pkb._CollectIomemHandler(None, benchmark_spec, samples)

    virtio_bytes = 0x17FFFFFFF - 0x100000000 + 1
    expected_metadata = {
        'iomem_machine_type': 'n2-standard-8',
        'iomem_os_type': 'ubuntu2404',
        'iomem_vmname': 'pkb-1234-0',
        'driver_managed_or_nested_ram_bytes': virtio_bytes,
        'driver_managed_or_nested_ram_labels': 'System RAM (virtio_mem)',
    }
    expected_sample = sample.Sample(
        'iomem_system_ram_size',
        (0x7FFFFFFF - 0x00100000 + 1) + virtio_bytes,
        'bytes',
        expected_metadata,
    )
    self.assertSampleListsEqualUpToTimestamp([expected_sample], samples)
    self.assertIn(
        'Detected indented or driver-managed System RAM in /proc/iomem',
        '\n'.join(log_context.output),
    )

  @flagsaver.flagsaver(collect_iomem=True)
  def testCollectIomemHandlerUnprivilegedLogsWarning(self):
    vm = mock.create_autospec(
        linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
    )
    vm.RemoteCommand.return_value = ('00000000-00000000 : System RAM\n', '')
    vm.name = 'pkb-1234-0'
    vm.OS_TYPE = 'ubuntu2404'
    benchmark_spec = mock.create_autospec(
        pkb.bm_spec.BenchmarkSpec, instance=True
    )
    benchmark_spec.vms = [vm]
    samples = []

    with self.assertLogs(level='WARNING') as log_context:
      pkb._CollectIomemHandler(None, benchmark_spec, samples)

    self.assertEmpty(samples)
    self.assertIn(
        'Could not parse System RAM from /proc/iomem',
        '\n'.join(log_context.output),
    )

  @flagsaver.flagsaver(collect_iomem=True)
  def testCollectIomemHandlerRemoteCommandErrorLogsWarning(self):
    vm = mock.create_autospec(
        linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
    )
    vm.RemoteCommand.side_effect = errors.VirtualMachine.RemoteCommandError(
        'sudo failed'
    )
    vm.name = 'pkb-1234-0'
    vm.OS_TYPE = 'ubuntu2404'
    benchmark_spec = mock.create_autospec(
        pkb.bm_spec.BenchmarkSpec, instance=True
    )
    benchmark_spec.vms = [vm]
    samples = []

    with self.assertLogs(level='WARNING') as log_context:
      pkb._CollectIomemHandler(None, benchmark_spec, samples)

    self.assertEmpty(samples)
    self.assertIn(
        'Failed to read /proc/iomem',
        '\n'.join(log_context.output),
    )


class TestRunBenchmarks(pkb_common_test_case.PkbCommonTestCase):

  def _MockLoadProviderUtils(self, utils_module):
    return self.enter_context(
        mock.patch.object(
            providers,
            'LoadProviderUtils',
            autospec=True,
            return_value=utils_module,
        )
    )

  def _MockGcpUtils(self, function_name, return_value=None, side_effect=None):
    return self.enter_context(
        mock.patch.object(
            gcp_utils,
            function_name,
            autospec=True,
            return_value=return_value,
            side_effect=side_effect,
        )
    )

  @flagsaver.flagsaver(retries=3)
  def testRunRetries(self):
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml()
    # Generate some exceptions for each run.
    self.enter_context(
        mock.patch.object(
            pkb,
            'DoProvisionPhase',
            side_effect=errors.Benchmarks.QuotaFailure(),
        )
    )

    benchmark_specs, _ = pkb.RunBenchmarkTask(spec=test_spec)

    self.assertEqual(len(benchmark_specs), 4)

  @parameterized.named_parameters(
      {
          'testcase_name': 'SuccessStatus',
          'status': benchmark_status.SUCCEEDED,
          'failed_substatus': None,
          'retry_substatuses': pkb._RETRY_SUBSTATUSES.value,
          'expected_retry': False,
      },
      {
          'testcase_name': 'UncategorizedFailure',
          'status': benchmark_status.FAILED,
          'failed_substatus': benchmark_status.FailedSubstatus.UNCATEGORIZED,
          'retry_substatuses': pkb._RETRY_SUBSTATUSES.value,
          'expected_retry': False,
      },
      {
          'testcase_name': 'FailedSubstatusNotIncluded',
          'status': benchmark_status.FAILED,
          'failed_substatus': benchmark_status.FailedSubstatus.QUOTA,
          'retry_substatuses': [benchmark_status.FailedSubstatus.INTERRUPTED],
          'expected_retry': False,
      },
      {
          'testcase_name': 'FailedSubstatusIncluded',
          'status': benchmark_status.FAILED,
          'failed_substatus': (
              benchmark_status.FailedSubstatus.INSUFFICIENT_CAPACITY
          ),
          'retry_substatuses': [
              benchmark_status.FailedSubstatus.INSUFFICIENT_CAPACITY
          ],
          'expected_retry': True,
      },
  )
  def testShouldRetry(
      self, status, failed_substatus, retry_substatuses, expected_retry
  ):
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml()
    test_spec.status = status
    test_spec.failed_substatus = failed_substatus
    with flagsaver.flagsaver(retry_substatuses=retry_substatuses):
      self.assertEqual(pkb._ShouldRetry(test_spec), expected_retry)

  @parameterized.named_parameters(
      {
          'testcase_name': 'SmartRetry',
          'quota_flag_value': True,
          'capacity_flag_value': True,
          'retry_count': 2,
          'run_results': [
              errors.Benchmarks.QuotaFailure(),
              errors.Benchmarks.InsufficientCapacityCloudFailure(),
              Exception(),
          ],
          'expected_run_count': 3,
          'expected_quota_retry_calls': 1,
          'expected_capacity_retry_calls': 1,
      },
      {
          'testcase_name': 'Default',
          'quota_flag_value': False,
          'capacity_flag_value': False,
          'retry_count': 2,
          'run_results': [
              errors.Benchmarks.QuotaFailure(),
              errors.Benchmarks.InsufficientCapacityCloudFailure(),
              Exception(),
          ],
          'expected_run_count': 3,
          'expected_quota_retry_calls': 0,
          'expected_capacity_retry_calls': 0,
      },
  )
  @flagsaver.flagsaver
  def testRunBenchmarkTask(
      self,
      quota_flag_value,
      capacity_flag_value,
      retry_count,
      run_results,
      expected_run_count,
      expected_quota_retry_calls,
      expected_capacity_retry_calls,
  ):
    FLAGS.zone = ['test_zone']
    FLAGS.cloud = 'GCP'
    FLAGS.retries = retry_count
    FLAGS.smart_quota_retry = quota_flag_value
    FLAGS.smart_capacity_retry = capacity_flag_value
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml()
    # Generate some exceptions for each run.
    self.enter_context(
        mock.patch.object(pkb, 'DoProvisionPhase', side_effect=run_results)
    )
    # Mock the retry options.
    mock_quota_retry = self.enter_context(
        mock.patch.object(pkb.ZoneRetryManager, '_AssignZoneToNewRegion')
    )
    mock_capacity_retry = self.enter_context(
        mock.patch.object(pkb.ZoneRetryManager, '_AssignZoneToSameRegion')
    )
    self._MockGcpUtils('GetZonesFromMachineType', return_value=set())

    benchmark_specs, _ = pkb.RunBenchmarkTask(spec=test_spec)

    self.assertEqual(len(benchmark_specs), expected_run_count)
    # Retry preparation functions should have the right calls.
    self.assertEqual(mock_quota_retry.call_count, expected_quota_retry_calls)
    self.assertEqual(
        mock_capacity_retry.call_count, expected_capacity_retry_calls
    )

  @parameterized.named_parameters(
      ('1', False, False, ['test_zone_1'], ['test_zone_2'], 1, True),
      ('2', True, True, ['test_zone_1'], ['test_zone_2'], 1, False),
      ('3', True, True, [], [], 1, False),
      ('4', True, True, [], ['test_zone_1'], 1, True),
      ('5', True, True, ['test_zone_2'], [], 1, True),
      ('6', True, False, ['test_zone_1', 'test_zone_2'], [], 1, False),
      ('7', True, True, ['test_zone_2'], [], 0, False),
  )
  def testValidateSmartZoneRetryFlags(
      self,
      smart_quota_retry,
      smart_capacity_retry,
      zone,
      zones,
      retries,
      is_valid,
  ):
    flags_dict = {
        'retries': retries,
        'smart_quota_retry': smart_quota_retry,
        'smart_capacity_retry': smart_capacity_retry,
        'zone': zone,
        'zones': zones,
    }
    self.assertEqual(pkb.ValidateSmartZoneRetryFlags(flags_dict), is_valid)

  @parameterized.named_parameters(
      ('NoRetrySomeStages', 0, [stages.PROVISION, stages.PREPARE], True),
      ('RetrySomeStages', 1, [stages.PROVISION, stages.PREPARE], False),
      ('NoRetryAllStages', 0, stages.STAGES, True),
      ('RetryAllStages', 1, stages.STAGES, True),
  )
  def testValidateRetriesAndBenchmarkStages(self, retries, run_stage, is_valid):
    flags_dict = {'retries': retries, 'run_stage': run_stage}
    self.assertEqual(pkb.ValidateRetriesAndRunStages(flags_dict), is_valid)

  @parameterized.named_parameters(
      ('InvalidCondition', ['invalid_condition']),
      ('InvalidDirection', ['metric1=1.5']),
      ('InvalidThreshold', ['metric1>invalid_threshold']),
  )
  def testParseSkipTeardownConditionsInvalid(self, conditions):
    self.assertRaises(
        ValueError,
        pkb.ParseSkipTeardownConditions,
        conditions,
    )

  @parameterized.named_parameters(
      (
          'ValidCondition',
          ['metric1>1.5'],
          {
              'metric1': {'lower_bound': 1.5, 'upper_bound': None}
          },
      ),
      (
          'ValidConditions',
          ['metric1>1.5', 'metric2<2.5'],
          {
              'metric1': {'lower_bound': 1.5, 'upper_bound': None},
              'metric2': {'lower_bound': None, 'upper_bound': 2.5},
          },
      ),
      (
          'UpperAndLowerBounds',
          ['metric1>1.5', 'metric1<2.5'],
          {
              'metric1': {'lower_bound': 1.5, 'upper_bound': 2.5},
          },
      ),
      (
          'LowerBoundReplaced',
          ['metric1>2.5', 'metric1>1.5'],
          {
              'metric1': {'lower_bound': 1.5, 'upper_bound': None},
          },
      ),
      (
          'UpperBoundReplaced',
          ['metric1<1.5', 'metric1<2.5'],
          {
              'metric1': {'lower_bound': None, 'upper_bound': 2.5},
          },
      ),
  )
  def testParseSkipTeardownConditionsValid(self, conditions, parsed):
    self.assertEqual(pkb.ParseSkipTeardownConditions(conditions), parsed)

  @parameterized.named_parameters(
      ('NoConditions', {'skip_teardown_conditions': []}, True),
      (
          'InvalidThreshold',
          {'skip_teardown_conditions': ['metric1>invalid_threshold']},
          False,
      ),
      (
          'ValidConditions',
          {'skip_teardown_conditions': ['metric1>1.5', 'metric2<2.5']},
          True,
      ),
  )
  def testValidateSkipTeardownConditions(self, flags_dict, is_valid):
    self.assertEqual(pkb.ValidateSkipTeardownConditions(flags_dict), is_valid)

  @flagsaver.flagsaver(zone=['zone_1'], smart_quota_retry=True, retries=1)
  def testSmartQuotaRetry(self):
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml()
    test_spec.failed_substatus = benchmark_status.FailedSubstatus.QUOTA
    # Start with zone_1 in region_1.
    self._MockLoadProviderUtils(gcp_utils)
    self._MockGcpUtils('GetZonesFromMachineType', return_value=set())
    self._MockGcpUtils('GetRegionFromZone', return_value='region_1')
    self._MockGcpUtils('GetGeoFromRegion')
    self._MockGcpUtils('GetRegionsInGeo', return_value={'region_1', 'region_2'})
    # Expect that region_1 is skipped when getting zones.
    mock_get_zones = self._MockGcpUtils(
        'GetZonesInRegion', return_value={'zone_2'}
    )

    test_retry_manager = pkb.ZoneRetryManager(test_machine_type)
    test_retry_manager.HandleSmartRetries(test_spec)

    # Function should not get zones from region_1, resulting in only 1 call.
    mock_get_zones.assert_called_once()
    # zone_1 is recorded.
    self.assertEqual(test_retry_manager._zones_tried, {'zone_1'})
    # zone_2 is the new zone picked.
    self.assertEqual(FLAGS.zone, ['zone_2'])

  @flagsaver.flagsaver(zone=['zone_1'], smart_capacity_retry=True, retries=1)
  def testSmartCapacityRetry(self):
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml()
    test_spec.failed_substatus = (
        benchmark_status.FailedSubstatus.INSUFFICIENT_CAPACITY
    )
    self._MockLoadProviderUtils(gcp_utils)
    self._MockGcpUtils('GetRegionFromZone')
    # Expect that the correct possible zones are passed to the function below.
    self._MockGcpUtils('GetZonesInRegion', return_value={'zone_1', 'zone_2'})
    self._MockGcpUtils(
        'GetZonesFromMachineType', return_value={'zone_1', 'zone_2'}
    )

    test_retry_manager = pkb.ZoneRetryManager(test_machine_type)
    test_retry_manager.HandleSmartRetries(test_spec)

    # zone_1 is recorded.
    self.assertEqual(test_retry_manager._zones_tried, {'zone_1'})
    # zone_2 is the new zone picked.
    self.assertEqual(FLAGS.zone, ['zone_2'])

  @parameterized.named_parameters(
      ('Quota', benchmark_status.FailedSubstatus.QUOTA),
      ('Unsupported', benchmark_status.FailedSubstatus.UNSUPPORTED),
      (
          'InsufficientCapacity',
          benchmark_status.FailedSubstatus.INSUFFICIENT_CAPACITY,
      ),
  )
  @flagsaver.flagsaver(zone=['any'])
  def testAnyZoneRetry(self, failed_substatus):
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml()
    test_spec.failed_substatus = failed_substatus
    self._MockLoadProviderUtils(gcp_utils)
    self._MockGcpUtils('GetRegionFromZone')
    self._MockGcpUtils(
        'GetZonesFromMachineType', return_value={'zone_1', 'zone_2'}
    )

    test_retry_manager = pkb.ZoneRetryManager(test_machine_type)
    self.assertEqual(test_retry_manager.max_retries, 2)
    initial_zone = FLAGS.zone[0]
    self.assertIn(initial_zone, {'zone_1', 'zone_2'})

    test_retry_manager.HandleSmartRetries(test_spec)

    expected_other_zone = 'zone_2' if initial_zone == 'zone_1' else 'zone_1'
    self.assertEqual(FLAGS.zone, [expected_other_zone])
    self.assertEqual(test_retry_manager._zones_tried, {initial_zone})
    self.assertEqual(FLAGS.retries, 0)
    self.assertFalse(FLAGS.smart_capacity_retry)
    self.assertFalse(FLAGS.smart_quota_retry)

  @flagsaver.flagsaver(retries=2)
  def testChooseAndSetNewZone(self):
    FLAGS['zone'].parse(['us-west1-a'])
    FLAGS.smart_quota_retry = True
    self._MockGcpUtils('GetZonesFromMachineType', return_value=set())
    test_retry_manager = pkb.ZoneRetryManager(test_machine_type)
    possible_zones = {'us-west1-a', 'us-west1-b'}

    # us-west1-b is chosen.
    test_retry_manager._ChooseAndSetNewZone(possible_zones)
    self.assertEqual(FLAGS['zone'].value[0], 'us-west1-b')  # pyrefly: ignore[unsupported-operation]
    self.assertEqual(test_retry_manager._zones_tried, {'us-west1-a'})

    # All possible zones are exhausted so the original zone is used.
    test_retry_manager._ChooseAndSetNewZone(possible_zones)
    self.assertEqual(FLAGS['zone'].value[0], 'us-west1-a')  # pyrefly: ignore[unsupported-operation]
    self.assertEmpty(test_retry_manager._zones_tried)

  def testGetMachineTypesFromContainerCluster(self):
    yaml_config = textwrap.dedent("""
        cluster_boot:
          container_cluster:
            cloud: GCP
            type: Kubernetes
            vm_count: 1
            vm_spec:
              GCP:
                machine_type: n4-standard-16
                zone: us-east5-b
            nodepools:
              postgres:
                vm_count: 1
                vm_spec:
                  GCP:
                    machine_type: c4-standard-16
                    zone: us-east5-b
              custom_pool:
                vm_count: 1
                vm_spec:
                  GCP:
                    machine_type:
                      cpus: 4
                      memory: 8GiB
                    zone: us-east5-b
        """)
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_config, 'cluster_boot'
    )
    test_spec.vms_to_boot = {}
    self.assertEqual(
        pkb._GetMachineTypes(test_spec),
        ['c4-standard-16', 'n4-standard-16'],
    )

  def testGetMachineTypesSkipsNonStringFromVmGroups(self):
    yaml_config = textwrap.dedent("""
        cluster_boot:
          vm_groups:
            custom:
              vm_spec:
                GCP:
                  machine_type:
                    cpus: 4
                    memory: 8GiB
                  zone: us-east5-b
            client:
              vm_spec:
                GCP:
                  machine_type: n4-standard-16
                  zone: us-east5-b
          container_cluster:
            cloud: GCP
            type: Kubernetes
            vm_count: 1
            vm_spec:
              GCP:
                machine_type: c4-standard-16
                zone: us-east5-b
        """)
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_config, 'cluster_boot'
    )
    self.assertEqual(
        pkb._GetMachineTypes(test_spec),
        ['c4-standard-16', 'n4-standard-16'],
    )

  def testGetMachineTypesAllCustomReturnsEmpty(self):
    yaml_config = textwrap.dedent("""
        cluster_boot:
          vm_groups:
            custom:
              vm_spec:
                GCP:
                  machine_type:
                    cpus: 4
                    memory: 8GiB
                  zone: us-east5-b
        """)
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_config, 'cluster_boot'
    )
    self.assertEqual(pkb._GetMachineTypes(test_spec), [])

  def testGetMachineTypesIncludesNestedRelationalDbContainerCluster(self):
    yaml_config = textwrap.dedent("""
        cluster_boot:
          relational_db:
            cloud: GCP
            engine: spanner-omni-k8s-postgres
            container_cluster:
              type: Kubernetes
              vm_count: 3
              vm_spec:
                GCP:
                  machine_type: c4-standard-8
                  zone: us-east5-b
            vm_groups:
              clients:
                vm_spec:
                  GCP:
                    machine_type: n2-standard-8
                    zone: us-east5-b
        """)
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_config, 'cluster_boot'
    )
    self.assertEqual(
        pkb._GetMachineTypes(test_spec),
        ['c4-standard-8', 'n2-standard-8'],
    )

  def testGetMachineTypesIncludesBothTopLevelAndNestedContainerClusters(self):
    yaml_config = textwrap.dedent("""
        cluster_boot:
          container_cluster:
            cloud: GCP
            type: Kubernetes
            vm_count: 1
            vm_spec:
              GCP:
                machine_type: n2-standard-4
                zone: us-east5-b
          relational_db:
            cloud: GCP
            engine: spanner-omni-k8s-postgres
            container_cluster:
              type: Kubernetes
              vm_count: 3
              vm_spec:
                GCP:
                  machine_type: c4-standard-8
                  zone: us-east5-b
        """)
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_config, 'cluster_boot'
    )
    self.assertEqual(
        pkb._GetMachineTypes(test_spec),
        ['c4-standard-8', 'n2-standard-4'],
    )

  @flagsaver.flagsaver(zone=['zone_1'], smart_capacity_retry=True, retries=1)
  def testSmartCapacityRetryWithoutMachineTypesUsesAllZones(self):
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml()
    test_spec.failed_substatus = (
        benchmark_status.FailedSubstatus.INSUFFICIENT_CAPACITY
    )
    self._MockLoadProviderUtils(gcp_utils)
    self._MockGcpUtils('GetRegionFromZone', return_value='region_1')
    self._MockGcpUtils('GetZonesInRegion', return_value={'zone_1', 'zone_2'})
    mock_get_all_zones = self._MockGcpUtils(
        'GetAllZones', return_value={'zone_1', 'zone_2'}
    )

    test_retry_manager = pkb.ZoneRetryManager([])
    test_retry_manager.HandleSmartRetries(test_spec)

    mock_get_all_zones.assert_called_once()
    self.assertEqual(test_retry_manager._zones_tried, {'zone_1'})
    self.assertEqual(FLAGS.zone, ['zone_2'])

  def testRunBenchmarkTaskWithNoneAndStrMachineTypes(self):
    yaml_config = textwrap.dedent("""
        cluster_boot:
          vm_groups:
            custom:
              vm_spec:
                GCP:
                  machine_type:
                    cpus: 4
                    memory: 8GiB
                  zone: us-east5-b
            standard:
              vm_spec:
                GCP:
                  machine_type: n4-standard-16
                  zone: us-east5-b
        """)
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_config, 'cluster_boot'
    )
    self.enter_context(mock.patch.object(pkb, 'RunBenchmark'))

    benchmark_specs, _ = pkb.RunBenchmarkTask(spec=test_spec)

    self.assertLen(benchmark_specs, 1)

  @parameterized.named_parameters(('ZonesFlag', 'zones'), ('ZoneFlag', 'zone'))
  @flagsaver.flagsaver()
  def testConstructContainerClusterUpdatesZoneFromFlags(self, zone_flag):
    FLAGS[zone_flag].parse(['us-east5-c'])
    yaml_config = textwrap.dedent("""
        cluster_boot:
          container_registry:
            cloud: GCP
          container_cluster:
            cloud: GCP
            type: Kubernetes
            vm_count: 1
            vm_spec:
              GCP:
                machine_type: n4-standard-16
                zone: us-east5-b
            nodepools:
              postgres:
                vm_count: 1
                vm_spec:
                  GCP:
                    machine_type: n4-standard-16
                    zone: us-east5-b
        """)
    test_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_config, 'cluster_boot'
    )
    self.enter_context(
        mock.patch.object(providers, 'LoadProvider', autospec=True)
    )
    self.enter_context(
        mock.patch.object(
            pkb.bm_spec.container_cluster,
            'GetContainerClusterClass',
            autospec=True,
        )
    )
    self.enter_context(
        mock.patch.object(
            pkb.bm_spec.container_registry,
            'GetContainerRegistryClass',
            autospec=True,
        )
    )
    test_spec.ConstructContainerRegistry()
    test_spec.ConstructContainerCluster()
    assert test_spec.config.container_cluster is not None
    assert test_spec.config.container_registry is not None
    self.assertEqual(
        test_spec.config.container_cluster.vm_spec.zone, 'us-east5-c'
    )
    self.assertEqual(
        test_spec.config.container_cluster.nodepools['postgres'].vm_spec.zone,
        'us-east5-c',
    )
    self.assertEqual(test_spec.config.container_registry.zone, 'us-east5-c')


class FreezeRestoreTest(pkb_common_test_case.PkbCommonTestCase):

  @flagsaver.flagsaver(freeze='mock_freeze_path')
  def testSpecPickledEvenWithException(self):
    # Make provision have an exception.
    self.enter_context(
        mock.patch.object(pkb, 'DoProvisionPhase', side_effect=Exception())
    )
    # Make benchmark_spec avoid pickling for test.
    test_benchmark_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        pkb_common_test_case.SIMPLE_CONFIG, 'cluster_boot'
    )
    self.enter_context(mock.patch.object(test_benchmark_spec, 'Pickle'))
    mock_freeze = self.enter_context(
        mock.patch.object(test_benchmark_spec, 'Freeze')
    )
    collector = publisher.SampleCollector()

    # Run the benchmark loop.
    with self.assertRaises(Exception):
      pkb.RunBenchmark(test_benchmark_spec, collector, False)

    # PKB should still attempt to freeze benchmark spec.
    mock_freeze.assert_called_once()

  @flagsaver.flagsaver(freeze='mock_freeze_path', restore='mock_restore_path')
  def testCompletionStatusesContainFreezeRestoreStatus(self):
    # Arrange
    test_bm_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml()
    test_bm_spec.status = benchmark_status.SUCCEEDED
    mock_status_file = mock.Mock()
    test_bm_spec.config.flags = {}

    # Act
    pkb._WriteCompletionStatusFile([test_bm_spec], mock_status_file)

    # Assert
    mock_status_file.write.assert_called_once_with(
        json.dumps({
            'name': 'cluster_boot',
            'status': benchmark_status.SUCCEEDED,
            'flags': {
                'freeze': 'mock_freeze_path',
                'restore': 'mock_restore_path',
            },
        })
        + '\n'
    )

  def testRestoreRelationalDb(self):
    test_bm_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml()
    test_bm_spec.restore_spec = 'test_spec'
    test_bm_spec.relational_db = mock.Mock()

    test_bm_spec.Provision()

    test_bm_spec.relational_db.Create.assert_called_with(restore=True)

  def testFreezeRelationalDb(self):
    test_bm_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml()
    test_bm_spec.freeze_path = 'test_path'
    self.enter_context(mock.patch.object(test_bm_spec, 'Freeze'))
    test_bm_spec.relational_db = mock.Mock()

    test_bm_spec.Delete()

    test_bm_spec.relational_db.Delete.assert_called_with(freeze=True)


class TestConditionalSkipTeardown(parameterized.TestCase):
  SAMPLES = [
      sample.Sample(
          metric='metric1',
          value=1.0,
          unit='seconds',
          timestamp=1678147200.0,
      ).asdict(),
      sample.Sample(
          metric='metric2',
          value=2.0,
          unit='seconds',
          timestamp=1678147200.0,
      ).asdict(),
      sample.Sample(
          metric='metricminus10',
          value=-10.0,
          unit='seconds',
          timestamp=1678147200.0,
      ).asdict(),
      sample.Sample(
          metric='Failed Run',
          value=1678147200.0,
          unit='seconds',
          timestamp=1678147200.0,
          metadata={'failed_substatus': 'COMMAND_TIMEOUT'},
      ).asdict(),
  ]

  def setUp(self):
    super().setUp()
    self.spec = mock.MagicMock(vms=[], failed_substatus=None)
    self.collector = mock.MagicMock(samples=self.SAMPLES, published_samples=[])

  @parameterized.named_parameters(
      {
          'testcase_name': 'no_conditions_met',
          'conditions': ['metric1>1.5', 'metric2<1.5'],
      },
      {
          'testcase_name': 'upper_greater_than_lower',
          'conditions': ['metric1>1.5', 'metric1<2.5'],
      },
      {
          'testcase_name': 'upper_less_than_lower',
          'conditions': ['metric1>1.5', 'metric1<0.5'],
      },
      {
          'testcase_name': 'no_flag_passed',
          'conditions': [],
      },
  )
  def testTeardownAsUsual(self, conditions):
    with flagsaver.flagsaver(skip_teardown_conditions=conditions):
      self.assertTrue(pkb.ShouldTeardown(self.spec, self.collector))

  @parameterized.named_parameters(
      {
          'testcase_name': 'less_test',
          'conditions': ['metric1<1.5'],
      },
      {
          'testcase_name': 'greater_test',
          'conditions': ['metric2>1.5'],
      },
      {
          'testcase_name': 'multiple_conditions',
          'conditions': ['metric1<1.5', 'metric2>1.5'],
      },
      {
          'testcase_name': 'upper_greater_than_lower',
          'conditions': ['metric1>0.5', 'metric1<1.5'],
      },
      {
          'testcase_name': 'upper_less_than_lower',
          'conditions': ['metric1>2.5', 'metric1<1.5'],
      },
      {
          'testcase_name': 'zero_bound',
          'conditions': ['metricminus10<0.0'],
      },
      {
          'testcase_name': 'skip_teardown_on_command_timeout',
          'conditions': [],
          'skip_teardown_on_command_timeout': True,
      },
  )
  def testSkipTeardown(
      self, conditions, skip_teardown_on_command_timeout=False
  ):
    with flagsaver.flagsaver(
        skip_teardown_conditions=conditions,
        skip_teardown_on_command_timeout=skip_teardown_on_command_timeout,
    ):
      self.assertFalse(pkb.ShouldTeardown(self.spec, self.collector))

  @parameterized.named_parameters(
      {
          'testcase_name': 'teardown_anyway',
          'num_vms': 1,
          'zonal_vm_limit': 1,
          'expected_result': True,
      },
      {
          'testcase_name': 'skip_teardown',
          'num_vms': 1,
          'zonal_vm_limit': 2,
          'expected_result': False,
      },
      {
          'testcase_name': 'teardown_anyway_multiple_vms',
          'num_vms': 2,
          'zonal_vm_limit': 2,
          'expected_result': True,
      },
  )
  def testShouldTeardownZonalVmLimit(
      self, num_vms, zonal_vm_limit, expected_result
  ):
    test_vm = mock.MagicMock()
    test_vm.GetNumTeardownSkippedVms.return_value = 1
    self.spec.vms = [test_vm] * num_vms
    with flagsaver.flagsaver(
        skip_teardown_conditions=['metric1<1.5'],
        skip_teardown_zonal_vm_limit=zonal_vm_limit,
    ):
      self.assertEqual(
          expected_result,
          pkb.ShouldTeardown(self.spec, self.collector),
      )

  def testShouldTeardownOnCommandTimeoutWithFailedSubstatus(self):
    self.spec.failed_substatus = (
        benchmark_status.FailedSubstatus.COMMAND_TIMEOUT
    )
    mock_collector = mock.MagicMock(samples=[], published_samples=[])
    with flagsaver.flagsaver(skip_teardown_on_command_timeout=True):
      self.assertFalse(pkb.ShouldTeardown(self.spec, mock_collector))

  def testShouldTeardownOnCommandTimeoutZonalLimitExceeded(self):
    test_vm = mock.MagicMock()
    test_vm.GetNumTeardownSkippedVms.return_value = 1
    self.spec.vms = [test_vm]
    self.spec.failed_substatus = (
        benchmark_status.FailedSubstatus.COMMAND_TIMEOUT
    )
    mock_collector = mock.MagicMock(samples=[], published_samples=[])
    with flagsaver.flagsaver(
        skip_teardown_on_command_timeout=True,
        skip_teardown_zonal_vm_limit=1,
    ):
      self.assertTrue(pkb.ShouldTeardown(self.spec, mock_collector))


class SkipTeardownOnCommandTimeoutTest(pkb_common_test_case.PkbCommonTestCase):

  @flagsaver.flagsaver(skip_teardown_on_command_timeout=True)
  def testSkipTeardownOnCommandTimeout(self):
    self.enter_context(
        mock.patch.object(
            pkb,
            'DoProvisionPhase',
            side_effect=vm_util.TimeoutExceededRetryError(),
        )
    )
    test_bm_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        pkb_common_test_case.SIMPLE_CONFIG, 'cluster_boot'
    )
    self.enter_context(mock.patch.object(test_bm_spec, 'Pickle'))
    mock_vm = mock.MagicMock()
    test_bm_spec.unmanaged_vm_groups = {'default': [mock_vm]}
    mock_delete = self.enter_context(
        mock.patch.object(test_bm_spec, 'Delete')
    )
    collector = publisher.SampleCollector()

    with self.assertRaises(vm_util.TimeoutExceededRetryError):
      pkb.RunBenchmark(test_bm_spec, collector, False)

    mock_delete.assert_not_called()
    mock_vm.UpdateTimeoutMetadata.assert_called_once()

  @flagsaver.flagsaver(skip_teardown_on_command_timeout=False)
  def testTeardownAsUsualOnCommandTimeout(self):
    self.enter_context(
        mock.patch.object(
            pkb,
            'DoProvisionPhase',
            side_effect=vm_util.TimeoutExceededRetryError(),
        )
    )
    test_bm_spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        pkb_common_test_case.SIMPLE_CONFIG, 'cluster_boot'
    )
    self.enter_context(mock.patch.object(test_bm_spec, 'Pickle'))
    mock_vm = mock.MagicMock()
    test_bm_spec.unmanaged_vm_groups = {'default': [mock_vm]}
    mock_delete = self.enter_context(
        mock.patch.object(test_bm_spec, 'Delete')
    )
    collector = publisher.SampleCollector()

    with self.assertRaises(vm_util.TimeoutExceededRetryError):
      pkb.RunBenchmark(test_bm_spec, collector, False)

    mock_delete.assert_called_once()
    mock_vm.UpdateTimeoutMetadata.assert_not_called()


if __name__ == '__main__':
  unittest.main()
