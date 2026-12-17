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
"""Tests for perfkitbenchmarker.providers.aws.aws_disk."""

import json
import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from absl.testing import parameterized
from perfkitbenchmarker import benchmark_spec
from perfkitbenchmarker import context
from perfkitbenchmarker import errors
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.configs import benchmark_config_spec
from perfkitbenchmarker.providers.aws import aws_disk
from perfkitbenchmarker.providers.aws import aws_virtual_machine
from perfkitbenchmarker.providers.aws import util
from tests import pkb_common_test_case

FLAGS = flags.FLAGS
_BENCHMARK_NAME = 'name'
_BENCHMARK_UID = 'uid'
_COMPONENT = 'test_component'


class AwsDiskSpecTestCase(pkb_common_test_case.PkbCommonTestCase):

  def testDefaults(self):
    spec = aws_disk.AwsDiskSpec(_COMPONENT)
    self.assertIsNone(spec.device_path)
    self.assertIsNone(spec.disk_number)
    self.assertIsNone(spec.disk_size)
    self.assertIsNone(spec.disk_type)
    self.assertIsNone(spec.provisioned_iops)
    self.assertIsNone(spec.provisioned_throughput)
    self.assertIsNone(spec.mount_point)
    self.assertEqual(spec.num_striped_disks, 1)

  def testProvidedValid(self):
    spec = aws_disk.AwsDiskSpec(
        _COMPONENT,
        device_path='test_device_path',
        disk_number=1,
        disk_size=75,
        disk_type='test_disk_type',
        provisioned_iops=1000,
        provisioned_throughput=100,
        mount_point='/mountpoint',
        num_striped_disks=2,
    )
    self.assertEqual(spec.device_path, 'test_device_path')
    self.assertEqual(spec.disk_number, 1)
    self.assertEqual(spec.disk_size, 75)
    self.assertEqual(spec.disk_type, 'test_disk_type')
    self.assertEqual(spec.provisioned_iops, 1000)
    self.assertEqual(spec.provisioned_throughput, 100)
    self.assertEqual(spec.mount_point, '/mountpoint')
    self.assertEqual(spec.num_striped_disks, 2)

  def testProvidedNone(self):
    spec = aws_disk.AwsDiskSpec(
        _COMPONENT, provisioned_iops=None, provisioned_throughput=None
    )
    self.assertIsNone(spec.provisioned_iops)
    self.assertIsNone(spec.provisioned_throughput)

  def testInvalidOptionTypes(self):
    with self.assertRaises(errors.Config.InvalidValue):
      aws_disk.AwsDiskSpec(_COMPONENT, provisioned_iops='ten')

  def testNonPresentFlagsDoNotOverrideConfigs(self):
    FLAGS.provisioned_iops = 2000
    FLAGS.provisioned_throughput = 200
    FLAGS.data_disk_size = 100
    spec = aws_disk.AwsDiskSpec(
        _COMPONENT,
        FLAGS,
        disk_size=75,
        provisioned_iops=1000,
        provisioned_throughput=150,
    )
    self.assertEqual(spec.disk_size, 75)
    self.assertEqual(spec.provisioned_iops, 1000)
    self.assertEqual(spec.provisioned_throughput, 150)

  def testPresentFlagsOverrideConfigs(self):
    FLAGS['provisioned_iops'].parse(2000)
    FLAGS['provisioned_throughput'].parse(200)
    FLAGS['data_disk_size'].parse(100)
    spec = aws_disk.AwsDiskSpec(
        _COMPONENT,
        FLAGS,
        disk_size=75,
        provisioned_iops=1000,
        provisioned_throughput=150,
    )
    self.assertEqual(spec.disk_size, 100)
    self.assertEqual(spec.provisioned_iops, 2000)
    self.assertEqual(spec.provisioned_throughput, 200)


class AwsDiskTestCase(pkb_common_test_case.PkbCommonTestCase):

  def testGeneratedDeviceLetters(self):
    allowed_device_letters = [
        'e',
        'f',
        'g',
        'h',
        'i',
        'j',
        'k',
        'l',
        'm',
        'n',
        'o',
        'p',
        'q',
        'r',
        's',
        't',
        'u',
        'v',
        'w',
        'x',
        'y',
        'z',
        'ab',
        'ac',
        'ad',
        'ae',
        'af',
        'ag',
        'ah',
        'ai',
        'aj',
        'ak',
        'al',
        'am',
        'an',
        'ao',
        'ap',
        'aq',
        'ar',
        'as',
        'at',
        'au',
        'av',
        'aw',
        'ax',
        'ay',
        'az',
        'ba',
        'bb',
        'bc',
        'bd',
        'be',
        'bf',
        'bg',
        'bh',
        'bi',
        'bj',
        'bk',
        'bl',
        'bm',
        'bn',
        'bo',
        'bp',
        'bq',
        'br',
        'bs',
        'bt',
        'bu',
        'bv',
        'bw',
        'bx',
        'by',
        'bz',
        'ca',
        'cb',
        'cc',
        'cd',
        'ce',
        'cf',
        'cg',
        'ch',
        'ci',
        'cj',
        'ck',
        'cl',
        'cm',
        'cn',
        'co',
        'cp',
        'cq',
        'cr',
        'cs',
        'ct',
        'cu',
        'cv',
        'cw',
        'cx',
        'cy',
        'cz',
        'da',
        'db',
        'dc',
        'dd',
        'de',
        'df',
        'dg',
        'dh',
        'di',
        'dj',
        'dk',
        'dl',
        'dm',
        'dn',
        'do',
        'dp',
        'dq',
        'dr',
        'ds',
        'dt',
        'du',
        'dv',
        'dw',
        'dx',
    ]
    allowed_device_letters.sort()
    aws_disk.AwsDisk.GenerateDeviceLetter('abcde')
    generated_letters = list(
        aws_disk.AwsDisk.available_device_letters_by_vm['abcde']
    )
    self.assertCountEqual(
        generated_letters,
        allowed_device_letters,
    )

  @parameterized.named_parameters(
      dict(
          testcase_name='default_encrypted',
          aws_disk_encryption=True,
          snapshot_id=None,
          expected_cmd=[
              'aws',
              '--output',
              'json',
              'ec2',
              'create-volume',
              '--region=us-east-1',
              '--size=100',
              '--volume-type=gp3',
              '--availability-zone=us-east-1a',
              '--encrypted',
          ],
      ),
      dict(
          testcase_name='unencrypted',
          aws_disk_encryption=False,
          snapshot_id=None,
          expected_cmd=[
              'aws',
              '--output',
              'json',
              'ec2',
              'create-volume',
              '--region=us-east-1',
              '--size=100',
              '--volume-type=gp3',
              '--availability-zone=us-east-1a',
          ],
      ),
      dict(
          testcase_name='snapshot_restore_encrypted',
          aws_disk_encryption=True,
          snapshot_id='snap-12345',
          expected_cmd=[
              'aws',
              '--output',
              'json',
              'ec2',
              'create-volume',
              '--region=us-east-1',
              '--size=100',
              '--volume-type=gp3',
              '--availability-zone=us-east-1a',
              '--snapshot-id=snap-12345',
              '--encrypted',
          ],
      ),
      dict(
          testcase_name='snapshot_restore_unencrypted',
          aws_disk_encryption=False,
          snapshot_id='snap-12345',
          expected_cmd=[
              'aws',
              '--output',
              'json',
              'ec2',
              'create-volume',
              '--region=us-east-1',
              '--size=100',
              '--volume-type=gp3',
              '--availability-zone=us-east-1a',
              '--snapshot-id=snap-12345',
          ],
      ),
  )
  def testCreateVolumeEncryption(
      self, aws_disk_encryption, snapshot_id, expected_cmd
  ):
    mock_issue_command = self.enter_context(
        mock.patch.object(
            vm_util,
            'IssueCommand',
            autospec=True,
            spec_set=True,
            return_value=(json.dumps({'VolumeId': 'vol-12345'}), '', 0),
        )
    )
    self.enter_context(
        mock.patch.object(
            util,
            'IssueRetryableCommand',
            autospec=True,
            spec_set=True,
            return_value=(
                json.dumps({'Volumes': [{'State': 'available'}]}),
                '',
            ),
        )
    )
    self.enter_context(
        mock.patch.object(util, 'AddDefaultTags', autospec=True, spec_set=True)
    )
    disk_spec = aws_disk.AwsDiskSpec(
        _COMPONENT, disk_size=100, disk_type=aws_disk.GP3
    )
    disk_spec.snapshot_id = snapshot_id
    aws_disk_obj = aws_disk.AwsDisk(disk_spec, 'us-east-1a', 'm5.large')

    with flagsaver.flagsaver(aws_disk_encryption=aws_disk_encryption):
      aws_disk_obj.Create()

    mock_issue_command.assert_called_once_with(expected_cmd)

  def testSnapshotRestoreEncryption(self):
    mock_issue_command = self.enter_context(
        mock.patch.object(
            vm_util,
            'IssueCommand',
            autospec=True,
            spec_set=True,
            return_value=(json.dumps({'VolumeId': 'vol-restored'}), '', 0),
        )
    )
    self.enter_context(
        mock.patch.object(
            util,
            'IssueRetryableCommand',
            autospec=True,
            spec_set=True,
            return_value=(
                json.dumps({'Volumes': [{'State': 'available'}]}),
                '',
            ),
        )
    )
    self.enter_context(
        mock.patch.object(util, 'AddDefaultTags', autospec=True, spec_set=True)
    )
    disk_spec = aws_disk.AwsDiskSpec(
        _COMPONENT, disk_size=100, disk_type=aws_disk.GP3, mount_point='/data'
    )
    source_disk = aws_disk.AwsDisk(disk_spec, 'us-east-1a', 'm5.large')
    source_disk.id = 'vol-source'
    snapshot = aws_disk.AwsDiskSnapshot(source_disk, 1)
    snapshot.id = 'snap-source'

    with flagsaver.flagsaver(aws_disk_encryption=True):
      restored_disk = snapshot.Restore()

    self.assertEqual(restored_disk.id, 'vol-restored')
    mock_issue_command.assert_called_once_with([
        'aws',
        '--output',
        'json',
        'ec2',
        'create-volume',
        '--region=us-east-1',
        '--size=100',
        '--volume-type=gp3',
        '--availability-zone=us-east-1a',
        '--snapshot-id=snap-source',
        '--encrypted',
    ])

  @parameterized.named_parameters(
      dict(
          testcase_name='encrypted_standalone_with_encrypted_boot',
          boot_encrypted=True,
          data_encrypted=True,
          expected_vm_encrypted=True,
      ),
      dict(
          testcase_name='unencrypted_standalone_with_encrypted_boot',
          boot_encrypted=True,
          data_encrypted=False,
          expected_vm_encrypted=False,
      ),
      dict(
          testcase_name='encrypted_standalone_with_unencrypted_boot',
          boot_encrypted=False,
          data_encrypted=True,
          expected_vm_encrypted=False,
      ),
  )
  def testAttachUpdatesVmEbsEncrypted(
      self, boot_encrypted, data_encrypted, expected_vm_encrypted
  ):
    self.addCleanup(aws_disk.AwsDisk.available_device_letters_by_vm.clear)
    self.addCleanup(context.SetThreadBenchmarkSpec, None)
    config_spec = benchmark_config_spec.BenchmarkConfigSpec(
        _BENCHMARK_NAME, flag_values=FLAGS, vm_groups={}
    )
    benchmark_spec.BenchmarkSpec(
        mock.MagicMock(), config_spec, _BENCHMARK_UID
    )
    vm_spec = aws_virtual_machine.AwsVmSpec(
        'test_vm_spec.AWS', zone='us-east-1a', machine_type='m5.large'
    )
    vm = aws_virtual_machine.Ubuntu2404BasedAwsVirtualMachine(vm_spec)
    vm.created = True
    vm.id = 'i-12345'
    vm.LogDeviceByName(
        '/dev/sda1', 'vol-boot', '/dev/sda1', encrypted=boot_encrypted
    )

    self.enter_context(
        mock.patch.object(
            vm_util,
            'IssueCommand',
            autospec=True,
            spec_set=True,
            return_value=('', '', 0),
        )
    )
    mock_retryable = self.enter_context(
        mock.patch.object(
            util,
            'IssueRetryableCommand',
            autospec=True,
            spec_set=True,
            return_value=(
                json.dumps({
                    'Volumes': [{
                        'VolumeId': 'vol-data',
                        'Encrypted': data_encrypted,
                        'Attachments': [{
                            'State': 'attached',
                            'VolumeId': 'vol-data',
                            'Device': '/dev/xvde',
                        }],
                    }]
                }),
                '',
            ),
        )
    )

    disk_spec = aws_disk.AwsDiskSpec(
        _COMPONENT, disk_size=100, disk_type=aws_disk.GP3
    )
    aws_disk_obj = aws_disk.AwsDisk(disk_spec, 'us-east-1a', 'm5.large')
    aws_disk_obj.id = 'vol-data'

    aws_disk_obj.Attach(vm)
    vm_metadata = vm.GetResourceMetadata()
    disk_metadata = aws_disk_obj.GetResourceMetadata()

    self.assertIs(vm_metadata['ebs_encrypted'], expected_vm_encrypted)
    mock_retryable.assert_called_once()
    self.assertNotIn('encrypted', disk_metadata)
    self.assertNotIn('ebs_encrypted', disk_metadata)

  def testCreateRecordsEncryptionWithoutAddingDiskMetadata(self):
    self.enter_context(
        mock.patch.object(
            vm_util,
            'IssueCommand',
            autospec=True,
            spec_set=True,
            return_value=(
                json.dumps({'VolumeId': 'vol-12345', 'Encrypted': True}),
                '',
                0,
            ),
        )
    )
    self.enter_context(
        mock.patch.object(
            util,
            'IssueRetryableCommand',
            autospec=True,
            spec_set=True,
            return_value=(
                json.dumps(
                    {'Volumes': [{'State': 'available', 'Encrypted': True}]}
                ),
                '',
            ),
        )
    )
    self.enter_context(
        mock.patch.object(util, 'AddDefaultTags', autospec=True, spec_set=True)
    )
    disk_spec = aws_disk.AwsDiskSpec(
        _COMPONENT, disk_size=100, disk_type=aws_disk.GP3
    )
    aws_disk_obj = aws_disk.AwsDisk(disk_spec, 'us-east-1a', 'm5.large')

    aws_disk_obj.Create()
    disk_metadata = aws_disk_obj.GetResourceMetadata()

    self.assertTrue(aws_disk_obj.encrypted)
    self.assertNotIn('encrypted', disk_metadata)
    self.assertNotIn('ebs_encrypted', disk_metadata)


if __name__ == '__main__':
  unittest.main()
