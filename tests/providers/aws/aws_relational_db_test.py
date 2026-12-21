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
"""Tests for perfkitbenchmarker.providers.aws.aws_relational_db."""

import builtins
import contextlib
import copy
import datetime
import inspect
import json
import os
import textwrap
import time
from typing import Any, cast
import unittest
from unittest import mock

from absl import flags
from perfkitbenchmarker import errors
from perfkitbenchmarker import provider_info
from perfkitbenchmarker import providers
from perfkitbenchmarker import relational_db
from perfkitbenchmarker import relational_db_spec
from perfkitbenchmarker import sample
from perfkitbenchmarker import sql_engine_utils
from perfkitbenchmarker import virtual_machine_spec
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.providers.aws import aws_disk
from perfkitbenchmarker.providers.aws import aws_rds_db
from perfkitbenchmarker.providers.aws import aws_relational_db
from perfkitbenchmarker.resources import aws_relational_db_spec
from tests import matchers
from tests import pkb_common_test_case

FLAGS = flags.FLAGS

_BENCHMARK_NAME = 'name'
_BENCHMARK_UID = 'benchmark_uid'
_COMPONENT = 'test_component'
_FLAGS = None
_AWS_PREFIX = 'aws --output json'


def _ReadTestDataFile(filename):
  path = os.path.join(os.path.dirname(__file__), '../../data', filename)
  with open(path) as fp:
    return fp.read()


class AwsRelationalDbSpecTestCase(pkb_common_test_case.PkbCommonTestCase):
  """Class that tests the creation of an AwsRelationalDbSpec."""

  def setUp(self):
    super().setUp()
    FLAGS['ignore_package_requirements'].parse(True)
    self.minimal_spec = {
        'cloud': 'AWS',
        'engine': 'mysql',
        'db_spec': {
            'AWS': {'machine_type': 'db.m4.large', 'zone': 'us-east-1a'}
        },
        'db_disk_spec': {'AWS': {'disk_size': 500, 'disk_type': 'gp2'}},
    }

  def testAwsRdsDedicatedLogVolumeFlag(self):
    FLAGS['aws_rds_dedicated_log_volume'].parse(True)
    valid_spec = copy.deepcopy(self.minimal_spec)
    valid_spec['db_disk_spec']['AWS']['disk_type'] = 'io1'
    spec = aws_relational_db_spec.AwsRelationalDbSpec(
        _COMPONENT, flag_values=FLAGS, **valid_spec
    )
    self.assertTrue(spec.aws_rds_dedicated_log_volume)

  def testAwsRdsDedicatedLogVolumeDefault(self):
    spec = aws_relational_db_spec.AwsRelationalDbSpec(
        _COMPONENT, flag_values=FLAGS, **self.minimal_spec
    )
    self.assertFalse(spec.aws_rds_dedicated_log_volume)

  def testAwsRdsDedicatedLogVolumeInvalidEngine(self):
    FLAGS['aws_rds_dedicated_log_volume'].parse(True)
    with self.assertRaises(errors.Config.InvalidValue):
      invalid_spec = dict(self.minimal_spec)
      invalid_spec['engine'] = 'sqlserver-express'
      aws_relational_db_spec.AwsRelationalDbSpec(
          _COMPONENT, flag_values=FLAGS, **invalid_spec
      )

  def testAwsRdsDedicatedLogVolumeInvalidDiskType(self):
    FLAGS['aws_rds_dedicated_log_volume'].parse(True)
    with self.assertRaises(errors.Config.InvalidValue):
      invalid_spec = copy.deepcopy(self.minimal_spec)
      invalid_spec['db_disk_spec']['AWS']['disk_type'] = 'gp2'
      aws_relational_db_spec.AwsRelationalDbSpec(
          _COMPONENT, flag_values=FLAGS, **invalid_spec
      )

  def testAuroraExpressInvalidMachineType(self):
    FLAGS['aws_aurora_express_configuration'].parse(True)
    FLAGS['db_machine_type'].parse('db.m4.large')
    with self.assertRaises(errors.Config.InvalidValue):
      spec = copy.deepcopy(self.minimal_spec)
      spec['engine'] = 'aurora-postgres'
      aws_relational_db_spec.AwsRelationalDbSpec(
          _COMPONENT, flag_values=FLAGS, **spec
      )

  def testAuroraSnapshotIdentifierFlag(self):
    FLAGS['aws_aurora_snapshot_identifier'].parse('my-aurora-snapshot')
    valid_spec = copy.deepcopy(self.minimal_spec)
    valid_spec['engine'] = 'aurora-postgresql'
    spec = aws_relational_db_spec.AwsRelationalDbSpec(
        _COMPONENT, flag_values=FLAGS, **valid_spec
    )
    self.assertEqual(spec.aws_aurora_snapshot_identifier, 'my-aurora-snapshot')

  def testAuroraSnapshotIdentifierInvalidEngine(self):
    FLAGS['aws_aurora_snapshot_identifier'].parse('my-aurora-snapshot')
    with self.assertRaises(errors.Config.InvalidValue):
      invalid_spec = copy.deepcopy(self.minimal_spec)
      invalid_spec['engine'] = 'postgres'
      aws_relational_db_spec.AwsRelationalDbSpec(
          _COMPONENT, flag_values=FLAGS, **invalid_spec
      )


class AwsRelationalDbFlagsTestCase(pkb_common_test_case.PkbCommonTestCase):
  """Class that tests the flags defined in AwsRelationalDb."""

  pass


class AwsRelationalDbTestCase(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    providers.LoadProvider(provider_info.AWS)
    FLAGS['run_uri'].value = '123'
    FLAGS['use_managed_db'].parse(True)

  @contextlib.contextmanager
  def _PatchCriticalObjects(self, stdout='{}', stderr='', return_code=0):
    """A context manager that patches a few critical objects with mocks."""
    retval = (stdout, stderr, return_code)
    with mock.patch(
        vm_util.__name__ + '.IssueCommand', return_value=retval
    ) as issue_command, mock.patch(builtins.__name__ + '.open'), mock.patch(
        vm_util.__name__ + '.NamedTemporaryFile'
    ):
      yield issue_command

  def VmGroupSpec(self):
    return {
        'clients': {
            'vm_spec': {
                'GCP': {
                    'zone': 'us-central1-c',
                    'machine_type': 'n1-standard-1',
                }
            },
            'disk_spec': {'GCP': {'disk_size': 500, 'disk_type': 'pd-ssd'}},
        },
        'servers': {
            'vm_spec': {
                'GCP': {
                    'zone': 'us-central1-c',
                    'machine_type': 'n1-standard-1',
                }
            },
            'disk_spec': {'GCP': {'disk_size': 500, 'disk_type': 'pd-ssd'}},
        },
    }

  def CreateMockSpec(self, additional_spec_items=None):
    default_server_db_disk_spec = aws_disk.AwsDiskSpec(
        _COMPONENT, disk_size=5, disk_type=aws_disk.IO1, provisioned_iops=1000
    )

    default_server_db_spec = virtual_machine_spec.BaseVmSpec(
        'NAME', **{'machine_type': 'db.t1.micro', 'zone': 'us-west-2b'}
    )
    spec_dict = {
        'engine': sql_engine_utils.MYSQL,
        'engine_version': '5.7.11',
        'run_uri': '123',
        'database_name': 'fakedbname',
        'database_password': 'fakepassword',
        'database_username': 'fakeusername',
        'high_availability': False,
        'db_spec': default_server_db_spec,
        'db_disk_spec': default_server_db_disk_spec,
        'vm_groups': self.VmGroupSpec(),
        'enable_freeze_restore': False,
        'create_on_restore_error': False,
        'delete_on_freeze_error': False,
        'db_flags': '',
        'backup_enabled': True,
        'aws_rds_dedicated_log_volume': False,
    }
    if additional_spec_items:
      spec_dict.update(additional_spec_items)

    mock_db_spec = mock.Mock(spec=relational_db_spec.RelationalDbSpec)
    mock_db_spec.configure_mock(**spec_dict)
    return mock_db_spec

  def CreateMockClientVM(self, db_class):
    m = mock.MagicMock()
    m.HasIpAddress = True
    m.ip_address = '192.168.0.1'
    db_class.client_vm = m

  def CreateMockServerVM(self, db_class):
    m = mock.MagicMock()
    m.HasIpAddress = True
    m.ip_address = '192.168.2.1'
    m.internal_ip = '192.168.2.3'
    db_class.server_vm = m

  def CreateIAASDbFromSpec(self):
    mock_spec = self.CreateMockSpec()
    aws_db = aws_relational_db.AWSMysqlIAASRelationalDb(mock_spec)
    self.CreateMockClientVM(aws_db)
    self.CreateMockServerVM(aws_db)
    return aws_db

  def CreateDbFromMockSpec(self, mock_spec):
    cls = cast(
        Any,
        relational_db.GetRelationalDbClass(
            'AWS', relational_db.DeploymentType.MANAGED_DB, mock_spec.engine
        ),
    )
    aws_db = cls(mock_spec)

    # Set necessary instance attributes that are not part of the spec
    aws_db.security_group_name = 'fake_security_group'
    aws_db.db_subnet_group_name = 'fake_db_subnet'
    aws_db.security_group_id = 'fake_security_group_id'
    self.CreateMockClientVM(aws_db)
    return aws_db

  def CreateDbFromSpec(self, additional_spec_items=None):
    mock_spec = self.CreateMockSpec(additional_spec_items)
    return self.CreateDbFromMockSpec(mock_spec)

  def Create(self, additional_spec_items=None):
    with self._PatchCriticalObjects() as issue_command:
      db = self.CreateDbFromSpec(additional_spec_items)
      db._Create()
      return ' '.join(issue_command.call_args[0][0])

  def testCreate(self):
    command_string = self.Create()

    self.assertTrue(
        command_string.startswith('%s rds create-db-instance' % _AWS_PREFIX)
    )
    self.assertIn(
        '--db-instance-identifier=pkb-db-instance-123', command_string
    )
    self.assertIn('--db-instance-class=db.t1.micro', command_string)
    self.assertIn('--engine=mysql', command_string)
    self.assertIn('--master-user-password=fakepassword', command_string)

  def testCorrectVmGroupsPresent(self):
    with self._PatchCriticalObjects():
      db = self.CreateIAASDbFromSpec()
      db._Create()
      vms = relational_db.VmsToBoot(
          db.spec.vm_groups, relational_db.DeploymentType.MANAGED_DB
      )
      self.assertNotIn('servers', vms)

  def CreateAuroraMockSpec(self, additional_spec_items=None):
    default_server_db_spec = virtual_machine_spec.BaseVmSpec(
        'NAME', **{'machine_type': 'db.t1.micro', 'zone': 'us-west-2b'}
    )

    spec_dict = {
        'engine': sql_engine_utils.AURORA_POSTGRES,
        'run_uri': '123',
        'database_name': 'fakedbname',
        'database_password': 'fakepassword',
        'database_username': 'fakeusername',
        'db_spec': default_server_db_spec,
        'zones': ['us-east-1a', 'us-east-1d'],
        'engine_version': '9.6.2',
        'high_availability': True,
        'backup_enabled': True,
        'db_disk_spec': None,
        'vm_groups': self.VmGroupSpec(),
        'enable_freeze_restore': False,
        'create_on_restore_error': False,
        'delete_on_freeze_error': False,
        'load_machine_type': None,
        'aws_rds_dedicated_log_volume': False,
        'aws_aurora_express_configuration': False,
        'aws_aurora_snapshot_identifier': None,
    }
    if additional_spec_items:
      spec_dict.update(additional_spec_items)

    mock_db_spec = mock.Mock(spec=relational_db_spec.RelationalDbSpec)
    mock_db_spec.configure_mock(**spec_dict)
    return mock_db_spec

  def CreateAuroraDbFromSpec(self, additional_spec_items=None):
    mock_spec = self.CreateAuroraMockSpec(additional_spec_items)
    return self.CreateDbFromMockSpec(mock_spec)

  def CreateAurora(self, additional_spec_items=None):
    if additional_spec_items is None:
      additional_spec_items = {}
    with self._PatchCriticalObjects() as issue_command:
      db = self.CreateAuroraDbFromSpec(additional_spec_items)
      db._Create()
      call_results = []
      for call in issue_command.call_args_list:
        call_results.append(' '.join(call[0][0]))
      return call_results

  def testCreateAurora(self):
    command_strings = self.CreateAurora()
    self.assertListEqual(
        command_strings,
        [
            (
                'aws --output json rds describe-db-engine-versions'
                ' --engine=aurora-postgresql --engine-version=9.6.2'
                ' --default-only --region=us-east-1'
            ),
            (
                'aws --output json rds create-db-cluster'
                ' --db-cluster-identifier=pkb-db-cluster-123'
                ' --engine=aurora-postgresql --region=us-east-1'
                ' --backup-retention-period=1 --engine-version=9.6.2'
                ' --master-username=fakeusername'
                ' --master-user-password=fakepassword'
                ' --db-subnet-group-name=fake_db_subnet'
                ' --vpc-security-group-ids=fake_security_group_id'
                ' --availability-zones=us-east-1a --storage-type=aurora'
                ' --tags'
            ),
            (
                'aws --output json rds create-db-instance'
                ' --db-instance-identifier=pkb-db-instance-123'
                ' --db-cluster-identifier=pkb-db-cluster-123'
                ' --engine=aurora-postgresql --engine-version=9.6.2'
                ' --no-auto-minor-version-upgrade'
                ' --db-instance-class=db.t1.micro --region=us-east-1'
                ' --availability-zone=us-east-1a --tags'
            ),
            (
                'aws --output json rds create-db-instance'
                ' --db-instance-identifier=pkb-db-instance-123-us-east-1d'
                ' --db-cluster-identifier=pkb-db-cluster-123'
                ' --engine=aurora-postgresql --engine-version=9.6.2'
                ' --no-auto-minor-version-upgrade'
                ' --db-instance-class=db.t1.micro --region=us-east-1'
                ' --availability-zone=us-east-1d --tags'
            ),
        ],
    )

  def testCreateAuroraResolvesDefaultEngineVersion(self):
    describe_output = json.dumps({
        'DBEngineVersions': [
            {'EngineVersion': '8.4.mysql_aurora.8.4.12'},
        ]
    })
    db = self.CreateAuroraDbFromSpec({
        'engine': sql_engine_utils.AURORA_MYSQL,
        'engine_version': '8.4',
        'zones': ['us-east-1a'],
        'high_availability': False,
    })
    db.client_vm.network.subnet.zone = 'us-east-1b'
    with mock.patch.object(db, '_CreateSubnetInZone'), mock.patch.object(
        db, '_CreateDbSubnetGroup'
    ), mock.patch.object(
        vm_util,
        'IssueCommand',
        side_effect=[
            ('', '', 0),  # authorize-security-group-ingress
            (describe_output, '', 0),  # describe-db-engine-versions
            ('{}', '', 0),  # create-db-cluster
            ('{}', '', 0),  # create-db-instance
        ],
    ) as issue_command:
      db._CreateDependencies()
      db._Create()
      self.assertFalse(db.created)
      command_strings = [
          ' '.join(call[0][0]) for call in issue_command.call_args_list
      ]
      self.assertIn('describe-db-engine-versions', command_strings[1])
      self.assertIn('--default-only', command_strings[1])
      # Spec engine_version remains '8.4' for metadata compatibility.
      self.assertEqual(db.spec.engine_version, '8.4')
      metadata = db.GetResourceMetadata()
      self.assertEqual(metadata['engine_version'], '8.4')
      self.assertEqual(
          metadata['resolved_engine_version'], '8.4.mysql_aurora.8.4.12'
      )
      self.assertIn(
          '--engine-version=8.4.mysql_aurora.8.4.12', command_strings[2]
      )
      self.assertIn(
          '--engine-version=8.4.mysql_aurora.8.4.12', command_strings[3]
      )

  def testCreateRdsResolvesDefaultEngineVersion(self):
    describe_output = json.dumps({
        'DBEngineVersions': [
            {'EngineVersion': '8.4.11'},
        ]
    })
    db = self.CreateDbFromSpec({
        'engine': sql_engine_utils.MYSQL,
        'engine_version': '8.4',
    })
    db.client_vm.network.subnet.zone = 'us-west-2a'
    with mock.patch.object(db, '_CreateSubnetInZone'), mock.patch.object(
        db, '_CreateDbSubnetGroup'
    ), mock.patch.object(
        vm_util,
        'IssueCommand',
        side_effect=[
            ('', '', 0),  # authorize-security-group-ingress
            (describe_output, '', 0),  # describe-db-engine-versions
            ('{}', '', 0),  # create-db-instance
        ],
    ) as issue_command:
      db._CreateDependencies()
      db._Create()
      command_strings = [
          ' '.join(call[0][0]) for call in issue_command.call_args_list
      ]
      self.assertIn('describe-db-engine-versions', command_strings[1])
      self.assertIn('--default-only', command_strings[1])
      self.assertEqual(db.spec.engine_version, '8.4')
      metadata = db.GetResourceMetadata()
      self.assertEqual(metadata['engine_version'], '8.4')
      self.assertEqual(metadata['resolved_engine_version'], '8.4.11')
      self.assertIn('--engine-version=8.4.11', command_strings[2])

  def testCreateAuroraFallbackWhenDefaultVersionLookupFails(self):
    db = self.CreateAuroraDbFromSpec({
        'engine': sql_engine_utils.AURORA_MYSQL,
        'engine_version': '8.4.mysql_aurora.8.4.8',
        'zones': ['us-east-1a'],
        'high_availability': False,
    })
    db.client_vm.network.subnet.zone = 'us-east-1b'
    with mock.patch.object(db, '_CreateSubnetInZone'), mock.patch.object(
        db, '_CreateDbSubnetGroup'
    ), mock.patch.object(
        vm_util,
        'IssueCommand',
        side_effect=[
            ('', '', 0),  # authorize-security-group-ingress
            ('', 'InvalidParameterCombination', 255),
            ('{}', '', 0),
            ('{}', '', 0),
        ],
    ) as issue_command, self.assertLogs(level='WARNING') as log_output:
      db._CreateDependencies()
      db._Create()
      command_strings = [
          ' '.join(call[0][0]) for call in issue_command.call_args_list
      ]
      self.assertIn(
          '--engine-version=8.4.mysql_aurora.8.4.8', command_strings[2]
      )
      self.assertIn(
          '--engine-version=8.4.mysql_aurora.8.4.8', command_strings[3]
      )
      self.assertTrue(
          any(
              'InvalidParameterCombination' in msg
              and 'retcode=255' in msg
              for msg in log_output.output
          )
      )

  def testCreateAuroraSkipsVersionResolutionForSnapshot(self):
    db = self.CreateAuroraDbFromSpec({
        'aws_aurora_snapshot_identifier': (
            'bigann-1b-hnsw-m16-efc64-9681ee6f-9262026'
        ),
        'engine_version': '17',
        'zones': ['us-east-1a'],
        'high_availability': False,
    })
    db.client_vm.network.subnet.zone = 'us-east-1b'
    with mock.patch.object(db, '_CreateSubnetInZone'), mock.patch.object(
        db, '_CreateDbSubnetGroup'
    ), mock.patch.object(
        vm_util, 'IssueCommand', return_value=('', '', 0)
    ) as issue_command:
      db._CreateDependencies()
      command_strings = [
          ' '.join(call[0][0]) for call in issue_command.call_args_list
      ]
      self.assertLen(command_strings, 1)
      self.assertNotIn('describe-db-engine-versions', command_strings[0])
      self.assertNotIn('resolved_engine_version', db.GetResourceMetadata())

  def testDeleteAuroraCleansUpClusterAfterInstanceCreationFails(self):
    db = self.CreateAuroraDbFromSpec({
        'engine': sql_engine_utils.AURORA_MYSQL,
        'engine_version': '8.4',
        'zones': ['us-east-1a'],
        'high_availability': False,
    })
    with mock.patch.object(
        vm_util,
        'IssueCommand',
        side_effect=[
            ('', '', 0),  # describe-db-engine-versions
            ('{}', '', 0),  # create-db-cluster succeeds
            errors.VmUtil.IssueCommandError('InvalidDBClusterStateFault'),
        ],
    ):
      with self.assertRaises(errors.VmUtil.IssueCommandError):
        db._Create()
    self.assertFalse(db.created)
    with mock.patch.object(
        db, '_Delete'
    ) as mock_delete, mock.patch.object(
        db, '_ClusterExists', return_value=False
    ):
      db._DeleteResource()
      mock_delete.assert_called_once()

  def testDeleteAuroraCleansUpClusterWhenAllInstanceIdsEmpty(self):
    db = self.CreateAuroraDbFromSpec({
        'engine': sql_engine_utils.AURORA_MYSQL,
        'engine_version': '8.4',
        'zones': ['us-east-1a'],
        'high_availability': False,
    })
    with mock.patch.object(
        vm_util,
        'IssueCommand',
        side_effect=[
            ('', '', 0),  # describe-db-engine-versions
            ('not-json', '', 0),  # create-db-cluster returns bad JSON
        ],
    ):
      with self.assertRaises(json.JSONDecodeError):
        db._Create()
    self.assertFalse(db.created)
    self.assertEmpty(db.all_instance_ids)
    with mock.patch.object(
        db, '_Delete'
    ) as mock_delete, mock.patch.object(
        db, '_ClusterExists', return_value=False
    ):
      db._DeleteResource()
      mock_delete.assert_called_once()

  def testAuroraExistsChecksClusterAndInstances(self):
    db = self.CreateAuroraDbFromSpec({
        'engine': sql_engine_utils.AURORA_MYSQL,
        'engine_version': '8.4',
        'zones': ['us-east-1a'],
        'high_availability': False,
    })
    with mock.patch.object(db, '_ClusterExists', return_value=False):
      self.assertFalse(db._Exists())
    with mock.patch.object(db, '_ClusterExists', return_value=True):
      self.assertTrue(db._Exists())
      db.all_instance_ids.append('pkb-db-instance-123')
      with mock.patch.object(db, '_InstanceExists', return_value=False):
        self.assertFalse(db._Exists())
      with mock.patch.object(db, '_InstanceExists', return_value=True):
        self.assertTrue(db._Exists())

  def testCreateAuroraFromSnapshot(self):
    fake_output = json.dumps({
        'DBCluster': {
            'MasterUsername': 'pkb9681ee6f',
        }
    })
    with self._PatchCriticalObjects(stdout=fake_output) as issue_command:
      db = self.CreateAuroraDbFromSpec({
          'aws_aurora_snapshot_identifier': (
              'bigann-1b-hnsw-m16-efc64-9681ee6f-9262026'
          ),
          'zones': ['us-east-1a'],
          'high_availability': False,
      })
      db._Create()
      command_strings = [
          ' '.join(call[0][0]) for call in issue_command.call_args_list
      ]
      self.assertEqual(db.spec.database_username, 'pkb9681ee6f')
      self.assertListEqual(
          command_strings,
          [
              (
                  'aws --output json rds restore-db-cluster-from-snapshot'
                  ' --db-cluster-identifier=pkb-db-cluster-123'
                  ' --engine=aurora-postgresql --region=us-east-1'
                  ' --snapshot-identifier=bigann-1b-hnsw-m16-efc64-9681ee6f-9262026'
                  ' --engine-version=9.6.2'
                  ' --db-subnet-group-name=fake_db_subnet'
                  ' --vpc-security-group-ids=fake_security_group_id'
                  ' --availability-zones=us-east-1a --storage-type=aurora'
                  ' --tags'
              ),
              (
                  'aws --output json rds create-db-instance'
                  ' --db-instance-identifier=pkb-db-instance-123'
                  ' --db-cluster-identifier=pkb-db-cluster-123'
                  ' --engine=aurora-postgresql --engine-version=9.6.2'
                  ' --no-auto-minor-version-upgrade'
                  ' --db-instance-class=db.t1.micro --region=us-east-1'
                  ' --availability-zone=us-east-1a --tags'
              ),
          ],
      )

  def testPostCreateAuroraFromSnapshot(self):
    db = self.CreateAuroraDbFromSpec({
        'aws_aurora_snapshot_identifier': (
            'bigann-1b-hnsw-m16-efc64-9681ee6f-9262026'
        ),
        'zones': ['us-east-1a'],
        'high_availability': False,
    })
    db.subnets_used_by_db = [mock.Mock(zone='us-east-1a')]
    mock_issue_command = self.enter_context(
        mock.patch.object(vm_util, 'IssueCommand')
    )
    mock_wait_status = self.enter_context(
        mock.patch.object(db, '_WaitForStatus')
    )
    self.enter_context(
        mock.patch.object(
            aws_relational_db.BaseAwsRelationalDb, '_PostCreate'
        )
    )
    db._PostCreate()
    mock_issue_command.assert_called_once_with([
        'aws',
        '--output',
        'json',
        'rds',
        'modify-db-cluster',
        '--db-cluster-identifier=pkb-db-cluster-123',
        '--master-user-password=fakepassword',
        '--apply-immediately',
        '--region=us-east-1',
    ])
    self.assertEqual(mock_wait_status.call_count, 2)

  def testCreateAuroraExpress(self):
    fake_output = json.dumps({
        'DBCluster': {
            'ServerlessV2ScalingConfiguration': {
                'MinCapacity': 0.5,
                'MaxCapacity': 16.0,
            }
        }
    })
    with self._PatchCriticalObjects(stdout=fake_output):
      db = self.CreateAuroraDbFromSpec(
          {'aws_aurora_express_configuration': True}
      )
      db.spec.backup_enabled = True
      db.spec.db_disk_spec = mock.Mock()
      db.spec.db_disk_spec.disk_type = 'gp3'
      db.spec.db_disk_spec.disk_size = 50
      db.spec.vm_groups = {
          'clients': mock.Mock(
              vm_spec=mock.Mock(
                  zone='us-east-1a',
                  machine_type='n2-standard-2',
              ),
              disk_spec=mock.Mock(
                  disk_type='gp3',
                  disk_size=50,
              ),
          )
      }
      db._Create()
      self.assertEqual(db.spec.db_spec.machine_type, 'aurora_serverless')
      metadata = db.GetResourceMetadata()
      self.assertEqual(metadata.get('aurora_serverless_min_capacity'), 0.5)
      self.assertEqual(metadata.get('aurora_serverless_max_capacity'), 16.0)

  def testNoHighAvailability(self):
    spec_dict = {
        'multi_az': False,
    }
    command_string = self.Create(spec_dict)

    self.assertNotIn('--multi-az', command_string)

  def testHighAvailability(self):
    command_string = self.Create()

    self.assertNotIn('--multi-az', command_string)

  def testDiskWithIops(self):
    command_string = self.Create()

    self.assertIn('--allocated-storage=5', command_string)
    self.assertIn('--storage-type=%s' % aws_disk.IO1, command_string)
    self.assertIn('--iops=1000', command_string)

  def testDiskWithoutIops(self):
    spec_dict = {
        'db_disk_spec': aws_disk.AwsDiskSpec(
            _COMPONENT, disk_size=5, disk_type=aws_disk.GP2
        )
    }
    command_string = self.Create(spec_dict)

    self.assertIn('--allocated-storage=5', command_string)
    self.assertIn('--storage-type=%s' % aws_disk.GP2, command_string)
    self.assertNotIn('--iops', command_string)

  def testUnspecifiedDatabaseVersion(self):
    command_string = self.Create()

    self.assertIn('--engine-version=5.7.11', command_string)

  def testSpecifiedDatabaseVersion(self):
    spec_dict = {
        'engine_version': '5.6.29',
    }
    command_string = self.Create(spec_dict)

    self.assertIn('--engine-version=5.6.29', command_string)

  def testIsNotReady(self):
    test_data = _ReadTestDataFile('aws-describe-db-instances-creating.json')
    with self._PatchCriticalObjects(stdout=test_data):
      db = self.CreateDbFromSpec()
      db.all_instance_ids.append('pkb-db-instance-123')

      self.assertEqual(False, db._IsReady(timeout=0))

  def testIsReady(self):
    test_data = _ReadTestDataFile('aws-describe-db-instances-available.json')
    with self._PatchCriticalObjects(stdout=test_data):
      db = self.CreateDbFromSpec()
      db.all_instance_ids.append('pkb-db-instance-123')

      self.assertEqual(True, db._IsReady())

  def testSetEndpoint(self):
    test_data = _ReadTestDataFile('aws-describe-db-instances-available.json')
    with self._PatchCriticalObjects(stdout=test_data):
      db = self.CreateDbFromSpec()
      db._SetEndpoint()

      self.assertEqual(
          'pkb-db-instance-a4499926.cqxeajwjbqne.us-west-2.rds.amazonaws.com',
          db.endpoint,
      )

  def testDelete(self):
    with self._PatchCriticalObjects() as issue_command:
      db = self.CreateDbFromSpec()
      db.all_instance_ids.append('pkb-db-instance-123')
      db._InstanceExists = mock.MagicMock(return_value=False)
      db._Delete()
      command_string = ' '.join(issue_command.call_args[0][0])

      self.assertIn('aws --output json rds delete-db-instance', command_string)
      self.assertIn(
          '--db-instance-identifier=pkb-db-instance-123', command_string
      )
      self.assertIn('--skip-final-snapshot', command_string)

  def testCreateUnmanagedDb(self):
    FLAGS['use_managed_db'].parse(False)
    FLAGS['innodb_buffer_pool_size'].parse(100)
    FLAGS['innodb_log_file_size'].parse(1000)
    FLAGS['default_timeout'].parse(300)
    FLAGS['mysql_bin_log'].parse(False)
    FLAGS['ip_addresses'].parse('REACHABLE')
    FLAGS['postgres_shared_buffer_size'].parse(100)
    FLAGS['db_flags'].parse('')
    with self._PatchCriticalObjects() as issue_command:
      db = self.CreateIAASDbFromSpec()
      self.CreateMockServerVM(db)
      db._Create()
      self.assertTrue(db._Exists())
      self.assertEqual(db.spec.database_username, 'root')
      self.assertEqual(db.spec.database_password, 'perfkitbenchmarker')
      self.assertIsNone(issue_command.call_args)
      db._PostCreate()
      self.assertEqual(db.endpoint, db.server_vm.internal_ip)

  def testUpdateClusterClass(self):
    fake_describe_output = textwrap.dedent("""
    {
        "DBInstances": [
            {
                "DBInstanceIdentifier": "mydbinstance",
                "DBInstanceClass": "db.t3.small",
                "Engine": "mysql",
                "DBInstanceStatus": "available",
                "MasterUsername": "masterawsuser",
                "Endpoint": {
                    "Address": "mydbinstancecf.abcexample.us-east-1.rds.amazonaws.com",
                    "Port": 3306,
                    "HostedZoneId": "Z2R2ITUGPM61AM"
                }
            }
        ]
    }
    """)
    db = self.CreateAuroraDbFromSpec()
    db.all_instance_ids.append('mydbinstance')
    mock_issue_command = self.enter_context(
        mock.patch.object(vm_util, 'IssueCommand')
    )
    self.enter_context(
        mock.patch.object(db, '_IsInstanceReady', return_value=True)
    )
    self.enter_context(
        mock.patch.object(
            db,
            '_DescribeInstance',
            return_value=json.loads(fake_describe_output),
        )
    )

    db._UpdateClusterClass('db.m5.large')

    mock_issue_command.assert_called_once_with(
        matchers.HAS('--db-instance-class=db.m5.large'),
        raise_on_failure=mock.ANY,
    )

  def testUpdateClusterClassNotChanged(self):
    fake_describe_output = textwrap.dedent("""
    {
        "DBInstances": [
            {
                "DBInstanceIdentifier": "mydbinstance",
                "DBInstanceClass": "db.t3.small",
                "Engine": "mysql",
                "DBInstanceStatus": "available",
                "MasterUsername": "masterawsuser",
                "Endpoint": {
                    "Address": "mydbinstancecf.abcexample.us-east-1.rds.amazonaws.com",
                    "Port": 3306,
                    "HostedZoneId": "Z2R2ITUGPM61AM"
                }
            }
        ]
    }
    """)
    db = self.CreateAuroraDbFromSpec()
    db.all_instance_ids.append('mydbinstance')
    mock_issue_command = self.enter_context(
        mock.patch.object(vm_util, 'IssueCommand')
    )
    self.enter_context(
        mock.patch.object(
            db,
            '_DescribeInstance',
            return_value=json.loads(fake_describe_output),
        )
    )

    db._UpdateClusterClass('db.t3.small')

    mock_issue_command.assert_not_called()

  def testCollectMetrics(self):
    db = self.CreateDbFromSpec()
    db.instance_id = 'pkb-db-instance-123'
    db.region = 'us-west-2'

    # Mock the response from AWS CloudWatch
    mock_response = {
        'Datapoints': [
            {
                'Timestamp': 1766084460,
                'Average': 10.0,
            },
            {
                'Timestamp': 1766084400,
                'Average': 20.0,
            },
        ]
    }
    mock_issue_retryable_command = self.enter_context(
        mock.patch.object(
            aws_relational_db.util,
            'IssueRetryableCommand',
            return_value=(json.dumps(mock_response), ''),
        )
    )

    start_time = datetime.datetime(2025, 11, 26, 10, 0, 0)
    end_time = datetime.datetime(2025, 11, 26, 10, 1, 0)
    samples = db.CollectMetrics(start_time, end_time)

    for call in mock_issue_retryable_command.call_args_list:
      cmd = call[0][0]
      dimensions_flag_index = cmd.index('--dimensions')
      self.assertIn(
          'Name=DBInstanceIdentifier,Value=pkb-db-instance-123',
          cmd[dimensions_flag_index + 1],
      )

    # Spot check a few sample values
    sample_names = [s.metric for s in samples]
    self.assertIn('cpu_utilization_average', sample_names)
    self.assertIn('cpu_utilization_min', sample_names)
    self.assertIn('cpu_utilization_max', sample_names)
    self.assertIn('disk_read_iops_average', sample_names)

    cpu_avg = next(s for s in samples if s.metric == 'cpu_utilization_average')
    self.assertEqual(cpu_avg.value, 15.0)
    self.assertEqual(cpu_avg.unit, '%')

    cpu_min = next(s for s in samples if s.metric == 'cpu_utilization_min')
    self.assertEqual(cpu_min.value, 10.0)
    self.assertEqual(cpu_min.unit, '%')

    cpu_max = next(s for s in samples if s.metric == 'cpu_utilization_max')
    self.assertEqual(cpu_max.value, 20.0)
    self.assertEqual(cpu_max.unit, '%')

  def testAuroraMetricsHaveCorrectDimensions(self):
    db = self.CreateAuroraDbFromSpec()
    db.instance_id = 'pkb-db-instance-123'
    db.cluster_id = 'pkb-db-cluster-123'
    metrics = db._GetMetricsToCollect()
    self.assertNotEmpty(metrics)
    for metric in metrics:
      if 'DBClusterIdentifier' in metric.dimensions:
        self.assertEqual(
            'pkb-db-cluster-123', metric.dimensions['DBClusterIdentifier']
        )
      elif 'DBInstanceIdentifier' in metric.dimensions:
        self.assertEqual(
            'pkb-db-instance-123', metric.dimensions['DBInstanceIdentifier']
        )

  def testAuroraStart(self):
    db = self.CreateAuroraDbFromSpec()
    db.cluster_id = 'pkb-db-cluster-123'
    db.region = 'us-east-1'
    mock_issue_command = self.enter_context(
        mock.patch.object(vm_util, 'IssueCommand')
    )
    self.enter_context(mock.patch.object(db, '_WaitForStatus'))

    db.Start()

    mock_issue_command.assert_called_once_with(
        matchers.HAS('start-db-cluster'), raise_on_failure=False
    )
    db._WaitForStatus.assert_called_once_with('available')

  def testAuroraStop(self):
    db = self.CreateAuroraDbFromSpec()
    db.cluster_id = 'pkb-db-cluster-123'
    db.region = 'us-east-1'
    mock_issue_command = self.enter_context(
        mock.patch.object(vm_util, 'IssueCommand')
    )
    self.enter_context(mock.patch.object(db, '_WaitForStatus'))

    db.Stop()

    mock_issue_command.assert_called_once_with(
        matchers.HAS('stop-db-cluster'), raise_on_failure=False
    )
    db._WaitForStatus.assert_called_once_with('stopped')

  def testAuroraWaitForStatus(self):
    db = self.CreateAuroraDbFromSpec()
    db.cluster_id = 'pkb-db-cluster-123'
    mock_describe = self.enter_context(
        mock.patch.object(db, '_DescribeCluster')
    )
    mock_describe.side_effect = [
        {'DBClusters': [{'Status': 'modifying'}]},
        {'DBClusters': [{'Status': 'available'}]},
    ]
    self.enter_context(mock.patch.object(time, 'sleep'))

    db._WaitForStatus('available')

    self.assertEqual(mock_describe.call_count, 2)

  def testAuroraCollectMetrics(self):
    db = self.CreateAuroraDbFromSpec()
    db.cluster_id = 'pkb-db-cluster-123'
    db.client_vms = [mock.Mock()]
    mock_super_collect = self.enter_context(
        mock.patch.object(
            aws_relational_db.BaseAwsRelationalDb,
            'CollectMetrics',
            return_value=[sample.Sample('cpu_utilization_average', 50.0, '%')],
        )
    )
    db.simulated_dataset_size_gb = 12.5

    now = datetime.datetime.now()
    results = db.CollectMetrics(now, now)

    mock_super_collect.assert_called_once()
    sample_metrics = [s.metric for s in results]
    self.assertIn('cpu_utilization_average', sample_metrics)
    self.assertIn('disk_bytes_used_average', sample_metrics)
    size_sample = next(
        s for s in results if s.metric == 'disk_bytes_used_average'
    )
    self.assertEqual(size_sample.value, 12.5)
    self.assertEqual(size_sample.unit, 'GB')


class ConstructAwsRelationalDbTestCase(pkb_common_test_case.PkbCommonTestCase):

  _TEST_SPEC = inspect.cleandoc("""
  sysbench:
    relational_db:
      engine: mysql
      db_spec:
        AWS:
          machine_type: db.m4.large
          zone: us-west-1a
      db_disk_spec:
        AWS:
          disk_size: 50
          disk_type: io1
      vm_groups:
        clients:
          vm_spec: *default_dual_core
          disk_spec: *default_50_gb
  """)

  def testConstructRelationalDbFromYaml(self):
    FLAGS.run_uri = 'unused'
    FLAGS.cloud = 'AWS'
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        self._TEST_SPEC, 'sysbench'
    )
    spec.ConstructRelationalDb()
    # Avoid instance-of checks to verify the class is imported correctly.
    self.assertEqual(
        spec.relational_db.__class__.__name__, 'AwsRDSRelationalDb'
    )

  def testConstructAuroraDbFromYaml(self):
    FLAGS.run_uri = 'unused'
    test_spec = inspect.cleandoc("""
    sysbench:
      relational_db:
        engine: aurora-mysql
        db_spec:
          AWS:
            machine_type: db.m4.large
            zone: us-west-1a
        db_disk_spec: *default_50_gb
        vm_groups:
          clients:
            vm_spec: *default_dual_core
            disk_spec: *default_50_gb
    """)
    FLAGS.cloud = 'AWS'
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        test_spec, 'sysbench'
    )
    spec.ConstructRelationalDb()
    self.assertEqual(
        spec.relational_db.__class__.__name__, 'AwsAuroraRelationalDb'
    )

  def testConstructWithDedicatedLogVolume(self):
    FLAGS['aws_rds_dedicated_log_volume'].parse(True)
    FLAGS.run_uri = '123'
    FLAGS.cloud = 'AWS'
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        self._TEST_SPEC, 'sysbench'
    )
    spec.ConstructRelationalDb()

    with self.subTest('create'):
      with mock.patch.object(
          vm_util, 'IssueCommand', return_value=('', '', 0)
      ) as issue_command:
        spec.relational_db._Create()  # pyrefly: ignore[missing-attribute]
        command_string = ' '.join(issue_command.call_args[0][0])
        self.assertIn('--dedicated-log-volume', command_string)

    with self.subTest('metadata'):
      metadata = spec.relational_db.GetResourceMetadata()  # pyrefly: ignore[missing-attribute]
      self.assertTrue(metadata.get('aws_rds_dedicated_log_volume'))

  def testConstructWithDedicatedLogVolumeInvalidEngine(self):
    FLAGS['aws_rds_dedicated_log_volume'].parse(True)
    invalid_spec = inspect.cleandoc("""
    sysbench:
      relational_db:
        engine: sqlserver-express
        db_spec: *default_dual_core
        db_disk_spec: *default_50_gb
        vm_groups:
          clients:
            vm_spec: *default_dual_core
            disk_spec: *default_50_gb
    """)
    FLAGS.cloud = 'AWS'
    with self.assertRaises(errors.Config.InvalidValue):
      pkb_common_test_case.CreateBenchmarkSpecFromYaml(invalid_spec, 'sysbench')

  def testGetSqlServerThreadsPerCore(self):
    cases = {
        # Pre-7th generation: hyper-threading enabled at all sizes.
        'db.t3.xlarge': 2,
        'db.m5.large': 2,
        'db.m5.2xlarge': 2,
        'db.r5b.24xlarge': 2,
        'db.m6i.8xlarge': 2,
        'db.r6i.32xlarge': 2,
        'db.z1d.12xlarge': 2,
        'db.x2iedn.32xlarge': 2,
        # 7th generation and newer: disabled for 2xlarge and above.
        'db.m7i.large': 2,
        'db.m7i.xlarge': 2,
        'db.m7i.2xlarge': 1,
        'db.r7i.48xlarge': 1,
        'db.m8i.xlarge': 2,
        'db.r8i.96xlarge': 1,
        # x2m: disabled for 2xlarge and above.
        'db.x2m.xlarge': 2,
        'db.x2m.2xlarge': 1,
        'db.x2m.32xlarge': 1,
        # AMD: each vCPU is a physical core.
        'db.m8a.large': 1,
        'db.m8a.xlarge': 1,
        'db.r8a.16xlarge': 1,
        # Unknown formats default to hyper-threading enabled.
        'not-a-machine-type': 2,
    }
    for machine_type, expected in cases.items():
      with self.subTest(machine_type=machine_type):
        self.assertEqual(
            aws_rds_db.GetSqlServerThreadsPerCore(machine_type), expected
        )

  def _CreateDbFromSpec(self, engine: str, machine_type: str) -> Any:
    FLAGS.run_uri = '123'
    FLAGS.cloud = 'AWS'
    test_spec = inspect.cleandoc(f"""
    sysbench:
      relational_db:
        engine: {engine}
        db_spec:
          AWS:
            machine_type: {machine_type}
            zone: us-west-1a
        db_disk_spec:
          AWS:
            disk_size: 50
            disk_type: io1
        vm_groups:
          clients:
            vm_spec: *default_dual_core
            disk_spec: *default_50_gb
    """)
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        test_spec, 'sysbench'
    )
    spec.ConstructRelationalDb()
    return spec.relational_db

  def testSqlServerThreadsPerCoreSmtDisabled(self):
    db = self._CreateDbFromSpec('sqlserver-se', 'db.m7i.2xlarge')
    self.assertEqual(db.threads_per_core, 1)
    metadata = db.GetResourceMetadata()
    self.assertEqual(metadata['threads_per_core'], 1)
    self.assertTrue(metadata['disable_smt'])

  def testSqlServerThreadsPerCoreSmtEnabled(self):
    db = self._CreateDbFromSpec('sqlserver-se', 'db.m5.2xlarge')
    self.assertEqual(db.threads_per_core, 2)
    metadata = db.GetResourceMetadata()
    self.assertEqual(metadata['threads_per_core'], 2)
    self.assertNotIn('disable_smt', metadata)

  def testNonSqlServerThreadsPerCoreUnset(self):
    db = self._CreateDbFromSpec('mysql', 'db.m7i.2xlarge')
    self.assertIsNone(db.threads_per_core)
    self.assertNotIn('threads_per_core', db.GetResourceMetadata())


if __name__ == '__main__':
  unittest.main()
