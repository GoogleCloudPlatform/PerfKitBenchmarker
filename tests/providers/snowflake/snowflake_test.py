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
"""Unit tests for Snowflake Conversational Analytics client interfaces."""

import unittest
from unittest import mock

from absl.testing import flagsaver
from perfkitbenchmarker.configs import benchmark_config_spec
from perfkitbenchmarker.providers.snowflake import snowflake
from tests import pkb_common_test_case


class _TestSnowflake(snowflake.Snowflake):
  CLOUD = 'AWS'
  SERVICE_TYPE = 'snowflake_test'

  def _Create(self):
    pass

  def _Delete(self):
    pass


class SnowflakeCaTest(pkb_common_test_case.PkbCommonTestCase):

  def _create_agent_object_client(self):
    spec = benchmark_config_spec._EdwServiceSpec('NAME', type='snowflake_test')
    sf_service = _TestSnowflake(spec)
    return sf_service.GetConversationalAnalyticsClientInterface()

  @flagsaver.flagsaver(
      snowflake_account='test-acct',
      snowflake_user='TEST_USER',
      snowflake_warehouse='COMPUTE_L',
      snowflake_database='TEST_DB',
      snowflake_schema='TEST_SCHEMA',
      snowflake_ca_agent='TEST_DB.TEST_SCHEMA.TEST_AGENT',
  )
  def testAgentObjectCaClientInstantiation(self):
    client = self._create_agent_object_client()
    self.assertIsInstance(
        client, snowflake.ConversationalAnalyticsClientInterface
    )

  @flagsaver.flagsaver(
      snowflake_account='test-acct',
      snowflake_user='TEST_USER',
      snowflake_warehouse='COMPUTE_L',
      snowflake_database='TEST_DB',
      snowflake_schema='TEST_SCHEMA',
      snowflake_ca_agent='TEST_DB.TEST_SCHEMA.TEST_AGENT',
  )
  def testAgentObjectCaClientGetMetadata(self):
    client = self._create_agent_object_client()
    self.assertEqual(
        client.GetMetadata(),
        {
            'fetches_results_immediately': 'True',
            'ca_client': 'snowflake_cortex_agent',
            'snowflake_ca_agent': 'TEST_DB.TEST_SCHEMA.TEST_AGENT',
        },
    )

  @flagsaver.flagsaver(
      snowflake_account='test-acct',
      snowflake_user='TEST_USER',
      snowflake_warehouse='COMPUTE_L',
      snowflake_database='TEST_DB',
      snowflake_schema='TEST_SCHEMA',
      snowflake_ca_agent='TEST_DB.TEST_SCHEMA.TEST_AGENT',
  )
  def testAgentObjectCaClientPrepare(self):
    client = self._create_agent_object_client()
    mock_vm = mock.Mock()
    client.client_vm = mock_vm
    client.Prepare('edw_common')
    mock_vm.PushDataFile.assert_has_calls([
        mock.call('edw/common/clients/python/edw_python_driver_lib.py'),
        mock.call('edw/snowflake/clients/python/sf_ca_common.py'),
        mock.call('edw/snowflake/clients/python/sf_ca_driver.py'),
    ])
    mock_vm.InstallPreprovisionedPackageData.assert_called_once_with(
        'edw_common', ['snowflake_keyfile.p8'], ''
    )
    mock_vm.RemoteCommand.assert_any_call('chmod 600 snowflake_keyfile.p8')

  @flagsaver.flagsaver(
      snowflake_account='test-acct',
      snowflake_user='TEST_USER',
      snowflake_warehouse='COMPUTE_L',
      snowflake_database='TEST_DB',
      snowflake_schema='TEST_SCHEMA',
      snowflake_ca_agent='TEST_DB.TEST_SCHEMA.TEST_AGENT',
  )
  def testAgentObjectCaClientCommand(self):
    client = self._create_agent_object_client()
    cmd = client._GetConversationalAnalyticsCommand('./q.txt')
    self.assertEqual(
        cmd,
        'source .venv/bin/activate && python3 sf_ca_driver.py single'
        ' --snowflake_account=test-acct --snowflake_user=TEST_USER'
        ' --credentials_file=snowflake_keyfile.p8'
        ' --agent=TEST_DB.TEST_SCHEMA.TEST_AGENT --print_results'
        ' --query_file=./q.txt',
    )

  @flagsaver.flagsaver(
      snowflake_account='test-acct',
      snowflake_user='TEST_USER',
      snowflake_jdbc_key_file='/tmp/override_key.p8',
      snowflake_ca_agent='TEST_DB.TEST_SCHEMA.TEST_AGENT',
  )
  def testPrepareUsesJdbcKeyFileWhenSpecified(self):
    client = snowflake.ConversationalAnalyticsClientInterface(
        warehouse='',
        database='TEST_DB',
        schema='TEST_SCHEMA',
    )
    mock_vm = mock.Mock()
    client.client_vm = mock_vm
    client.Prepare('edw_common')
    mock_vm.PushFile.assert_called_once_with('/tmp/override_key.p8')
    mock_vm.InstallPreprovisionedPackageData.assert_not_called()
    mock_vm.RemoteCommand.assert_any_call('chmod 600 override_key.p8')


if __name__ == '__main__':
  unittest.main()
