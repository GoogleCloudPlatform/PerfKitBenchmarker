# Copyright 2019 PerfKitBenchmarker Authors. All rights reserved.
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

import builtins
import copy
import json
import unittest
from unittest import mock
from absl import flags
from absl.testing import flagsaver
from absl.testing import parameterized
from perfkitbenchmarker.configs import benchmark_config_spec
from perfkitbenchmarker.resources.edw import edw_client_interface
from perfkitbenchmarker.resources.edw import edw_service
from tests import pkb_common_test_case

_CLUSTER_PARAMETER_GROUP = 'fake_redshift_cluster_parameter_group'
_CLUSTER_SUBNET_GROUP = 'fake_redshift_cluster_subnet_group'
_PKB_CLUSTER = 'pkb-cluster'
_PKB_CLUSTER_DATABASE = 'pkb-database'
_REDSHIFT_NODE_TYPE = 'dc2.large'
_USERNAME = 'pkb-username'
_PASSWORD = 'pkb-password'
_TEST_RUN_URI = 'fakeru'

_AWS_ZONE_US_EAST_1A = 'us-east-1a'

CSV_CONTENT = """Question ID,DB ID,Question,Evidence,Difficulty,Ground Truth SQL,Table Referenced,cuj_tag
6,call_center,Which 3 customer segments have the most conversations,,Simple,SELECT 1;,"[call_center.transcript, retail_banking.client]",ca_tag
7,ecomm,How many sessions with a cart in 2023?,,Simple,SELECT 2;,ecomm.events,ca_tag
"""

_BASE_REDSHIFT_SPEC = {
    'cluster_identifier': _PKB_CLUSTER,
    'db': _PKB_CLUSTER_DATABASE,
    'user': _USERNAME,
    'password': _PASSWORD,
    'node_type': _REDSHIFT_NODE_TYPE,
    'node_count': 1,
}

FLAGS = flags.FLAGS


class ClientVm:
  """A fake VM class that can proxies a remote command to execute query."""

  def RemoteCommand(self, command):
    """Returns sample output for executing a query."""
    pass


class PreparedClientVm:

  def Install(self, package_name):
    if package_name != 'pip':
      raise RuntimeError

  def RemoteCommand(self, command):
    pass


class FakeEdwService(edw_service.EdwService):
  """A fake Edw Service class."""

  def _Create(self):
    pass

  def _Delete(self):
    pass


class EdwServiceTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    FLAGS.run_uri = _TEST_RUN_URI
    FLAGS.zones = [_AWS_ZONE_US_EAST_1A]

  def testIsUserManaged(self):
    kwargs = copy.copy(
        {'cluster_identifier': _PKB_CLUSTER, 'db': _PKB_CLUSTER_DATABASE}
    )
    spec = benchmark_config_spec._EdwServiceSpec('NAME', **kwargs)
    edw_local = FakeEdwService(spec)
    self.assertTrue(edw_local.IsUserManaged(spec))

  def testIsPkbManaged(self):
    kwargs = copy.copy({'db': _PKB_CLUSTER_DATABASE})
    spec = benchmark_config_spec._EdwServiceSpec('NAME', **kwargs)
    edw_local = FakeEdwService(spec)
    self.assertFalse(edw_local.IsUserManaged(spec))

  def testUserManagedGetClusterIdentifier(self):
    kwargs = copy.copy(
        {'cluster_identifier': _PKB_CLUSTER, 'db': _PKB_CLUSTER_DATABASE}
    )
    spec = benchmark_config_spec._EdwServiceSpec('NAME', **kwargs)
    edw_local = FakeEdwService(spec)
    self.assertEqual(_PKB_CLUSTER, edw_local.GetClusterIdentifier(spec))
    self.assertEqual(_PKB_CLUSTER, edw_local.cluster_identifier)

  def testPkbManagedGetClusterIdentifier(self):
    kwargs = copy.copy({'db': _PKB_CLUSTER_DATABASE})
    spec = benchmark_config_spec._EdwServiceSpec('NAME', **kwargs)
    edw_local = FakeEdwService(spec)
    self.assertEqual(
        'pkb-' + FLAGS.run_uri, edw_local.GetClusterIdentifier(spec)
    )
    self.assertEqual('pkb-' + FLAGS.run_uri, edw_local.cluster_identifier)

  @parameterized.named_parameters(
      dict(
          testcase_name='_empty_dict',
          cols={},
          expected=[],
      ),
      dict(
          testcase_name='_single_column',
          cols={'col1': ['val1', 'val2']},
          expected=[{'col1': 'val1'}, {'col1': 'val2'}],
      ),
      dict(
          testcase_name='_multiple_columns',
          cols={'col1': ['val1', 'val2'], 'col2': ['val3', 'val4']},
          expected=[
              {'col1': 'val1', 'col2': 'val3'},
              {'col1': 'val2', 'col2': 'val4'},
          ],
      ),
      dict(
          testcase_name='_uneven_columns',
          cols={'col1': ['val1', 'val2'], 'col2': ['val3', 'val4', 'val5']},
          expected=[
              {'col1': 'val1', 'col2': 'val3'},
              {'col1': 'val2', 'col2': 'val4'},
          ],
      ),
  )
  def testColsToRows(self, cols=None, expected=None):
    self.assertEqual(
        expected,
        edw_service.EdwService.ColsToRows(cols),  # pyrefly: ignore[bad-argument-type]
        msg=(
            # pyrefly: ignore[bad-argument-type]
            f'Expected {expected} but got'
            f' {edw_service.EdwService.ColsToRows(cols)}'
        ),
    )

  @flagsaver.flagsaver(
      conversational_analytics_questions_file='test_questions.csv'
  )
  def testInitLoadsQuestionsFromResource(self):
    mock_resource_path = self.enter_context(
        mock.patch.object(
            edw_service.data,
            'ResourcePath',
            autospec=True,
            return_value='/fake/path/test_questions.csv',
        )
    )

    mock_open = mock.mock_open(read_data=CSV_CONTENT)
    with mock.patch.object(builtins, 'open', mock_open):
      kwargs = copy.copy({'db': _PKB_CLUSTER_DATABASE})
      spec = benchmark_config_spec._EdwServiceSpec('NAME', **kwargs)
      service = FakeEdwService(spec)

    with self.subTest('FileRead'):
      mock_resource_path.assert_called_once_with('test_questions.csv')
      mock_open.assert_called_once_with(
          '/fake/path/test_questions.csv', 'r', encoding='utf-8'
      )

    with self.subTest('QuestionsContent'):
      questions = service.GetConversationalAnalyticsQuestionList()
      self.assertLen(questions, 2)

      self.assertEqual(
          questions[0].question,
          'Which 3 customer segments have the most conversations',
      )
      self.assertEqual(questions[0].db_id, 'call_center')
      self.assertEqual(questions[0].ground_truth_sql, 'SELECT 1;')

      self.assertEqual(
          questions[1].question, 'How many sessions with a cart in 2023?'
      )
      self.assertEqual(questions[1].db_id, 'ecomm')
      self.assertEqual(questions[1].ground_truth_sql, 'SELECT 2;')

  def testGetConversationalAnalyticsQuestionListNotPrepared(self):
    kwargs = copy.copy({'db': _PKB_CLUSTER_DATABASE})
    spec = benchmark_config_spec._EdwServiceSpec('NAME', **kwargs)
    service = FakeEdwService(spec)
    with self.assertRaisesRegex(
        ValueError, 'Conversational analytics questions not loaded.'
    ):
      service.GetConversationalAnalyticsQuestionList()

  @flagsaver.flagsaver(
      conversational_analytics_questions_file='test_questions_empty.csv'
  )
  def testInitLoadsQuestionsEmptyFileThrowsError(self):
    self.enter_context(
        mock.patch.object(
            edw_service.data,
            'ResourcePath',
            autospec=True,
            return_value='/fake/path/test_questions_empty.csv',
        )
    )
    mock_open = mock.mock_open(
        read_data=(
            'Question ID,DB ID,Question,Evidence,Difficulty,Ground Truth'
            ' SQL,Table Referenced,cuj_tag\n'
        )
    )
    with mock.patch.object(builtins, 'open', mock_open):
      kwargs = copy.copy({'db': _PKB_CLUSTER_DATABASE})
      spec = benchmark_config_spec._EdwServiceSpec('NAME', **kwargs)
      with self.assertRaisesRegex(
          edw_service.errors.Benchmarks.RunError,
          'Loaded 0 questions from /fake/path/test_questions_empty.csv.',
      ):
        FakeEdwService(spec)

  def testBaseConversationalAnalyticsClientInterfaceGetMetadata(self):
    class TestCaClientInterface(
        edw_service.BaseConversationalAnalyticsClientInterface
    ):

      @property
      def fetches_results_immediately(self) -> bool:
        return True

      @property
      def ca_client_name(self) -> str:
        return 'test_ca_client'

    ca_client = TestCaClientInterface()
    self.assertEqual(
        ca_client.GetMetadata(),
        {
            'fetches_results_immediately': 'True',
            'ca_client': 'test_ca_client',
        },
    )

  def testTryExecuteQueryCatchesRemoteCommandError(self) -> None:
    class TestClientInterface(edw_client_interface.EdwClientInterface):

      def ExecuteQuery(self, query_name: str, print_results: bool = False):
        raise edw_service.errors.VirtualMachine.RemoteCommandError(
            'Syntax error in AI generated SQL'
        )

    # Arrange
    client = TestClientInterface()

    # Act
    execution_time, details = client.TryExecuteQuery('test_query')

    # Assert
    self.assertEqual(execution_time, -1.0)
    self.assertEqual(details, {})

  def testTryExecuteQueryRaisesOtherExceptions(self) -> None:
    class TestClientInterface(edw_client_interface.EdwClientInterface):

      def ExecuteQuery(self, query_name: str, print_results: bool = False):
        raise RuntimeError('Unexpected failure')

    # Arrange
    client = TestClientInterface()

    # Act / Assert
    with self.assertRaises(RuntimeError):
      client.TryExecuteQuery('test_query')


class ConcreteClaudeClientInterface(
    edw_service.BaseClaudeConversationalAnalyticsClientInterface
):
  """Fake Claude client interface for testing."""

  fetches_results_immediately = True


class BaseClaudeConversationalAnalyticsClientInterfaceTest(
    pkb_common_test_case.PkbCommonTestCase
):

  def setUp(self):
    super().setUp()
    self.client = ConcreteClaudeClientInterface()

  def testParseConversationalAnalyticsResultsIncludingCost(self):
    results = {
        'query_wall_time_in_secs': 5.0,
        'details': {
            'job_id': 'job_123',
            'query_results': {
                'text_response': 'The total sales is $1000.',
                'generated_sql': 'SELECT sum(sales) FROM t',
                'retrieved_data': [['1000']],
                'total_cost_usd': 0.05,
                'usage': {'input_tokens': 100},
            },
        },
    }
    execution_time, metadata = self.client._ParseConversationalAnalyticsResults(
        results, 'test query'
    )
    self.assertEqual(execution_time, 5.0)
    self.assertEqual(metadata['total_cost_usd'], 0.05)
    self.assertEqual(metadata['usage'], {'input_tokens': 100})

  def testGetMetadataReportsClaudeCaClient(self):
    self.assertEqual(self.client.GetMetadata()['ca_client'], 'claude')

  def testParseAllowsEmptySqlAndResultsWhenOptedIn(self):
    self.client.allow_empty_sql_results = True
    results = {
        'query_wall_time_in_secs': 4.2,
        'details': {
            'job_id': 'job_empty',
            'query_results': {
                'text_response': 'Not present in this estate',
                'generated_sql': '',
                'retrieved_data': [],
            },
        },
    }
    execution_time, metadata = self.client._ParseConversationalAnalyticsResults(
        results, 'unanswerable query'
    )
    self.assertEqual(execution_time, 4.2)
    self.assertNotIn('error', metadata)
    self.assertEqual(metadata['text_response'], 'Not present in this estate')

  def testParseStillFailsOnEmptyTextResponseWhenEmptySqlAllowed(self):
    self.client.allow_empty_sql_results = True
    results = {
        'query_wall_time_in_secs': 4.2,
        'details': {
            'query_results': {
                'text_response': '',
                'generated_sql': '',
                'retrieved_data': [],
            },
        },
    }
    execution_time, metadata = self.client._ParseConversationalAnalyticsResults(
        results, 'empty text query'
    )
    self.assertEqual(execution_time, -1.0)
    self.assertIn("'text_response' is missing or empty", metadata['error'])

  def testExecuteQuerySuppressesCommandLogging(self):
    self.client.client_vm = mock.MagicMock()
    self.client.client_vm.RemoteCommand.return_value = (
        json.dumps({
            'query_wall_time_in_secs': 1.5,
            'details': {
                'query_results': {
                    'text_response': '42',
                    'generated_sql': 'SELECT 42',
                    'retrieved_data': [['42']],
                }
            },
        }),
        '',
    )
    with (
        mock.patch.object(
            self.client,
            '_GetConversationalAnalyticsCommand',
            return_value='run_ca --query_file=./q.txt',
        ),
        mock.patch.object(edw_service.vm_util, 'CreateRemoteFile'),
    ):
      execution_time, metadata = self.client.ExecuteQuery('What is 6*7?')

    self.assertEqual(execution_time, 1.5)
    self.assertEqual(metadata['text_response'], '42')
    self.client.client_vm.RemoteCommand.assert_called_once_with(
        'run_ca --query_file=./q.txt', suppress_logging=True
    )

  def testPreparePythonVenvInstallsPackages(self):
    class TestClientInterface(edw_client_interface.EdwClientInterface):
      pass

    client = TestClientInterface()
    client.client_vm = mock.MagicMock()
    client._PreparePythonVenv(['pkg-a', 'pkg-b'])

    client.client_vm.Install.assert_called_once_with('pip')
    self.assertEqual(
        client.client_vm.RemoteCommand.call_args_list,
        [
            mock.call(
                'sudo apt-get -qq update && DEBIAN_FRONTEND=noninteractive'
                ' sudo apt-get -qq install python3.12-venv'
            ),
            mock.call('python3 -m venv .venv'),
            mock.call('source .venv/bin/activate && pip install pkg-a pkg-b'),
        ],
    )
    client.client_vm.PushDataFile.assert_called_once_with(
        'edw/common/clients/python/edw_python_driver_lib.py'
    )

  def testPreparePythonVenvQuotesShellMetacharacters(self):
    class TestClientInterface(edw_client_interface.EdwClientInterface):
      pass

    client = TestClientInterface()
    client.client_vm = mock.MagicMock()
    client._PreparePythonVenv(
        ['pkg>=1.0', 'snowflake-connector-python[pandas]']
    )

    self.assertEqual(
        client.client_vm.RemoteCommand.call_args_list[-1],
        mock.call(
            "source .venv/bin/activate && pip install 'pkg>=1.0'"
            " 'snowflake-connector-python[pandas]'"
        ),
    )

  def testPreparePythonVenvRejectsInvalidPackageSpecifiers(self):
    class TestClientInterface(edw_client_interface.EdwClientInterface):
      pass

    client = TestClientInterface()
    client.client_vm = mock.MagicMock()
    for invalid_packages in ([''], ['-e', 'pkg-a']):
      with self.subTest(invalid_packages=invalid_packages):
        with self.assertRaises(ValueError):
          client._PreparePythonVenv(invalid_packages)
    client.client_vm.Install.assert_not_called()


if __name__ == '__main__':
  unittest.main()
