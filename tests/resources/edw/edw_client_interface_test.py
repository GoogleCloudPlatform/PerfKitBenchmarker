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

import unittest

from perfkitbenchmarker import errors
from perfkitbenchmarker.resources.edw import edw_client_interface
from tests import pkb_common_test_case


class EdwClientInterfaceTest(pkb_common_test_case.PkbCommonTestCase):

  def testTryExecuteQueryCatchesRemoteCommandError(self) -> None:
    class TestClientInterface(edw_client_interface.EdwClientInterface):

      def ExecuteQuery(self, query_name: str, print_results: bool = False):
        raise errors.VirtualMachine.RemoteCommandError(
            'Syntax error in AI generated SQL'
        )

    client = TestClientInterface()
    execution_time, details = client.TryExecuteQuery('test_query')
    self.assertEqual(execution_time, -1.0)
    self.assertEqual(details, {})

  def testTryExecuteQueryRaisesOtherExceptions(self) -> None:
    class TestClientInterface(edw_client_interface.EdwClientInterface):

      def ExecuteQuery(self, query_name: str, print_results: bool = False):
        raise RuntimeError('Unexpected failure')

    client = TestClientInterface()
    with self.assertRaises(RuntimeError):
      client.TryExecuteQuery('test_query')


if __name__ == '__main__':
  unittest.main()
