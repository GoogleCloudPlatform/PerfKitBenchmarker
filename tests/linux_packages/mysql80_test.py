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

"""Tests for mysql80 configuration generation."""

import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from absl.testing import parameterized
import jinja2
from perfkitbenchmarker import linux_virtual_machine
from perfkitbenchmarker.linux_packages import mysql80
from tests import pkb_common_test_case


def _RenderCapturedTemplate(vm: mock.Mock) -> str:
  vm.RenderTemplate.assert_called_once()
  template_path, _, context = vm.RenderTemplate.call_args.args
  with open(template_path) as fp:
    return jinja2.Template(fp.read(), undefined=jinja2.StrictUndefined).render(
        context
    )


class Mysql80Test(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    self.vm = mock.create_autospec(
        linux_virtual_machine.BaseLinuxVirtualMachine, instance=True
    )
    self.vm.OS_TYPE = 'ubuntu2404'
    self.vm.GetScratchDir.return_value = '/var/lib/mysql'

  def testWriteMysqlConfigurationDefaults(self):
    mysql80.WriteMysqlConfiguration(self.vm, '100G', 1, 'mysql/ha.cnf.j2')

    rendered = _RenderCapturedTemplate(self.vm)
    self.assertIn('max_connections         = 4100', rendered)
    self.assertIn('innodb_buffer_pool_size          = 100G', rendered)
    self.assertIn('innodb_buffer_pool_instances     = 16', rendered)
    self.assertIn('innodb_redo_log_capacity         = 16G', rendered)
    self.assertIn('innodb_numa_interleave           = 1', rendered)

  @flagsaver.flagsaver(
      mysql_innodb_buffer_pool_instances=64,
      mysql_innodb_redo_log_capacity='32G',
      mysql_innodb_numa_interleave=False,
      mysql_max_connections=5000,
  )
  def testWriteMysqlConfigurationOverrides(self):
    mysql80.WriteMysqlConfiguration(self.vm, '400G', 2, 'mysql/ha.cnf.j2')

    rendered = _RenderCapturedTemplate(self.vm)
    self.assertIn('max_connections         = 5000', rendered)
    self.assertIn('innodb_buffer_pool_size          = 400G', rendered)
    self.assertIn('innodb_buffer_pool_instances     = 64', rendered)
    self.assertIn('innodb_redo_log_capacity         = 32G', rendered)
    self.assertIn('innodb_numa_interleave           = 0', rendered)

  @parameterized.named_parameters(
      ('redo_gb_suffix', 'mysql_innodb_redo_log_capacity', '32GB'),
      ('redo_non_numeric', 'mysql_innodb_redo_log_capacity', 'abc'),
      ('bp_instances_zero', 'mysql_innodb_buffer_pool_instances', 0),
      ('bp_instances_too_high', 'mysql_innodb_buffer_pool_instances', 65),
      ('max_connections_zero', 'mysql_max_connections', 0),
  )
  def testInvalidFlagValuesRejected(self, flag_name: str, value: object):
    with self.assertRaises(flags.IllegalFlagValueError):
      with flagsaver.flagsaver(**{flag_name: value}):
        pass


if __name__ == '__main__':
  unittest.main()
