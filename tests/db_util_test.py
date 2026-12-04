# Copyright 2023 PerfKitBenchmarker Authors. All rights reserved.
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
"""Tests for perfkitbenchmarker db_util."""

import string
import unittest

from perfkitbenchmarker import db_util


class DbUtilTest(unittest.TestCase):
  """implements unit tests for db_util.py."""

  def testGenerateRandomDbPassword(self):
    """validates GenerateRandomDbPassword as per upstream requirements.

    The source doc
    https://learn.microsoft.com/en-us/sql/relational-databases/security/password-policy?view=sql-server-ver15.
    requires 3 out 4 of [lower, upper, digits, symbols].  This implementation
    generates [lower, upper, digits] only.
    """
    # Try 1000 random passwords.
    allowed_chars = set(string.ascii_letters + string.digits + '-')
    passwords = set()
    for _ in range(1000):
      password = db_util.GenerateRandomDbPassword()
      passwords.add(password)
      self.assertEqual(
          len(password),
          26,
          f'password {password} has unexpected length',
      )
      self.assertIn(
          password[0],
          string.ascii_letters,
          f'password {password} must start with a letter',
      )
      self.assertLessEqual(
          set(password),
          allowed_chars,
          f'password {password} must contain only ASCII alphanumerics and "-"',
      )
      self.assertIn(
          '-',
          password,
          f'password {password} must have a "-" symbol',
      )
      self.assertTrue(
          set(password) & set(string.ascii_uppercase),
          f'password {password} must have at least one uppercase letter',
      )
      self.assertTrue(
          set(password) & set(string.ascii_lowercase),
          f'password {password} must have at least one lowercase letter',
      )
      self.assertTrue(
          set(password) & set(string.digits),
          f'password {password} must have at least one digit',
      )
    self.assertEqual(len(passwords), 1000)


if __name__ == '__main__':
  unittest.main()
