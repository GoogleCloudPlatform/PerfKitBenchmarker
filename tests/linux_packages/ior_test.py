"""Tests for the error raised on unparseable IOR output."""

from absl.testing import absltest
from perfkitbenchmarker import errors
from perfkitbenchmarker.linux_packages import ior
from tests import pkb_common_test_case


class IorErrorMessageTest(pkb_common_test_case.PkbCommonTestCase):

  def testErrorIncludesOutput(self):
    with self.assertRaisesRegex(errors.Benchmarks.RunError, 'garbage output'):
      ior.ParseIORResults('garbage output')


if __name__ == '__main__':
  absltest.main()
