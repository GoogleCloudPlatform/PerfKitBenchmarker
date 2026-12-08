"""Tests for dbp_service."""

import os
import unittest
from unittest import mock
from xml.etree import ElementTree

from absl.testing import flagsaver
from absl.testing import parameterized
from packaging import version
from perfkitbenchmarker import errors
from perfkitbenchmarker import virtual_machine
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.linux_packages import hadoop
from tests import pkb_common_test_case
import requests_mock

HADOOP_VERSION_LIST = """\
<!DOCTYPE HTML PUBLIC "-//W3C//DTD HTML 3.2 Final//EN">
<html>
 <head>
  <title>Index of /hadoop/common</title>
 </head>
 <body>
<h1>Index of /hadoop/common</h1>
<pre><img src="/icons/blank.gif" alt="Icon "> <a href="?C=N;O=D">Name</a>                            <a href="?C=M;O=A">Last modified</a>      <a href="?C=S;O=A">Size</a>  <a href="?C=D;O=A">Description</a><hr><img src="/icons/back.gif" alt="[PARENTDIR]"> <a href="/hadoop/common/">Parent Directory</a>                                     -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="hadoop-2.10.2/">hadoop-2.10.2/</a>          2022-06-17 11:13    -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="hadoop-3.2.4/">hadoop-3.2.4/</a>           2022-06-17 11:12    -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="hadoop-3.3.5/">hadoop-3.3.5/</a>           2022-06-17 11:12    -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="hadoop-3.3.6/">hadoop-3.3.6/</a>           2022-07-15 14:43    -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="hadoop-3.4.0/">hadoop-3.4.0/</a>           2024-03-15 14:43    -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="hadoop-3.4.1/">hadoop-3.4.1/</a>           2024-10-15 14:43    -
<img src="/icons/unknown.gif" alt="[   ]"> <a href="KEYS">KEYS</a>                    2022-06-15 08:08  102K
<hr></pre>
</body></html>
"""


class HadoopVersionsTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    hadoop.HadoopVersion.cache_clear()

  @requests_mock.Mocker()
  def testDefaultHadoopVersion(self, mock_requests):
    mock_requests.get(
        'https://dlcdn.apache.org/hadoop/common',
        text=HADOOP_VERSION_LIST,
    )
    for _ in range(5):
      observed = hadoop.HadoopVersion()
      self.assertEqual(version.Version('3.4.1'), observed)
    # test caching
    self.assertEqual(1, mock_requests.call_count)

  @requests_mock.Mocker()
  def testHadoopVersionConnectionError(self, mock_requests):
    mock_requests.get(
        'https://dlcdn.apache.org/hadoop/common', status_code=404
    )
    with self.assertRaisesRegex(
        errors.Setup.MissingExecutableError,
        'Could not load https://dlcdn.apache.org/hadoop/common',
    ):
      hadoop.HadoopVersion()

  @requests_mock.Mocker()
  def testHadoopVersionParsingError(self, mock_requests):
    mock_requests.get(
        'https://dlcdn.apache.org/hadoop/common',
        text='<html><body><a href="foo">bar</a></body></html>',
    )
    with self.assertRaisesRegex(
        errors.Setup.MissingExecutableError,
        'Could not find valid hadoop versions at '
        'https://dlcdn.apache.org/hadoop/common',
    ):
      hadoop.HadoopVersion()

  @requests_mock.Mocker()
  @flagsaver.flagsaver(hadoop_version='4.2.0')
  def testHadoopVersionProvider(self, mock_requests):
    observed = hadoop.HadoopVersion()
    self.assertFalse(mock_requests.called)
    self.assertEqual(version.Version('4.2.0'), observed)

  @requests_mock.Mocker()
  @flagsaver.flagsaver(
      hadoop_version='', hadoop_bin_url='http://my/hadooop-4.2.0.tar.gz'
  )
  def testHadoopVersionUrlOverride(self, mock_requests):
    observed = hadoop.HadoopVersion()
    self.assertFalse(mock_requests.called)
    self.assertEqual(version.Version('4.2.0'), observed)

  @requests_mock.Mocker()
  @flagsaver.flagsaver(hadoop_version='3.3')
  def testHadoopVersionPrefix(self, mock_requests):
    mock_requests.get(
        'https://dlcdn.apache.org/hadoop/common', text=HADOOP_VERSION_LIST
    )
    for _ in range(5):
      observed = hadoop.HadoopVersion()
      self.assertEqual(version.Version('3.3.6'), observed)
    self.assertEqual(1, mock_requests.call_count)

  @requests_mock.Mocker()
  @flagsaver.flagsaver(hadoop_version='3.9')
  def testHadoopVersionPrefixNotFound(self, mock_requests):
    mock_requests.get(
        'https://dlcdn.apache.org/hadoop/common', text=HADOOP_VERSION_LIST
    )
    with self.assertRaisesRegex(
        errors.Setup.MissingExecutableError,
        'Could not find valid hadoop versions at '
        'https://dlcdn.apache.org/hadoop/common',
    ):
      hadoop.HadoopVersion()


HADOOP_PROJECT_POM = """\
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <properties>
    <!-- <aws-java-sdk-v2.version>0.0.0</aws-java-sdk-v2.version> -->
    <aws-java-sdk-v2.version>2.35.4</aws-java-sdk-v2.version>
  </properties>
</project>
"""


class InstallAwsSdkBundleTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    hadoop.HadoopVersion.cache_clear()
    hadoop._AwsSdkBundleVersion.cache_clear()
    self.vm = mock.create_autospec(
        virtual_machine.BaseVirtualMachine, instance=True, spec_set=True
    )

  @parameterized.named_parameters(
      dict(testcase_name='3_4_2', hadoop_version='3.4.2'),
      dict(testcase_name='3_3_6', hadoop_version='3.3.6'),
  )
  def testSkipsPreLeanHadoopVersions(self, hadoop_version):
    with (
        flagsaver.flagsaver(hadoop_version=hadoop_version),
        requests_mock.Mocker() as mock_requests,
    ):
      hadoop.InstallAwsSdkBundle(self.vm)
      self.assertFalse(mock_requests.called)
      self.vm.RemoteCommand.assert_not_called()

  @parameterized.named_parameters(
      dict(testcase_name='3_4_3', hadoop_version='3.4.3'),
      dict(testcase_name='3_5_0', hadoop_version='3.5.0'),
  )
  def testInstallsMatchingAwsSdkBundle(self, hadoop_version):
    pom_url = (
        'https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-project/'
        f'{hadoop_version}/hadoop-project-{hadoop_version}.pom'
    )
    with (
        flagsaver.flagsaver(hadoop_version=hadoop_version),
        requests_mock.Mocker() as mock_requests,
    ):
      mock_requests.get(pom_url, text=HADOOP_PROJECT_POM)
      hadoop.InstallAwsSdkBundle(self.vm)
      hadoop.InstallAwsSdkBundle(self.vm)
      self.assertEqual(mock_requests.call_count, 1)
      expected_cmd = (
          'cd /opt/pkb/hadoop/share/hadoop/common/lib && '
          'curl -fsSL -O '
          'https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/'
          '2.35.4/bundle-2.35.4.jar'
      )
      self.vm.RemoteCommand.assert_has_calls([
          mock.call(expected_cmd),
          mock.call(expected_cmd),
      ])

  @requests_mock.Mocker()
  @flagsaver.flagsaver(hadoop_version='3.4.3')
  def testAwsSdkBundlePomConnectionError(self, mock_requests):
    pom_url = (
        'https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-project/'
        '3.4.3/hadoop-project-3.4.3.pom'
    )
    mock_requests.get(pom_url, status_code=404)
    with self.assertRaisesRegex(
        errors.Setup.MissingExecutableError,
        'Could not load ' + pom_url,
    ):
      hadoop.InstallAwsSdkBundle(self.vm)
    self.vm.RemoteCommand.assert_not_called()

  @requests_mock.Mocker()
  @flagsaver.flagsaver(hadoop_version='3.4.3')
  def testAwsSdkBundlePomParseError(self, mock_requests):
    pom_url = (
        'https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-project/'
        '3.4.3/hadoop-project-3.4.3.pom'
    )
    mock_requests.get(pom_url, text='<project><unclosed>')
    with self.assertRaisesRegex(
        errors.Setup.MissingExecutableError,
        'Could not parse POM at ' + pom_url,
    ):
      hadoop.InstallAwsSdkBundle(self.vm)
    self.vm.RemoteCommand.assert_not_called()

  @requests_mock.Mocker()
  @flagsaver.flagsaver(hadoop_version='3.4.3')
  def testAwsSdkBundleMissingPropertyError(self, mock_requests):
    pom_url = (
        'https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-project/'
        '3.4.3/hadoop-project-3.4.3.pom'
    )
    mock_requests.get(
        pom_url,
        text=(
            '<project xmlns="http://maven.apache.org/POM/4.0.0">'
            '<properties/></project>'
        ),
    )
    with self.assertRaisesRegex(
        errors.Setup.MissingExecutableError,
        'Could not find aws-java-sdk-v2.version in ' + pom_url,
    ):
      hadoop.InstallAwsSdkBundle(self.vm)
    self.vm.RemoteCommand.assert_not_called()


def _ParseXmlProperties(xml_text: str) -> dict[str, str]:
  root = ElementTree.fromstring(xml_text)
  return {
      prop.findtext('name', ''): prop.findtext('value', '')
      for prop in root.findall('property')
  }


class HadoopConfigRenderTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    hadoop.HadoopVersion.cache_clear()
    self.rendered: dict[str, str] = {}
    self.vm = mock.create_autospec(
        virtual_machine.BaseVirtualMachine, instance=True
    )
    self.vm.internal_ip = '10.0.0.1'
    self.vm.user_name = 'pkb'
    self.vm.total_memory_kb = 64 * 1024 * 1024
    self.vm.scratch_disks = []
    self.vm.NumCpusForBenchmark.return_value = 16
    self.vm.RenderTemplate.side_effect = self._CaptureRenderTemplate

  def _CaptureRenderTemplate(self, template_path, remote_path, context):
    self.rendered[os.path.basename(remote_path)] = (
        vm_util.ReadAndRenderJinja2Template(template_path, **context)
    )

  @flagsaver.flagsaver(hadoop_version='3.4.3')
  def testDefaultConfigPreservesBackwardCompatibility(self):
    hadoop._RenderConfig(self.vm, self.vm, [self.vm])

    yarn_props = _ParseXmlProperties(self.rendered['yarn-site.xml'])
    # Homogeneous (single 64 GiB, 16 vCPU VM): 64 GiB * 0.9 = 58982 MiB;
    # usable = 58982 - 1024 = 57958 MiB.
    self.assertEqual(
        yarn_props['yarn.nodemanager.resource.memory-mb'], '58982'
    )
    self.assertEqual(
        yarn_props['yarn.scheduler.maximum-allocation-mb'], '58982'
    )

    mapred_props = _ParseXmlProperties(self.rendered['mapred-site.xml'])
    # 57958 // 24 maps = 2414 MiB; 57958 // 21 reduces = 2759 MiB.
    self.assertEqual(mapred_props['mapreduce.map.memory.mb'], '2414')
    self.assertEqual(mapred_props['mapreduce.reduce.memory.mb'], '2759')
    self.assertEqual(
        mapred_props['mapreduce.job.reduce.slowstart.completedmaps'], '0.95'
    )
    for unset_prop in (
        'mapreduce.task.io.sort.mb',
        'mapreduce.task.io.sort.factor',
        'mapreduce.reduce.shuffle.parallelcopies',
        'mapreduce.map.output.compress',
        'mapreduce.map.output.compress.codec',
    ):
      self.assertNotIn(unset_prop, mapred_props)

    hdfs_props = _ParseXmlProperties(self.rendered['hdfs-site.xml'])
    self.assertNotIn('dfs.datanode.max.transfer.threads', hdfs_props)
    self.assertNotIn('dfs.namenode.handler.count', hdfs_props)

    core_props = _ParseXmlProperties(self.rendered['core-site.xml'])
    self.assertNotIn('io.file.buffer.size', core_props)

    self.assertNotIn('HDFS_DATANODE_OPTS', self.rendered['hadoop-env.sh'])
    self.assertEqual(hadoop.GetHadoopData(), {})

  @flagsaver.flagsaver(
      hadoop_version='3.4.3',
      hadoop_mapreduce_reduce_slowstart_completedmaps=0.05,
      hadoop_mapreduce_task_io_sort_mb=512,
      hadoop_mapreduce_task_io_sort_factor=100,
      hadoop_mapreduce_reduce_shuffle_parallelcopies=16,
      hadoop_mapreduce_map_output_compress=True,
      hadoop_mapreduce_map_output_compress_codec=(
          'org.apache.hadoop.io.compress.Lz4Codec'
      ),
      hadoop_io_file_buffer_size=131072,
      hadoop_hdfs_datanode_max_transfer_threads=8192,
      hadoop_hdfs_namenode_handler_count=64,
      hadoop_datanode_opts='-Xmx8g',
  )
  def testTunablesRenderAcrossAllHadoopConfigFiles(self):
    hadoop._RenderConfig(self.vm, self.vm, [self.vm])

    mapred_props = _ParseXmlProperties(self.rendered['mapred-site.xml'])
    self.assertContainsSubset(
        {
            'mapreduce.job.reduce.slowstart.completedmaps': '0.05',
            'mapreduce.task.io.sort.mb': '512',
            'mapreduce.task.io.sort.factor': '100',
            'mapreduce.reduce.shuffle.parallelcopies': '16',
            'mapreduce.map.output.compress': 'true',
            'mapreduce.map.output.compress.codec': (
                'org.apache.hadoop.io.compress.Lz4Codec'
            ),
        },
        mapred_props,
    )

    hdfs_props = _ParseXmlProperties(self.rendered['hdfs-site.xml'])
    self.assertContainsSubset(
        {
            'dfs.datanode.max.transfer.threads': '8192',
            'dfs.namenode.handler.count': '64',
        },
        hdfs_props,
    )

    core_props = _ParseXmlProperties(self.rendered['core-site.xml'])
    self.assertEqual(core_props['io.file.buffer.size'], '131072')

    self.assertIn(
        'export HDFS_DATANODE_OPTS="-Xmx8g $HDFS_DATANODE_OPTS"',
        self.rendered['hadoop-env.sh'],
    )
    self.assertEqual(
        hadoop.GetHadoopData(),
        {
            'hadoop_datanode_opts': '-Xmx8g',
            'hadoop_mapreduce_reduce_slowstart_completedmaps': 0.05,
            'hadoop_mapreduce_task_io_sort_mb': 512,
            'hadoop_mapreduce_task_io_sort_factor': 100,
            'hadoop_mapreduce_reduce_shuffle_parallelcopies': 16,
            'hadoop_mapreduce_map_output_compress': True,
            'hadoop_mapreduce_map_output_compress_codec': (
                'org.apache.hadoop.io.compress.Lz4Codec'
            ),
            'hadoop_io_file_buffer_size': 131072,
            'hadoop_hdfs_datanode_max_transfer_threads': 8192,
            'hadoop_hdfs_namenode_handler_count': 64,
        },
    )

  @flagsaver.flagsaver(
      hadoop_version='3.4.3',
      hadoop_mapreduce_map_output_compress=False,
  )
  def testMapOutputCompressFalseRendersLowercaseBoolean(self):
    hadoop._RenderConfig(self.vm, self.vm, [self.vm])

    mapred_props = _ParseXmlProperties(self.rendered['mapred-site.xml'])
    self.assertEqual(mapred_props['mapreduce.map.output.compress'], 'false')
    self.assertEqual(
        hadoop.GetHadoopData(), {'hadoop_mapreduce_map_output_compress': False}
    )

  @flagsaver.flagsaver(
      hadoop_version='3.4.3',
      hadoop_mapreduce_reduce_slowstart_completedmaps=0.0,
      hadoop_mapreduce_map_output_compress_codec='',
      hadoop_datanode_opts='',
  )
  def testFalsyAndEmptyTunablesEdgeCases(self):
    hadoop._RenderConfig(self.vm, self.vm, [self.vm])

    mapred_props = _ParseXmlProperties(self.rendered['mapred-site.xml'])
    self.assertEqual(
        mapred_props['mapreduce.job.reduce.slowstart.completedmaps'], '0.0'
    )
    self.assertNotIn('mapreduce.map.output.compress.codec', mapred_props)
    self.assertNotIn('HDFS_DATANODE_OPTS', self.rendered['hadoop-env.sh'])
    self.assertEqual(
        hadoop.GetHadoopData(),
        {
            'hadoop_mapreduce_reduce_slowstart_completedmaps': 0.0,
            'hadoop_mapreduce_map_output_compress_codec': '',
        },
    )

  def testTaskIoSortMbUpperBoundRejects2048(self):
    with self.assertRaises(hadoop.flags.IllegalFlagValueError):
      hadoop.FLAGS.hadoop_mapreduce_task_io_sort_mb = 2048

  @flagsaver.flagsaver(hadoop_version='3.4.3')
  def testHeterogeneousMasterUsesWorkerMemoryForYarnAndMapred(self):
    master = mock.create_autospec(
        virtual_machine.BaseVirtualMachine, instance=True
    )
    master.internal_ip = '10.0.0.10'
    master.user_name = 'pkb'
    master.total_memory_kb = 16 * 1024 * 1024  # 16 GiB master
    master.scratch_disks = []
    master.RenderTemplate.side_effect = self._CaptureRenderTemplate

    worker = mock.create_autospec(
        virtual_machine.BaseVirtualMachine, instance=True
    )
    worker.internal_ip = '10.0.0.11'
    worker.user_name = 'pkb'
    worker.total_memory_kb = 128 * 1024 * 1024  # 128 GiB worker
    worker.NumCpusForBenchmark.return_value = 16

    hadoop._RenderConfig(master, master, [worker])

    yarn_props = _ParseXmlProperties(self.rendered['yarn-site.xml'])
    # 128 GiB * 0.9 = 117964 MiB; usable = 117964 - 1024 = 116940 MiB.
    self.assertEqual(
        yarn_props['yarn.nodemanager.resource.memory-mb'], '117964'
    )
    self.assertEqual(
        yarn_props['yarn.scheduler.maximum-allocation-mb'], '117964'
    )
    mapred_props = _ParseXmlProperties(self.rendered['mapred-site.xml'])
    # 116940 // 24 maps = 4872 MiB; 116940 // 21 reduces = 5568 MiB.
    self.assertEqual(mapred_props['mapreduce.map.memory.mb'], '4872')
    self.assertEqual(mapred_props['mapreduce.reduce.memory.mb'], '5568')


if __name__ == '__main__':
  unittest.main()
