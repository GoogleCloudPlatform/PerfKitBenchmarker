import datetime
import inspect
import unittest
from unittest import mock

from absl import flags
from absl.testing import flagsaver
from google.cloud import monitoring_v3
from google.cloud.monitoring_v3 import types
from perfkitbenchmarker import errors
from perfkitbenchmarker import relational_db
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.providers.gcp import gcp_alloy_db
from perfkitbenchmarker.providers.gcp import util
from tests import pkb_common_test_case
import requests

FLAGS = flags.FLAGS


class GcpAlloyDbTest(pkb_common_test_case.PkbCommonTestCase):

  def setUp(self):
    super().setUp()
    FLAGS.run_uri = 'test_run'
    test_spec = inspect.cleandoc("""
    sysbench:
      relational_db:
        engine: alloydb-postgresql
        engine_version: '15'
        db_spec:
          GCP:
            machine_type: n1-standard-4
            zone: us-central1-c
        db_disk_spec:
          GCP:
            disk_size: 50
      vm_groups:
        default:
          vm_spec:
            GCP:
              machine_type: n1-standard-4
              zone: us-central1-c
    """)
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_string=test_spec, benchmark_name='sysbench'
    )
    spec.ConstructRelationalDb()
    self.db = spec.relational_db

    # Mock client_vm for network resource name
    self.db.client_vm = mock.Mock()  # pyrefly: ignore[missing-attribute]
    self.db.client_vm.network.network_resource.name = 'network_name'  # pyrefly: ignore[missing-attribute]

    # Default to no read replicas
    self.enter_context(flagsaver.flagsaver(alloydb_read_pool_node_count=0))

    self.mock_cmd = mock.Mock()
    self.mock_get_cmd = self.enter_context(
        mock.patch.object(
            gcp_alloy_db.GCPAlloyRelationalDb,
            '_GetAlloyDbCommand',
            return_value=self.mock_cmd,
        )
    )

  def testCollectMetrics(self):
    self.db.project = 'test_project'  # pyrefly: ignore[missing-attribute]

    mock_response = types.ListTimeSeriesResponse(
        time_series=[{
            'metric': {'type': 'alloydb.googleapis.com/cluster/storage/usage'},
            'points': [
                {
                    'interval': {
                        'start_time': {'seconds': 1764103200, 'nanos': 0},
                        'end_time': {'seconds': 1764103200, 'nanos': 0},
                    },
                    'value': {'int64_value': 2 * 1024**3},
                },
                {
                    'interval': {
                        'start_time': {'seconds': 1764103260, 'nanos': 0},
                        'end_time': {'seconds': 1764103260, 'nanos': 0},
                    },
                    'value': {'int64_value': 4 * 1024**3},
                },
            ],
        }]
    )
    mock_client = mock.MagicMock()
    mock_client.list_time_series.return_value = mock_response.time_series
    self.enter_context(
        mock.patch.object(
            monitoring_v3,
            'MetricServiceClient',
            return_value=mock_client,
        )
    )

    start_time = datetime.datetime(2025, 11, 26, 10, 0, 0)
    end_time = datetime.datetime(2025, 11, 26, 10, 1, 0)
    samples = self.db.CollectMetrics(start_time, end_time)  # pyrefly: ignore[missing-attribute]

    size_avg = next(s for s in samples if s.metric == 'disk_bytes_used_average')
    size_min = next(s for s in samples if s.metric == 'disk_bytes_used_min')
    size_max = next(s for s in samples if s.metric == 'disk_bytes_used_max')

    self.assertIsInstance(self.db, gcp_alloy_db.GCPAlloyRelationalDb)
    self.assertEqual(size_avg.value, 3.0)
    self.assertEqual(size_avg.unit, 'GB')
    self.assertEqual(size_min.value, 2.0)
    self.assertEqual(size_max.value, 4.0)

  def testCreateSuccess(self):
    # Cluster create, Instance create, Instance describe
    self.mock_cmd.Issue.side_effect = [
        ('', '', 0),
        ('', '', 0),
        ('{"ipAddress": "1.1.1.1"}', '', 0),
    ]

    self.db._Create()  # pyrefly: ignore[missing-attribute]

    self.assertEqual(self.db.endpoint, '1.1.1.1')  # pyrefly: ignore[missing-attribute]

  def testCreateInternalError(self):
    # Fail on first command (cluster create)
    self.mock_cmd.Issue.side_effect = [
        ('', 'an internal error has occurred', 1)
    ]

    with self.assertRaisesRegex(
        errors.Resource.RetryableCreationError,
        'Creation failed due to internal error',
    ):
      self.db._Create()  # pyrefly: ignore[missing-attribute]

  def testCreateInsufficientCapacity(self):
    # Fail on first command (cluster create)
    self.mock_cmd.Issue.side_effect = [(
        '',
        'does not have enough resources available to fulfill the request.',
        1,
    )]

    with self.assertRaisesRegex(
        errors.Benchmarks.InsufficientCapacityCloudFailure,
        'Creation failed due to not enough resources',
    ):
      self.db._Create()  # pyrefly: ignore[missing-attribute]

  def testCreateAlreadyExists(self):
    # Cluster exists, Instance exists, Instance describe success
    self.mock_cmd.Issue.side_effect = [
        ('', 'already exists', 1),
        ('', 'already exists', 1),
        ('{"ipAddress": "1.1.1.1"}', '', 0),
    ]

    self.db._Create()  # pyrefly: ignore[missing-attribute]

    self.assertEqual(self.db.endpoint, '1.1.1.1')  # pyrefly: ignore[missing-attribute]

  def testCreateOtherError(self):
    # Fail on first command
    self.mock_cmd.Issue.side_effect = [('', 'unknown error', 1)]

    with self.assertRaisesRegex(
        errors.VmUtil.IssueCommandError,
        'Command failed',
    ):
      self.db._Create()  # pyrefly: ignore[missing-attribute]

  def testUpdateAlloyDBFlagsEnabledNoOtherFlags(self):
    self.mock_cmd.Issue.return_value = ('', '', 0)
    self.db.enable_columnar_engine = True  # pyrefly: ignore[missing-attribute]

    self.db.UpdateAlloyDBFlags()  # pyrefly: ignore[missing-attribute]

    # Assert _GetAlloyDbCommand was called with expected arguments
    self.mock_get_cmd.assert_called_once()
    cmd_args = self.mock_get_cmd.call_args[0][0]
    with self.subTest(msg='Command structure'):
      self.assertIn('instances', cmd_args)
      self.assertIn('update', cmd_args)

    # Find the --database-flags argument
    db_flags_arg = next(
        arg for arg in cmd_args if arg.startswith('--database-flags=')
    )
    with self.subTest(msg='google_columnar_engine.enabled'):
      self.assertIn('google_columnar_engine.enabled=on', db_flags_arg)
    with self.subTest(msg='google_columnar_engine.memory_size_in_mb'):
      self.assertNotIn(
          'google_columnar_engine.memory_size_in_mb=', db_flags_arg
      )
    with self.subTest(msg='google_columnar_engine.enable_auto_columnarization'):
      self.assertNotIn(
          'google_columnar_engine.enable_auto_columnarization=', db_flags_arg
      )
    with self.subTest(
        msg='google_columnar_engine.enable_columnar_recommendation'
    ):
      self.assertNotIn(
          'google_columnar_engine.enable_columnar_recommendation=',
          db_flags_arg,
      )
    with self.subTest(msg='google_columnar_engine.enable_index_caching'):
      self.assertNotIn(
          'google_columnar_engine.enable_index_caching=', db_flags_arg
      )
    with self.subTest(msg='google_columnar_engine.relations'):
      self.assertNotIn('google_columnar_engine.relations=', db_flags_arg)

  def testUpdateAlloyDBFlagsEnabledAllFlagsEnabled(self):
    self.mock_cmd.Issue.return_value = ('', '', 0)
    self.db.enable_columnar_engine = True  # pyrefly: ignore[missing-attribute]

    self.db.UpdateAlloyDBFlags(  # pyrefly: ignore[missing-attribute]
        columnar_engine_size=1024,
        enable_columnar_recommendation=True,
        enable_auto_columnarization=True,
        enable_index_caching=True,
        relation='relation_name',
    )

    # Assert _GetAlloyDbCommand was called with expected arguments
    self.mock_get_cmd.assert_called_once()
    cmd_args = self.mock_get_cmd.call_args[0][0]
    with self.subTest(msg='Command structure'):
      self.assertIn('instances', cmd_args)
      self.assertIn('update', cmd_args)

    # Find the --database-flags argument
    db_flags_arg = next(
        arg for arg in cmd_args if arg.startswith('--database-flags=')
    )
    with self.subTest(msg='google_columnar_engine.enabled'):
      self.assertIn('google_columnar_engine.enabled=on', db_flags_arg)
    with self.subTest(msg='google_columnar_engine.memory_size_in_mb'):
      self.assertIn(
          'google_columnar_engine.memory_size_in_mb=1024', db_flags_arg
      )
    with self.subTest(msg='google_columnar_engine.enable_auto_columnarization'):
      self.assertIn(
          'google_columnar_engine.enable_auto_columnarization=on', db_flags_arg
      )
    with self.subTest(
        msg='google_columnar_engine.enable_columnar_recommendation'
    ):
      self.assertIn(
          'google_columnar_engine.enable_columnar_recommendation=on',
          db_flags_arg,
      )
    with self.subTest(msg='google_columnar_engine.enable_index_caching'):
      self.assertIn(
          'google_columnar_engine.enable_index_caching=on', db_flags_arg
      )
    with self.subTest(msg='google_columnar_engine.relations'):
      self.assertIn(
          'google_columnar_engine.relations=relation_name', db_flags_arg
      )

  def testUpdateAlloyDBFlagsEnabledAllFlagsDisabled(self):
    self.mock_cmd.Issue.return_value = ('', '', 0)
    self.db.enable_columnar_engine = True  # pyrefly: ignore[missing-attribute]

    self.db.UpdateAlloyDBFlags(  # pyrefly: ignore[missing-attribute]
        columnar_engine_size=None,
        enable_columnar_recommendation=False,
        enable_auto_columnarization=False,
        enable_index_caching=False,
        relation=None,
    )

    # Assert _GetAlloyDbCommand was called with expected arguments
    self.mock_get_cmd.assert_called_once()
    cmd_args = self.mock_get_cmd.call_args[0][0]
    with self.subTest(msg='Command structure'):
      self.assertIn('instances', cmd_args)
      self.assertIn('update', cmd_args)

    # Find the --database-flags argument
    db_flags_arg = next(
        arg for arg in cmd_args if arg.startswith('--database-flags=')
    )
    with self.subTest(msg='google_columnar_engine.enabled'):
      self.assertIn('google_columnar_engine.enabled=on', db_flags_arg)
    with self.subTest(msg='google_columnar_engine.memory_size_in_mb'):
      self.assertNotIn(
          'google_columnar_engine.memory_size_in_mb=', db_flags_arg
      )
    with self.subTest(msg='google_columnar_engine.enable_auto_columnarization'):
      self.assertIn(
          'google_columnar_engine.enable_auto_columnarization=off', db_flags_arg
      )
    with self.subTest(
        msg='google_columnar_engine.enable_columnar_recommendation'
    ):
      self.assertIn(
          'google_columnar_engine.enable_columnar_recommendation=off',
          db_flags_arg,
      )
    with self.subTest(msg='google_columnar_engine.enable_index_caching'):
      self.assertIn(
          'google_columnar_engine.enable_index_caching=off', db_flags_arg
      )
    with self.subTest(msg='google_columnar_engine.relations'):
      self.assertNotIn('google_columnar_engine.relations=', db_flags_arg)

  def testUpdateAlloyDBFlagsDisabled(self):
    self.mock_cmd.Issue.return_value = ('', '', 0)
    self.db.enable_columnar_engine = False  # pyrefly: ignore[missing-attribute]

    self.db.UpdateAlloyDBFlags(  # pyrefly: ignore[missing-attribute]
        columnar_engine_size=1024,
        enable_columnar_recommendation=True,
        enable_auto_columnarization=True,
        enable_index_caching=True,
        relation='relation_name',
    )

    # Assert _GetAlloyDbCommand was not called as CE is disabled
    self.mock_get_cmd.assert_not_called()

  def testQueryPerfSnapReport(self):
    mock_query_tools = mock.Mock()
    mock_query_tools.IssueSqlCommand.side_effect = [
        ('1\n', ''),
        ('2\n', ''),
        ('Full report content\n', ''),
    ]
    with mock.patch.object(
        gcp_alloy_db.GCPAlloyRelationalDb,
        'client_vm_query_tools',
        new_callable=mock.PropertyMock,
        return_value=mock_query_tools,
    ):
      res1, _ = self.db.QueryPerfSnapReport()  # pyrefly: ignore[missing-attribute]
      self.assertIn('Start snapshot taken: 1', res1)

      res2, _ = self.db.QueryPerfSnapReport()  # pyrefly: ignore[missing-attribute]
      self.assertEqual(res2, 'Full report content\n')

      self.assertEqual(mock_query_tools.IssueSqlCommand.call_count, 3)
      mock_query_tools.IssueSqlCommand.assert_has_calls([
          mock.call('SELECT perfsnap.snap();', ignore_failure=True),
          mock.call('SELECT perfsnap.snap();', ignore_failure=True),
          mock.call('SELECT perfsnap.report(1, 2);', ignore_failure=True),
      ])

  def _CreateExpressDb(self, high_availability: bool = False):
    test_spec = inspect.cleandoc(f"""
    provision_relational_db:
      relational_db:
        engine: alloydb-postgresql
        engine_version: '18'
        high_availability: {str(high_availability).lower()}
        db_spec:
          GCP:
            machine_type: db-n1-standard-16
            zone: us-central1-f
        db_disk_spec:
          GCP:
            disk_size: 128
            disk_type: pd-ssd
      vm_groups:
        clients:
          vm_spec:
            GCP:
              machine_type: n1-standard-4
              zone: us-central1-f
    """)
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_string=test_spec, benchmark_name='provision_relational_db'
    )
    spec.ConstructRelationalDb()
    db = spec.relational_db
    db.client_vm = mock.Mock()  # pyrefly: ignore[missing-attribute]
    db.client_vm.network.network_resource.name = 'network_name'  # pyrefly: ignore[missing-attribute]
    return db

  def testExpressCreateSuccess(self):
    with flagsaver.flagsaver(alloydb_express_configuration=True):
      db = self._CreateExpressDb()
      self.mock_cmd.Issue.side_effect = [
          ('', '', 0),  # clusters create
          ('', '', 0),  # instances create
          (
              (
                  '{"networkInfo": {"publicDnsName":'
                  ' "abc.us-west1.alloydb.s.cloud.goog"}}'
              ),
              '',
              0,
          ),  # instances describe
      ]

      db._Create()  # pyrefly: ignore[missing-attribute]

      self.assertEqual(self.mock_get_cmd.call_count, 3)
      cluster_cmd = self.mock_get_cmd.call_args_list[0][0][0]
      instance_cmd = self.mock_get_cmd.call_args_list[1][0][0]

      self.assertIn('clusters', cluster_cmd)
      self.assertIn('create', cluster_cmd)
      self.assertIn('--enable-express', cluster_cmd)
      self.assertIn('--database-version=POSTGRES_18', cluster_cmd)
      self.assertFalse(any(arg.startswith('--network=') for arg in cluster_cmd))
      self.assertFalse(
          any(
              arg.startswith('--allocated-ip-range-name=')
              for arg in cluster_cmd
          )
      )
      self.assertNotIn('--enable-continuous-backup', cluster_cmd)
      self.assertNotIn('--no-enable-continuous-backup', cluster_cmd)

      self.assertIn('instances', instance_cmd)
      self.assertIn('create', instance_cmd)
      self.assertIn('--cpu-count=1', instance_cmd)
      self.assertIn('--instance-type=PRIMARY', instance_cmd)
      self.assertIn('--availability-type=ZONAL', instance_cmd)
      self.assertIn('--enable-public-dns', instance_cmd)
      self.assertNotIn('--async', instance_cmd)
      self.assertEqual(
          db.endpoint,  # pyrefly: ignore[missing-attribute]
          'abc.us-west1.alloydb.s.cloud.goog',
      )

  def testExpressCreateDependenciesSkipsPsa(self):
    with flagsaver.flagsaver(alloydb_express_configuration=True):
      db = self._CreateExpressDb()
      with mock.patch.object(
          util, 'SetupPrivateServicesAccess'
      ) as mock_setup_psa:
        db._CreateDependencies()  # pyrefly: ignore[missing-attribute]
        mock_setup_psa.assert_not_called()

  def testExpressResourceMetadata(self):
    with flagsaver.flagsaver(alloydb_express_configuration=True):
      db = self._CreateExpressDb()
      metadata = db.GetResourceMetadata()  # pyrefly: ignore[missing-attribute]

      self.assertEqual(db.spec.db_spec.machine_type, 'alloydb_express')  # pyrefly: ignore[missing-attribute]
      self.assertEqual(metadata['machine_type'], 'alloydb_express')
      self.assertTrue(metadata['alloydb_express_configuration'])

  def testExpressInvalidWithExplicitMachineType(self):
    FLAGS['db_machine_type'].parse('c4a-highmem-2-lssd')
    with flagsaver.flagsaver(alloydb_express_configuration=True):
      with self.assertRaisesRegex(
          errors.Config.InvalidValue,
          'Machine type cannot be specified',
      ):
        self._CreateExpressDb()

  def testExpressInvalidWithHighAvailability(self):
    with flagsaver.flagsaver(alloydb_express_configuration=True):
      with self.assertRaisesRegex(
          errors.Config.InvalidValue,
          'High availability is not supported',
      ):
        self._CreateExpressDb(high_availability=True)

  def testExpressInvalidWithReadPool(self):
    with flagsaver.flagsaver(
        alloydb_express_configuration=True, alloydb_read_pool_node_count=1
    ):
      with self.assertRaisesRegex(
          errors.Config.InvalidValue,
          'Read pool instances are not supported',
      ):
        self._CreateExpressDb()

  def testExpressInvalidWithBackupId(self):
    with flagsaver.as_parsed(
        alloydb_express_configuration='true', alloydb_backup_id='my-backup'
    ):
      with self.assertRaisesRegex(
          errors.Config.InvalidValue,
          'Restoring from backup is not supported',
      ):
        self._CreateExpressDb()

  def _CreateDbWithBackup(self, yaml_backup_id: str | None = None):
    backup_line = (
        f'    alloydb_backup_id: {yaml_backup_id!r}\n'
        if yaml_backup_id is not None
        else ''
    )
    test_spec = (
        'sysbench:\n'
        '  relational_db:\n'
        '    engine: alloydb-postgresql\n'
        "    engine_version: '17'\n"
        f'{backup_line}'
        '    db_spec:\n'
        '      GCP:\n'
        '        machine_type: c4a-highmem-64-lssd\n'
        '        zone: us-east4-a\n'
        '    db_disk_spec:\n'
        '      GCP:\n'
        '        disk_size: 50\n'
        '  vm_groups:\n'
        '    default:\n'
        '      vm_spec:\n'
        '        GCP:\n'
        '          machine_type: n1-standard-4\n'
        '          zone: us-east4-a\n'
    )
    spec = pkb_common_test_case.CreateBenchmarkSpecFromYaml(
        yaml_string=test_spec, benchmark_name='sysbench'
    )
    spec.ConstructRelationalDb()
    db = spec.relational_db
    db.client_vm = mock.Mock()  # pyrefly: ignore[missing-attribute]
    db.client_vm.network.network_resource.name = 'network_name'  # pyrefly: ignore[missing-attribute]
    return db

  def testCreateFromBackupSpecSuccess(self):
    backup_name = 'projects/test-project/locations/us-east4/backups/test-backup'
    db = self._CreateDbWithBackup(yaml_backup_id=backup_name)
    self.assertIsInstance(db.spec, gcp_alloy_db.GcpAlloyDbSpec)  # pyrefly: ignore[missing-attribute]
    self.assertEqual(db.backup_id, backup_name)  # pyrefly: ignore[missing-attribute]

    self.mock_cmd.Issue.side_effect = [
        ('', '', 0),  # clusters restore
        ('', '', 0),  # instances create
        ('{"ipAddress": "10.0.0.2"}', '', 0),  # instances describe
    ]

    db._Create()  # pyrefly: ignore[missing-attribute]

    self.assertEqual(self.mock_get_cmd.call_count, 3)
    restore_cmd = self.mock_get_cmd.call_args_list[0][0][0]
    instance_cmd = self.mock_get_cmd.call_args_list[1][0][0]

    self.assertEqual(
        restore_cmd,
        [
            'clusters',
            'restore',
            db.cluster_id,  # pyrefly: ignore[missing-attribute]
            f'--backup={backup_name}',
            '--network=network_name',
            '--allocated-ip-range-name=google-service-range',
        ],
    )
    self.assertEqual(
        self.mock_cmd.Issue.call_args_list[0].kwargs['timeout'],
        gcp_alloy_db.RESTORE_TIMEOUT,
    )
    self.assertFalse(
        self.mock_cmd.Issue.call_args_list[0].kwargs['raise_on_failure']
    )
    self.assertIn('instances', instance_cmd)
    self.assertIn('create', instance_cmd)
    self.assertIn('--machine-type=c4a-highmem-64-lssd', instance_cmd)
    self.assertIn('--instance-type=PRIMARY', instance_cmd)
    self.assertEqual(db.endpoint, '10.0.0.2')  # pyrefly: ignore[missing-attribute]

  def testCreateFromBackupFlagOverridesSpec(self):
    with flagsaver.as_parsed(alloydb_backup_id='  flag-backup-id  '):
      db = self._CreateDbWithBackup(yaml_backup_id='spec-backup-id')
      self.assertEqual(db.backup_id, 'flag-backup-id')  # pyrefly: ignore[missing-attribute]

  def testInvalidEmptyOrWhitespaceBackupId(self):
    for bad_value in ('', '   '):
      with self.subTest(source='yaml', value=bad_value):
        with self.assertRaisesRegex(
            errors.Config.InvalidValue, 'must not be empty or whitespace-only'
        ):
          self._CreateDbWithBackup(yaml_backup_id=bad_value)
      with self.subTest(source='flag', value=bad_value):
        with flagsaver.as_parsed(alloydb_backup_id=bad_value):
          with self.assertRaisesRegex(
              errors.Config.InvalidValue,
              'must not be empty or whitespace-only',
          ):
            self._CreateDbWithBackup()

  def testPostCreateRestoredClusterSetsPasswordBeforeFlags(self):
    with flagsaver.flagsaver(
        alloydb_columnar_engine=True,
        alloydb_columnar_engine_size_mb=184320,
        alloydb_enable_index_caching=True,
    ):
      db = self._CreateDbWithBackup(yaml_backup_id='test-backup')
      db.project = 'test-project'  # pyrefly: ignore[missing-attribute]
      call_order = []

      def _RecordPatch(*args, **kwargs):
        del args, kwargs
        call_order.append('set_password')
        return mock.Mock(status_code=200)

      def _RecordIssue(*args, **kwargs):
        del args, kwargs
        call_order.append(self.mock_get_cmd.call_args[0][0][:2])
        return ('', '', 0)

      self.mock_cmd.Issue.side_effect = _RecordIssue
      with (
          mock.patch.object(relational_db.BaseRelationalDb, '_PostCreate'),
          mock.patch.object(util, 'GetAccessToken', return_value='test-token'),
          mock.patch.object(
              requests, 'patch', side_effect=_RecordPatch
          ) as mock_patch,
          mock.patch.object(db, '_UpdateLabels') as mock_update_labels,
      ):
        db._PostCreate()  # pyrefly: ignore[missing-attribute]

      mock_patch.assert_called_once_with(
          'https://alloydb.googleapis.com/v1/'
          f'projects/test-project/locations/us-east4/clusters/{db.cluster_id}'  # pyrefly: ignore[missing-attribute]
          '/users/postgres',
          headers={'Authorization': 'Bearer test-token'},
          params={'updateMask': 'password'},
          json={'password': db.spec.database_password},  # pyrefly: ignore[missing-attribute]
          timeout=gcp_alloy_db._USER_UPDATE_HTTP_TIMEOUT,
      )
      self.assertEqual(
          call_order,
          ['set_password', ['instances', 'update'], ['instances', 'restart']],
      )
      update_flags_cmd = self.mock_get_cmd.call_args_list[0][0][0]
      db_flags_arg = next(
          arg for arg in update_flags_cmd if arg.startswith('--database-flags=')
      )
      self.assertIn(
          'google_columnar_engine.enable_index_caching=on', db_flags_arg
      )
      mock_update_labels.assert_called_once()

  def testSetUserPasswordRetriesOnTransientErrors(self):
    db = self._CreateDbWithBackup(yaml_backup_id='test-backup')
    db.project = 'test-project'  # pyrefly: ignore[missing-attribute]
    with (
        mock.patch.object(util, 'GetAccessToken', return_value='test-token'),
        mock.patch.object(
            requests,
            'patch',
            side_effect=[
                requests.ConnectionError('transient network error'),
                mock.Mock(status_code=429),
                mock.Mock(status_code=500),
                mock.Mock(status_code=503),
                mock.Mock(status_code=200),
            ],
        ) as mock_patch,
        mock.patch.object(vm_util.time, 'sleep') as mock_sleep,
    ):
      db._SetUserPassword()  # pyrefly: ignore[missing-attribute]

    self.assertEqual(mock_patch.call_count, 5)
    self.assertEqual(mock_sleep.call_count, 4)

  def testSetUserPasswordFailsFastOnPermanentHttpErrors(self):
    db = self._CreateDbWithBackup(yaml_backup_id='test-backup')
    db.project = 'test-project'  # pyrefly: ignore[missing-attribute]
    for status_code in (400, 403, 404):
      with self.subTest(status_code=status_code):
        with (
            mock.patch.object(
                util, 'GetAccessToken', return_value='test-token'
            ),
            mock.patch.object(
                requests,
                'patch',
                return_value=mock.Mock(status_code=status_code),
            ) as mock_patch,
            mock.patch.object(vm_util.time, 'sleep') as mock_sleep,
        ):
          with self.assertRaisesRegex(
              errors.Resource.UpdateError, f'status code {status_code}'
          ):
            db._SetUserPassword()  # pyrefly: ignore[missing-attribute]

        self.assertEqual(mock_patch.call_count, 1)
        mock_sleep.assert_not_called()

  def testSetUserPasswordFailsFastOnNonRetryableError(self):
    db = self._CreateDbWithBackup(yaml_backup_id='test-backup')
    db.project = 'test-project'  # pyrefly: ignore[missing-attribute]
    with (
        mock.patch.object(util, 'GetAccessToken', return_value='test-token'),
        mock.patch.object(
            requests, 'patch', side_effect=ValueError('unexpected bug')
        ) as mock_patch,
        mock.patch.object(vm_util.time, 'sleep') as mock_sleep,
    ):
      with self.assertRaisesRegex(ValueError, 'unexpected bug'):
        db._SetUserPassword()  # pyrefly: ignore[missing-attribute]

    self.assertEqual(mock_patch.call_count, 1)
    mock_sleep.assert_not_called()

  def testPostCreateFreshClusterSkipsSetPassword(self):
    with (
        mock.patch.object(relational_db.BaseRelationalDb, '_PostCreate'),
        mock.patch.object(requests, 'patch') as mock_patch,
        mock.patch.object(self.db, '_UpdateLabels') as mock_update_labels,
    ):
      self.db._PostCreate()  # pyrefly: ignore[missing-attribute]

    mock_patch.assert_not_called()
    self.mock_get_cmd.assert_not_called()
    mock_update_labels.assert_called_once()

  def testBackupIdResourceMetadata(self):
    fresh_metadata = self.db.GetResourceMetadata()  # pyrefly: ignore[missing-attribute]
    self.assertNotIn('alloydb_backup_id', fresh_metadata)

    restored_db = self._CreateDbWithBackup(yaml_backup_id='test-backup')
    restored_metadata = restored_db.GetResourceMetadata()  # pyrefly: ignore[missing-attribute]
    self.assertEqual(restored_metadata['alloydb_backup_id'], 'test-backup')


if __name__ == '__main__':
  unittest.main()
