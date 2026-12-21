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
"""Azure relational database provisioning and teardown.

NOTE: single-server mysql and postgres are deprecated. Use AzureFlexibleServer
instead.
"""

import datetime
import json
import logging
import time
from typing import Any

from absl import flags
from perfkitbenchmarker import errors
from perfkitbenchmarker import mysql_iaas_relational_db
from perfkitbenchmarker import postgres_iaas_relational_db
from perfkitbenchmarker import provider_info
from perfkitbenchmarker import relational_db
from perfkitbenchmarker import sample
from perfkitbenchmarker import sqlserver_iaas_relational_db
from perfkitbenchmarker import vm_util
from perfkitbenchmarker.providers import azure
from perfkitbenchmarker.providers.azure import azure_network
from perfkitbenchmarker.providers.azure import util

DEFAULT_DATABASE_NAME = 'database'

FLAGS = flags.FLAGS

IS_READY_TIMEOUT = 60 * 60  # 1 hour (might take some time to prepare)
CREATE_AZURE_DB_TIMEOUT = 60 * 30


class AzureSQLServerIAASRelationalDb(
    sqlserver_iaas_relational_db.SQLServerIAASRelationalDb
):
  """A AWS IAAS database resource."""

  CLOUD = provider_info.AZURE
  TEMPDB_DISK_LETTER = 'D'

  def CreateIpReservation(self) -> str:
    cluster_ip_address = '.'.join(
        self.server_vm.internal_ip.split('.')[:-1] + ['128']
    )
    return cluster_ip_address

  def ReleaseIpReservation(self) -> bool:
    return True


class AzurePostgresIAASRelationalDb(
    postgres_iaas_relational_db.PostgresIAASRelationalDb
):
  """A AWS IAAS database resource."""

  CLOUD = provider_info.AZURE


class AzureMysqlIAASRelationalDb(
    mysql_iaas_relational_db.MysqlIAASRelationalDb
):
  """A AWS IAAS database resource."""

  CLOUD = provider_info.AZURE


class AzureRelationalDb(relational_db.BaseRelationalDb):
  """An object representing an Azure relational database.

  This class requires that a client VM be available as an attribute on the
  instance before Create() is called, which is the current behavior of PKB. This
  is necessary to setup the networking correctly.

  Note that the client VM's region and the region requested for the database
  must be the same.
  """

  CLOUD = provider_info.AZURE
  SERVER_TYPE = ''
  REQUIRED_ATTRS = ['CLOUD', 'DEPLOYMENT_TYPE', 'ENGINE']

  database_name: str

  def __init__(self, relational_db_spec: Any):
    super().__init__(relational_db_spec)
    if util.IsZone(self.spec.db_spec.zone):
      raise errors.Config.InvalidValue(
          'Availability zones are currently not supported by Azure DBs'
      )
    self.region = util.GetRegionFromZone(self.spec.db_spec.zone)
    self.resource_group = azure_network.GetResourceGroup(self.region)
    self.database_name = DEFAULT_DATABASE_NAME

  def GetResourceMetadata(self) -> dict[str, Any]:
    """Returns the metadata associated with the resource.

    All keys will be prefaced with relational_db before
    being published (done in publisher.py).

    Returns:
      metadata: dict of Azure  DB metadata.
    """
    metadata = super().GetResourceMetadata()
    metadata.update({
        'zone': self.spec.db_spec.zone,
    })
    return metadata

  @staticmethod
  def GetDefaultEngineVersion(engine: str) -> str:
    """Returns the default version of a given database engine.

    Args:
      engine (string): type of database (sqlserver).

    Returns:
      (string): Default engine version.
    Raises:
      RelationalDbEngineNotFoundError: if an unknown engine is
                                                  requested.
    """
    raise NotImplementedError()

  def GetAzCommandForEngine(self) -> str:
    """Returns the Azure CLI command group name for the database engine."""
    raise NotImplementedError()

  def SetDbConfiguration(self, name: str, value: str) -> tuple[str, str, int]:
    """Set configuration for the database instance.

    Args:
        name: string, the name of the settings to change
        value: value, string the value to set

    Returns:
      Tuple of standand output and standard error
    """
    raise NotImplementedError()

  def _ApplyDbFlags(self) -> None:
    """Apply database flags to the instance."""
    for flag in FLAGS.db_flags:
      name_and_value = flag.split('=')
      _, stderr, _ = self.SetDbConfiguration(
          name_and_value[0], name_and_value[1]
      )
      if stderr:
        raise KeyError(
            'Invalid flags: {}.  Error {}'.format(name_and_value, stderr)
        )

    self._Reboot()

  def _Delete(self) -> None:
    """See base class."""
    cmd = [
        azure.AZURE_PATH,
        self.GetAzCommandForEngine(),
        self.SERVER_TYPE,
        'delete',
        '--resource-group',
        self.resource_group.name,
        '--name',
        self.instance_id,
        '--yes',
    ]
    vm_util.IssueCommand(cmd, raise_on_failure=False)

  def _Exists(self) -> bool:
    """See base class."""
    json_server_show = self._AzServerShow()
    if json_server_show is None:
      return False
    return True

  def _IsReady(self, timeout: int = IS_READY_TIMEOUT) -> bool:
    """See base class."""
    return self._IsInstanceReady(timeout)

  def _PostCreate(self) -> None:
    """Perform general post create operations on the cluster."""
    super()._PostCreate()

    cmd = [
        azure.AZURE_PATH,
        self.GetAzCommandForEngine(),
        self.SERVER_TYPE,
        'firewall-rule',
        'create',
        '--resource-group',
        self.resource_group.name,
        '--server',
        self.instance_id,
        '--name',
        'AllowAllIps',
        '--start-ip-address',
        '0.0.0.0',
        '--end-ip-address',
        '255.255.255.255',
    ]
    vm_util.IssueCommand(cmd)

  def _Reboot(self) -> None:
    """Reboot the managed db."""
    cmd = [
        azure.AZURE_PATH,
        self.GetAzCommandForEngine(),
        self.SERVER_TYPE,
        'restart',
        '--resource-group',
        self.resource_group.name,
        '--name',
        self.instance_id,
    ]
    vm_util.IssueCommand(cmd)

    if not self._IsInstanceReady():
      raise RuntimeError('Instance could not be set to ready after reboot')

  def _IsInstanceReady(self, timeout: int = IS_READY_TIMEOUT) -> bool:
    """Return true if the instance is ready.

    This method will query the instance every 5 seconds until
    its instance state is 'Ready', or until a timeout occurs.

    Args:
      timeout: timeout in seconds

    Returns:
      True if the resource was ready in time, False if the wait timed out
        or an Exception occurred.
    """
    start_time = datetime.datetime.now()

    while True:
      if (datetime.datetime.now() - start_time).seconds >= timeout:
        logging.warning('Timeout waiting for sql instance to be ready')
        return False

      server_show_json = self._AzServerShow()
      if server_show_json is not None:
        state = server_show_json['state']
        if state == 'Ready':
          break
      time.sleep(5)

    return True

  def _AzServerShow(self) -> dict[str, Any] | None:
    """Runs the azure command az server show.

    Returns:
      json object representing holding the of the show command on success.
      None for a non 0 retcode.  A non 0 retcode can occur if queried
      before the database has finished being created.
    """
    cmd = [
        azure.AZURE_PATH,
        self.GetAzCommandForEngine(),
        self.SERVER_TYPE,
        'show',
        '--resource-group',
        self.resource_group.name,
        '--name',
        self.instance_id,
    ]
    stdout, _, retcode = vm_util.IssueCommand(cmd, raise_on_failure=False)
    if retcode != 0:
      return None
    json_output = json.loads(stdout)
    return json_output

  def _SetEndpoint(self) -> None:
    """Assigns the ports and endpoints from the instance_id to self.

    These will be used to communicate with the database. Called during
    _PostCreate().
    """
    server_show_json = self._AzServerShow()
    self.endpoint = server_show_json['fullyQualifiedDomainName']  # pyrefly: ignore[unsupported-operation]

  def _FailoverHA(self) -> None:
    raise NotImplementedError()

  def _GetResourceId(self) -> str:
    """Returns the ARM resource ID used for Azure Monitor metric queries."""
    raise NotImplementedError()

  @vm_util.Retry(poll_interval=60, max_retries=5, retryable_exceptions=KeyError)
  def _CollectProviderMetric(
      self,
      metric: relational_db.MetricSpec,
      start_time: datetime.datetime,
      end_time: datetime.datetime,
      collect_percentiles: bool = False,
  ) -> list[sample.Sample]:
    """Collects metrics from Azure Monitor."""
    if end_time - start_time < datetime.timedelta(minutes=1):
      logging.warning(
          'Not collecting metrics since end time %s is within 1 minute of start'
          ' time %s.',
          end_time,
          start_time,
      )
      return []
    metric_name = metric.provider_name
    logging.info(
        'Collecting metric %s for instance %s', metric_name, self.instance_id
    )
    aggregation = 'Average'
    if 'count' in metric_name:
      aggregation = 'Total'
    cmd = [
        azure.AZURE_PATH,
        'monitor',
        'metrics',
        'list',
        '--resource',
        self._GetResourceId(),
        '--metric',
        metric_name,
        '--start-time',
        relational_db.FormatMetricsTime(start_time),
        '--end-time',
        relational_db.FormatMetricsTime(end_time),
        '--interval',
        'pt1m',
        '--aggregation',
        aggregation,
    ]
    try:
      stdout, _ = vm_util.IssueRetryableCommand(cmd)
    except errors.VmUtil.IssueCommandError as e:
      logging.warning(
          'Could not collect metric %s for instance %s: %s',
          metric.provider_name,
          self.instance_id,
          e,
      )
      return []
    response = json.loads(stdout)
    if (
        not response
        or not response['value']
        or not response['value'][0]['timeseries']
    ):
      logging.warning('No timeseries for metric %s', metric_name)
      return []

    datapoints = response['value'][0]['timeseries'][0]['data']
    if not datapoints:
      logging.warning('No datapoints for metric %s', metric_name)
      return []

    points: list[tuple[datetime.datetime, float]] = []
    key = aggregation.lower()
    for dp in datapoints:
      if dp[key] is None:
        continue
      value = dp[key]
      if metric.conversion_func:
        value = metric.conversion_func(value)
      points.append((
          datetime.datetime.fromisoformat(dp['timeStamp']),
          value,
      ))

    return self._CreateSamples(
        points, metric.sample_name, metric.unit, collect_percentiles
    )
