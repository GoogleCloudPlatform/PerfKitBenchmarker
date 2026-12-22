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
"""Spec and flags for a Spanner Omni cluster on Kubernetes.

Decoded from the `relational_db:` block of a BENCHMARK_CONFIG, e.g.:

  relational_db:
    cloud: GCP
    engine: spanner-omni-k8s-postgres
    database_name: benchbase
    replicas_per_zone: 3

Most options can be overridden by the matching `--spanner_omni_*` flag (and
`cloud` by `--cloud`).
"""

from typing import Any

from absl import flags
from perfkitbenchmarker import kubernetes_relational_db_spec
from perfkitbenchmarker.configs import option_decoders
from perfkitbenchmarker.resources import spanner_omni_flags

DEFAULT_REPLICAS_PER_ZONE: int = 3
# Helm chart default, capped at the number of servers per zone.
DEFAULT_ROOT_SERVERS_PER_ZONE: int = 3

# Maps spec option names to the flags that override them.
_FLAG_OVERRIDES: dict[str, flags.FlagHolder[Any]] = {
    'zones': spanner_omni_flags.ZONES,
    'chart_uri': spanner_omni_flags.CHART_URI,
    'chart_version': spanner_omni_flags.CHART_VERSION,
    'version': spanner_omni_flags.OMNI_VERSION,
    'replicas_per_zone': spanner_omni_flags.REPLICAS_PER_ZONE,
    'root_servers_per_zone': spanner_omni_flags.ROOT_SERVERS_PER_ZONE,
    'cpu_request': spanner_omni_flags.CPU_REQUEST,
    'memory_request': spanner_omni_flags.MEMORY_REQUEST,
    'data_disk_size': spanner_omni_flags.DATA_DISK_SIZE,
    'logs_disk_size': spanner_omni_flags.LOGS_DISK_SIZE,
    'backup_descriptor_id': spanner_omni_flags.BACKUP_DESCRIPTOR_ID,
    'run_analyze': spanner_omni_flags.RUN_ANALYZE,
    'license_uri': spanner_omni_flags.LICENSE_URI,
}

_DEFAULT_NONE_STRING = (
    option_decoders.StringDecoder,
    {'default': None, 'none_ok': True},
)


class SpannerOmniKubernetesRelationalDbSpec(
    kubernetes_relational_db_spec.KubernetesRelationalDbSpec
):
  """Configurable options of a Spanner Omni cluster.

  Provider-specific options live in subclasses registered with `CLOUD` and
  `ENGINE` attributes (e.g. `GcpSpannerOmniKubernetesRelationalDbSpec`).

  Attributes:
    cloud: Cloud provider hosting the Kubernetes cluster (selects the
      provider-specific `SpannerOmniKubernetesRelationalDb` subclass).
    client_vm_group: VM group whose first VM runs the Spanner CLI (for TLS
      certificates) and PGAdapter.
    database_name: PostgreSQL-dialect database to create or restore.
    zones: Subset of the container_cluster's configured zones to deploy onto.
      Defaults to all container_cluster zones when unset.
    replicas_per_zone: Spanner Omni servers per zone (must match the
      container_cluster node count per zone). When unset, the resource uses the
      container_cluster node count per zone.
    root_servers_per_zone: Root servers per zone (<= replicas_per_zone). When
      unset, the resource uses min(3, servers per zone).
    cpu_request: CPU request and limit per Spanner Omni pod.
    memory_request: Memory request and limit per Spanner Omni pod.
    data_disk_size: Size of the data PVC per pod.
    logs_disk_size: Size of the logs PVC per pod.
    chart_uri: Helm chart URI or local path.
    chart_version: Optional Helm chart version.
    version: Optional Spanner Omni release; latest public release if unset.
    backup_descriptor_id: Backup descriptor to import from the provider's
      external backup storage and restore.
    run_analyze: Whether to run ANALYZE after loading or restoring.
    license_uri: Location of the license key (provider secret ID or local file
      path).
  """

  def __init__(
      self,
      component_full_name: str,
      flag_values: flags.FlagValues | None = None,
      **kwargs: Any,
  ):
    self.cloud: str
    self.database_name: str
    self.zones: list[str] | None
    self.replicas_per_zone: int | None
    self.root_servers_per_zone: int | None
    self.cpu_request: str
    self.memory_request: str
    self.data_disk_size: str
    self.logs_disk_size: str
    self.chart_uri: str
    self.chart_version: str | None
    self.version: str | None
    self.backup_descriptor_id: str | None
    self.run_analyze: bool
    self.license_uri: str | None
    super().__init__(component_full_name, flag_values=flag_values, **kwargs)

  @classmethod
  def _GetOptionDecoderConstructions(cls) -> dict[str, Any]:
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'database_name': (option_decoders.StringDecoder, {'default': 'omni'}),
        'zones': (
            option_decoders.ListDecoder,
            {
                'item_decoder': option_decoders.StringDecoder(),
                'default': None,
                'none_ok': True,
            },
        ),
        'replicas_per_zone': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True, 'min': 1},
        ),
        'root_servers_per_zone': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True, 'min': 1},
        ),
        'cpu_request': (
            option_decoders.StringDecoder,
            {'default': spanner_omni_flags.CPU_REQUEST.default},
        ),
        'memory_request': (
            option_decoders.StringDecoder,
            {'default': spanner_omni_flags.MEMORY_REQUEST.default},
        ),
        'data_disk_size': (
            option_decoders.StringDecoder,
            {'default': spanner_omni_flags.DATA_DISK_SIZE.default},
        ),
        'logs_disk_size': (
            option_decoders.StringDecoder,
            {'default': spanner_omni_flags.LOGS_DISK_SIZE.default},
        ),
        'chart_uri': (
            option_decoders.StringDecoder,
            {'default': spanner_omni_flags.CHART_URI.default},
        ),
        'chart_version': _DEFAULT_NONE_STRING,
        'version': _DEFAULT_NONE_STRING,
        'backup_descriptor_id': _DEFAULT_NONE_STRING,
        'run_analyze': (
            option_decoders.BooleanDecoder,
            {'default': spanner_omni_flags.RUN_ANALYZE.default},
        ),
        'license_uri': _DEFAULT_NONE_STRING,
    })
    return result

  @classmethod
  def _ApplyFlags(
      cls, config_values: dict[str, Any], flag_values: flags.FlagValues
  ) -> None:
    """Applies `--spanner_omni_*` flag overrides."""
    super()._ApplyFlags(config_values, flag_values)
    for option, flag in _FLAG_OVERRIDES.items():
      if flag_values[flag.name].present:
        config_values[option] = flag_values[flag.name].value
