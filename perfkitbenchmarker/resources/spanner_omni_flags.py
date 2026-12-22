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
"""Cloud-agnostic CLI flags for the Spanner Omni cluster resource.

Kept in a separate module with no provider or resource dependencies so PKB can
import and register these flags before parsing CLI arguments (prior to
`resources.LoadModules()`).
"""

from absl import flags

ZONES = flags.DEFINE_list(
    'spanner_omni_zones',
    None,
    'Comma-separated subset of the container_cluster zones to deploy Spanner'
    ' Omni onto. Overrides the container_cluster zones. Defaults to the'
    ' container_cluster zones.',
)
CHART_URI = flags.DEFINE_string(
    'spanner_omni_chart_uri',
    'oci://us-docker.pkg.dev/spanner-omni/charts/spanner-omni',
    'Helm chart URI or local directory path for Spanner Omni.',
)
CHART_VERSION = flags.DEFINE_string(
    'spanner_omni_chart_version',
    None,
    'Optional Helm chart version for Spanner Omni. Defaults to None (latest).',
)
OMNI_VERSION = flags.DEFINE_string(
    'spanner_omni_version',
    None,
    'Optional Spanner Omni release version tag for the CLI and Helm image.tag.'
    ' Defaults to None (dynamically resolves the latest release from'
    ' gs://spanner-omni).',
)
REPLICAS_PER_ZONE = flags.DEFINE_integer(
    'spanner_omni_replicas_per_zone',
    None,
    'Number of Spanner Omni servers per zone (must match the'
    ' container_cluster node count per zone). Defaults to the'
    ' container_cluster node count per zone.',
    lower_bound=1,
)
ROOT_SERVERS_PER_ZONE = flags.DEFINE_integer(
    'spanner_omni_root_servers_per_zone',
    None,
    'Number of Spanner Omni root servers per zone (Helm'
    ' deployment.rootServersPerZone). Defaults to min(3, servers per zone);'
    ' must not exceed the number of servers per zone.',
    lower_bound=1,
)
CPU_REQUEST = flags.DEFINE_string(
    'spanner_omni_cpu_request',
    '7',
    'CPU request and limit per Spanner Omni pod.',
)
MEMORY_REQUEST = flags.DEFINE_string(
    'spanner_omni_memory_request',
    '23Gi',
    'Memory request and limit per Spanner Omni pod.',
)
DATA_DISK_SIZE = flags.DEFINE_string(
    'spanner_omni_data_disk_size',
    '1200Gi',
    'Size of the data PVC per Spanner Omni pod.',
)
LOGS_DISK_SIZE = flags.DEFINE_string(
    'spanner_omni_logs_disk_size',
    '200Gi',
    'Size of the logs PVC per Spanner Omni pod.',
)
BACKUP_DESCRIPTOR_ID = flags.DEFINE_string(
    'spanner_omni_backup_descriptor_id',
    None,
    'Backup descriptor ID in external storage to import and restore from.',
)
RUN_ANALYZE = flags.DEFINE_bool(
    'spanner_omni_run_analyze',
    True,
    'Whether to run ANALYZE on the Spanner Omni database after loading or'
    ' restoring it.',
)
LICENSE_URI = flags.DEFINE_string(
    'spanner_omni_license_uri',
    None,
    'Location of the Spanner Omni license key: a provider secret ID (on GCP,'
    ' a Secret Manager version such as'
    ' projects/<project>/secrets/<secret>/versions/latest) or a local file'
    ' path.',
)
