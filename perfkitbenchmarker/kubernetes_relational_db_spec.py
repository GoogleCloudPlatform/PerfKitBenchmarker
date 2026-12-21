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
"""Spec for relational databases deployed on a Kubernetes container cluster."""

from typing import Any

from absl import flags
from perfkitbenchmarker import errors
from perfkitbenchmarker import relational_db_spec
from perfkitbenchmarker.configs import option_decoders
from perfkitbenchmarker.configs import spec

_NONE_OK = {'default': None, 'none_ok': True}
_UNSUPPORTED_DB_SPEC_FLAGS = (
    'db_zone',
    'db_machine_type',
    'db_cpus',
    'db_memory',
    'managed_db_azure_compute_units',
    'db_disk_size',
    'db_disk_type',
    'db_disk_iops',
    'db_disk_throughput',
)


class KubernetesRelationalDbSpec(relational_db_spec.RelationalDbSpec):
  """Configurable options for a relational database running on Kubernetes.

  Kubernetes-hosted databases size their compute and storage via the host
  `container_cluster` and database-specific chart/operator options rather than
  `db_spec` / `db_disk_spec`, so those inherited fields are optional and dropped
  when applying flags.
  """

  DEPLOYMENT_TYPE = relational_db_spec.DeploymentType.KUBERNETES

  client_vm_group: str

  @classmethod
  def _GetOptionDecoderConstructions(cls) -> dict[str, Any]:
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'client_vm_group': (
            option_decoders.StringDecoder,
            {'default': 'clients'},
        ),
        'db_spec': (spec.PerCloudConfigDecoder, _NONE_OK),
        'db_disk_spec': (spec.PerCloudConfigDecoder, _NONE_OK),
    })
    return result

  @classmethod
  def _ApplyFlags(
      cls, config_values: dict[str, Any], flag_values: flags.FlagValues
  ) -> None:
    unsupported = [
        f'--{name}'
        for name in _UNSUPPORTED_DB_SPEC_FLAGS
        if name in flag_values and flag_values[name].present
    ]
    if unsupported:
      raise errors.Config.InvalidValue(
          f'{cls.__name__} does not support {", ".join(unsupported)}; configure'
          ' compute and storage on container_cluster or the database spec.'
      )
    config_values.pop('db_spec', None)
    config_values.pop('db_disk_spec', None)
    super()._ApplyFlags(config_values, flag_values)
