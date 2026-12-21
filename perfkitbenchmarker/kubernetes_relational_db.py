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
"""Base class for relational databases deployed on Kubernetes."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from perfkitbenchmarker import errors
from perfkitbenchmarker import kubernetes_relational_db_spec
from perfkitbenchmarker import relational_db
from perfkitbenchmarker.resources.container_service import container_cluster


class KubernetesRelationalDb(relational_db.BaseRelationalDb):
  """Object representing a relational database running on Kubernetes.

  Requires a `container_cluster` attached via `SetContainerCluster` (called by
  `BenchmarkSpec.ConstructRelationalDb`). When `SetVmsToBoot` is also called
  by `BenchmarkSpec.ConstructRelationalDb`, `CheckPrerequisites` verifies that
  `spec.client_vm_group` is configured with at least one VM.
  """

  DEPLOYMENT_TYPE = relational_db.DeploymentType.KUBERNETES
  REQUIRED_ATTRS = ['CLOUD', 'DEPLOYMENT_TYPE', 'ENGINE']

  def __init__(
      self,
      relational_db_spec: (
          kubernetes_relational_db_spec.KubernetesRelationalDbSpec
      ),
  ) -> None:
    super().__init__(relational_db_spec)
    self.spec: kubernetes_relational_db_spec.KubernetesRelationalDbSpec = (
        relational_db_spec
    )
    self._container_cluster: container_cluster.BaseContainerCluster | None = (
        None
    )
    self._vms_to_boot: Mapping[str, Any] | None = None

  @property
  def container_cluster(self) -> container_cluster.BaseContainerCluster:
    """Returns the Kubernetes cluster hosting this database."""
    if self._container_cluster is None:
      raise errors.Config.InvalidValue(
          f'{type(self).__name__} requires a container_cluster.'
      )
    return self._container_cluster

  def SetContainerCluster(
      self, cluster: container_cluster.BaseContainerCluster
  ) -> None:
    """Attaches the Kubernetes container cluster hosting this database."""
    self._container_cluster = cluster

  def SetVmsToBoot(self, vms_to_boot: Mapping[str, Any]) -> None:
    """Attaches the benchmark's `vms_to_boot` specs for prerequisite checks."""
    self._vms_to_boot = vms_to_boot

  def CheckPrerequisites(self) -> None:
    """Verifies cluster and client VM group prerequisites."""
    super().CheckPrerequisites()
    _ = self.container_cluster
    if self._vms_to_boot is not None:
      group_name = self.spec.client_vm_group
      if group_name:
        vm_group_spec = self._vms_to_boot.get(group_name)
        if vm_group_spec is None or vm_group_spec.vm_count < 1:
          raise errors.Config.InvalidValue(
              f'{type(self).__name__} requires the {group_name!r} vm_group.'
          )
