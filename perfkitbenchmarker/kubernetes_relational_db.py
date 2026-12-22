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
import logging
from typing import Any

from perfkitbenchmarker import errors
from perfkitbenchmarker import kubernetes_relational_db_spec
from perfkitbenchmarker import providers
from perfkitbenchmarker import relational_db
from perfkitbenchmarker import sample
from perfkitbenchmarker.resources.container_service import container_cluster


def _PrefixOwnedClusterSampleMetadata(
    cluster_sample: sample.Sample,
) -> sample.Sample:
  """Prefixes owned-cluster sample metadata to avoid default-VM clashes."""
  if not cluster_sample.metadata:
    return cluster_sample
  prefixed_metadata: dict[str, Any] = {}
  for key, value in cluster_sample.metadata.items():
    if key in ('resource_type', 'resource_class') or key.startswith(
        'container_cluster_'
    ):
      prefixed_metadata[key] = value
    else:
      prefixed_metadata[f'container_cluster_{key}'] = value
  return sample.Sample(
      cluster_sample.metric,
      cluster_sample.value,
      cluster_sample.unit,
      prefixed_metadata,
      cluster_sample.timestamp,
  )


class KubernetesRelationalDb(relational_db.BaseRelationalDb):
  """Object representing a relational database running on Kubernetes.

  When `spec.container_cluster` is set, this class constructs and manages its
  own `BaseContainerCluster` (handling creation, deletion, prerequisite checks,
  samples, and metadata). Otherwise, a shared top-level `container_cluster`
  must be attached via `SetContainerCluster` (called by
  `BenchmarkSpec.ConstructRelationalDb`). A benchmark cannot configure both a
  top-level `container_cluster` and an owned `spec.container_cluster` because
  PKB shares a single global `FLAGS.kubeconfig`. When `SetVmsToBoot` is also
  called by `BenchmarkSpec.ConstructRelationalDb`, `CheckPrerequisites`
  verifies that `spec.client_vm_group` is configured with at least one VM.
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
    self._manages_container_cluster: bool = False
    self._owned_cluster_deleted: bool = False
    self._vms_to_boot: Mapping[str, Any] | None = None
    if relational_db_spec.container_cluster is not None:
      self._container_cluster = container_cluster.ConstructContainerCluster(
          relational_db_spec.container_cluster,
          load_provider=providers.LoadProvider,
      )
      self._manages_container_cluster = True

  @property
  def has_container_cluster(self) -> bool:
    """Returns True if a Kubernetes cluster is configured or attached."""
    return self._container_cluster is not None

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
    """Attaches a shared top-level Kubernetes container cluster."""
    self._container_cluster = cluster
    self._manages_container_cluster = False
    self._owned_cluster_deleted = False

  def SetVmsToBoot(self, vms_to_boot: Mapping[str, Any]) -> None:
    """Attaches the benchmark's `vms_to_boot` specs for prerequisite checks."""
    self._vms_to_boot = vms_to_boot

  def CheckPrerequisites(self) -> None:
    """Verifies cluster and client VM group prerequisites."""
    super().CheckPrerequisites()
    cluster = self.container_cluster
    if self._manages_container_cluster:
      cluster.CheckPrerequisites()
    if self._vms_to_boot is not None:
      group_name = self.spec.client_vm_group
      if group_name:
        vm_group_spec = self._vms_to_boot.get(group_name)
        if vm_group_spec is None or vm_group_spec.vm_count < 1:
          raise errors.Config.InvalidValue(
              f'{type(self).__name__} requires the {group_name!r} vm_group.'
          )

  def _CreateDependencies(self) -> None:
    super()._CreateDependencies()
    if self._manages_container_cluster and self._container_cluster is not None:
      self._container_cluster.Create()

  def _DeleteDependencies(self) -> None:
    cluster = self._container_cluster
    if (
        self._manages_container_cluster
        and cluster is not None
        and not cluster.user_managed
        and not cluster.deleted
        and not self._owned_cluster_deleted
    ):
      first_error: Exception | None = None
      for step in (cluster.DeleteServices, cluster.DeleteContainers):
        try:
          step()
        except Exception as e:  # pylint: disable=broad-except
          logging.exception(
              'Failed to tear down owned Kubernetes cluster step %s.',
              step.__name__,
          )
          if first_error is None:
            first_error = e
      try:
        cluster.Delete()
        self._owned_cluster_deleted = True
      except Exception as e:  # pylint: disable=broad-except
        logging.exception('Failed to delete owned Kubernetes cluster.')
        if first_error is None:
          first_error = e
      try:
        super()._DeleteDependencies()
      except Exception as e:  # pylint: disable=broad-except
        logging.exception('Failed in super()._DeleteDependencies().')
        if first_error is None:
          first_error = e
      if first_error is not None:
        raise first_error
      return
    super()._DeleteDependencies()

  def GetSamples(self) -> list[sample.Sample]:
    samples = super().GetSamples()
    if self._manages_container_cluster and self._container_cluster is not None:
      samples.extend(
          _PrefixOwnedClusterSampleMetadata(s)
          for s in self._container_cluster.GetSamples()
      )
    return samples

  def _GetOwnedContainerClusterMetadata(self) -> dict[str, Any]:
    """Returns prefixed metadata for an owned `container_cluster`, if any."""
    if not self._manages_container_cluster or self._container_cluster is None:
      return {}
    return {
        f'container_cluster_{key}': value
        for key, value in (
            self._container_cluster.GetResourceMetadata().items()
        )
    }

  def GetResourceMetadata(self) -> dict[str, Any]:
    metadata = super().GetResourceMetadata()
    metadata.update(self._GetOwnedContainerClusterMetadata())
    return metadata
