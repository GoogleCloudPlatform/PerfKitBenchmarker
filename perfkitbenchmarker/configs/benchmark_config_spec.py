# Copyright 2018 PerfKitBenchmarker Authors. All rights reserved.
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
"""Classes that verify and transform benchmark configuration input.

See perfkitbenchmarker/configs/__init__.py for more information about
configuration files.
"""

import contextlib
import os

from perfkitbenchmarker import app_service
from perfkitbenchmarker import cluster
from perfkitbenchmarker import data_discovery_service
from perfkitbenchmarker import dpb_constants
from perfkitbenchmarker import errors
from perfkitbenchmarker import flag_util
from perfkitbenchmarker import key
from perfkitbenchmarker import managed_memory_store
from perfkitbenchmarker import non_relational_db
from perfkitbenchmarker import placement_group
from perfkitbenchmarker import provider_info
from perfkitbenchmarker import providers
from perfkitbenchmarker import relational_db_spec
from perfkitbenchmarker.configs import container_spec
from perfkitbenchmarker.configs import option_decoders
from perfkitbenchmarker.configs import spec
from perfkitbenchmarker.configs import vm_group_decoders
from perfkitbenchmarker.resources import agent_sandbox_spec
from perfkitbenchmarker.resources import ai_agent_service_spec
from perfkitbenchmarker.resources import example_resource_spec
from perfkitbenchmarker.resources import jobs_setter
from perfkitbenchmarker.resources import managed_ai_model_spec
from perfkitbenchmarker.resources import spanner_omni_cluster_spec
from perfkitbenchmarker.resources.edw import edw_service
from perfkitbenchmarker.resources.pinecone import pinecone_resource_spec
from perfkitbenchmarker.resources.vertex_vector_search import vvs_resource_spec

_NONE_OK = {'default': None, 'none_ok': True}


def _LoadProvider(config, flag_values) -> str:
  """Loads and returns the cloud provider associated with the config.

  Args:
    config: Config dictionary that may specify a `cloud` entry.
    flag_values: Parsed flag values providing the fallback/override `--cloud`.

  Returns:
    The resolved cloud provider name.

  Raises:
    errors.Config.MissingOption: If neither the config nor --cloud names a
      cloud.
  """
  cloud = config.get('cloud')
  if not cloud or flag_values['cloud'].present:
    cloud = flag_values.cloud
  if not cloud:
    raise errors.Config.MissingOption(
        'No cloud specified: set `cloud` in the config or pass --cloud.'
    )
  providers.LoadProvider(cloud)
  return cloud


class _DpbApplicationListDecoder(option_decoders.ListDecoder):
  """Decodes the list of applications to be enabled on the dpb service."""

  def __init__(self, **kwargs):
    super().__init__(
        default=None,
        item_decoder=option_decoders.EnumDecoder([
            dpb_constants.FLINK,
            dpb_constants.HIVE,
            dpb_constants.DELTA,
            dpb_constants.ICEBERG,
        ]),
        **kwargs,
    )


class _DpbServiceDecoder(option_decoders.TypeVerifier):
  """Validates the dpb service dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verifies dpb service dictionary of a benchmark config object.

    Args:
      value: dict Dpb Service config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      _DpbServiceSpec Build from the config passed in in value.
    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    dpb_service_config = super().Decode(value, component_full_name, flag_values)
    if (
        dpb_service_config['service_type'] == dpb_constants.EMR
        and component_full_name == 'dpb_wordcount_benchmark'
    ):
      if flag_values.dpb_wordcount_fs != dpb_constants.S3_FS:
        raise errors.Config.InvalidValue('EMR service requires S3.')
    result = _DpbServiceSpec(
        self._GetOptionFullName(component_full_name),
        flag_values,
        **dpb_service_config,
    )
    non_default_legacy_runtime_engine = (
        result.dataproc_serverless_runtime_engine != 'default'  # pyrefly: ignore[missing-attribute]
    )
    non_default_engine = (
        result.dataproc_serverless_engine  # pyrefly: ignore[missing-attribute]
        != dpb_constants.DATAPROC_DEFAULT_ENGINE
    )
    if non_default_legacy_runtime_engine and non_default_engine:
      raise errors.Config.InvalidValue(
          'Non-default legacy "dataproc_serverless_runtime_engine" config is'
          ' not compatible with newer "dataproc_serverless_engine" config (for'
          ' Lightning Engine).'
      )
    return result


class _DpbServiceSpec(spec.BaseSpec):
  """Configurable options of an Distributed Processing Backend Service.

  We may add more options here, such as disk specs, as necessary.
  When there are flags for these attributes, the convention is that
  the flag is prefixed with dpb.
  Attributes:
    service_type: string.  pkb_managed or dataflow,dataproc,emr, etc.
    static_dpb_service_instance: if user has pre created a container, the id
    worker_group: Vm group spec for workers.
    master_group: Optional Vm group spec for the master VM on unmanaged
      clusters. Defaults to None (clones worker_group).
    worker_count: the number of workers part of the dpb service
    applications: An enumerated list of applications that need to be enabled on
      the dpb service
    version: string. The version of software to install inside the service.
  """

  def __init__(self, component_full_name, flag_values=None, **kwargs):
    super().__init__(component_full_name, flag_values=flag_values, **kwargs)

  @classmethod
  def _GetOptionDecoderConstructions(cls):
    """Gets decoder classes and constructor args for each configurable option.

    Returns:
      dict. Maps option name string to a (ConfigOptionDecoder class, dict)
      pair. The pair specifies a decoder class and its __init__() keyword
      arguments to construct in order to decode the named option.
    """
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'static_dpb_service_instance': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'service_type': (
            option_decoders.EnumDecoder,
            {
                'default': dpb_constants.DATAPROC,
                'valid_values': [
                    dpb_constants.DATAPROC,
                    dpb_constants.DATAPROC_FLINK,
                    dpb_constants.DATAPROC_GKE,
                    dpb_constants.DATAPROC_SERVERLESS,
                    dpb_constants.DATAFLOW,
                    dpb_constants.EMR,
                    dpb_constants.EMR_SERVERLESS,
                    dpb_constants.GLUE,
                    dpb_constants.UNMANAGED_DPB_SVC_YARN_CLUSTER,
                    dpb_constants.UNMANAGED_SPARK_CLUSTER,
                    dpb_constants.KUBERNETES_SPARK_CLUSTER,
                    dpb_constants.KUBERNETES_FLINK_CLUSTER,
                ],
            },
        ),
        'worker_group': (vm_group_decoders.VmGroupSpecDecoder, {}),
        'master_group': (
            vm_group_decoders.VmGroupSpecDecoder,
            {'default': None, 'none_ok': True},
        ),
        'worker_count': (
            option_decoders.IntDecoder,
            {'default': dpb_constants.DEFAULT_WORKER_COUNT, 'min': 0},
        ),
        'applications': (_DpbApplicationListDecoder, {}),
        'version': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'gke_cluster_name': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'gke_cluster_nodepools': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'gke_cluster_location': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'dataflow_max_worker_count': (
            option_decoders.IntDecoder,
            {
                'default': None,
                'none_ok': True,
            },
        ),
        'dataproc_serverless_core_count': (
            option_decoders.IntDecoder,
            {
                'default': None,
                'none_ok': True,
            },
        ),
        'dataproc_serverless_initial_executors': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True},
        ),
        'dataproc_serverless_min_executors': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True},
        ),
        'dataproc_serverless_max_executors': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True},
        ),
        'dataproc_serverless_memory': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True},
        ),
        'dataproc_serverless_driver_memory': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True},
        ),
        'dataproc_serverless_executor_memory': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True},
        ),
        'dataproc_serverless_off_heap_memory': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True},
        ),
        'dataproc_serverless_runtime_engine': (  # legacy "runtime engine"
            option_decoders.EnumDecoder,
            {
                'valid_values': ('default', 'native'),
                'default': 'default',
            },
        ),
        # new "engine" config (to enable Lightning Engine)
        'dataproc_serverless_engine': (
            option_decoders.EnumDecoder,
            {
                'valid_values': (
                    dpb_constants.DATAPROC_DEFAULT_ENGINE,
                    dpb_constants.DATAPROC_LIGHTNING_ENGINE,
                ),
                'default': dpb_constants.DATAPROC_DEFAULT_ENGINE,
            },
        ),
        'dataproc_serverless_lightning_engine_runtime': (
            option_decoders.EnumDecoder,
            {
                'valid_values': (
                    dpb_constants.DATAPROC_LIGHTNING_ENGINE_DEFAULT_RUNTIME,
                    dpb_constants.DATAPROC_LIGHTNING_ENGINE_NATIVE_RUNTIME,
                ),
                'default': (
                    dpb_constants.DATAPROC_LIGHTNING_ENGINE_DEFAULT_RUNTIME
                ),
            },
        ),
        'dataproc_serverless_memory_overhead': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True},
        ),
        'emr_serverless_executor_count': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True},
        ),
        'emr_serverless_core_count': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True},
        ),
        'emr_serverless_memory': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True},
        ),
    })
    return result

  @classmethod
  def _ApplyFlags(cls, config_values, flag_values):
    """Modifies config options based on runtime flag values.

    Can be overridden by derived classes to add support for specific flags.

    Args:
      config_values: dict mapping config option names to provided values. May be
        modified by this function.
      flag_values: flags.FlagValues. Runtime flags that may override the
        provided config values.
    """
    super()._ApplyFlags(config_values, flag_values)
    if flag_values['static_dpb_service_instance'].present:
      config_values['static_dpb_service_instance'] = (
          flag_values.static_dpb_service_instance
      )
    # TODO(saksena): Update the documentation for zones assignment
    if flag_values['zone'].present:
      for group in ('worker_group', 'master_group'):
        if group in config_values and config_values[group]:
          for cloud in config_values[group].get('vm_spec') or {}:
            config_values[group]['vm_spec'][cloud]['zone'] = flag_values.zone[0]


class _ExampleResourceDecoder(option_decoders.TypeVerifier):
  """Validate the example_resource dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verify example_resource dict of a benchmark config object.

    Args:
      value: dict. Config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      ExampleResourceSpec built from the config passed in value.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    example_config = super().Decode(value, component_full_name, flag_values)
    if 'example_type' in example_config:
      spec_class = example_resource_spec.GetExampleResourceSpecClass(
          example_config['example_type']
      )
    else:
      raise errors.Config.InvalidValue(
          'Required attribute `example_type` missing from example_resource '
          'config.'
      )
    return spec_class(  # pyrefly: ignore[not-callable]
        self._GetOptionFullName(component_full_name),
        flag_values,
        **example_config,
    )


class _SpannerOmniClusterDecoder(option_decoders.TypeVerifier):
  """Validates the spanner_omni_cluster dictionary of a benchmark config."""

  def Decode(self, value, component_full_name, flag_values):
    """Decodes the spanner_omni_cluster dict of a benchmark config object.

    Args:
      value: dict. Config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      SpannerOmniClusterSpec built from the config passed in value.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    omni_config = super().Decode(value, component_full_name, flag_values)
    cloud = _LoadProvider(omni_config, flag_values)
    spec_class = spanner_omni_cluster_spec.GetSpannerOmniClusterSpecClass(cloud)
    return spec_class(
        self._GetOptionFullName(component_full_name),
        flag_values,
        **omni_config,
    )


class _ClusterDecoder(option_decoders.TypeVerifier):
  """Validate the cluster dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verify example_resource dict of a benchmark config object.

    Args:
      value: dict. Config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      ExampleResourceSpec built from the config passed in value.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    cluster_config = super().Decode(value, component_full_name, flag_values)
    cloud = flag_values['cloud'].value
    spec_class = cluster.GetClusterSpecClass(cloud)
    return spec_class(
        self._GetOptionFullName(component_full_name),
        flag_values,
        **cluster_config,
    )


class _BaseJobDecoder(option_decoders.TypeVerifier):
  """Validates the base_job dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verifies base_job dictionary of a benchmark config object.

    Args :
      value: dict base_job config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
        BaseJobSpec built from the config passed in value.
    Raises:
        errors.Config.InvalidValue upon invalid input value.
    """
    base_job_config = super().Decode(value, component_full_name, flag_values)
    _LoadProvider(base_job_config, flag_values)
    if 'job_type' in base_job_config:
      spec_class = jobs_setter.GetJobSpecClass(base_job_config['job_type'])
    else:
      raise errors.Config.InvalidValue(
          'job_type is required for base_job config'
      )
    return spec_class(  # pyrefly: ignore[not-callable]
        self._GetOptionFullName(component_full_name),
        flag_values,
        **base_job_config,
    )


class _ManagedAiModelSpecDecoder(option_decoders.TypeVerifier):
  """Validate the managed_model dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verify managed_model dict of a benchmark config object.

    Args:
      value: dict. Config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      ManagedAiModelSpec built from the config passed in value.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    config = super().Decode(value, component_full_name, flag_values)
    if 'cloud' in flag_values and 'model_name' in config:
      cloud = flag_values['cloud'].value
      providers.LoadProvider(cloud)
      spec_class = managed_ai_model_spec.GetManagedAiModelSpecClass(
          cloud, config['model_name'], config['model_size']
      )
    else:
      raise errors.Config.InvalidValue(
          f'Required attribute missing from model spec config {config}.'
      )
    return spec_class(  # pyrefly: ignore[not-callable]
        self._GetOptionFullName(component_full_name),
        flag_values,
        **config,
    )


class _TpuGroupSpec(spec.BaseSpec):
  """Configurable options of a TPU."""

  tpu_name: str

  def __init__(
      self, component_full_name, group_name, flag_values=None, **kwargs
  ):
    super().__init__(
        '{}.{}'.format(component_full_name, group_name),
        flag_values=flag_values,
        **kwargs,
    )
    if not self.tpu_name:
      self.tpu_name = 'pkb-tpu-{group_name}-{run_uri}'.format(
          group_name=group_name, run_uri=flag_values.run_uri  # pyrefly: ignore[missing-attribute]
      )

  @classmethod
  def _GetOptionDecoderConstructions(cls):
    """Gets decoder classes and constructor args for each configurable option.

    Returns:
      dict. Maps option name string to a (ConfigOptionDecoder class, dict) pair.
      The pair specifies a decoder class and its __init__() keyword arguments
      to construct in order to decode the named option.
    """
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'cloud': (
            option_decoders.EnumDecoder,
            {'valid_values': provider_info.VALID_CLOUDS},
        ),
        'tpu_name': (option_decoders.StringDecoder, {'default': None}),
        'tpu_type': (
            option_decoders.StringDecoder,
            {'default': None},
        ),
        'tpu_topology': (
            option_decoders.StringDecoder,
            {'default': None},
        ),
        'tpu_tf_version': (
            option_decoders.StringDecoder,
            {'default': None},
        ),
        'tpu_zone': (option_decoders.StringDecoder, {'default': None}),
    })
    return result

  @classmethod
  def _ApplyFlags(cls, config_values, flag_values):
    """Modifies config options based on runtime flag values.

    Can be overridden by derived classes to add support for specific flags.

    Args:
      config_values: dict mapping config option names to provided values. May be
        modified by this function.
      flag_values: flags.FlagValues. Runtime flags that may override the
        provided config values.
    """
    super()._ApplyFlags(config_values, flag_values)
    if flag_values['cloud'].present:
      config_values['cloud'] = flag_values.cloud
    if flag_values['tpu_name'].present:
      config_values['tpu_name'] = flag_values.tpu_name
    if flag_values['tpu_type'].present:
      config_values['tpu_type'] = flag_values.tpu_type
    if flag_values['tpu_topology'].present:
      config_values['tpu_topology'] = flag_values.tpu_topology
    if flag_values['tpu_tf_version'].present:
      config_values['tpu_tf_version'] = flag_values.tpu_tf_version
    if flag_values['tpu_zone'].present:
      config_values['tpu_zone'] = flag_values.tpu_zone


class _EdwServiceDecoder(option_decoders.TypeVerifier):
  """Validates the edw service dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verifies edw service dictionary of a benchmark config object.

    Args:
      value: dict edw service config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      _EdwServiceSpec Built from the config passed in in value.
    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    edw_service_config = super().Decode(value, component_full_name, flag_values)
    result = _EdwServiceSpec(
        self._GetOptionFullName(component_full_name),
        flag_values,
        **edw_service_config,
    )
    return result


class _EdwServiceSpec(spec.BaseSpec):
  """Configurable options of an EDW service.

    When there are flags for these attributes, the convention is that
    the flag is prefixed with edw_service.

  Attributes: cluster_name  : string. If set, the name of the cluster
    type: string. The type of EDW service (redshift)
    node_type: string, type of node comprising the cluster
    node_count: integer, number of nodes in the cluster
  """

  def __init__(self, component_full_name, flag_values=None, **kwargs):
    super().__init__(component_full_name, flag_values=flag_values, **kwargs)

  @classmethod
  def _GetOptionDecoderConstructions(cls):
    """Gets decoder classes and constructor args for each configurable option.

    Returns:
      dict. Maps option name string to a (ConfigOptionDecoder class, dict) pair.
      The pair specifies a decoder class and its __init__() keyword arguments to
      construct in order to decode the named option.
    """
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'type': (
            option_decoders.StringDecoder,
            {'default': 'redshift', 'none_ok': False},
        ),
        'cluster_identifier': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'endpoint': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'concurrency': (
            option_decoders.IntDecoder,
            {'default': 5, 'none_ok': True},
        ),
        'db': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'user': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'password': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'node_type': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'node_count': (
            option_decoders.IntDecoder,
            {
                'default': edw_service.DEFAULT_NUMBER_OF_NODES,
                'min': edw_service.DEFAULT_NUMBER_OF_NODES,
            },
        ),
        'snapshot': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'cluster_subnet_group': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'cluster_parameter_group': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'resource_group': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'server_name': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'iam_role': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
    })
    return result

  @classmethod
  def _ApplyFlags(cls, config_values, flag_values):
    """Modifies config options based on runtime flag values.

        Can be overridden by derived classes to add support for specific flags.

    Args:
      config_values: dict mapping config option names to provided values. May be
        modified by this function.
      flag_values: flags.FlagValues. Runtime flags that may override the
        provided config values.
    """
    super()._ApplyFlags(config_values, flag_values)
    # TODO(saksena): Add cluster_subnet_group and cluster_parameter_group flags
    # Restoring from a snapshot, so defer to the user supplied cluster details
    if flag_values['edw_service_cluster_snapshot'].present:
      config_values['snapshot'] = flag_values.edw_service_cluster_snapshot
    if flag_values['edw_service_cluster_identifier'].present:
      config_values['cluster_identifier'] = (
          flag_values.edw_service_cluster_identifier
      )
    if flag_values['edw_service_endpoint'].present:
      config_values['endpoint'] = flag_values.edw_service_endpoint
    if flag_values['edw_service_cluster_concurrency'].present:
      config_values['concurrency'] = flag_values.edw_service_cluster_concurrency
    if flag_values['edw_service_cluster_db'].present:
      config_values['db'] = flag_values.edw_service_cluster_db
    if flag_values['edw_service_cluster_user'].present:
      config_values['user'] = flag_values.edw_service_cluster_user
    if flag_values['edw_service_cluster_password'].present:
      config_values['password'] = flag_values.edw_service_cluster_password


class _EdwComputeResourceDecoder(option_decoders.TypeVerifier):
  """Validates the edw compute resource dictionary of a benchmark config object."""

  def __init__(self, **kwargs):
    super().__init__(valid_types=(dict,), **kwargs)

  def Decode(self, value, component_full_name, flag_values):
    """Verifies edw compute resource dictionary of a benchmark config object.

    Args:
      value: dict edw_compute_resource config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      _EdwComputeResourceSpec Built from the config passed in value.
    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    edw_compute_resource_config = super().Decode(
        value, component_full_name, flag_values
    )
    result = _EdwComputeResourceSpec(
        self._GetOptionFullName(component_full_name),
        flag_values,
        **edw_compute_resource_config,
    )
    return result


class _EdwComputeResourceSpec(spec.BaseSpec):
  """Configurable options of an EDW compute resource.

  Attributes:
    type: string. The type of the EDW compute resource (bigquery_slots, etc.)
  """

  def __init__(self, component_full_name, flag_values=None, **kwargs):
    super().__init__(component_full_name, flag_values=flag_values, **kwargs)

  @classmethod
  def _GetOptionDecoderConstructions(cls):
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'type': (
            option_decoders.StringDecoder,
            {'default': 'bigquery_slots', 'none_ok': False},
        ),
        'cloud': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
    })
    return result

  @classmethod
  def _ApplyFlags(cls, config_values, flag_values):
    super()._ApplyFlags(config_values, flag_values)
    if 'cloud' not in config_values:
      config_values['cloud'] = flag_values.cloud


class _PlacementGroupSpecsDecoder(option_decoders.TypeVerifier):
  """Validates the placement_group_specs dictionary of a benchmark config object."""

  cloud: str

  def __init__(self, **kwargs):
    super().__init__(valid_types=(dict,), **kwargs)

  def Decode(self, value, component_full_name, flag_values):
    """Verifies placement_group_specs dictionary of a benchmark config object.

    Args:
      value: dict mapping Placement Group Spec name string to the corresponding
        placement group spec config dict.
      component_full_name: string. Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues. Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      dict mapping Placement Group Spec name string
          to placement_group.BasePlacementGroupSpec.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    placement_group_spec_configs = super().Decode(
        value, component_full_name, flag_values
    )
    result = {}
    for placement_group_name, placement_group_spec_config in (
        placement_group_spec_configs
    ).items():
      placement_group_spec_class = placement_group.GetPlacementGroupSpecClass(
          self.cloud
      )
      result[placement_group_name] = placement_group_spec_class(
          '{}.{}'.format(
              self._GetOptionFullName(component_full_name), placement_group_name
          ),
          flag_values=flag_values,
          **placement_group_spec_config,
      )
    return result


class _RelationalDbDecoder(option_decoders.TypeVerifier):
  """Validate the relational_db dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verify relational_db dict of a benchmark config object.

    Args:
      value: dict. Config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      RelationalDbSpec built from the config passed in value.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    relational_db_config = super().Decode(
        value, component_full_name, flag_values
    )
    # LoadProvider is required for resources to be registered.
    _LoadProvider(relational_db_config, flag_values)

    cloud = relational_db_config.get('cloud')
    if not cloud or flag_values['cloud'].present:
      cloud = flag_values.cloud

    if 'engine' in relational_db_config:
      if flag_values['db_engine'].present:
        db_spec_class = relational_db_spec.GetRelationalDbSpecClass(
            cloud, flag_values['db_engine'].value
        )
      else:
        db_spec_class = relational_db_spec.GetRelationalDbSpecClass(
            cloud, relational_db_config['engine']
        )
    else:
      raise errors.Config.InvalidValue(
          'Required attribute `engine` missing from relational_db config.'
      )
    return db_spec_class(
        self._GetOptionFullName(component_full_name),
        flag_values,
        **relational_db_config,
    )


class _NonRelationalDbDecoder(option_decoders.TypeVerifier):
  """Validate the non_relational_db dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verify non_relational_db dict of a benchmark config object.

    Args:
      value: dict. Config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      _NonRelationalDbService built from the config passed in value.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    non_relational_db_config = super().Decode(
        value, component_full_name, flag_values
    )
    _LoadProvider(non_relational_db_config, flag_values)

    service_type = None
    if 'service_type' in non_relational_db_config:
      service_type = non_relational_db_config['service_type']
    if flag_values['non_relational_db_service_type'].present:
      service_type = flag_values.non_relational_db_service_type
    if not service_type:
      raise errors.Config.InvalidValue(
          'Required attribute `service_type` missing from non_relational_db '
          'config.'
      )
    db_spec_class = non_relational_db.GetNonRelationalDbSpecClass(service_type)
    return db_spec_class(
        self._GetOptionFullName(component_full_name),
        flag_values,
        **non_relational_db_config,
    )


class _TpuGroupsDecoder(option_decoders.TypeVerifier):
  """Validate the tpu dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verify tpu dict of a benchmark config object.

    Args:
      value: dict. Config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      _Tpu built from the config passed in in value.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    tpu_group_configs = super().Decode(value, component_full_name, flag_values)
    result = {}
    for tpu_group_name, tpu_group_config in tpu_group_configs.items():
      result[tpu_group_name] = _TpuGroupSpec(
          self._GetOptionFullName(component_full_name),
          tpu_group_name,
          flag_values,
          **tpu_group_config,
      )
    return result


class _MemoryStoreSpec(spec.BaseSpec):
  """Specs needed to configure a managed memory store instance."""

  @classmethod
  def _GetOptionDecoderConstructions(cls):
    """Gets decoder classes and constructor args for each configurable option.

    Returns:
      dict. Maps option name string to a (ConfigOptionDecoder class, dict) pair.
      The pair specifies a decoder class and its __init__() keyword arguments to
      construct in order to decode the named option.
    """
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'cloud': (
            option_decoders.EnumDecoder,
            {'valid_values': provider_info.VALID_CLOUDS},
        ),
        'zone': (option_decoders.StringDecoder, _NONE_OK),
        'version': (
            option_decoders.EnumDecoder,
            {
                'default': None,
                'valid_values': (
                    managed_memory_store.REDIS_VERSIONS
                    + managed_memory_store.VALKEY_VERSIONS
                ),
            },
        ),
        'service_type': (
            option_decoders.StringDecoder,
            _NONE_OK,
        ),
        'memory_store_type': (
            option_decoders.EnumDecoder,
            {
                'default': None,
                'valid_values': [
                    managed_memory_store.REDIS,
                    managed_memory_store.MEMCACHED,
                    managed_memory_store.VALKEY,
                ],
            },
        ),
    })
    return result

  @classmethod
  def _ApplyFlags(cls, config_values, flag_values):
    """Modifies config options based on runtime flag values.

    Args:
      config_values: dict mapping config option names to provided values. May be
        modified by this function.
      flag_values: flags.FlagValues. Runtime flags that may override the
        provided config values.
    """
    super()._ApplyFlags(config_values, flag_values)
    if flag_values['cloud'].present or 'cloud' not in config_values:
      config_values['cloud'] = flag_values.cloud
    if flag_values['zone'].present:
      config_values['zone'] = flag_values.zone[0]
    if flag_values['managed_memory_store_version'].present:
      config_values['version'] = flag_values.managed_memory_store_version
    if flag_values['managed_memory_store_type'].present:
      config_values['memory_store_type'] = flag_values.managed_memory_store_type
    if flag_values['managed_memory_store_service_type'].present:
      config_values['service_type'] = (
          flag_values.managed_memory_store_service_type
      )


class _MemoryStoreDecoder(option_decoders.TypeVerifier):
  """Validate the memory_store dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verify memory_store dict of a benchmark config object.

    Args:
      value: dict. Config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      _MemoryStoreSpec built from the config passed in value.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    memory_store_config = super().Decode(
        value, component_full_name, flag_values
    )
    result = _MemoryStoreSpec(
        self._GetOptionFullName(component_full_name),
        flag_values,
        **memory_store_config,
    )
    return result


class _VPNServiceSpec(spec.BaseSpec):
  """Spec needed to configure a vpn tunnel between two vm_groups.

  Since vpn_gateway may be across cloud providers we only create tunnel when
  vpn_gateway's are up and known
  """

  name: str

  def __init__(self, component_full_name, flag_values=None, **kwargs):
    super().__init__(component_full_name, flag_values=flag_values, **kwargs)
    if not self.name:
      self.name = 'pkb-vpn-svc-{}'.format(flag_values.run_uri)  # pyrefly: ignore[missing-attribute]

  @classmethod
  def _GetOptionDecoderConstructions(cls):
    """Gets decoder classes and constructor args for each configurable option.

    Returns:
      dict. Maps option name string to a (ConfigOptionDecoder class, dict) pair.
      The pair specifies a decoder class and its __init__() keyword arguments to
      construct in order to decode the named option.
    """
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'shared_key': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'name': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'tunnel_count': (
            option_decoders.IntDecoder,
            {'default': 1, 'none_ok': True},
        ),
        'gateway_count': (
            option_decoders.IntDecoder,
            {'default': 1, 'none_ok': True},
        ),
        'routing_type': (
            option_decoders.StringDecoder,
            {'default': 'static', 'none_ok': True},
        ),
        'ike_version': (
            option_decoders.IntDecoder,
            {'default': 1, 'none_ok': True},
        ),
    })
    return result

  @classmethod
  def _ApplyFlags(cls, config_values, flag_values):
    """Modifies config options based on runtime flag values.

    Args:
      config_values: dict mapping config option names to provided values. May be
        modified by this function.
      flag_values: flags.FlagValues. Runtime flags that may override the
        provided config values.
    """
    super()._ApplyFlags(config_values, flag_values)
    if flag_values['vpn_service_tunnel_count'].present:
      config_values['tunnel_count'] = flag_values.vpn_service_tunnel_count
    if flag_values['vpn_service_gateway_count'].present:
      config_values['gateway_count'] = flag_values.vpn_service_gateway_count
    if flag_values['vpn_service_name'].present:
      config_values['name'] = flag_values.vpn_service_name
    if flag_values['vpn_service_shared_key'].present:
      config_values['shared_key'] = flag_values.vpn_service_shared_key
    if flag_values['vpn_service_routing_type'].present:
      config_values['routing_type'] = flag_values.vpn_service_routing_type
    if flag_values['vpn_service_ike_version'].present:
      config_values['ike_version'] = flag_values.vpn_service_ike_version


class _VPNServiceDecoder(option_decoders.TypeVerifier):
  """Validate the vpn_service dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verify vpn_service dict of a benchmark config object.

    Args:
      value: dict. Config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      _VPNService built from the config passed in in value.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    vpn_service_config = super().Decode(value, component_full_name, flag_values)
    result = _VPNServiceSpec(
        self._GetOptionFullName(component_full_name),
        flag_values,
        **vpn_service_config,
    )
    return result


class AppGroupSpec(spec.BaseSpec):
  """Configurable options of a AppService group.

  Attributes:

  SPEC_TYPE: The class / spec name.
  app_runtime: The runtime environment (e.g. java).
  app_type: The type / workload of the app (e.g. echo).
  appservice_count: The number of app services in the group.
  """

  SPEC_TYPE = 'AppGroupSpec'
  app_runtime: str
  app_type: str
  appservice_count: int

  @classmethod
  def _GetOptionDecoderConstructions(cls):
    """Gets decoder classes and constructor args for each configurable option.

    Returns:
      dict. Maps option name string to a (ConfigOptionDecoder class, dict) pair.
      The pair specifies a decoder class and its __init__() keyword arguments
      to construct in order to decode the named option.
    """
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'app_runtime': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'app_type': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'appservice_count': (option_decoders.IntDecoder, {'default': 1}),
        'appservice_spec': (_AppServiceDecoder, {}),
    })
    return result

  @classmethod
  def _ApplyFlags(cls, config_values, flag_values):
    super()._ApplyFlags(config_values, flag_values)
    if flag_values['appservice_count'].present:
      config_values['appservice_count'] = flag_values.appservice_count
    if flag_values['app_runtime'].present:
      config_values['app_runtime'] = flag_values.app_runtime
    if flag_values['app_type'].present:
      config_values['app_type'] = flag_values.app_type


class _AppGroupsDecoder(option_decoders.TypeVerifier):
  """Verify app_groups dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verifys app_groups dictionary of a benchmark config object.

    Args:
      value: dict. Config dictionary.
      component_full_name: string. Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues. Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
     dict mapping app group name string to AppGroupSpec.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    app_group_configs = super().Decode(value, component_full_name, flag_values)
    result = {}
    for app_group_name, app_group_config in app_group_configs.items():
      result[app_group_name] = AppGroupSpec(
          '{}.{}'.format(
              self._GetOptionFullName(component_full_name), app_group_name
          ),
          flag_values=flag_values,
          **app_group_config,
      )
    return result


class _AppServiceDecoder(option_decoders.TypeVerifier):
  """Verify app_service dict of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verify app_service dict of a benchmark config object.

    Args:
      value: dict. Config dictionary.
      component_full_name: string. Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues. Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      AppService object built from config.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    config = super().Decode(value, component_full_name, flag_values)
    spec_cls = app_service.GetAppServiceSpecClass(
        flag_values.appservice or config.get('appservice')
    )
    return spec_cls(
        self._GetOptionFullName(component_full_name),
        flag_values=flag_values,
        **config,
    )


class _MessagingServiceSpec(spec.BaseSpec):
  """Specs needed to configure messaging service."""

  def __init__(self, component_full_name, flag_values=None, **kwargs):
    super().__init__(component_full_name, flag_values=flag_values, **kwargs)

  @classmethod
  def _GetOptionDecoderConstructions(cls):
    """Gets decoder classes and constructor args for each configurable option.

    Returns:
      dict. Maps option name string to a (ConfigOptionDecoder class, dict) pair.
      The pair specifies a decoder class and its __init__() keyword arguments to
      construct in order to decode the named option.
    """
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'cloud': (
            option_decoders.EnumDecoder,
            {'valid_values': provider_info.VALID_CLOUDS},
        ),
        # TODO(odiego): Add support for push delivery mechanism
        'delivery': (option_decoders.EnumDecoder, {'valid_values': ('pull',)}),
    })
    return result

  @classmethod
  def _ApplyFlags(cls, config_values, flag_values):
    """Modifies config options based on runtime flag values.

    Args:
      config_values: dict mapping config option names to provided values. May be
        modified by this function.
      flag_values: flags.FlagValues. Runtime flags that may override the
        provided config values.
    """
    super()._ApplyFlags(config_values, flag_values)
    if flag_values['cloud'].present or 'cloud' not in config_values:
      config_values['cloud'] = flag_values.cloud
    # TODO(odiego): Handle delivery when adding more delivery mechanisms


class _MessagingServiceDecoder(option_decoders.TypeVerifier):
  """Validate the messaging_service dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verify messaging_service dict of a benchmark config object.

    Args:
      value: dict. Config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      _MessagingServiceSpec object built from the config passed in in value.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    messaging_service_config = super().Decode(
        value, component_full_name, flag_values
    )
    result = _MessagingServiceSpec(
        self._GetOptionFullName(component_full_name),
        flag_values,
        **messaging_service_config,
    )
    return result


class _DataDiscoveryServiceSpec(spec.BaseSpec):
  """Specs needed to configure data discovery service."""

  @classmethod
  def _GetOptionDecoderConstructions(cls):
    """Gets decoder classes and constructor args for each configurable option.

    Returns:
      dict. Maps option name string to a (ConfigOptionDecoder class, dict) pair.
      The pair specifies a decoder class and its __init__() keyword arguments to
      construct in order to decode the named option.
    """
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'cloud': (
            option_decoders.EnumDecoder,
            {'valid_values': provider_info.VALID_CLOUDS},
        ),
        'service_type': (
            option_decoders.EnumDecoder,
            {
                'default': data_discovery_service.GLUE,
                'valid_values': [
                    data_discovery_service.GLUE,
                ],
            },
        ),
    })
    return result

  @classmethod
  def _ApplyFlags(cls, config_values, flag_values):
    """Modifies config options based on runtime flag values.

    Args:
      config_values: dict mapping config option names to provided values. May be
        modified by this function.
      flag_values: flags.FlagValues. Runtime flags that may override the
        provided config values.
    """
    super()._ApplyFlags(config_values, flag_values)
    if flag_values['cloud'].present or 'cloud' not in config_values:
      config_values['cloud'] = flag_values.cloud


class _DataDiscoveryServiceDecoder(option_decoders.TypeVerifier):
  """Validate the data_discovery_service dict of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verify data_discovery_service dict of a benchmark config object.

    Args:
      value: dict. Config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      _DataDiscoveryServiceSpec object built from the config passed in value.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    if value is None:
      value = {}
    data_discovery_service_config = super().Decode(
        value, component_full_name, flag_values
    )
    result = _DataDiscoveryServiceSpec(
        self._GetOptionFullName(component_full_name),
        flag_values,
        **data_discovery_service_config,
    )
    return result


class _KeyDecoder(option_decoders.TypeVerifier):
  """Validates the key dict of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verifies the key dict of a benchmark config object."""
    key_config = super().Decode(value, component_full_name, flag_values)
    if 'cloud' in key_config:
      providers.LoadProvider(key_config['cloud'])
      key_spec_class = key.GetKeySpecClass(key_config['cloud'])
    else:
      raise errors.Config.InvalidValue(
          'Required attribute "cloud" missing from "key" config.'
      )
    return key_spec_class(  # pyrefly: ignore[not-callable]
        self._GetOptionFullName(component_full_name), flag_values, **key_config
    )


class BenchmarkConfigSpec(spec.BaseSpec):
  """Configurable options of a benchmark run.

  Attributes:
    description: None or string. Description of the benchmark to run.
    name: Optional. The name of the benchmark
    flags: dict. Values to use for each flag while executing the benchmark.
    vm_groups: dict mapping VM group name string to _VmGroupSpec. Configurable
      options for each VM group used by the benchmark.
  """

  vm_groups: dict[str, vm_group_decoders.VmGroupSpec]
  agent_sandbox: agent_sandbox_spec.BaseAgentSandboxConfigSpec | None
  container_cluster: container_spec.ContainerClusterSpec | None
  container_registry: container_spec.ContainerRegistrySpec | None

  def __init__(self, component_full_name, expected_os_types=None, **kwargs):
    """Initializes a BenchmarkConfigSpec.

    Args:
      component_full_name: string. Fully qualified name of the benchmark config
        dict within the config file.
      expected_os_types: Optional series of strings from os_types.ALL.
      **kwargs: Keyword arguments for the BaseSpec constructor.

    Raises:
      errors.Config.InvalidValue: If expected_os_types is provided and any of
          the VM groups are configured with an OS type that is not included.
    """
    super().__init__(component_full_name, **kwargs)
    if expected_os_types is not None:
      mismatched_os_types = []
      for group_name, group_spec in sorted(self.vm_groups.items()):
        if group_spec.os_type not in expected_os_types:
          mismatched_os_types.append(
              '{}.vm_groups[{}].os_type: {}'.format(
                  component_full_name,
                  repr(group_name),
                  repr(group_spec.os_type),
              )
          )
      if mismatched_os_types:
        raise errors.Config.InvalidValue(
            'VM groups in {} may only have the following OS types: {}. The '
            'following VM group options are invalid:{}{}'.format(
                component_full_name,
                ', '.join(repr(os_type) for os_type in expected_os_types),
                os.linesep,
                os.linesep.join(mismatched_os_types),
            )
        )

  @classmethod
  def _GetOptionDecoderConstructions(cls):
    """Gets decoder classes and constructor args for each configurable option.

    Can be overridden by derived classes to add options or impose additional
    requirements on existing options.

    Returns:
      dict. Maps option name string to a (ConfigOptionDecoder class, dict) pair.
      The pair specifies a decoder class and its __init__() keyword arguments
      to construct in order to decode the named option.
    """
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'description': (option_decoders.StringDecoder, {'default': None}),
        'name': (option_decoders.StringDecoder, {'default': None}),
        'flags': (
            option_decoders.TypeVerifier,
            {'default': None, 'none_ok': True, 'valid_types': (dict,)},
        ),
        'vm_groups': (vm_group_decoders.VmGroupsDecoder, {'default': {}}),
        'ai_agent_service': (
            ai_agent_service_spec.AiAgentServiceDecoder,
            {'default': None},
        ),
        'agent_sandbox': (
            agent_sandbox_spec.AgentSandboxConfigDecoder,
            {'default': None, 'none_ok': True},
        ),
        'placement_group_specs': (_PlacementGroupSpecsDecoder, {'default': {}}),
        'container_cluster': (
            container_spec.ContainerClusterSpecDecoder,
            {'default': None},
        ),
        'container_registry': (
            container_spec.ContainerRegistryDecoder,
            {'default': None},
        ),
        'container_specs': (
            container_spec.ContainerSpecsDecoder,
            {'default': None},
        ),
        'cluster': (_ClusterDecoder, {'default': None}),
        'dpb_service': (_DpbServiceDecoder, {'default': None}),
        'relational_db': (_RelationalDbDecoder, {'default': None}),
        'tpu_groups': (_TpuGroupsDecoder, {'default': {}}),
        'edw_compute_resource': (_EdwComputeResourceDecoder, {'default': None}),
        'edw_service': (_EdwServiceDecoder, {'default': None}),
        'example_resource': (_ExampleResourceDecoder, {'default': None}),
        'spanner_omni_cluster': (
            _SpannerOmniClusterDecoder,
            {'default': None},
        ),
        'base_job': (_BaseJobDecoder, {'default': None}),
        'memory_store': (_MemoryStoreDecoder, {'default': None}),
        'vpn_service': (_VPNServiceDecoder, {'default': None}),
        'app_groups': (_AppGroupsDecoder, {'default': {}}),
        'vpc_peering': (
            option_decoders.BooleanDecoder,
            {
                'default': False,
                'none_ok': True,
            },
        ),
        'non_relational_db': (
            _NonRelationalDbDecoder,
            {
                'default': None,
                'none_ok': True,
            },
        ),
        'messaging_service': (
            _MessagingServiceDecoder,
            {
                'default': None,
            },
        ),
        'ai_model': (_ManagedAiModelSpecDecoder, {'default': None}),
        'pinecone': (
            pinecone_resource_spec.PineconeResourcesDecoder,
            {'default': None},
        ),
        'vvs': (
            vvs_resource_spec.VVSResourcesDecoder,
            {'default': None},
        ),
        'data_discovery_service': (
            _DataDiscoveryServiceDecoder,
            {
                'default': None,
                'none_ok': True,
            },
        ),
        'key': (
            _KeyDecoder,
            {
                'default': None,
                'none_ok': True,
            },
        ),
        # A place to hold temporary data
        'temporary': (
            option_decoders.TypeVerifier,
            {'default': None, 'none_ok': True, 'valid_types': (dict,)},
        ),
    })
    return result

  def _DecodeAndInit(self, component_full_name, config, decoders, flag_values):
    """Initializes spec attributes from provided config option values.

    Args:
      component_full_name: string. Fully qualified name of the configurable
        component containing the config options.
      config: dict mapping option name string to option value.
      decoders: OrderedDict mapping option name string to ConfigOptionDecoder.
      flag_values: flags.FlagValues. Runtime flags that may override provided
        config option values. These flags have already been applied to the
        current config, but they may be passed to the decoders for propagation
        to deeper spec constructors.
    """
    # Decode benchmark-specific flags first and use them while decoding the
    # rest of the BenchmarkConfigSpec's options.
    decoders = decoders.copy()
    self.flags = config.get('flags')
    with self.RedirectFlags(flag_values):
      super()._DecodeAndInit(component_full_name, config, decoders, flag_values)

  @contextlib.contextmanager
  def RedirectFlags(self, flag_values):
    """Redirects flag reads and writes to the benchmark-specific flags object.

    Args:
      flag_values: flags.FlagValues object. Within the enclosed code block,
        reads and writes to this object are redirected to self.flags.

    Yields:
      context manager that redirects flag reads and writes.
    """
    with flag_util.OverrideFlags(flag_values, self.flags):
      yield
