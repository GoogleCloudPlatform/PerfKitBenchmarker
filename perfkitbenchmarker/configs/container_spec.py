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
"""Classes that verify and transform configuration input for containers.

See perfkitbenchmarker/configs/__init__.py for more information about
configuration files.
"""

from typing import Any

from absl import flags
from perfkitbenchmarker import custom_virtual_machine_spec
from perfkitbenchmarker import errors
from perfkitbenchmarker import provider_info
from perfkitbenchmarker import providers
from perfkitbenchmarker import virtual_machine_spec
from perfkitbenchmarker.configs import option_decoders
from perfkitbenchmarker.configs import spec
from perfkitbenchmarker.configs import swap_config_spec
from perfkitbenchmarker.resources import kubernetes_inference_server_spec


_DEFAULT_VM_COUNT = 1
KUBERNETES = 'Kubernetes'
DEFAULT_NODEPOOL = 'default'


class ContainerSpec(spec.BaseSpec):
  """Class containing options for creating containers."""

  def __init__(
      self,
      component_full_name: str,
      flag_values: flags.FlagValues | None = None,
      **kwargs: Any,
  ):
    super().__init__(component_full_name, flag_values, **kwargs)
    self.cpus: float
    self.memory: int
    self.command: list[str]
    self.image: str
    self.container_port: int
    self.static_image: bool

  @classmethod
  def _ApplyFlags(
      cls, config_values: dict[str, Any], flag_values: flags.FlagValues
  ):
    """Apply flag settings to the container spec."""
    super()._ApplyFlags(config_values, flag_values)
    if flag_values['image'].present:
      config_values['image'] = flag_values.image
    if flag_values['static_container_image'].present:
      config_values['static_image'] = flag_values.static_container_image

  @classmethod
  def _GetOptionDecoderConstructions(cls):
    """Gets decoder classes and constructor args for each configurable option.

    Can be overridden by derived classes to add options or impose additional
    requirements on existing options.

    Returns:
      dict. Maps option name string to a (ConfigOptionDecoder class, dict) pair.
          The pair specifies a decoder class and its __init__() keyword
          arguments to construct in order to decode the named option.
    """
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'image': (option_decoders.StringDecoder, {'default': None}),
        'static_image': (option_decoders.BooleanDecoder, {'default': False}),
        'cpus': (option_decoders.FloatDecoder, {'default': None}),
        'memory': (
            custom_virtual_machine_spec.MemoryDecoder,
            {'default': None},
        ),
        'command': (_CommandDecoder, {}),
        'container_port': (option_decoders.IntDecoder, {'default': 8080}),
    })
    return result


class _CommandDecoder(option_decoders.ListDecoder):
  """Decodes the command/arg list for containers."""

  def __init__(self, **kwargs):
    super().__init__(
        default=None,
        none_ok=True,
        item_decoder=option_decoders.StringDecoder(),
        **kwargs,
    )


class ContainerRegistrySpec(spec.BaseSpec):
  """Spec containing options for creating a Container Registry."""

  def __init__(
      self,
      component_full_name: str,
      flag_values: flags.FlagValues | None = None,
      **kwargs: Any,
  ):
    super().__init__(component_full_name, flag_values=flag_values, **kwargs)
    self.spec: dict[str, Any] | None
    self.cloud: str
    registry_spec = getattr(self.spec, self.cloud, {})
    self.project: str | None = registry_spec.get('project')
    self.zone: str | None = registry_spec.get('zone')
    self.name: str | None = registry_spec.get('name')

  @classmethod
  def _ApplyFlags(
      cls, config_values: dict[str, Any], flag_values: flags.FlagValues
  ):
    """Apply flag values to the spec."""
    super()._ApplyFlags(config_values, flag_values)
    if flag_values['cloud'].present or 'cloud' not in config_values:
      config_values['cloud'] = flag_values.cloud
    updated_spec = {}
    if flag_values['project'].present:
      updated_spec['project'] = flag_values.project
    if flag_values['zone'].present:
      updated_spec['zone'] = flag_values.zone[0]
    cloud = config_values['cloud']
    cloud_spec = config_values.get('spec', {}).get(cloud, {})
    cloud_spec.update(updated_spec)
    config_values['spec'] = {cloud: cloud_spec}

  @classmethod
  def _GetOptionDecoderConstructions(cls) -> dict[str, Any]:
    """Gets decoder classes and constructor args for each configurable option.

    Can be overridden by derived classes to add options or impose additional
    requirements on existing options.

    Returns:
      dict. Maps option name string to a (ConfigOptionDecoder class, dict) pair.
          The pair specifies a decoder class and its __init__() keyword
          arguments to construct in order to decode the named option.
    """
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'cloud': (option_decoders.StringDecoder, {}),
        'spec': (spec.PerCloudConfigDecoder, {'default': {}}),
    })
    return result


class ContainerRegistryDecoder(option_decoders.TypeVerifier):
  """Validates the container_registry dictionary of a benchmark config."""

  def Decode(self, value, component_full_name, flag_values):
    """Verifies container_registry dictionary of a benchmark config object.

    Args:
      value: dict mapping VM group name string to the corresponding container
        spec config dict.
      component_full_name: string. Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues. Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      dict mapping container spec name string to ContainerSpec.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    vm_group_config = super().Decode(value, component_full_name, flag_values)
    return ContainerRegistrySpec(
        self._GetOptionFullName(component_full_name),
        flag_values=flag_values,
        **vm_group_config,
    )


class ContainerSpecsDecoder(option_decoders.TypeVerifier):
  """Validates the container_specs dictionary of a benchmark config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verifies container_specs dictionary of a benchmark config object.

    Args:
      value: dict mapping VM group name string to the corresponding container
        spec config dict.
      component_full_name: string. Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues. Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      dict mapping container spec name string to ContainerSpec.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    container_spec_configs = super().Decode(
        value, component_full_name, flag_values
    )
    result = {}
    for spec_name, spec_config in container_spec_configs.items():
      result[spec_name] = ContainerSpec(
          '{}.{}'.format(
              self._GetOptionFullName(component_full_name), spec_name
          ),
          flag_values=flag_values,
          **spec_config,
      )
    return result


class NodepoolSpec(spec.BaseSpec):
  """Configurable options of a Nodepool.

  Attributes:
    vm_spec: The vm spec which defines the nodepool.
    max_pods: Optional maximum number of pods per node in the nodepool.
  """

  vm_spec: virtual_machine_spec.BaseVmSpec

  def __init__(
      self, component_full_name, group_name, flag_values=None, **kwargs
  ):
    super().__init__(
        '{}.{}'.format(component_full_name, group_name),
        flag_values=flag_values,
        **kwargs,
    )
    self.vm_count: int
    self.min_vm_count: int | None
    self.max_vm_count: int | None
    self.max_pods: int | None
    self.vm_spec: virtual_machine_spec.BaseVmSpec
    self.machine_families: list[str] | None
    self.sandbox_config: SandboxSpec | None
    # For GCP TPUs:
    self.tpu_topology: str | None
    self.tpu_count: int | None
    self.swap_config: swap_config_spec.SwapConfigSpec | None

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
        'machine_families': (
            option_decoders.ListDecoder,
            {'item_decoder': option_decoders.StringDecoder(), 'default': None},
        ),
        'vm_count': (
            option_decoders.IntDecoder,
            {'default': _DEFAULT_VM_COUNT, 'min': 0},
        ),
        'min_vm_count': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True, 'min': 0},
        ),
        'max_vm_count': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True, 'min': 0},
        ),
        'max_pods': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True, 'min': 1},
        ),
        'vm_spec': (spec.PerCloudConfigDecoder, {}),
        'sandbox_config': (_SandboxDecoder, {'default': None}),
        'tpu_topology': (option_decoders.StringDecoder, {'default': None}),
        'tpu_count': (option_decoders.IntDecoder, {'default': None}),
        'swap_config': (
            swap_config_spec.SwapConfigDecoder,
            {'default': None},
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
    if flag_values['container_cluster_num_vms'].present:
      config_values['vm_count'] = flag_values.container_cluster_num_vms
    if flag_values['k8s_machine_families'].present:
      config_values['machine_families'] = flag_values.k8s_machine_families

    # Need to apply the first zone in the zones flag, if specified,
    # to the spec. _NodepoolSpec does not currently support
    # running in multiple zones in a single PKB invocation.
    if flag_values['zone'].present:
      for cloud in config_values['vm_spec']:
        config_values['vm_spec'][cloud]['zone'] = flag_values.zone[0]


class _NodepoolsDecoder(option_decoders.TypeVerifier):
  """Validate the nodepool dictionary of a nodepools config object."""

  def Decode(self, value, component_full_name, flag_values):
    """Verify Nodepool dict of a benchmark config object.

    Args:
      value: dict. Config dictionary
      component_full_name: string.  Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues.  Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      _NodepoolsDecoder built from the config passed in value.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    nodepools_configs = super().Decode(value, component_full_name, flag_values)
    result = {}
    for nodepool_name, nodepool_config in nodepools_configs.items():
      result[nodepool_name] = NodepoolSpec(
          self._GetOptionFullName(component_full_name),
          nodepool_name,
          flag_values,
          **nodepool_config,
      )
    return result


class SandboxSpec(spec.BaseSpec):
  """Configurable options for sandboxed node pools."""

  def __init__(self, *args, **kwargs):
    self.type: str = None  # pyrefly: ignore[bad-assignment]
    super().__init__(*args, **kwargs)

  @classmethod
  def _GetOptionDecoderConstructions(cls):
    """Gets decoder classes and constructor args for each configurable option.

    Can be overridden by derived classes to add options or impose additional
    requirements on existing options.

    Returns:
      dict. Maps option name string to a (ConfigOptionDecoder class, dict) pair.
          The pair specifies a decoder class and its __init__() keyword
          arguments to construct in order to decode the named option.
    """
    result = super()._GetOptionDecoderConstructions()
    result.update({
        'type': (
            option_decoders.StringDecoder,
            {'none_ok': True, 'default': None},
        ),
    })
    return result

  def ToSandboxFlag(self):
    """Returns the string value to pass to gcloud's --sandbox flag."""
    return 'type=%s' % (self.type,)


class _SandboxDecoder(option_decoders.TypeVerifier):
  """Decodes the sandbox configuration option of a nodepool."""

  def Decode(self, value, component_full_name, flag_values):
    """Decodes the sandbox configuration option of a nodepool.

    Args:
      value: Dictionary with the sandbox config.
      component_full_name: string. Fully qualified name of the configurable
        component containing the config option.
      flag_values: flags.FlagValues. Runtime flag values to be propagated to
        BaseSpec constructors.

    Returns:
      Returns the decoded _SandboxSpec.

    Raises:
      errors.Config.InvalidValue upon invalid input value.
    """
    super().Decode(value, component_full_name, flag_values)
    return SandboxSpec(
        self._GetOptionFullName(component_full_name),
        flag_values=flag_values,
        **value,
    )


class ContainerClusterSpec(spec.BaseSpec):
  """Spec containing info needed to create a container cluster.

  Attributes:
    cloud: The cloud to create the container cluster in.
    enable_vpa: Whether to enable vertical pod autoscaler.
    nodepools: A dictionary of nodepool names to nodepool/vm_specs.
    inference_server: If specified, spins up an AI/inference server.
    poll_for_events: Whether to background poll for k8s events.
    static_cluster: The name of the static cluster to use for the container
      cluster.
    type: Mostly Standard or Auto.
    vm_spec: The vm spec to use for the default nodepool.
    vm_count: The number of nodes to create for the default nodepool.
    min_vm_count: The minimum number of nodes for autoscaling.
    max_vm_count: The maximum number of nodes for autoscaling.
    max_pods: Optional maximum number of pods per node for the default nodepool
      (and inherited by secondary nodepools unless overridden).
    tpu_topology: The TPU topology of the default nodepool.
    tpu_count: The number of TPUs per node for the default nodepool.
    enable_aam: Whether to enable automatic application monitoring.
    enable_network_policy: Whether to enable Kubernetes NetworkPolicy
      enforcement on the cluster's CNI/dataplane.
  """

  cloud: str
  enable_vpa: bool
  nodepools: dict[str, NodepoolSpec]
  inference_server: (
      kubernetes_inference_server_spec.BaseInferenceServerConfigSpec | None
  )
  poll_for_events: bool
  static_cluster: str | None
  type: str
  vm_spec: virtual_machine_spec.BaseVmSpec
  machine_families: list[str] | None
  vm_count: int
  min_vm_count: int | None
  max_vm_count: int | None
  max_pods: int | None
  tpu_topology: str | None
  tpu_count: int | None
  enable_aam: bool
  enable_network_policy: bool

  def __init__(self, component_full_name, flag_values=None, **kwargs):
    super().__init__(component_full_name, flag_values=flag_values, **kwargs)
    self.tpu_topology: str | None
    self.tpu_count: int | None
    vm_config = getattr(self.vm_spec, self.cloud, None)
    if vm_config is None:
      raise errors.Config.MissingOption(
          '{0}.cloud is "{1}", but {0}.vm_spec does not contain a '
          'configuration for "{1}".'.format(component_full_name, self.cloud)
      )
    # LoadProvider to load the relevant VmSpec subclasses before fetching one.
    ignore_package_requirements = (
        getattr(flag_values, 'ignore_package_requirements', True)
        if flag_values
        else True
    )
    providers.LoadProvider(self.cloud, ignore_package_requirements)
    vm_spec_class = virtual_machine_spec.GetVmSpecClass(
        self.cloud, provider_info.DEFAULT_VM_PLATFORM
    )
    self.vm_spec = vm_spec_class(
        '{}.vm_spec.{}'.format(component_full_name, self.cloud),
        flag_values=flag_values,
        **vm_config,
    )
    nodepools = {}
    for nodepool_name, nodepool_spec in sorted(self.nodepools.items()):
      if nodepool_name == DEFAULT_NODEPOOL:
        raise errors.Config.InvalidValue(
            'Nodepool name {} is reserved for use during cluster creation. '
            'Please rename nodepool'.format(nodepool_name)
        )
      nodepool_config = getattr(nodepool_spec.vm_spec, self.cloud, None)
      if nodepool_config is None:
        raise errors.Config.MissingOption(
            '{0}.cloud is "{1}", but {0}.vm_spec does not contain a '
            'configuration for "{1}".'.format(component_full_name, self.cloud)
        )
      nodepool_spec.vm_spec = vm_spec_class(
          '{}.vm_spec.{}'.format(component_full_name, self.cloud),
          flag_values=flag_values,
          **nodepool_config,
      )
      nodepools[nodepool_name] = nodepool_spec

    self.nodepools = nodepools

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
        'static_cluster': (
            option_decoders.StringDecoder,
            {'default': None, 'none_ok': True},
        ),
        'cloud': (
            option_decoders.EnumDecoder,
            {'valid_values': provider_info.VALID_CLOUDS},
        ),
        'type': (
            option_decoders.StringDecoder,
            {
                'default': KUBERNETES,
            },
        ),
        'vm_count': (
            option_decoders.IntDecoder,
            {'default': _DEFAULT_VM_COUNT, 'min': 0},
        ),
        'min_vm_count': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True, 'min': 0},
        ),
        'max_vm_count': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True, 'min': 0},
        ),
        'poll_for_events': (
            option_decoders.BooleanDecoder,
            {'default': True, 'none_ok': True},
        ),
        # vm_spec is used to define the machine type for the default nodepool
        'vm_spec': (spec.PerCloudConfigDecoder, {}),
        # Also used for the default nodepool.
        'machine_families': (
            option_decoders.ListDecoder,
            {'item_decoder': option_decoders.StringDecoder(), 'default': None},
        ),
        # nodepools specifies a list of additional nodepools to create alongside
        # the default nodepool (nodepool created on cluster creation).
        'nodepools': (_NodepoolsDecoder, {'default': {}, 'none_ok': True}),
        'inference_server': (
            kubernetes_inference_server_spec.InferenceServerConfigDecoder,
            {'default': None, 'none_ok': True},
        ),
        'enable_vpa': (
            option_decoders.BooleanDecoder,
            {'default': False},
        ),
        'enable_aam': (
            option_decoders.BooleanDecoder,
            {'default': False},
        ),
        'enable_network_policy': (
            option_decoders.BooleanDecoder,
            {'default': False},
        ),
        'max_pods': (
            option_decoders.IntDecoder,
            {'default': None, 'none_ok': True, 'min': 1},
        ),
        'tpu_topology': (option_decoders.StringDecoder, {'default': None}),
        'tpu_count': (option_decoders.IntDecoder, {'default': None}),
    })
    return result

  @classmethod
  def _ApplyFlags(cls, config_values, flag_values):
    super()._ApplyFlags(config_values, flag_values)
    if flag_values['cloud'].present or 'cloud' not in config_values:
      config_values['cloud'] = flag_values.cloud
    if flag_values['container_cluster_type'].present:
      config_values['type'] = flag_values.container_cluster_type
    if flag_values['container_cluster_num_vms'].present:
      config_values['vm_count'] = flag_values.container_cluster_num_vms
    if flag_values['k8s_machine_families'].present:
      config_values['machine_families'] = flag_values.k8s_machine_families

    # Need to apply the first zone in the zones flag, if specified,
    # to the spec. ContainerClusters do not currently support
    # running in multiple zones in a single PKB invocation.
    if flag_values['zone'].present:
      for cloud in config_values['vm_spec']:
        config_values['vm_spec'][cloud]['zone'] = flag_values.zone[0]


class ContainerClusterSpecDecoder(option_decoders.TypeVerifier):
  """Validates a ContainerClusterSpec dictionary."""

  def Decode(self, value, component_full_name, flag_values):
    """Verifies container_cluster dictionary of a benchmark config object."""
    cluster_config = super().Decode(value, component_full_name, flag_values)
    if cluster_config is None:
      return None

    return ContainerClusterSpec(
        self._GetOptionFullName(component_full_name),
        flag_values=flag_values,
        **cluster_config,
    )
