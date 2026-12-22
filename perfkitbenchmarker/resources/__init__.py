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
"""Init file for the resources package for ResourceType & SpecClasses."""

from perfkitbenchmarker import import_util
# Eagerly register lightweight, SDK-free resource flags before flag parsing
# while keeping LoadModules() lazy (mirroring providers/__init__.py).
from perfkitbenchmarker.resources import spanner_omni_flags  # pylint: disable=unused-import


def LoadModules():
  list(import_util.LoadModulesForPath(__path__, __name__))
