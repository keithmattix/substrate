// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package ateinstall embeds the default SandboxConfig manifests, for installs
// that apply them without reading this directory.
package ateinstall

import _ "embed"

// GVisorSandboxConfig is sandboxconfig-gvisor.yaml.
//
//go:embed sandboxconfig-gvisor.yaml
var GVisorSandboxConfig []byte

// MicroVMSandboxConfigTemplate is sandboxconfig-microvm.yaml.tmpl. Its
// ${ASSET_BUCKET_NAME} and ${BUCKET_SCHEME} placeholders name where the
// microVM assets are staged.
//
//go:embed sandboxconfig-microvm.yaml.tmpl
var MicroVMSandboxConfigTemplate []byte
