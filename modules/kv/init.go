// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kv

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers kv in onboarding.
	modules.RegisterModuleDescriptor("kv", modules.ModuleRegistration{})
	modules.Register("kv", modules.Spec[*ModuleConfig]{
		Starlark: kvStarlark,
		Activities: func(_ *ModuleConfig, infra modules.Infra, w worker.ActivityRegistrar) error {
			a := NewActivities(infra.Pool)
			get.Register(w, a.Get)
			exists.Register(w, a.Exists)
			set.Register(w, a.Set)
			deleteKey.Register(w, a.Delete)
			list.Register(w, a.List)
			return nil
		},
	})
}
