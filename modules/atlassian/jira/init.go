// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/entrypointpoller"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	modules.Register(ModuleName, modules.Spec[*ModuleConfig]{
		Starlark:  jiraStarlark,
		Workflows: registerWorkflows,
		Activities: func(cfg *ModuleConfig, infra modules.Infra, w worker.ActivityRegistrar) error {
			clients := newJiraClientProvider(cfg.Connections)
			registerActivities(w, clients)
			registerSMActivities(w, clients)
			registerAssetsActivities(w, clients)
			for name, conn := range cfg.Connections {
				if conn.URL != "" {
					infra.RegisterFileSource(scriptrt.FileSourceSpec{
						Name:   ModuleName + ":" + name,
						Source: jiraFileSource{clients: clients, connectionName: name},
					})
				}
			}
			return nil
		},
		Schedules: schedules,
	})
}

func registerWorkflows(r modules.WorkflowRegistrar) error {
	poller := entrypointpoller.New(ModuleName, scriptrt.EntrypointTypeOnJiraRequestQuery, startWorkflowWhenFilter,
		defaultRequestQueryPollingInterval, r.GetEntrypoints, r.ExecuteWorkflow, r.TaskQueue)
	r.RegisterWorkflow(poller.WorkflowName(), poller.Workflow())
	if r.Has(signalstore.ModuleName) {
		signalstore.RegisterPollerWorkflow(r.RegisterWorkflow, ModuleName, workItemCaseJQLSignalKind, workItemCaseJQLSignalFilter,
			&signalstore.PollerOptions{FilterBatchSize: workItemCaseJQLBatchSize})
	}
	return nil
}

func schedules(cfg *ModuleConfig, env modules.ScheduleEnv) []client.ScheduleOptions {
	specs := []client.ScheduleOptions{entrypointpoller.ScheduleSpec(ModuleName, scriptrt.EntrypointTypeOnJiraRequestQuery, defaultRequestQueryPollingInterval, env.TaskQueue)}
	if env.Has(signalstore.ModuleName) {
		interval := cfg.CaseJQLPollingInterval
		if interval <= 0 {
			interval = defaultRequestQueryPollingInterval
		}
		specs = append(specs, signalstore.PollerSchedule(ModuleName, workItemCaseJQLSignalKind, interval, env.TaskQueue))
	}
	return specs
}
