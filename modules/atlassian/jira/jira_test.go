// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func TestOpenBindsDefiningSession(t *testing.T) {
	rt, _, buildErr := moduleloader.ConstructDocsRuntimeFromTOML(slog.Default(), "[modules.jira]")
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	dep := &scriptrt.Script{Name: "helper.star", Contents: `
def open_all():
    return (jira.open("nope"), jira.legacy.open("nope", "P", "Bug"), jira.sm.legacy.open("nope", 1, 2))`}
	root := &scriptrt.Script{Name: "root.star", Contents: `load("helper.star", "open_all")
regular, legacy, sm = open_all()`}
	for _, validation := range []bool{false, true} {
		opts := []scriptrt.SessionOption{scriptrt.WithDependencyScripts(map[string]*scriptrt.Script{dep.Name: dep})}
		if validation {
			opts = append(opts, scriptrt.WithMetadataValidationSession())
		}
		s, err := rt.LoadScript(root, opts...)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"regular", "legacy", "sm"} {
			v, getErr := s.GetGlobal(name)
			if getErr != nil {
				t.Fatal(getErr)
			}
			value, convertErr := scriptrt.FromStarValue(v)
			if convertErr != nil {
				t.Fatal(convertErr)
			}
			conn, ok := value.(*Connection)
			if !ok {
				conn = value.(*ServiceManagementLegacyConnection).conn
			}
			if conn.Name != "nope" || conn.session == nil || conn.session.GetScript().Name != dep.Name {
				t.Fatalf("%s did not bind the defining script", name)
			}
		}
	}
	w := workertest.NewRecordingWorker()
	registerActivities(w, newJiraClientProvider(nil))
	fn := w.Activities["jira/serverinfo"].(func(context.Context, serverInfoArgs) (*serverInfoResult, error))
	if _, err := fn(t.Context(), serverInfoArgs{Connection: &Connection{Name: "nope"}}); err == nil || !strings.Contains(err.Error(), `connection "nope" not found`) {
		t.Fatalf("unknown connection at activity execution: %v", err)
	}
}

func TestAttachUsesWorkflowTimeout(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(ctx context.Context, args workItemAttachArgs) (*workItemAttachResult, error) {
		info := activity.GetInfo(ctx)
		if info.StartToCloseTimeout != 5*time.Minute || info.ScheduleToCloseTimeout != 3*time.Hour || args.File.FileSource != "jira:example" || args.WorkItem.Key != "TEST-1" {
			t.Errorf("changed attach arguments or timeouts: %+v, %s / %s", args, info.StartToCloseTimeout, info.ScheduleToCloseTimeout)
		}
		return &workItemAttachResult{}, nil
	}, activity.RegisterOptions{Name: "jira/workitem.attach"})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		wi := &WorkItem{Key: "TEST-1", ConnectionName: "example"}
		_, err := wi.executeWorkItemAttach(ctx, scriptrt.NewFile("test.txt", "jira:example", "attachment"))
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}
