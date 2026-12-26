// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian/jira"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func staticJira(t *testing.T, config string) (*ModuleLoadResult, *workertest.RecordingWorker) {
	t.Helper()
	parsed, err := NewConfigFromTOML(config)
	if err != nil {
		t.Fatal(err)
	}
	w := workertest.NewRecordingWorker()
	infra := NoopModuleInfra()
	m := core.NewWorkflowMinimal(nil, scriptrt.NewRuntime(infra.Logger), w, infra.TenantWorkflowExecutor)
	result, err := NewModulesFromParsedTOMLConfig(t.Context(), parsed, nil, nil, infra.Logger, m)
	if err != nil {
		t.Fatal(err)
	}
	return result, w
}

func TestJiraActivityAndReopenedFileShareTenantClient(t *testing.T) {
	if _, _, err := ConstructDocsRuntimeFromTOML(NoopModuleInfra().Logger, "[modules.jira.connections.bad]\nurl='https://unused.example.org'"); err == nil || !strings.Contains(err.Error(), "validation failed") {
		t.Fatalf("missing authentication: %v", err)
	}
	file := scriptrt.NewFile("attachment", "jira:example", "/download/attachment")
	var checks []func()
	for _, id := range []string{"static", "first", "second"} {
		var probes atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/rest/api/2/serverInfo":
				probes.Add(1)
				fallthrough
			case "/rest/api/3/serverInfo":
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"deploymentType":"Cloud","serverTitle":%q}`, id)
			case "/download/attachment":
				fmt.Fprint(w, id)
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(server.Close)
		config := fmt.Sprintf(`[modules.jira.connections.disabled]
[modules.jira.connections.example]
url=%q
authentication.basic.username="test"
authentication.basic.password="test"`, server.URL)
		ctx := t.Context()
		var fn any
		if id == "static" {
			_, w := staticJira(t, config)
			fn = w.Activities["jira/serverinfo"]
		} else {
			build, err := buildDynamicActivity(id, config, NoopModuleInfra())
			if err != nil {
				t.Fatal(err)
			}
			fn, _ = build.activities["jira"].Get("serverinfo")
			ctx = scriptrt.WithFileSourceRegistry(ctx, build.fileSources)
		}
		if fn == nil || probes.Load() != 0 || scriptrt.FileSourceRegistryFromContext(ctx).Get("jira:disabled") != nil {
			t.Fatalf("unexpected activity or file setup for %s", id)
		}
		// Exercise all three only after the last build could have replaced a shared registry.
		checks = append(checks, func() {
			env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
			env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: "jira/serverinfo"})
			out, err := env.ExecuteActivity("jira/serverinfo", map[string]any{"Connection": map[string]string{"Name": "example"}})
			if err != nil {
				t.Fatal(err)
			}
			var result struct{ Info struct{ ServerTitle string } }
			if err = out.Get(&result); err != nil || result.Info.ServerTitle != id {
				t.Fatalf("%s: %+v, %v", id, result, err)
			}
			body, err := file.Open(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer body.Close()
			data, err := io.ReadAll(body)
			if err != nil || string(data) != id || probes.Load() != 1 {
				t.Fatalf("%s: attachment %q, %d detections, %v", id, data, probes.Load(), err)
			}
		})
	}
	for _, check := range checks {
		check()
	}
}

const (
	requestPoller = "jira/on_jira_request_query_poller"
	casePoller    = "jira/workitem.case_jql_poller"
)

func TestJiraPollersFollowAdmission(t *testing.T) {
	for _, withStore := range []bool{false, true} {
		config := "[modules.jira]"
		if withStore {
			config += "\n[modules.signalstore]\n[modules.metrics]"
		}
		result, w := staticJira(t, config)
		if w.Workflows[requestPoller] == nil || (w.Workflows[casePoller] != nil) != withStore {
			t.Errorf("static workflows: %v", w.Workflows)
		}
		parsed, err := NewConfigFromTOMLForWorkflow(config)
		if err != nil {
			t.Fatal(err)
		}
		infra := NoopModuleInfra()
		infra.build = withWorkflows
		_, features, err := constructRuntimeFromParsedTOML(infra.Logger, parsed, infra)
		if err != nil {
			t.Fatal(err)
		}
		wf := features["jira"].Workflows
		_, request := wf.Get("on_jira_request_query_poller")
		_, cases := wf.Get("workitem.case_jql_poller")
		if !request || cases != withStore {
			t.Errorf("dynamic workflows: %v", wf.Names())
		}
		var ids []string
		for _, f := range result.scheduleModules {
			if provider, ok := f.Module.(core.ScheduleProvider); ok && f.Name == "jira" {
				for _, s := range provider.ScheduleSpecs(w.TaskQueue()) {
					ids = append(ids, s.ID)
				}
			}
		}
		if !slices.Contains(ids, "schedule_"+requestPoller) || slices.Contains(ids, "schedule_"+casePoller) != withStore {
			t.Errorf("schedules: %v", ids)
		}
	}
}

func TestSplitWorkflowNamespace(t *testing.T) {
	r, _ := modules.LookupConstruct("jira")
	original := r.Spec.Workflows
	t.Cleanup(func() { r.Spec.Workflows = original })
	for _, name := range []string{"bare", "other/poller", "jira/"} {
		r.Spec.Workflows = func(reg modules.WorkflowRegistrar) error {
			reg.RegisterWorkflow(name, func(workflow.Context) error { return nil })
			return nil
		}
		parsed, err := NewConfigFromTOMLForWorkflow("[modules.jira]")
		if err != nil {
			t.Fatal(err)
		}
		infra := NoopModuleInfra()
		infra.build = withWorkflows
		infra.Core = &core.Maestro{Worker: workertest.NewRecordingWorker()}
		if _, err = buildStaticModules(parsed, infra); err == nil || !strings.Contains(err.Error(), "registered workflow") {
			t.Errorf("%q: %v", name, err)
		}
	}
}

func TestJiraScheduleReconciliation(t *testing.T) {
	const config = "[modules.metrics]\n[modules.signalstore]\n[modules.jira]\ncase_jql_polling_interval='7m'"
	static, w := staticJira(t, config)
	r, _ := modules.LookupConstruct("jira")
	original := *r.Spec
	t.Cleanup(func() { *r.Spec = original })
	r.Spec.Activities = func(modules.ModuleConfig, modules.Infra, worker.ActivityRegistrar) error {
		panic("schedule sync ran activities")
	}
	r.Spec.Workflows = func(modules.WorkflowRegistrar) error { panic("schedule sync built workflows") }
	c := temporaltest.GetSharedTemporal(t).GetClient()
	reader := &heldConfigReader{}
	worker := temporalworker.New(c, w.TaskQueue(), temporalworker.Options{})
	for name, result := range map[string]*ModuleLoadResult{"staticSync": static, "dynamicSync": {}} {
		registrar := workertest.NewRecordingWorker()
		RegisterModuleScheduleSync(registrar, NoopModuleInfra().Logger, nil, reader, mockstore.NewMockStore(mockstore.MockStoreData{}), nil,
			result, workflowexec.NewTenantExecutor(workflowexec.ModeMulti), nil, name == "dynamicSync")
		worker.RegisterActivityWithOptions(registrar.Activities["moduleloader/update_module_schedules"], activity.RegisterOptions{Name: name})
	}
	worker.RegisterWorkflowWithOptions(func(ctx workflow.Context, name string, args updateModuleSchedulesArgs) (*updateModuleSchedulesResult, error) {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{ScheduleToCloseTimeout: 30 * time.Second})
		var result updateModuleSchedulesResult
		err := workflow.ExecuteActivity(ctx, name, args).Get(ctx, &result)
		return &result, err
	}, workflow.RegisterOptions{Name: "syncJira"})
	if err := worker.Start(); err != nil {
		t.Fatal(err)
	}
	defer worker.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for _, tc := range []struct {
		name, id, uuid string
		interval       time.Duration
	}{
		{"dynamicSync", tenant.DefaultTenantID, tenant.DefaultTenantUUID.String(), 11 * time.Minute},
		{"staticSync", tenant.DefaultTenantID, tenant.DefaultTenantUUID.String(), 7 * time.Minute},
		{"dynamicSync", "other", "00000000-0000-0000-0000-000000000002", 7 * time.Minute},
		{"dynamicSync", "other", "00000000-0000-0000-0000-000000000002", 9 * time.Minute},
	} {
		reader.current.Store(&tenant.ConfigSnapshot{ConfigTOML: strings.Replace(config, "7m", tc.interval.String(), 1)})
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: w.TaskQueue()}, "syncJira", tc.name, updateModuleSchedulesArgs{TenantID: tc.id, TenantUUID: tc.uuid})
		if err != nil {
			t.Fatal(err)
		}
		var result updateModuleSchedulesResult
		if err = run.Get(ctx, &result); err != nil || len(result.Errors) > 0 {
			t.Fatalf("%s: %+v, %v", tc.id, result, err)
		}
		wantIDs := map[string]time.Duration{tc.id + ":" + tc.uuid + ":schedule_" + casePoller: tc.interval, tc.id + ":" + tc.uuid + ":schedule_" + requestPoller: 5 * time.Minute}
		for id, want := range wantIDs {
			desc, describeErr := c.ScheduleClient().GetHandle(ctx, id).Describe(ctx)
			if tc.name == "dynamicSync" && tc.id == tenant.DefaultTenantID {
				var missing *serviceerror.NotFound
				if !errors.As(describeErr, &missing) || slices.Contains(result.DesiredScheduleIDs, id) {
					t.Errorf("unexpected default-tenant fallback for %s: %v", id, describeErr)
				}
				continue
			}
			if !slices.Contains(result.UpdatedScheduleIDs, id) {
				t.Fatalf("missing %s: %+v", id, result)
			}
			if describeErr != nil {
				t.Fatal(describeErr)
			}
			if got := desc.Schedule.Spec.Intervals[0].Every; got != want {
				t.Fatalf("%s: got %s, want %s", id, got, want)
			}
		}
	}
}
