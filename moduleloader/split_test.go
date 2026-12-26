// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/akamai"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/kv"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestKVWorkflowBindings(t *testing.T) {
	checkSplitModule(t, "kv", "datacenter='workflow'\n[modules.kv]", `kv.get("collection", "key")`,
		"356993164cd88218d68273166e63e690b984e1b61a47cdde1f64c1bebab7a592")
}

func TestAkamaiWorkflowBindings(t *testing.T) {
	checkSplitModule(t, "akamai", `[modules.akamai]
base_url="https://unused.example.org/v4"
token="alternate"
request_timeout="5s"`, `akamai.reboot_instance(42)`,
		"465d6029bbc5bd09038d4947035485a82d6c099ebd38be97700cc612ef4a832c")
}

func TestAkamaiActivityUsesItsOwnConfig(t *testing.T) {
	if _, _, err := ConstructDocsRuntimeFromTOML(slog.Default(), "[modules.akamai]"); err == nil || !strings.Contains(err.Error(), "token is required") {
		t.Fatalf("missing token: %v", err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v4/linode/instances/42/reboot" || r.Header.Get("Authorization") != "Bearer activity" {
			t.Error("unexpected reboot request or authorization")
		}
		fmt.Fprint(w, `{}`)
	}))
	defer server.Close()
	config := fmt.Sprintf("[modules.akamai]\nbase_url=%q\ntoken='activity'", server.URL+"/v4")
	build, err := buildDynamicActivity("tenant", config, NoopModuleInfra())
	if err != nil {
		t.Fatal(err)
	}
	fn, ok := build.activities["akamai"].Get("request_attempt")
	if !ok {
		t.Fatal("missing request activity")
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: "akamai/request_attempt"})
	if _, err := env.ExecuteActivity("akamai/request_attempt", map[string]any{"Action": "reboot_instance", "InstanceID": 42}); err != nil {
		t.Fatal(err)
	}
}

func TestJiraWorkflowBindings(t *testing.T) {
	checkSplitModule(t, "jira", `[modules.jira]
case_jql_polling_interval="11m"
[modules.jira.connections.alternate]
url="https://unused.example.org"
authentication.basic.username="unused"
authentication.basic.password="unused"`, `jira.open("example").workitems("project = TEST")`,
		"bad78147a9edd3579950d0665305ffa0071c2b1889ef175ec0e966a4b686229f")
}

func forbidConfiguredCallbacks(t *testing.T) {
	for _, name := range []string{"kv", "akamai", "jira"} {
		r, ok := modules.LookupConstruct(name)
		if !ok || r.Spec == nil {
			t.Fatalf("missing spec for %s", name)
		}
		original := *r.Spec
		t.Cleanup(func() { *r.Spec = original })
		r.Spec.Activities = func(modules.ModuleConfig, modules.Infra, worker.ActivityRegistrar) error {
			panic("workflow built configured activities for " + name)
		}
		r.Spec.Schedules = func(modules.ModuleConfig, modules.ScheduleEnv) []client.ScheduleOptions {
			panic("workflow built schedules for " + name)
		}
	}
}

func checkSplitModule(t *testing.T, name, config, script, docsHash string) {
	for _, other := range []string{"kv", "akamai", "jira"} {
		if other != name {
			config += "\n[modules." + other + "]"
			if other == "akamai" {
				config += "\ntoken='unused'"
			}
		}
	}
	forbidConfiguredCallbacks(t)

	infra := NoopModuleInfra()
	rt, features, err := ConstructDocsRuntimeFromTOML(infra.Logger, config)
	if err != nil {
		t.Fatal(err)
	}
	if features["temporal"].Module == nil {
		t.Fatal("legacy auto-loaded module missing")
	}
	docs, err := scriptrt.JSONDocGenerator()(rt, map[string]*scriptrt.StarModule{name: rt.StarModules()[name]})
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprintf("%x", sha256.Sum256([]byte(docs))); got != docsHash {
		t.Errorf("%s documentation changed (%s): %s", name, got, docs)
	}
	if _, err = ConstructRuntimeFromTOML(infra.Logger, config, infra.TenantWorkflowExecutor); err != nil {
		t.Fatal(err)
	}
	if _, err = BuildUIRegistryFromTOML(config); err != nil {
		t.Fatal(err)
	}
	if _, err = BuildHTTPMuxFromTOML(infra.Logger, config, infra); err != nil {
		t.Fatal(err)
	}

	parsed, err := NewConfigFromTOMLForWorkflow(config)
	if err != nil {
		t.Fatal(err)
	}
	static := infra
	static.build = withWorkflows
	static.Core = &core.Maestro{Worker: workertest.NewRecordingWorker()}
	loaded, err := buildStaticModules(parsed, static)
	if err != nil {
		t.Fatal(err)
	}
	bindings, _ := staticBindings(loaded)
	staticRT := scriptrt.NewRuntimeWithModules(infra.Logger, bindings)
	run := func(rt *scriptrt.Runtime) func(workflow.Context) error {
		return func(ctx workflow.Context) error {
			s, err := rt.LoadScript(&scriptrt.Script{Name: "probe.star", Contents: "def main(): " + script}, scriptrt.WithWorkflowContext(ctx))
			if err != nil {
				return err
			}
			fn, err := s.GetGlobal("main")
			if err != nil {
				return err
			}
			_, err = scriptrt.ExecuteFn(ctx, rt, fn.(*starlark.Function), nil)
			return err
		}
	}
	probe := NewModuleSpecNoConfig("probe", func(_ *ParsedTOMLConfig, i ModuleInfra, _ *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
		w.RegisterWorkflow("probe/run", run(i.Runtime))
		return nil, nil
	})
	// Histories recorded with legacy constructors, stripped of worker and server identities.
	modes := []string{"static", "dynamic", "dynamic-altered"}
	if name == "jira" {
		// The poller loads helper.star, matches TEST-1 and dispatches callback
		// via core/execute_workflow without a live store or worker.
		modes = append(modes, "poller", "poller-altered")
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			data, err := os.ReadFile("testdata/" + name + "_" + strings.TrimSuffix(mode, "-altered") + ".json")
			if err != nil {
				t.Fatal(err)
			}
			h := &historypb.History{}
			if err = protojson.Unmarshal(data, h); err != nil {
				t.Fatal(err)
			}
			check := &checkCommand{t: t}
			for _, e := range h.Events {
				if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
					check.want = append(check.want, a)
				}
				if a := e.GetActivityTaskCompletedEventAttributes(); strings.HasSuffix(mode, "-altered") && a != nil && check.want[len(check.want)-1].ActivityType.Name == DynamicConfigActivityName {
					a.Result, err = converter.GetDefaultDataConverter().ToPayloads(dynamicConfigActivityResult{ConfigTOML: config + "\n[modules.probe]"})
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			rp, err := temporalworker.NewWorkflowReplayerWithOptions(temporalworker.WorkflowReplayerOptions{Interceptors: []interceptor.WorkerInterceptor{check}})
			if err != nil {
				t.Fatal(err)
			}
			if mode == "static" {
				rp.RegisterWorkflowWithOptions(run(staticRT), workflow.RegisterOptions{Name: "probe/run"})
			} else {
				rp.RegisterDynamicWorkflow(DynamicWorkflowDefinition(infra, WithAdditionalModuleSpec(probe)), workflow.DynamicRegisterOptions{})
			}
			if err := rp.ReplayWorkflowHistory(log.NewStructuredLogger(slog.Default()), h); err != nil {
				t.Fatal(err)
			}
			if check.seen == 0 || check.seen != len(check.want) {
				t.Fatalf("replayed %d of %d activity commands", check.seen, len(check.want))
			}
		})
	}
}

// Temporal replay checks activity type and order, but not the payload or retry policy.
type checkCommand struct {
	interceptor.WorkerInterceptorBase
	t    *testing.T
	want []*historypb.ActivityTaskScheduledEventAttributes
	seen int
}

func (c *checkCommand) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
	return &checkInbound{interceptor.WorkflowInboundInterceptorBase{Next: next}, c}
}

type checkInbound struct {
	interceptor.WorkflowInboundInterceptorBase
	check *checkCommand
}

func (i *checkInbound) Init(next interceptor.WorkflowOutboundInterceptor) error {
	return i.Next.Init(&checkOutbound{interceptor.WorkflowOutboundInterceptorBase{Next: next}, i.check})
}

type checkOutbound struct {
	interceptor.WorkflowOutboundInterceptorBase
	check *checkCommand
}

func (o *checkOutbound) ExecuteActivity(ctx workflow.Context, name string, args ...any) workflow.Future {
	c := o.check
	if c.seen >= len(c.want) {
		c.t.Errorf("unexpected activity %s", name)
		return o.Next.ExecuteActivity(ctx, name, args...)
	}
	want := c.want[c.seen]
	c.seen++
	in, err := converter.GetDefaultDataConverter().ToPayloads(args...)
	opts := workflow.GetActivityOptions(ctx)
	retry := opts.RetryPolicy
	if err != nil || name != want.ActivityType.Name || len(in.Payloads) != 1 ||
		!bytes.Equal(in.Payloads[0].Data, want.Input.Payloads[0].Data) ||
		opts.StartToCloseTimeout != want.StartToCloseTimeout.AsDuration() ||
		opts.ScheduleToCloseTimeout != want.ScheduleToCloseTimeout.AsDuration() ||
		retry == nil || retry.MaximumAttempts != want.RetryPolicy.MaximumAttempts ||
		(retry.MaximumAttempts != 1 && (retry.InitialInterval != want.RetryPolicy.InitialInterval.AsDuration() ||
			retry.BackoffCoefficient != want.RetryPolicy.BackoffCoefficient || retry.MaximumInterval != want.RetryPolicy.MaximumInterval.AsDuration())) {
		c.t.Errorf("command differs from history: %s %+v options=%+v err=%v", name, args, opts, err)
	}
	return o.Next.ExecuteActivity(ctx, name, args...)
}

func TestKVActivityRegistration(t *testing.T) {
	const config = "datacenter='activity'\n[modules.kv]"
	r, _ := modules.LookupConstruct("kv")
	register := r.Spec.Activities
	t.Cleanup(func() { r.Spec.Activities = register })
	r.Spec.Activities = func(cfg modules.ModuleConfig, infra modules.Infra, w worker.ActivityRegistrar) error {
		if _, full := w.(worker.Worker); full || infra.Core != nil || infra.Config.Datacenter != "activity" {
			t.Fatal("expected activity configuration without Core")
		}
		return register(cfg, infra, w)
	}
	infra := NoopModuleInfra()
	build, err := buildDynamicActivity("tenant", config, infra)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := NewConfigFromTOML(config)
	if err != nil {
		t.Fatal(err)
	}
	w := workertest.NewRecordingWorker()
	m := &core.Maestro{Worker: w, Runtime: scriptrt.NewRuntime(infra.Logger), TenantWorkflowExecutor: infra.TenantWorkflowExecutor}
	result, err := NewModulesFromParsedTOMLConfig(t.Context(), parsed, nil, nil, infra.Logger, m)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Modules.ModuleLoaded("kv") {
		t.Fatal("kv bindings missing at startup")
	}
	for _, name := range []string{"get", "set", "exists", "delete", "list"} {
		if _, ok := build.activities["kv"].Get(name); !ok || w.Activities["kv/"+name] == nil {
			t.Errorf("missing kv/%s", name)
		}
	}
}

func TestStandaloneModuleRegistrations(t *testing.T) {
	parsed, err := NewConfigFromTOML(`[modules.kv]
[modules.jira.connections.test]
url="https://jira.example.org"
authentication.basic.username="test"
authentication.basic.password="test"`)
	if err != nil {
		t.Fatal(err)
	}
	infra := NoopModuleInfra()
	loader := modules.NewLoader(moduleSpecs(parsed, infra)...)
	_, features, err := constructRuntimeFromParsedTOML(infra.Logger, parsed, infra)
	if err != nil {
		t.Fatal(err)
	}
	for name, activityName := range map[string]string{"kv": "get", "jira": "serverinfo"} {
		f, loadErr := loader.LoadByName(name)
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		for _, module := range []modules.ModuleFeatures{f, features[name]} {
			if _, ok := module.Activities.Get(activityName); !ok {
				t.Errorf("missing %s/%s", name, activityName)
			}
			if _, ok := module.Workflows.Get("on_jira_request_query_poller"); name == "jira" && !ok {
				t.Error("missing Jira request poller")
			}
		}
	}
}
