// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"log/slog"
	"sync"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestStarlarkDefSharedAcrossSessions(t *testing.T) {
	params := []Param{{Name: "callback", Doc: "Optional callback", Optional: true}}
	def := StarlarkDef{
		Doc:   "Shared bindings",
		Types: []StarType{MakeStarType("Example type", &Thing{})},
		Dict: StarDict{"check": MakeStarFn("Check session", params, nil,
			func(s *Session, thread *starlark.Thread, callback *starlark.Function) error {
				if s == nil || thread == nil || callback != nil {
					t.Error("incorrect implicit parameters or default")
				}
				return nil
			}, AllowDuringValidation())},
	}
	rt := NewRuntimeWithModules(slog.Default(), NewModules(WithModule("shared", def.Module())))
	var wg sync.WaitGroup
	for i := range 30 {
		wg.Go(func() {
			if i%3 == 0 {
				mod := rt.StarModules()["shared"]
				args, err := mod.Functions["check"].Params(rt)
				if err != nil || len(args) != 1 || args[0].Default != (*starlark.Function)(nil) || mod.Doc != def.Doc || len(mod.Types) != 1 {
					t.Errorf("unexpected docs: %+v, params: %v, err: %v", mod, args, err)
				}
				return
			}
			var opts []SessionOption
			if i%3 == 1 {
				opts = append(opts, WithMetadataValidationSession())
			}
			if _, err := rt.LoadScript(&Script{Name: "test.star", Contents: "shared.check()"}, opts...); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if params[0].Default != nil {
		t.Fatal("shared default was overwritten")
	}
}

func TestLoadedHelperRegistersInDefiningSession(t *testing.T) {
	var entry *Entrypoint
	def := StarlarkDef{Dict: StarDict{"register": MakeStarFn("Register", []Param{{Name: "fn", Doc: "Workflow"}}, nil,
		func(s *Session, fn *starlark.Function) error {
			var err error
			entry, err = s.RegisterEntrypoint(&Workflow{MainFn: fn}, "test", "test", nil, nil)
			return err
		})}}
	rt := NewRuntimeWithModules(slog.Default(), NewModules(WithModule("example", def.Module())))
	dep := &Script{Name: "dep.star", Contents: "def main(): pass\ndef helper(): example.register(main)"}
	root, err := rt.LoadScript(&Script{Name: "root.star", Contents: "load(\"dep.star\", \"helper\")\nhelper()"}, WithDependencyScripts(map[string]*Script{dep.Name: dep}))
	if err != nil {
		t.Fatal(err)
	}
	if entry == nil || entry.ScriptName() != dep.Name {
		t.Fatalf("entrypoint defined in wrong script: %+v", entry)
	}
	if _, err := root.GetEntrypoint("test", "test"); err == nil {
		t.Fatal("entrypoint leaked to importer")
	}
}

func TestModules_GetModule(t *testing.T) {
	mod := ModuleFunc("test module", func(s *Session, l *slog.Logger) StarDict {
		return StarDict{}
	})
	modules := NewModules(WithModule("mymod", mod))

	got, ok := modules.GetModule("mymod")
	if !ok {
		t.Fatal("GetModule(\"mymod\"): want ok=true, got false")
	}
	if got != mod {
		t.Errorf("GetModule(\"mymod\"): want same module instance, got %p", got)
	}

	_, ok = modules.GetModule("nonexistent")
	if ok {
		t.Error("GetModule(\"nonexistent\"): want ok=false, got true")
	}
}
