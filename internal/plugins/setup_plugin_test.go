package plugins

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
)

func TestValidateSetupPlugin(t *testing.T) {
	const base = "ether.contributes.setup.steps[0].plugin"
	const url = "https://example.com/companion.etherpkg"
	for _, tc := range []struct {
		name string
		step SetupStep
		want string
	}{
		{name: "valid", step: SetupStep{Optional: true, Plugin: &SetupPlugin{ID: "community.example.companion", URL: url}}},
		{name: "id", step: SetupStep{Plugin: &SetupPlugin{ID: "Companion", URL: url}}, want: base + ".id"},
		{name: "plain http", step: SetupStep{Plugin: &SetupPlugin{ID: "community.example.companion", URL: "http://example.com/a.etherpkg"}}, want: base + ".url"},
		{name: "credentials", step: SetupStep{Plugin: &SetupPlugin{ID: "community.example.companion", URL: "https://a:b@example.com/a.etherpkg"}}, want: base + ".url"},
		{name: "required", step: SetupStep{Required: true, Plugin: &SetupPlugin{ID: "community.example.companion", URL: url}}, want: base},
		{name: "test", step: SetupStep{Test: "/ether/v1/setup/connect/test", Plugin: &SetupPlugin{ID: "community.example.companion", URL: url}}, want: base},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.step.Key, tc.step.Title = "connect", "Add a plugin"
			e := EtherBlock{Contributes: Contributes{Setup: &SetupMeta{Steps: []SetupStep{tc.step}}}}
			var fields []string
			validateSetup(&e, func(field, _ string) { fields = append(fields, field) }, func(string, string, int) {})
			if tc.want == "" && len(fields) != 0 || tc.want != "" && !slices.Contains(fields, tc.want) {
				t.Fatalf("validation fields = %v, want %q", fields, tc.want)
			}
		})
	}
}

// The step follows the other plugin: skipped by the owner, installed, turned off.
func TestSetupPluginStepFollowsTheOtherPlugin(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	man := contentManifest()
	man.Ether.Contributes.Setup.Steps = append(man.Ether.Contributes.Setup.Steps, SetupStep{
		Key: "companion", Title: "Add a plugin", Optional: true,
		Plugin: &SetupPlugin{ID: "community.example.hello", URL: "https://example.com/hello.etherpkg"},
	})
	install := func(raw []byte, files map[string][]byte) Record {
		t.Helper()
		p, err := env.m.PreviewInstall(ctx, Source{Kind: "studio", Manifest: raw, Files: files})
		if err != nil {
			t.Fatal(err)
		}
		rec, err := env.m.Install(ctx, p, InstallOptions{AcceptAddedPermissions: true})
		if err != nil {
			t.Fatal(err)
		}
		return rec
	}
	raw, err := json.Marshal(man)
	if err != nil {
		t.Fatal(err)
	}
	rec := install(raw, map[string][]byte{"dist/plugin.js": []byte("// library")})
	status := func(want string) {
		t.Helper()
		state, err := env.m.SetupState(ctx, rec.ID)
		if err != nil || len(state) != 2 || state[1].Status != want {
			t.Fatalf("setup state = %+v, %v; want %s", state, err, want)
		}
	}
	status(SetupPending)
	if _, err := env.m.TestSetupStep(ctx, rec.ID, "companion"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("testing the step = %v; it must not pass without the plugin", err)
	}
	if err := env.m.SkipSetupStep(ctx, rec.ID, "companion"); err != nil {
		t.Fatal(err)
	}
	status(SetupSkipped)
	other := install(helloManifest("1.0.0"), helloFiles())
	status(SetupOK)
	if err := env.m.SetEnabled(ctx, other.ID, false); err != nil {
		t.Fatal(err)
	}
	status(SetupSkipped)
}
