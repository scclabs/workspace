package registry

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

const testSecret = "registry-secret-value-42"

// assertRedacted formats v with every common fmt verb and fails if the secret
// leaks while requiring the redaction marker to be present.
func assertRedacted(t *testing.T, label string, v any) {
	t.Helper()
	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		out := fmt.Sprintf(verb, v)
		if strings.Contains(out, testSecret) {
			t.Fatalf("%s formatted with %q leaked the secret: %s", label, verb, out)
		}
		if !strings.Contains(out, RedactedValue) {
			t.Fatalf("%s formatted with %q lacks %s: %s", label, verb, RedactedValue, out)
		}
	}
}

func TestRegistryConfigRedactsPassword(t *testing.T) {
	cfg := Config{
		URL:                 "https://harbor.example.com",
		Username:            "robot$workspace",
		Password:            testSecret,
		PublicProject:       "public",
		RobotTTL:            time.Hour,
		RotationGracePeriod: time.Minute,
		RotationThreshold:   0.2,
	}
	assertRedacted(t, "registry.Config", cfg)
	assertRedacted(t, "registry.Config pointer", &cfg)

	// Non-secret fields must stay readable so the output is still debuggable.
	out := cfg.String()
	if !strings.Contains(out, "harbor.example.com") || !strings.Contains(out, "robot$workspace") {
		t.Fatalf("non-secret fields were stripped: %s", out)
	}

	// An unset password is rendered empty instead of being marked redacted.
	empty := Config{URL: cfg.URL}
	if out := empty.String(); strings.Contains(out, RedactedValue) {
		t.Fatalf("empty password must not be marked redacted: %s", out)
	}
}

func TestGenericOptionsRedactPullSecret(t *testing.T) {
	opts := GenericOptions{
		PullUsername:         "pull-user",
		PullSecret:           testSecret,
		PullCredentialSecret: "platform/registry-pull",
		ExpiresAt:            time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC),
	}
	assertRedacted(t, "registry.GenericOptions", opts)
	assertRedacted(t, "registry.GenericOptions pointer", &opts)
}

func TestZotOptionsRedactPullSecret(t *testing.T) {
	opts := ZotOptions{
		PullUsername:         "pull-user",
		PullSecret:           testSecret,
		PullCredentialSecret: "platform/registry-pull",
		HealthPath:           "/v2/",
		CredentialTTL:        time.Hour,
	}
	assertRedacted(t, "registry.ZotOptions", opts)
	assertRedacted(t, "registry.ZotOptions pointer", &opts)
}

func TestRobotAccountRedactsSecret(t *testing.T) {
	robot := RobotAccount{
		ID:        42,
		Name:      "robot$team-a",
		Secret:    testSecret,
		ExpiresAt: time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC),
	}
	assertRedacted(t, "registry.RobotAccount", robot)
	assertRedacted(t, "registry.RobotAccount pointer", &robot)

	// Robot is a type alias of RobotAccount, so the legacy name redacts too.
	assertRedacted(t, "registry.Robot", robot)
}
