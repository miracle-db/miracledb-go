package miracledb

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// Subprocesses verify actual testing.T skip/fatal behavior, not a parallel
// boolean approximation of the policy used by real E2E fixtures.
func TestFixtureFailurePolicy(t *testing.T) {
	if mode := os.Getenv("MDB_FIXTURE_POLICY_CHILD"); mode != "" {
		if mode == "tls" {
			tlsAuthConfig(t)
		} else {
			fixtureUnavailable(t, "fixture unavailable")
		}
		t.Fatal("fixture failure unexpectedly returned")
	}
	for _, tc := range []struct {
		name, mode string
		env        []string
		wantFail   bool
	}{
		{"optional", "plain", nil, false},
		{"required", "plain", []string{"MDB_REQUIRE_E2E=1"}, true},
		{"explicit_endpoint", "plain", []string{"MDB_TEST_PORT=1"}, true},
		{"explicit_user", "plain", []string{"MDB_TEST_USER=test"}, true},
		{"optional_tls", "tls", nil, false},
		{"required_tls", "tls", []string{"MDB_REQUIRE_E2E=1"}, true},
		{"partial_tls", "tls", []string{"MDB_TLS_TEST_HOST=localhost"}, true},
		{"invalid_tls_port", "tls", []string{"MDB_TLS_TEST_HOST=localhost", "MDB_TLS_TEST_PORT=65536", "MDB_TLS_TEST_USER=test", "MDB_TLS_TEST_PASSWORD=test", "MDB_TLS_TEST_DB=test"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestFixtureFailurePolicy$", "-test.v")
			for _, entry := range os.Environ() {
				if !strings.HasPrefix(entry, "MDB_") {
					cmd.Env = append(cmd.Env, entry)
				}
			}
			cmd.Env = append(cmd.Env, "MDB_FIXTURE_POLICY_CHILD="+tc.mode)
			cmd.Env = append(cmd.Env, tc.env...)
			output, err := cmd.CombinedOutput()
			if (err != nil) != tc.wantFail {
				t.Fatalf("unexpected exit: %v\n%s", err, output)
			}
			want := "--- SKIP: TestFixtureFailurePolicy"
			if tc.wantFail {
				want = "--- FAIL: TestFixtureFailurePolicy"
			}
			if !strings.Contains(string(output), want) {
				t.Fatalf("missing outcome %q: %s", want, output)
			}
		})
	}
}
