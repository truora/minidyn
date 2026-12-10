package importguard

import (
	"errors"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	repoRoot  = "../.."
	sdkClient = "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	sdkTypes  = "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// deps lists the import paths a package depends on, itself included, as the go tool resolves them
// for the given GOOS and GOARCH ("" for the host's).
func deps(t *testing.T, pkg, goos, goarch string) []string {
	t.Helper()

	cmd := exec.Command("go", "list", "-deps", "-f", "{{.ImportPath}}", pkg) //nolint:gosec // fixed arguments
	cmd.Dir = repoRoot
	cmd.Env = os.Environ()

	if goos != "" {
		cmd.Env = append(cmd.Env, "GOOS="+goos, "GOARCH="+goarch)
	}

	out, err := cmd.Output()
	if err != nil {
		var stderr []byte

		if ee, ok := errors.AsType[*exec.ExitError](err); ok {
			stderr = ee.Stderr
		}

		t.Fatalf("go list -deps %s: %v\n%s", pkg, err, stderr)
	}

	return strings.Fields(string(out))
}

// server, and with it the wasm build, internal/sdkmap and internal/frontend use the SDK's types and
// never its client.
func TestSDKClientIsNotADependency(t *testing.T) {
	for _, tc := range []struct{ pkg, goos, goarch string }{
		{pkg: "./server"},
		{pkg: "./internal/sdkmap"},
		{pkg: "./internal/frontend"},
		{pkg: "./wasm", goos: "js", goarch: "wasm"},
	} {
		t.Run(tc.pkg, func(t *testing.T) {
			all := deps(t, tc.pkg, tc.goos, tc.goarch)

			require.NotEmpty(t, all)
			require.NotContains(t, all, sdkClient, "%s must not depend on the SDK client", tc.pkg)
		})
	}
}

// The check above is only worth something if it sees the SDK client where it is used, and if the
// SDK's types stay allowed.
func TestGuardSeesTheSDKClient(t *testing.T) {
	all := deps(t, "./aws-v2/client", "", "")
	require.Contains(t, all, sdkClient, "aws-v2/client is the package that depends on the SDK client")

	require.True(t, slices.Contains(deps(t, "./server", "", ""), sdkTypes), "server uses the SDK's types")
}
