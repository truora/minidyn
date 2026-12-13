package apisurface

import (
	"bytes"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
)

var update = flag.Bool("update", false, "rewrite the golden files of testdata with what go doc prints now")

// surfaces are the packages whose exported API is held, and the golden file of each.
var surfaces = []struct {
	pkg    string
	golden string
}{
	{pkg: "./server", golden: "server.golden"},
	{pkg: "./aws-v2/client", golden: "aws-v2-client.golden"},
}

// readSources reads every file of the package directory dir. go test caches a passing result by
// the test binary and by the files the test process itself opens, not by what the go doc child
// process reads, and a blank import of the package would not help: nothing of it is linked in, so
// the binary does not change. Reading the files here makes an edit to any of them run the test
// again.
func readSources(t *testing.T, dir string) {
	t.Helper()

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)

	for _, entry := range entries {
		if entry.Type().IsRegular() {
			_, err := os.ReadFile(filepath.Join(dir, entry.Name())) //nolint:gosec // a file of a package named in surfaces
			require.NoError(t, err)
		}
	}
}

func TestExportedAPIIsUnchanged(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)

	for _, surface := range surfaces {
		t.Run(surface.pkg, func(t *testing.T) {
			readSources(t, filepath.Join(root, surface.pkg))

			cmd := exec.Command("go", "doc", "-all", surface.pkg) //nolint:gosec // a package named in surfaces, not input
			cmd.Dir = root

			var stderr bytes.Buffer

			cmd.Stderr = &stderr

			got, err := cmd.Output()
			require.NoError(t, err, "go doc -all %s: %s", surface.pkg, stderr.String())

			path := filepath.Join("testdata", surface.golden)

			if *update {
				require.NoError(t, os.MkdirAll("testdata", 0o750))
				require.NoError(t, os.WriteFile(path, got, 0o600))

				return
			}

			want, err := os.ReadFile(path) //nolint:gosec // a golden file named in surfaces
			require.NoError(t, err)

			require.True(t, bytes.Equal(want, got),
				"the exported API of %s changed (-want +got):\n%s\nIf the change is intended, or a Go upgrade changed "+
					"how go doc formats, run `go test ./tools/apisurface -update` and review the diff of testdata/%s",
				surface.pkg, cmp.Diff(string(want), string(got)), surface.golden)
		})
	}
}
