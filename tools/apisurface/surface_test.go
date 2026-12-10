package apisurface

import (
	"bytes"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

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

func TestExportedAPIIsUnchanged(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)

	for _, surface := range surfaces {
		t.Run(surface.pkg, func(t *testing.T) {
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

			require.Equal(t, string(want), string(got),
				"the exported API of %s changed. If the change is intended, or a Go upgrade changed how go doc formats, "+
					"run `go test ./tools/apisurface -update` and review the diff of testdata/%s",
				surface.pkg, surface.golden)
		})
	}
}
