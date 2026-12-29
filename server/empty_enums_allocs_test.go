//go:build !race && !tinygo

package server

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Reading a body whole costs a valid request no allocation once its buffer is kept, up to the largest
// item.
func TestKeptBodyAllocatesNothingMore(t *testing.T) {
	body := `{"TableName":"t","Item":{"id":{"S":"` + strings.Repeat("x", 390<<10) + `"}}}`

	decode := func(run func(*strings.Reader) error) float64 {
		return testing.AllocsPerRun(20, func() {
			if err := run(strings.NewReader(body)); err != nil {
				t.Fatal(err)
			}
		})
	}

	plain := decode(func(r *strings.Reader) error {
		return json.NewDecoder(r).Decode(new(PutItemInput))
	})
	kept := decode(func(r *strings.Reader) error {
		k := keepBody(r, int64(len(body)))
		defer k.release()

		return k.decode(json.NewDecoder(k), new(PutItemInput))
	})

	// a garbage collection may empty the pool once
	require.LessOrEqual(t, kept, plain+1)
}
