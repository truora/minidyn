package server

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Only the member itself written as "" is marked: attributes with its name and text that holds it are
// data, and stay as they are.
func TestMarkEmptyEnum(t *testing.T) {
	for in, want := range map[string]string{
		`{"ReturnConsumedCapacity":""}`:                                 `{"ReturnConsumedCapacity":"\u0000"}`,
		"{\"ReturnConsumedCapacity\" \t\r\n:\n \"\"}":                   "{\"ReturnConsumedCapacity\" \t\r\n:\n \"\\u0000\"}",
		`[{"ReturnConsumedCapacity":""},{"ReturnConsumedCapacity":""}]`: `[{"ReturnConsumedCapacity":"\u0000"},{"ReturnConsumedCapacity":"\u0000"}]`,
		`{"ReturnConsumedCapacity":"TOTAL"}`:                            "",
		`{"ReturnConsumedCapacity":null}`:                               "",
		`{"Item":{"ReturnConsumedCapacity":{"S":""}}}`:                  "",
		`{"Item":{"a":{"S":"\"ReturnConsumedCapacity\":\"\""}}}`:        "",
		`{"Item":{"a":{"S":"ReturnConsumedCapacity"},"b":{"S":""}}}`:    "",
		`{"ReturnConsumedCapacity"`:                                     "",
	} {
		if want == "" {
			want = in
		}

		sent := []byte(in)
		require.Equal(t, want, string(markEmptyEnum(sent, capacityMember)))
		require.Equal(t, in, string(sent), "the bytes read are not written")
	}
}

// A buffer over the limit is not kept for another request.
func TestKeptBodyLeavesALargeBuffer(t *testing.T) {
	k := keepBody(strings.NewReader("{}"), -1)
	k.data = *bytes.NewBuffer(make([]byte, 0, maxKeptBody+1))
	k.release()
	require.NotNil(t, k.source, "left to the garbage collector as it is")
}
