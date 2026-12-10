// Package server is a fixture for the tests of parity-surface: the smallest package the analysis
// accepts as the server. It sets no field of an SDK type.
package server

// Dispatch is where the real server switches on the operation name.
func Dispatch(op string) string {
	switch op {
	case "Query":
		return "query"
	}

	return ""
}
