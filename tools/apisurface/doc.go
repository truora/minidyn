// Package apisurface holds a test, and no code, that keeps the exported API of the two front ends
// from changing without anyone meaning it.
//
// The test compares what `go doc -all` prints for server and for aws-v2/client with the golden files
// of its testdata. A refactor that moves state or logic out of those packages (#456) must leave
// both files as they are.
package apisurface
