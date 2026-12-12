// Package importguard holds a test, and no code, that keeps the AWS SDK client out of the packages
// that must not depend on it.
//
// server (and with it the wasm build), internal/sdkmap and internal/frontend use the SDK's shapes, the package
// github.com/aws/aws-sdk-go-v2/service/dynamodb/types, but never its client, the package
// github.com/aws/aws-sdk-go-v2/service/dynamodb: that is the dependency of aws-v2/client alone.
// Only a convention kept it true until the test of this package.
//
// A second test, in sharing_test.go, keeps the sharing real: aws-v2/client calls nothing in
// internal/sdkmap that server does not call, directly or through other functions of the package,
// and every exported function of internal/sdkmap is reachable from server. Its call graph counts
// what a function body calls, not what it names: a struct key or a field of another value is no
// call. The same holds for the engine of internal/frontend: aws-v2/client calls no method of it
// that server does not, but for the interpreter knobs listed in the test.
package importguard
