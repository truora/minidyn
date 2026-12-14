// Package importguard holds a test, and no code, that keeps the AWS SDK client out of the packages
// that must not depend on it.
//
// server (and with it the wasm build), internal/sdkmap and internal/frontend use the SDK's shapes,
// the package github.com/aws/aws-sdk-go-v2/service/dynamodb/types, but never its client, the
// package github.com/aws/aws-sdk-go-v2/service/dynamodb: that is the dependency of aws-v2/client
// alone. Only a convention kept it true until the test of this package.
//
// A second test, in sharing_test.go, keeps the sharing real: aws-v2/client calls nothing in
// internal/sdkmap that server does not call, directly, through the engine functions of
// internal/frontend that server reaches, or through other functions of the package, and every
// exported function of internal/sdkmap is reachable from server the same way: an engine function
// that server never reaches does not make what it calls count as reached; and each is called
// directly by another package, so it exports nothing only its own tests need. Methods are told
// apart by their receiver type, and the methods of an unexported type count as reached once a
// reached function builds a value of it (core calls them through an interface). Its call graph
// counts what a function body calls, not what it names: a struct key or a field of another value is
// no call, and a package-level function and a method of the same name are told apart. The same
// holds for the engine of internal/frontend: aws-v2/client calls no method of it that server does
// not, but for the interpreter knobs listed in the test, and every exported function and method of
// it is reachable from server, but for those knobs, each listed with a reason and checked for
// staleness. The guards see a call of the engine only as x.engine.Name, so both front ends must
// hold the engine only in a field named engine, store the result of frontend.New only there, never
// copy that field to a variable, an argument or a return value (in any file of the package), and
// never dot-import internal/frontend; a check enforces each of these.
package importguard
