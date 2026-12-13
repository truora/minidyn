// Package frontend is the engine that the two front ends, server and aws-v2/client, share. It holds
// the state that each front end's Client used to hold a copy of (the tables, the client lock, the
// failure emulation, the clock and the index activation delay, the ClientRequestToken ledger and the
// interpreters) and the operations that run over that state.
//
// The engine takes and returns the types of core and types. A front end maps its own request shape
// (the AWS SDK's or the JSON API's) into them, calls the engine, and maps the answer back. The
// engine returns finished SDK errors: it calls sdkmap.MapKnownError and sdkmap.MapConditionCheckError
// at the points where the front ends mapped errors before, so a front end passes an error through
// unchanged. Which shape an empty map of items takes in such an error is an Options value of the
// engine, since the two front ends show it differently.
//
// DynamoDB behavior (a validation, an order of checks, an error text, a limit) stays in core. The
// engine only decides the order in which a front end's state is consulted (D13 of
// docs/architecture.md) and holds the client lock (D7).
//
// The package imports from the SDK's dynamodb module only service/dynamodb/types, directly and
// through internal/sdkmap, never the client package service/dynamodb, so that server and the wasm
// build do not depend on the SDK client. A test under tools/importguard keeps it that way.
//
// A few exported methods are transitional (see the accessors file): the old white-box tests of the
// front ends still read the lock, the tables, the token ledger and the interpreters from a Client.
// No operation calls them. They are removed with those tests (#456).
package frontend
