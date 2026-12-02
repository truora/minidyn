//go:build js && wasm

// Command wasm is minidyn for JavaScript runtimes: a browser page or Node.js. Built to
// WebAssembly, it registers one global function,
//
//	minidynHandle(target, body) -> {status, body}
//
// where target is the X-Amz-Target of a DynamoDB JSON API call ("DynamoDB_20120810.PutItem")
// and body its JSON request. It returns the HTTP status and the response body that the server
// package would send for the same request, so DynamoDB JSON goes in and comes out unchanged.
// All calls share one in-memory database, which lives as long as the page.
//
// Build it with TinyGo, which makes a module about a quarter of the size the gc toolchain
// does:
//
//	tinygo build -target wasm -o minidyn.wasm ./wasm
//
// and load it with the wasm_exec.js of the same TinyGo release. See
// docs/adr/2026-12-02-build-minidyn-for-javascript-with-tinygo.md.
package main
