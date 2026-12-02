//go:build js && wasm

package main

import (
	"strings"
	"syscall/js"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/server"
)

const target = "DynamoDB_20120810."

// call runs minidynHandle the way a page does and returns what it gets back.
func call(t *testing.T, args ...any) (int, string) {
	t.Helper()

	res := js.Global().Call(jsName, args...)

	return res.Get("status").Int(), res.Get("body").String()
}

const createTable = `{"TableName":"pets","BillingMode":"PAY_PER_REQUEST",
	"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],
	"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}`

func TestHandleKeepsStateAcrossCalls(t *testing.T) {
	register(server.NewServer())

	status, body := call(t, target+"CreateTable", createTable)
	require.Equal(t, 200, status, body)
	require.Contains(t, body, `"TableName":"pets"`)

	status, body = call(t, target+"PutItem", `{"TableName":"pets","Item":{"id":{"S":"rex"},"age":{"N":"3"}}}`)
	require.Equal(t, 200, status, body)

	status, body = call(t, target+"GetItem", `{"TableName":"pets","Key":{"id":{"S":"rex"}}}`)
	require.Equal(t, 200, status, body)
	require.JSONEq(t, `{"Item":{"id":{"S":"rex"},"age":{"N":"3"}}}`, body)
}

func TestHandleReturnsDynamoDBErrors(t *testing.T) {
	register(server.NewServer())

	status, body := call(t, target+"GetItem", `{"TableName":"missing","Key":{"id":{"S":"rex"}}}`)
	require.Equal(t, 400, status)
	require.JSONEq(t, `{"__type":"ResourceNotFoundException","message":"Cannot do operations on a non-existent table"}`, body)
}

func TestHandleRejectsUnknownOperations(t *testing.T) {
	register(server.NewServer())

	status, body := call(t, target+"DropEverything", `{}`)
	require.Equal(t, 400, status)
	require.Equal(t, "unsupported operation", strings.TrimSpace(body))
}

// A page that forgets an argument gets an error response, not a crashed engine.
func TestHandleWithoutArguments(t *testing.T) {
	register(server.NewServer())

	status, body := call(t)
	require.Equal(t, 400, status)
	require.Equal(t, "unsupported operation", strings.TrimSpace(body))

	status, _ = call(t, target+"ListTables")
	require.Equal(t, 400, status)
}
