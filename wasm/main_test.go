//go:build js && wasm

package main

import (
	"net/http"
	"syscall/js"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/server"
)

const target = "DynamoDB_20120810."

// unknownOperation is the answer to an operation minidyn does not implement, and to a call with no
// target (#400).
const unknownOperation = `{"__type":"UnknownOperationException","message":"An unknown operation was requested."}`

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
	require.JSONEq(t, `{"__type":"ResourceNotFoundException","message":"Cannot do operations on a non-existent table | table: missing"}`, body)
}

func TestHandleRejectsUnknownOperations(t *testing.T) {
	register(server.NewServer())

	status, body := call(t, target+"DropEverything", `{}`)
	require.Equal(t, 400, status)
	require.JSONEq(t, unknownOperation, body)
}

// A page that forgets an argument gets an error response, not a crashed engine.
func TestHandleWithoutArguments(t *testing.T) {
	register(server.NewServer())

	status, body := call(t)
	require.Equal(t, 400, status)
	require.JSONEq(t, unknownOperation, body)

	status, _ = call(t, target+"ListTables")
	require.Equal(t, 400, status)
}

// JavaScript passes undefined for an argument it leaves out, and null is the usual way to say
// "none": both read as a missing argument, never as Go's "<undefined>" or "<null>".
func TestHandleReadsUndefinedAndNullAsMissing(t *testing.T) {
	register(server.NewServer())

	wantStatus, wantBody := call(t, target+"ListTables")

	for _, v := range []any{js.Undefined(), js.Null()} {
		status, body := call(t, target+"ListTables", v)
		require.Equal(t, wantStatus, status)
		require.Equal(t, wantBody, body)
	}

	status, body := call(t, js.Null(), `{}`)
	require.Equal(t, 400, status)
	require.JSONEq(t, unknownOperation, body)
}

// The likely mistake is passing the request as an object instead of its JSON text: the answer
// says so instead of failing to decode "<object>".
func TestHandleRejectsArgumentsThatAreNotStrings(t *testing.T) {
	register(server.NewServer())

	status, body := call(t, target+"ListTables", map[string]any{"Limit": 1})
	require.Equal(t, 400, status)
	require.JSONEq(t, `{"__type":"InternalFailure","message":"minidynHandle: argument 2 must be a string, got object"}`, body)

	status, body = call(t, 42, `{}`)
	require.Equal(t, 400, status)
	require.JSONEq(t, `{"__type":"InternalFailure","message":"minidynHandle: argument 1 must be a string, got number"}`, body)
}

// The recorder answers like net/http: the first status set wins, and writing the body first
// sends 200.
func TestHandleKeepsTheFirstStatus(t *testing.T) {
	twice := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		w.WriteHeader(http.StatusInternalServerError)
	})

	status, _ := handle(twice, "", "")
	require.Equal(t, http.StatusCreated, status)

	late := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("{}"))
		w.WriteHeader(http.StatusInternalServerError)
	})

	status, body := handle(late, "", "")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "{}", body)
}
