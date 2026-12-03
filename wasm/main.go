//go:build js && wasm

package main

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"syscall/js"

	"github.com/truora/minidyn/server"
)

// jsName is the global function a page calls.
const jsName = "minidynHandle"

func main() {
	register(server.NewServer())

	// The module must keep running for the page to call into it.
	select {}
}

// register makes h answer minidynHandle(target, body). A missing argument, undefined or null
// reads as empty, so the call gets the server's error response instead of stopping the module.
// An argument of another type than string gets an error response that names it.
func register(h http.Handler) {
	js.Global().Set(jsName, js.FuncOf(func(_ js.Value, args []js.Value) any {
		var in [2]string

		for i := range min(len(args), len(in)) {
			switch t := args[i].Type(); t {
			case js.TypeString:
				in[i] = args[i].String()
			case js.TypeUndefined, js.TypeNull:
			default:
				msg := fmt.Sprintf("minidynHandle: argument %d must be a string, got %s", i+1, t)

				return response(http.StatusBadRequest, `{"__type":"InternalFailure","message":"`+msg+`"}`)
			}
		}

		return response(handle(h, in[0], in[1]))
	}))
}

// response is the value minidynHandle returns to JavaScript.
func response(status int, body string) map[string]any {
	return map[string]any{"status": status, "body": body}
}

// handle runs one request through h as an HTTP POST and returns the status and body it wrote.
func handle(h http.Handler, target, body string) (int, string) {
	req, _ := http.NewRequest(http.MethodPost, "/", strings.NewReader(body))
	req.Header.Set("X-Amz-Target", target)

	rec := &recorder{header: http.Header{}, status: http.StatusOK}
	h.ServeHTTP(rec, req)

	return rec.status, rec.body.String()
}

// recorder is the http.ResponseWriter handle passes to the server. httptest.ResponseRecorder
// would do the same, but it is a testing package and makes the module larger. Like net/http,
// it keeps the first status set, and writing the body first sends the default 200.
type recorder struct {
	header      http.Header
	status      int
	wroteHeader bool
	body        bytes.Buffer
}

func (r *recorder) Header() http.Header { return r.header }

func (r *recorder) Write(b []byte) (int, error) {
	r.wroteHeader = true

	return r.body.Write(b)
}

func (r *recorder) WriteHeader(status int) {
	if !r.wroteHeader {
		r.status, r.wroteHeader = status, true
	}
}
