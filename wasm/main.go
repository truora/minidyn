//go:build js && wasm

package main

import (
	"bytes"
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

// register makes h answer minidynHandle(target, body). A missing argument reads as empty, so
// the call gets the server's error response instead of stopping the module.
func register(h http.Handler) {
	js.Global().Set(jsName, js.FuncOf(func(_ js.Value, args []js.Value) any {
		arg := func(i int) string {
			if i < len(args) {
				return args[i].String()
			}

			return ""
		}

		status, body := handle(h, arg(0), arg(1))

		return map[string]any{"status": status, "body": body}
	}))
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
// would do the same, but it is a testing package and makes the module larger.
type recorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (r *recorder) Header() http.Header { return r.header }

func (r *recorder) Write(b []byte) (int, error) { return r.body.Write(b) }

func (r *recorder) WriteHeader(status int) { r.status = status }
