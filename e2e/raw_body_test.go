package e2e

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

// Some parity tests send a body the SDK cannot produce: a null entry, a fixed order of map keys,
// an empty set, a missing Item. They all go through the helpers below, so the rewritten request
// goes out through the transport of the e2e client and MINIDYN_E2E_TRACE keeps recording it.

// bodyRewriteTransport rewrites the body of every request with rewrite and sends it on through
// next. It reads and closes the original body, and sends a clone of the request.
type bodyRewriteTransport struct {
	next    http.RoundTripper
	rewrite func(body []byte) []byte
}

func (b bodyRewriteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body == nil {
		return b.next.RoundTrip(req)
	}

	defer req.Body.Close()

	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}

	body = b.rewrite(body)

	req = req.Clone(req.Context())
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.ContentLength = int64(len(body))
	req.Header.Set("Content-Length", strconv.Itoa(len(body)))

	return b.next.RoundTrip(req)
}

// rewriteBodies is a wrapper for newWrappedSDKClient that rewrites the body of every request.
func rewriteBodies(rewrite func(body []byte) []byte) func(http.RoundTripper) http.RoundTripper {
	return func(next http.RoundTripper) http.RoundTripper {
		return bodyRewriteTransport{next: next, rewrite: rewrite}
	}
}

// fixedBody is a rewrite that sends body in place of the body of every request.
func fixedBody(body string) func([]byte) []byte {
	return func([]byte) []byte { return []byte(body) }
}

// withRewrittenBody is a client option that rewrites the body of every request. It copies the
// *http.Client of the client it is applied to and swaps only its Transport.
func withRewrittenBody(rewrite func(body []byte) []byte) func(*dynamodb.Options) {
	return func(o *dynamodb.Options) {
		httpClient, ok := o.HTTPClient.(*http.Client)
		if !ok {
			panic(fmt.Sprintf("the e2e client's HTTP client is %T, not *http.Client", o.HTTPClient))
		}

		wrapped := *httpClient
		wrapped.Transport = bodyRewriteTransport{next: httpClient.Transport, rewrite: rewrite}
		o.HTTPClient = &wrapped
	}
}

// rawBodyClient is client with the body of its requests rewritten by rewrite. Further options
// (retry settings, skipping the client validation) apply on top.
func rawBodyClient(t *testing.T, client *dynamodb.Client, rewrite func(body []byte) []byte, opts ...func(*dynamodb.Options)) *dynamodb.Client {
	t.Helper()

	o := client.Options()

	withRewrittenBody(rewrite)(&o)

	for _, opt := range opts {
		opt(&o)
	}

	return dynamodb.New(o)
}
