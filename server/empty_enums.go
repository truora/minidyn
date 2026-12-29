package server

import (
	"bytes"
	"encoding/json"
	"io"
	"slices"
	"sync"
)

// DynamoDB rejects ReturnConsumedCapacity and ReturnValuesOnConditionCheckFailure sent as "" (#463),
// which the SDK types the requests are decoded into cannot tell from leaving them out. So the handler
// reads the body of an item operation whole and rewrites either member written as "" to
// core.SentEmptyEnum before decoding it. Only an invalid request is rewritten: any other costs the
// buffer it is read into, which the next request uses again up to maxKeptBody. A key of a names map
// called as a member is rewritten too, but no such key is valid. Requests built in Go keep "" as not
// sent, as the SDK does.

const (
	// maxKeptBody is the largest buffer kept for another request: over twice the largest item.
	maxKeptBody = 1 << 20
	// maxSizedBody bounds what the buffer grows to on the word of a Content-Length: the 16 MB of the
	// largest request DynamoDB takes. A longer body still grows it as it is read.
	maxSizedBody = 16 << 20
)

var (
	capacityMember    = []byte(`"ReturnConsumedCapacity"`)
	failureModeMember = []byte(`"ReturnValuesOnConditionCheckFailure"`)
	emptyString       = []byte(`""`)
	// sentEmptyEscape is core.SentEmptyEnum inside a JSON string
	sentEmptyEscape = []byte(`\u0000`)
)

// keptBody is a request body that decode reads whole before the decoder sees it.
type keptBody struct {
	source io.Reader
	size   int64 // the Content-Length, -1 when it is not known
	data   bytes.Buffer
	read   bytes.Reader
	loaded bool
}

var keptBodies = sync.Pool{New: func() any { return new(keptBody) }}

func keepBody(source io.Reader, size int64) *keptBody {
	kept, ok := keptBodies.Get().(*keptBody)
	if !ok {
		kept = new(keptBody)
	}

	kept.source, kept.size = source, size

	return kept
}

func (k *keptBody) release() {
	if k.data.Cap() > maxKeptBody {
		return
	}

	k.source, k.loaded = nil, false
	k.data.Reset()
	k.read.Reset(nil)
	keptBodies.Put(k)
}

// Read implements io.Reader.
func (k *keptBody) Read(p []byte) (int, error) {
	if k.loaded {
		return k.read.Read(p) //nolint:wrapcheck // a Reader passes io.EOF on as it is
	}

	return k.source.Read(p) //nolint:wrapcheck // a Reader passes io.EOF on as it is
}

// decode decodes the request with decoder, which reads from k, with the enums sent as "" marked.
func (k *keptBody) decode(decoder *json.Decoder, input any) error {
	if k.size > 0 {
		// ReadFrom wants room for one read more at the end
		k.data.Grow(int(min(k.size, maxSizedBody)) + bytes.MinRead)
	}

	if _, err := k.data.ReadFrom(k.source); err != nil {
		return err //nolint:wrapcheck // the handler answers it as it is
	}

	k.read.Reset(markEmptyEnum(markEmptyEnum(k.data.Bytes(), capacityMember), failureModeMember))
	k.loaded = true

	return decoder.Decode(input) //nolint:wrapcheck // the handler answers it as it is
}

// markEmptyEnum returns data with core.SentEmptyEnum wherever member is written as "", and data
// itself when it never is.
func markEmptyEnum(data, member []byte) []byte {
	const space = " \t\r\n"

	for from := 0; ; {
		i := bytes.Index(data[from:], member)
		if i < 0 {
			return data
		}

		from += i + len(member)

		rest := bytes.TrimLeft(data[from:], space)
		if len(rest) == 0 || rest[0] != ':' {
			continue
		}

		if rest = bytes.TrimLeft(rest[1:], space); bytes.HasPrefix(rest, emptyString) {
			// a new slice: the bytes of the buffer are not moved
			at := len(data) - len(rest) + 1
			data = slices.Concat(data[:at], sentEmptyEscape, data[at:])
		}
	}
}
