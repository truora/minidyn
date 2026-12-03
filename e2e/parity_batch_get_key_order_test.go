package e2e

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// The order of the problems of a BatchGetItem across its tables and keys (#321). The request is
// sent as a raw body, so the order of the tables and of the attributes of a key on the wire is
// fixed; the SDK writes a Go map in random order. The rules pinned here:
//
//   - the values of the keys (a number, a set) and the duplicates are checked per key, across
//     all the tables in the order of the request (minidyn goes by table name, so the tables are
//     named in the same order);
//   - the limit of 100 keys comes before every problem of the shape of a key and before an
//     unknown table;
//   - within one key the hash key is checked before the range key, whichever comes first on the
//     wire.
//
// Not pinned (#341): the order of the shape problems of different keys of one table (it depends
// on the content of the keys), and the order of the shape problems and the unknown tables across
// tables. Local visits the tables for those in the iteration order of a Java HashMap of the
// table names, not in the order of the request, and an unknown table is not reported last: with
// "aaa" (an unknown table) and "ekeys" (one with an empty key), "aaa" is reported, and with
// "zzz" it is the empty key; "ekeys2" comes before "ekeys1", which comes before "ekeys".

// bgRawBody is a transport that sends body in place of the body of every request.
type bgRawBody struct {
	next http.RoundTripper
	body string
}

func (d bgRawBody) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		_, _ = io.ReadAll(req.Body)
		_ = req.Body.Close()
	}

	req = req.Clone(req.Context())
	req.Body = io.NopCloser(bytes.NewReader([]byte(d.body)))
	req.ContentLength = int64(len(d.body))
	req.Header.Set("Content-Length", strconv.Itoa(len(d.body)))

	return d.next.RoundTrip(req)
}

// bgRawClient is client with the body of its requests replaced by body. It keeps the HTTP client
// of the e2e client, so the trace recording still sees the calls.
func bgRawClient(t *testing.T, client *dynamodb.Client, body string) *dynamodb.Client {
	t.Helper()

	opts := client.Options()

	httpClient, ok := opts.HTTPClient.(*http.Client)
	if !ok {
		t.Fatalf("the e2e client's HTTP client is %T, not *http.Client", opts.HTTPClient)
	}

	wrapped := *httpClient
	wrapped.Transport = bgRawBody{next: httpClient.Transport, body: body}
	opts.HTTPClient = &wrapped

	return dynamodb.New(opts)
}

func bgTable(name string, keys ...string) string {
	return `"` + name + `":{"Keys":[` + strings.Join(keys, ",") + `]}`
}

func bgRequest(tables ...string) string {
	return `{"RequestItems":{` + strings.Join(tables, ",") + `}}`
}

func bgS(v string) string { return `{"S":"` + v + `"}` }

func bgKey(pk, sk string, extra ...string) string {
	key := `{"pk":` + pk + `,"sk":` + sk
	for i := 0; i+1 < len(extra); i += 2 {
		key += `,"` + extra[i] + `":` + extra[i+1]
	}

	return key + `}`
}

func TestE2E_BatchGetKeyOrder(t *testing.T) {
	const (
		first, second = "ekeys", "ekeys2"
		// sorts before both tables, and does not exist
		unknownBefore = "aaa"
		// sorts after both tables, and does not exist
		unknownAfter = "zzz"
	)

	var (
		good       = bgKey(bgS("a"), bgS("1"))
		emptyPK    = bgKey(bgS(""), bgS("1"))
		wrongPK    = bgKey(`{"N":"1"}`, bgS("1"))
		missingSK  = `{"pk":` + bgS("a") + `}`
		badNumber  = bgKey(bgS("a"), bgS("1"), "x", `{"N":"abc"}`)
		emptySet   = bgKey(bgS("a"), bgS("1"), "x", `{"SS":[]}`)
		many       = make([]string, 0, 101)
		manyAndOne []string
	)

	for i := range 100 {
		many = append(many, bgKey(bgS("n"), bgS(fmt.Sprint(i))))
	}

	manyAndOne = append(append([]string{}, many...), good)

	// the kinds of problem of one attribute of a key
	attrs := []struct{ name, pk, sk string }{
		{"Ok", bgS("a"), bgS("1")},
		{"Empty", bgS(""), bgS("")},
		{"Type", `{"N":"1"}`, `{"N":"1"}`},
		{"Size", bgS(strings.Repeat("a", 2049)), bgS(strings.Repeat("a", 1025))},
	}

	tests := []struct{ name, body string }{
		// the values and the duplicates, per key, across all the tables in order
		{"ValueThenDuplicateInTwoTables", bgRequest(bgTable(first, badNumber), bgTable(second, good, good))},
		{"DuplicateThenValueInTwoTables", bgRequest(bgTable(first, good, good), bgTable(second, badNumber))},
		{"EmptySetThenDuplicateInTwoTables", bgRequest(bgTable(first, emptySet), bgTable(second, good, good))},
		{"DuplicateThenEmptySetInTwoTables", bgRequest(bgTable(first, good, good), bgTable(second, emptySet))},
		{"ValueThenDuplicateInOneTable", bgRequest(bgTable(first, badNumber, good, good))},
		{"DuplicateThenValueInOneTable", bgRequest(bgTable(first, good, good, badNumber))},
		{"DuplicateBeforeShapeProblemInTwoTables", bgRequest(bgTable(first, good, good), bgTable(second, emptyPK))},
		{"ShapeProblemBeforeDuplicateInTwoTables", bgRequest(bgTable(first, emptyPK), bgTable(second, good, good))},

		// the limit of 100 keys comes before every problem of the shape of a key
		{"LimitBeforeEmptyKey", bgRequest(bgTable(first, append(append([]string{}, many...), emptyPK)...))},
		{"EmptyKeyBeforeLimit", bgRequest(bgTable(first, append([]string{emptyPK}, many...)...))},
		{"LimitBeforeWrongKeyType", bgRequest(bgTable(first, append(append([]string{}, many...), wrongPK)...))},
		{"LimitBeforeMissingRangeKey", bgRequest(bgTable(first, append(append([]string{}, many...), missingSK)...))},
		{"LimitInFirstTableShapeProblemInSecond", bgRequest(bgTable(first, manyAndOne...), bgTable(second, emptyPK))},
		{"ShapeProblemInFirstTableLimitInSecond", bgRequest(bgTable(first, emptyPK), bgTable(second, manyAndOne...))},
		{"LimitBeforeUnknownTable", bgRequest(bgTable(first, manyAndOne...), bgTable(unknownAfter, good))},
		{"LimitInUnknownTableFirst", bgRequest(bgTable(unknownBefore, manyAndOne...), bgTable(first, emptyPK))},
		// 99 keys and 1 more in the other table: exactly 100, so the unknown table is what is reported
		{"ExactlyTheLimit", bgRequest(bgTable(first, many[:99]...), bgTable(unknownAfter, good))},

		// a table that does not exist: against the checks that come before the tables are visited
		{"UnknownTableAlone", bgRequest(bgTable(unknownBefore, good))},
		{"UnknownTableAndGoodTable", bgRequest(bgTable(unknownBefore, good), bgTable(first, good))},
		{"UnknownTableWithEmptyKey", bgRequest(bgTable(unknownBefore, emptyPK))},
		{"TwoUnknownTables", bgRequest(bgTable(unknownBefore, good), bgTable(unknownAfter, good))},
		{"UnknownBeforeValue", bgRequest(bgTable(unknownBefore, good), bgTable(first, badNumber))},
		{"UnknownBeforeDuplicate", bgRequest(bgTable(unknownBefore, good), bgTable(first, good, good))},
	}

	// within one key: the hash key before the range key, whichever comes first on the wire
	for _, pk := range attrs {
		for _, sk := range attrs {
			key := bgKey(pk.pk, sk.sk)
			swapped := `{"sk":` + sk.sk + `,"pk":` + pk.pk + `}`

			tests = append(tests,
				struct{ name, body string }{"OneKeyPk" + pk.name + "Sk" + sk.name, bgRequest(bgTable(first, key))},
				struct{ name, body string }{"OneKeyPk" + pk.name + "Sk" + sk.name + "SkFirst", bgRequest(bgTable(first, swapped))},
			)
		}
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, voRun(func(ctx context.Context, client *dynamodb.Client) string {
				bdCreateSecondTable(ctx, t, client)

				_, err := bgRawClient(t, client, tt.body).BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
					RequestItems: map[string]dynamodbtypes.KeysAndAttributes{first: {Keys: []ekItem{{"pk": ekS("a")}}}},
				})

				return fuzzErrString(err)
			}))
		})
	}
}
