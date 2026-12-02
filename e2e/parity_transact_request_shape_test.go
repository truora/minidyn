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

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// nullEntryTransport sends every empty entry ({}) of a request body as null. The SDK will not
// serialize a null entry in a list, so a request with one is built with an empty entry and the
// body is edited on the way out. It wraps the transport of the client it is set on, so a traced
// client (MINIDYN_E2E_TRACE) still records the request.
type nullEntryTransport struct{ next http.RoundTripper }

func (n nullEntryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body == nil {
		return n.next.RoundTrip(req)
	}

	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}

	_ = req.Body.Close()

	body = bytes.ReplaceAll(body, []byte("{}"), []byte("null"))

	req = req.Clone(req.Context())
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.ContentLength = int64(len(body))
	req.Header.Set("Content-Length", strconv.Itoa(len(body)))

	return n.next.RoundTrip(req)
}

// nullEntries sends every empty entry ({}) of a request as null, and does not retry: DynamoDB
// Local answers such a request with a 500. It copies the *http.Client of the client it is applied
// to and swaps only its transport.
func nullEntries(o *dynamodb.Options) {
	httpClient, ok := o.HTTPClient.(*http.Client)
	if !ok {
		panic(fmt.Sprintf("the e2e client's HTTP client is %T, not *http.Client", o.HTTPClient))
	}

	wrapped := *httpClient
	wrapped.Transport = nullEntryTransport{next: httpClient.Transport}
	o.HTTPClient = &wrapped
	o.RetryMaxAttempts = 1
	skipClientValidation(o)
}

func transactPut(id string) dynamodbtypes.TransactWriteItem {
	return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
		TableName: aws.String(parityPokemonTable),
		Item:      map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: id}},
	}}
}

func transactGet(id string) dynamodbtypes.TransactGetItem {
	return dynamodbtypes.TransactGetItem{Get: &dynamodbtypes.Get{
		TableName: aws.String(parityPokemonTable),
		Key:       map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: id}},
	}}
}

// TestE2E_TransactWriteClientRequestToken pins the length check of ClientRequestToken (#319) and
// its place among the shape checks of TransactWriteItems.
func TestE2E_TransactWriteClientRequestToken(t *testing.T) {
	token := func(n int) *string { return aws.String(strings.Repeat("x", n)) }
	badNumber := transactPut("n")
	badNumber.Put.Item["n"] = &dynamodbtypes.AttributeValueMemberN{Value: "abc"}
	missingTable := transactPut("m")
	missingTable.Put.TableName = aws.String("missing-table")
	empty := dynamodbtypes.TransactWriteItem{}
	manyPuts := make([]dynamodbtypes.TransactWriteItem, 101)
	for i := range manyPuts {
		manyPuts[i] = transactPut(strconv.Itoa(i))
	}
	both := transactPut("1")
	both.Delete = &dynamodbtypes.Delete{
		TableName: aws.String(parityPokemonTable),
		Key:       map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "1"}},
	}

	tests := []struct {
		name  string
		token *string
		items []dynamodbtypes.TransactWriteItem
		mode  dynamodbtypes.ReturnConsumedCapacity
	}{
		{"Length36", token(36), []dynamodbtypes.TransactWriteItem{transactPut("1")}, ""},
		{"Length37", token(37), []dynamodbtypes.TransactWriteItem{transactPut("1")}, ""},
		{"Length200", token(200), []dynamodbtypes.TransactWriteItem{transactPut("1")}, ""},
		{"Emoji36CodePoints", aws.String(strings.Repeat("\U0001F600", 36)), []dynamodbtypes.TransactWriteItem{transactPut("1")}, ""},
		{"Emoji18CodePoints", aws.String(strings.Repeat("\U0001F600", 18)), []dynamodbtypes.TransactWriteItem{transactPut("1")}, ""},
		{"Emoji17PlusAscii2", aws.String(strings.Repeat("\U0001F600", 17) + "aa"), []dynamodbtypes.TransactWriteItem{transactPut("1")}, ""},
		{"Emoji19CodePoints", aws.String(strings.Repeat("\U0001F600", 19)), []dynamodbtypes.TransactWriteItem{transactPut("1")}, ""},
		{"Accents36", aws.String(strings.Repeat("\u00e9", 36)), []dynamodbtypes.TransactWriteItem{transactPut("1")}, ""},
		{"Accents37", aws.String(strings.Repeat("\u00e9", 37)), []dynamodbtypes.TransactWriteItem{transactPut("1")}, ""},
		{"LongTokenWithEmptyList", token(37), []dynamodbtypes.TransactWriteItem{}, ""},
		{"LongTokenWithHundredAndOneItems", token(37), manyPuts, ""},
		{"EmptyListBadCapacityMode", nil, []dynamodbtypes.TransactWriteItem{}, "BAD"},
		{"LongTokenThenNoOperation", token(37), []dynamodbtypes.TransactWriteItem{transactPut("1"), empty}, ""},
		{"LongTokenThenTwoOperations", token(37), []dynamodbtypes.TransactWriteItem{both}, ""},
		{"LongTokenThenNumber", token(37), []dynamodbtypes.TransactWriteItem{badNumber}, ""},
		{"LongTokenThenMissingTable", token(37), []dynamodbtypes.TransactWriteItem{missingTable}, ""},
		{"LongTokenThenDuplicate", token(37), []dynamodbtypes.TransactWriteItem{transactPut("1"), transactPut("1")}, ""},
		{"LongTokenThenBadCapacityMode", token(37), []dynamodbtypes.TransactWriteItem{transactPut("1")}, "BAD"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				ctx := context.Background()

				parityCreatePokemonTable(ctx, t, client)

				_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
					ClientRequestToken: tt.token, TransactItems: tt.items, ReturnConsumedCapacity: tt.mode,
				})

				scan, scanErr := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable)})
				require.NoError(t, scanErr)

				return map[string]any{"error": fuzzErrString(err), "items": scan.Count}
			})
		})
	}
}

// TestE2E_TransactWriteEmptyClientRequestToken covers a ClientRequestToken that is set and empty.
// It is an intentional divergence (see e2e/README.md): the API reference gives the token a minimum
// length of 1, so minidyn rejects it, while DynamoDB Local accepts it and applies the
// transaction. The test asserts each engine's answer; when Local starts rejecting it, this should
// become a case of TestE2E_TransactWriteClientRequestToken.
func TestE2E_TransactWriteEmptyClientRequestToken(t *testing.T) {
	run := func(t *testing.T, endpoint string) (error, int32) {
		t.Helper()

		ctx := context.Background()
		client := newTracedSDKClient(t, endpoint, &traceRecorder{})
		parityCreatePokemonTable(ctx, t, client)

		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			ClientRequestToken: aws.String(""), TransactItems: []dynamodbtypes.TransactWriteItem{transactPut("1")},
		})

		scan, scanErr := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable)})
		require.NoError(t, scanErr)

		return err, scan.Count
	}

	t.Run("minidyn", func(t *testing.T) {
		err, count := run(t, setupMinidynEndpoint(t))

		var apiErr smithy.APIError

		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, "ValidationException", apiErr.ErrorCode())
		require.True(t, strings.HasPrefix(apiErr.ErrorMessage(),
			"Value '' at 'clientRequestToken' failed to satisfy constraint: Member must have length greater than or equal to 1"), apiErr.ErrorMessage())
		require.Zero(t, count)
	})

	t.Run("dynamodb-local", func(t *testing.T) {
		err, count := run(t, setupDynamoDBLocalEndpoint(t))

		require.NoError(t, err)
		require.Equal(t, int32(1), count)
	})
}

// TestE2E_TransactGetItemsShape pins the texts of the count checks of TransactGetItems and their
// order against the checks of the items (#319).
func TestE2E_TransactGetItemsShape(t *testing.T) {
	many := func(n int) []dynamodbtypes.TransactGetItem {
		items := make([]dynamodbtypes.TransactGetItem, n)
		for i := range items {
			items[i] = transactGet(strconv.Itoa(i))
		}

		return items
	}
	missingTable := transactGet("m")
	missingTable.Get.TableName = aws.String("missing-table")
	empty := dynamodbtypes.TransactGetItem{}
	noTable := dynamodbtypes.TransactGetItem{Get: &dynamodbtypes.Get{
		TableName: aws.String(""),
		Key:       map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "1"}},
	}}
	skip := []func(*dynamodb.Options){skipClientValidation}
	null := []func(*dynamodb.Options){nullEntries}

	// DynamoDB Local ignores an invalid ReturnConsumedCapacity on transactions (see
	// e2e/README.md), so the BadCapacityMode cases show only that an error of the request beats a
	// mode Local does not check; they say nothing about the order of the mode against the other
	// checks. minidyn's order is pinned by unit tests.
	tests := []struct {
		name  string
		input *dynamodb.TransactGetItemsInput
		opts  []func(*dynamodb.Options)
	}{
		{"EmptyList", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{}}, nil},
		{"MissingList", &dynamodb.TransactGetItemsInput{}, skip},
		{"HundredItems", &dynamodb.TransactGetItemsInput{TransactItems: many(100)}, nil},
		{"HundredAndOneItems", &dynamodb.TransactGetItemsInput{TransactItems: many(101)}, nil},
		{"HundredAndOneBeatsMissingTable", &dynamodb.TransactGetItemsInput{TransactItems: append(many(100), missingTable)}, nil},
		{"HundredAndOneBeatsNoGet", &dynamodb.TransactGetItemsInput{TransactItems: append(many(100), empty)}, skip},
		{"NoGet", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{empty}}, skip},
		{"NoGetThenValid", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{empty, transactGet("1")}}, skip},
		{"ValidThenNoGet", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{transactGet("1"), empty}}, skip},
		{"MissingTableThenNoGet", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{missingTable, empty}}, skip},
		{"DuplicateThenNoGet", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{transactGet("1"), transactGet("1"), empty}}, skip},
		{"NoGetThenMissingTable", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{empty, missingTable}}, skip},
		{"NoGetThenDuplicate", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{empty, transactGet("1"), transactGet("1")}}, skip},
		{"BadCapacityModeWithNoGet", &dynamodb.TransactGetItemsInput{ReturnConsumedCapacity: "FOO", TransactItems: []dynamodbtypes.TransactGetItem{empty}}, skip},
		{"BadCapacityModeWithEmptyList", &dynamodb.TransactGetItemsInput{ReturnConsumedCapacity: "FOO", TransactItems: []dynamodbtypes.TransactGetItem{}}, skip},
		{"BadCapacityModeWithHundredAndOneItems", &dynamodb.TransactGetItemsInput{ReturnConsumedCapacity: "FOO", TransactItems: many(101)}, skip},
		{"NoGetThenNoTable", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{empty, noTable}}, skip},
		{"NoTableThenNoGet", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{noTable, empty}}, skip},
		{"NoTableOnly", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{noTable}}, skip},
		{"NullEntry", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{empty}}, null},
		{"NullEntryThenValid", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{empty, transactGet("1")}}, null},
		{"ValidThenNullEntry", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{transactGet("1"), empty}}, null},
		{"HundredAndOneBeatsNullEntry", &dynamodb.TransactGetItemsInput{TransactItems: append(many(100), empty)}, null},
		{"MissingTableThenNullEntry", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{missingTable, empty}}, null},
		{"DuplicateThenNullEntry", &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{transactGet("1"), transactGet("1"), empty}}, null},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				ctx := context.Background()

				parityCreatePokemonTable(ctx, t, client)

				_, err := client.TransactGetItems(ctx, tt.input, tt.opts...)

				return fuzzErrString(err)
			})
		})
	}
}

// TestE2E_TransactWriteNullEntry covers a null entry in the TransactItems of a TransactWriteItems
// (#319). It is an intentional divergence (see e2e/README.md): DynamoDB Local answers 500
// InternalFailure, which no caller can act on, so minidyn answers a ValidationException with the
// text of an item that sets no operation. The test asserts each engine's answer, and that
// neither applies the valid entries around the null one. (A null entry in TransactGetItems is
// not a divergence: Local rejects it as a ValidationException too, see TestE2E_TransactGetItemsShape.)
func TestE2E_TransactWriteNullEntry(t *testing.T) {
	entries := map[string][]dynamodbtypes.TransactWriteItem{
		"Only":        {{}},
		"AfterValid":  {transactPut("1"), {}},
		"BeforeValid": {{}, transactPut("1")},
	}

	for name, items := range entries {
		run := func(t *testing.T, endpoint string) (error, int32) {
			t.Helper()

			ctx := context.Background()
			client := newTracedSDKClient(t, endpoint, &traceRecorder{})
			parityCreatePokemonTable(ctx, t, client)

			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items}, nullEntries)

			scan, scanErr := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable)})
			require.NoError(t, scanErr)

			return err, scan.Count
		}

		t.Run(name, func(t *testing.T) {
			t.Run("minidyn", func(t *testing.T) {
				err, count := run(t, setupMinidynEndpoint(t))

				var apiErr smithy.APIError

				require.ErrorAs(t, err, &apiErr)
				require.Equal(t, "ValidationException", apiErr.ErrorCode())
				require.True(t, strings.HasPrefix(apiErr.ErrorMessage(), "Invalid Request: TransactWriteRequest should contain Delete or Put or Update request"), apiErr.ErrorMessage())
				require.Zero(t, count)
			})

			t.Run("dynamodb-local", func(t *testing.T) {
				err, count := run(t, setupDynamoDBLocalEndpoint(t))

				// When Local starts rejecting it with a ValidationException, this should become a
				// RunE2E parity case.
				var apiErr smithy.APIError

				require.ErrorAs(t, err, &apiErr)
				require.Equal(t, "InternalFailure", apiErr.ErrorCode())
				require.Zero(t, count)
			})
		})
	}
}
