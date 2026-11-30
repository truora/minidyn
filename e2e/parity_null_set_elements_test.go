package e2e

import (
	"bytes"
	"encoding/base64"
	"errors"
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

// A set member that is JSON null (in an SS, NS or BS) is rejected when it is written, at the
// top level and nested in L and M, and as the value of an expression placeholder (#281). The
// SDK has no way to send one, so the members below carry a sentinel that nullSetClient turns
// into a JSON null on the wire. The cases pin where a null member sits among the other value
// checks: empty sets, duplicates and invalid numbers, in both orders.
//
// A null Binary Set member is not in the parity cases: Local answers an InternalFailure to it,
// ahead of every other check, and minidyn a ValidationException (see e2e/README.md). Its own
// test asserts each engine.

// nullMember stands for a JSON null member: as a string for SS and NS, as its bytes for BS.
const nullMember = "__NULL_MEMBER__"

// nullSetTransport replaces the sentinel members of a request body with JSON null.
type nullSetTransport struct{ next http.RoundTripper }

func (n nullSetTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body == nil {
		return n.next.RoundTrip(req)
	}

	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}

	_ = req.Body.Close()

	for _, quoted := range []string{
		strconv.Quote(nullMember),
		strconv.Quote(base64.StdEncoding.EncodeToString([]byte(nullMember))),
	} {
		body = bytes.ReplaceAll(body, []byte(quoted), []byte("null"))
	}

	req = req.Clone(req.Context())
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.ContentLength = int64(len(body))
	req.Header.Set("Content-Length", strconv.Itoa(len(body)))

	return n.next.RoundTrip(req)
}

// nullSetClient is client with its requests rewritten by nullSetTransport.
func nullSetClient(t *testing.T, client *dynamodb.Client) *dynamodb.Client {
	t.Helper()

	opts := client.Options()

	httpClient, ok := opts.HTTPClient.(*http.Client)
	if !ok {
		t.Fatalf("the e2e client's HTTP client is %T, not *http.Client", opts.HTTPClient)
	}

	wrapped := *httpClient
	wrapped.Transport = nullSetTransport{next: httpClient.Transport}
	opts.HTTPClient = &wrapped

	return dynamodb.New(opts)
}

type nullSetValue struct {
	name string
	av   dynamodbtypes.AttributeValue
}

// nullSetKinds builds a set of one kind from members, where nullMember is a null.
var nullSetKinds = []struct {
	name string
	mk   func(members ...string) dynamodbtypes.AttributeValue
	// ok is a valid member; bad is an invalid one ("" when the kind has none)
	ok, bad string
}{
	{"SS", esSS, "a", ""},
	{"NS", numValNS, "1", "abc"},
	{"BS", func(m ...string) dynamodbtypes.AttributeValue {
		members := make([][]byte, len(m))
		for i, s := range m {
			members[i] = []byte(s)
		}

		return esBS(members...)
	}, "a", ""},
}

func nullSetValues() []nullSetValue {
	var out []nullSetValue

	add := func(name string, av dynamodbtypes.AttributeValue) { out = append(out, nullSetValue{name, av}) }

	n := nullMember

	for _, k := range nullSetKinds[:2] {
		add(k.name+"/null", k.mk(n))
		add(k.name+"/inList", numValList(fzN("1"), k.mk(n)))
		add(k.name+"/inMap", numValMap("a", k.mk(n)))
		add(k.name+"/deep", numValList(numValMap("a", numValList(k.mk(n)))))
		add(k.name+"/nullThenValid", k.mk(n, k.ok))
		add(k.name+"/validThenNull", k.mk(k.ok, n))
		add(k.name+"/twoNulls", k.mk(n, n))
		add(k.name+"/dupThenNull", k.mk(k.ok, k.ok, n))
		add(k.name+"/nullThenDup", k.mk(n, k.ok, k.ok))
		add(k.name+"/nullBetweenDup", k.mk(k.ok, n, k.ok))
	}

	ss, ns := nullSetKinds[0].mk, nullSetKinds[1].mk

	// an empty String Set member is not a null one: "" and null are not duplicates
	add("SS/emptyMemberThenNull", ss("", n))
	add("SS/nullThenEmptyMember", ss(n, ""))
	add("SS/emptyMemberNullThenDup", ss("", n, "a", "a"))
	add("NS/badThenNull", ns("abc", n))
	add("NS/nullThenBad", ns(n, "abc"))

	// the order against the other value checks, across the members of one list
	add("list/nullSSThenEmptySS", numValList(ss(n), esSS()))
	add("list/emptySSThenNullSS", numValList(esSS(), ss(n)))
	add("list/nullNSThenEmptyNS", numValList(ns(n), numValNS()))
	add("list/emptyNSThenNullNS", numValList(numValNS(), ns(n)))
	add("list/nullSSThenDupSS", numValList(ss(n), ss("a", "a")))
	add("list/dupSSThenNullSS", numValList(ss("a", "a"), ss(n)))
	add("list/nullNSThenDupNS", numValList(ns(n), ns("1", "1")))
	add("list/dupNSThenNullNS", numValList(ns("1", "1"), ns(n)))
	add("list/nullNSThenBadNumber", numValList(ns(n), fzN("abc")))
	add("list/badNumberThenNullNS", numValList(fzN("abc"), ns(n)))
	add("list/nullSSThenBadNumber", numValList(ss(n), fzN("abc")))
	add("list/badNumberThenNullSS", numValList(fzN("abc"), ss(n)))
	add("list/nullSSThenNullNS", numValList(ss(n), ns(n)))
	add("list/nullNSThenNullSS", numValList(ns(n), ss(n)))

	return out
}

func TestE2E_NullSetElements(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		raw := nullSetClient(t, client)
		env := emptySetSetup(t, raw)

		var out []string

		for _, op := range esItemOps() {
			for _, v := range nullSetValues() {
				out = append(out, fmt.Sprintf("%s %s => %s", op.name, v.name, numValResult(op.run(env, v.av))))

				resetEmptySetTable(t, env)
			}
		}

		if testing.Verbose() {
			for _, l := range out {
				t.Log(l)
			}
		}

		return out
	})
}

// nullBinarySetValues are the placements and the neighbours of a null Binary Set member.
func nullBinarySetValues() []nullSetValue {
	var out []nullSetValue

	add := func(name string, av dynamodbtypes.AttributeValue) { out = append(out, nullSetValue{name, av}) }

	n := nullMember
	ss, ns, bs := nullSetKinds[0].mk, nullSetKinds[1].mk, nullSetKinds[2].mk

	add("BS/null", bs(n))
	add("BS/inList", numValList(fzN("1"), bs(n)))
	add("BS/inMap", numValMap("a", bs(n)))
	add("BS/deep", numValList(numValMap("a", numValList(bs(n)))))
	add("BS/nullThenValid", bs(n, "a"))
	add("BS/validThenNull", bs("a", n))
	add("BS/twoNulls", bs(n, n))
	add("BS/dupThenNull", bs("a", "a", n))
	add("BS/nullThenDup", bs(n, "a", "a"))
	add("BS/emptyMemberThenNull", bs("", n))

	// Local fails on it as it reads the request, so it wins over a problem before it and after it
	add("list/nullBSThenEmptyBS", numValList(bs(n), esBS()))
	add("list/emptyBSThenNullBS", numValList(esBS(), bs(n)))
	add("list/nullBSThenDupBS", numValList(bs(n), bs("a", "a")))
	add("list/dupBSThenNullBS", numValList(bs("a", "a"), bs(n)))
	add("list/nullBSThenBadNumber", numValList(bs(n), fzN("abc")))
	add("list/badNumberThenNullBS", numValList(fzN("abc"), bs(n)))
	add("list/nullBSThenEmptySS", numValList(bs(n), esSS()))
	add("list/emptySSThenNullBS", numValList(esSS(), bs(n)))
	add("list/nullBSThenDupSS", numValList(bs(n), ss("a", "a")))
	add("list/dupSSThenNullBS", numValList(ss("a", "a"), bs(n)))
	add("list/nullBSThenNullSS", numValList(bs(n), ss(n)))
	add("list/nullSSThenNullBS", numValList(ss(n), bs(n)))
	add("list/nullBSThenNullNS", numValList(bs(n), ns(n)))
	add("list/nullNSThenNullBS", numValList(ns(n), bs(n)))

	return out
}

// TestE2E_NullBinarySetMember covers the divergence from DynamoDB Local in a null Binary Set
// member (see e2e/README.md). Local answers every request that carries one with a 500
// InternalFailure, before it checks anything else, which says nothing about what is wrong.
// minidyn rejects it with a ValidationException (a D1 level 3 choice), also before any other
// check of the value.
func TestE2E_NullBinarySetMember(t *testing.T) {
	const (
		localText   = "InternalFailure: The request processing has failed because of an unknown error, exception or failure."
		minidynText = "ValidationException: One or more parameter values were invalid: A binary set may not have a null binary as a member"
		eavText     = "ValidationException: ExpressionAttributeValues contains invalid value: One or more parameter values were invalid: A binary set may not have a null binary as a member for key :v"
	)

	run := func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		env := emptySetSetup(t, nullSetClient(t, client))

		var out []string

		for _, op := range esItemOps() {
			for _, v := range nullBinarySetValues() {
				out = append(out, op.name+" "+v.name+" => "+errorCodeAndMessage(op.run(env, v.av)))

				resetEmptySetTable(t, env)
			}
		}

		return out
	}

	expect := func(text func(op string) string) []string {
		var out []string

		for _, op := range esItemOps() {
			for _, v := range nullBinarySetValues() {
				out = append(out, op.name+" "+v.name+" => "+text(op.name))
			}
		}

		return out
	}

	t.Run("minidyn", func(t *testing.T) {
		got := run(t, newSDKClient(t, setupMinidynEndpoint(t)))

		// an item is worded bare, the value of an expression as the one of a placeholder
		require.Equal(t, expect(func(op string) string {
			if op == "PutItem" || op == "BatchWriteItem" || op == "TransactWriteItems/put" {
				return minidynText
			}

			return eavText
		}), got)
	})

	t.Run("dynamodb-local", func(t *testing.T) {
		got := run(t, newSDKClient(t, setupDynamoDBLocalEndpoint(t)))

		require.Equal(t, expect(func(string) string { return localText }), got)
	})
}

// TestE2E_NullBinarySetMemberInBatchGetKey pins that the null Binary Set member of a key of a
// BatchGetItem is found before the invalid number of another attribute of the same key, as it
// is in every other request (#281). Each engine answers as in TestE2E_NullBinarySetMember.
func TestE2E_NullBinarySetMemberInBatchGetKey(t *testing.T) {
	run := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		env := emptySetSetup(t, nullSetClient(t, client))

		_, err := env.client.BatchGetItem(env.ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
			fuzzTable: {Keys: []numAV{{"pk": fzN("abc"), "sk": nullSetKinds[2].mk(nullMember)}}},
		}})

		return errorCodeAndMessage(err)
	}

	t.Run("minidyn", func(t *testing.T) {
		require.Equal(t, "ValidationException: One or more parameter values were invalid: A binary set may not have a null binary as a member",
			run(t, newSDKClient(t, setupMinidynEndpoint(t))))
	})

	t.Run("dynamodb-local", func(t *testing.T) {
		require.Equal(t, "InternalFailure: The request processing has failed because of an unknown error, exception or failure.",
			run(t, newSDKClient(t, setupDynamoDBLocalEndpoint(t))))
	})
}

// errorCodeAndMessage is the code and message of an API error, without minidyn's detail.
func errorCodeAndMessage(err error) string {
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return fmt.Sprint(err)
	}

	msg := apiErr.ErrorMessage()
	if i := strings.LastIndex(msg, " | "); i >= 0 {
		msg = msg[:i]
	}

	return apiErr.ErrorCode() + ": " + msg
}

// resetEmptySetTable leaves the table as setup made it.
func resetEmptySetTable(t *testing.T, env emptySetEnv) {
	t.Helper()

	_, err := env.client.DeleteItem(env.ctx, &dynamodb.DeleteItemInput{TableName: aws.String(fuzzTable), Key: numValKey("2")})
	require.NoError(t, err)

	_, err = env.client.PutItem(env.ctx, &dynamodb.PutItemInput{TableName: aws.String(fuzzTable), Item: numValKey("1")})
	require.NoError(t, err)
}
