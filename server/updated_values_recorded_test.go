package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// UPDATED_OLD and UPDATED_NEW return a sparse copy of the written paths (#465): every request and
// answer here is one recorded on real DynamoDB (R2WriteUpdatedValues, ItemUpdatedValuesNested).
func TestUpdatedValuesAsRecorded(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	updatedValuesPost(t, ts.URL, "CreateTable", `{"TableName":"updated","BillingMode":"PAY_PER_REQUEST",
		"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]}`)

	type recorded struct{ expr, names, values, wantOld, wantNew string }

	for _, record := range []struct {
		name, item string
		cases      []recorded
	}{
		{
			name: "R2WriteUpdatedValues",
			item: `{"l":{"L":[{"N":"10"},{"N":"20"},{"N":"30"}]},"m":{"M":{"a":{"M":{"b":{"N":"1"},"c":{"N":"2"}}},"d":{"N":"5"}}},"m2":{"M":{"d":{"N":"5"}}},"n":{"N":"1"},"pk":{"S":"a"},"s":{"NS":["1","2","3"]},"ss":{"SS":["a","b"]}}`,
			cases: []recorded{
				{
					`SET l[2] = :a, l[0] = :b`, `{}`, `{":a":{"N":"99"},":b":{"N":"77"}}`,
					`{"l":{"L":[{"N":"10"},{"N":"30"}]}}`,
					`{"l":{"L":[{"N":"77"},{"N":"99"}]}}`,
				},
				{
					`SET l[0] = :b, l[2] = :a`, `{}`, `{":a":{"N":"99"},":b":{"N":"77"}}`,
					`{"l":{"L":[{"N":"10"},{"N":"30"}]}}`,
					`{"l":{"L":[{"N":"77"},{"N":"99"}]}}`,
				},
				{
					`SET m.a.b = :v`, `{}`, `{":v":{"N":"9"}}`,
					`{"m":{"M":{"a":{"M":{"b":{"N":"1"}}}}}}`,
					`{"m":{"M":{"a":{"M":{"b":{"N":"9"}}}}}}`,
				},
				{
					`SET l[10] = :v`, `{}`, `{":v":{"N":"9"}}`,
					`{}`,
					`{}`,
				},
				{
					`SET l = list_append(l, :v)`, `{}`, `{":v":{"L":[{"N":"40"},{"N":"50"}]}}`,
					`{"l":{"L":[{"N":"10"},{"N":"20"},{"N":"30"}]}}`,
					`{"l":{"L":[{"N":"10"},{"N":"20"},{"N":"30"},{"N":"40"},{"N":"50"}]}}`,
				},
				{
					`REMOVE l[1]`, `{}`, `{}`,
					`{"l":{"L":[{"N":"20"}]}}`,
					`{"l":{"L":[{"N":"30"}]}}`,
				},
				{
					`REMOVE l[0], l[2]`, `{}`, `{}`,
					`{"l":{"L":[{"N":"10"},{"N":"30"}]}}`,
					`{"l":{"L":[{"N":"20"}]}}`,
				},
				{
					`SET m2.a = :v`, `{}`, `{":v":{"N":"9"}}`,
					`{}`,
					`{"m2":{"M":{"a":{"N":"9"}}}}`,
				},
				{
					`SET #a.#b = :v`, `{"#a":"m","#b":"d"}`, `{":v":{"N":"9"}}`,
					`{"m":{"M":{"d":{"N":"5"}}}}`,
					`{"m":{"M":{"d":{"N":"9"}}}}`,
				},
				{
					`SET m.a.b = :v, m.a.c = :w`, `{}`, `{":v":{"N":"9"},":w":{"N":"8"}}`,
					`{"m":{"M":{"a":{"M":{"b":{"N":"1"},"c":{"N":"2"}}}}}}`,
					`{"m":{"M":{"a":{"M":{"b":{"N":"9"},"c":{"N":"8"}}}}}}`,
				},
				{
					`SET m.a.b = :v, m.d = :w`, `{}`, `{":v":{"N":"9"},":w":{"N":"8"}}`,
					`{"m":{"M":{"a":{"M":{"b":{"N":"1"}}},"d":{"N":"5"}}}}`,
					`{"m":{"M":{"a":{"M":{"b":{"N":"9"}}},"d":{"N":"8"}}}}`,
				},
				{
					`ADD s :ss`, `{}`, `{":ss":{"NS":["3","4"]}}`,
					`{"s":{"NS":["1","2","3"]}}`,
					`{"s":{"NS":["1","2","3","4"]}}`,
				},
				{
					`DELETE s :ss`, `{}`, `{":ss":{"NS":["2","4"]}}`,
					`{"s":{"NS":["1","2","3"]}}`,
					`{"s":{"NS":["1","3"]}}`,
				},
				{
					`ADD ss :sv`, `{}`, `{":sv":{"SS":["b","c"]}}`,
					`{"ss":{"SS":["a","b"]}}`,
					`{"ss":{"SS":["a","b","c"]}}`,
				},
				{
					`DELETE ss :sv`, `{}`, `{":sv":{"SS":["b","c"]}}`,
					`{"ss":{"SS":["a","b"]}}`,
					`{"ss":{"SS":["a"]}}`,
				},
				{
					`SET m.d = :same`, `{}`, `{":same":{"N":"5"}}`,
					`{"m":{"M":{"d":{"N":"5"}}}}`,
					`{"m":{"M":{"d":{"N":"5"}}}}`,
				},
				{
					`SET n = :same`, `{}`, `{":same":{"N":"1"}}`,
					`{"n":{"N":"1"}}`,
					`{"n":{"N":"1"}}`,
				},
				{
					`SET l[1] = :same`, `{}`, `{":same":{"N":"20"}}`,
					`{"l":{"L":[{"N":"20"}]}}`,
					`{"l":{"L":[{"N":"20"}]}}`,
				},
				{
					`SET m.d = :same, m.a.b = :v`, `{}`, `{":same":{"N":"5"},":v":{"N":"9"}}`,
					`{"m":{"M":{"a":{"M":{"b":{"N":"1"}}},"d":{"N":"5"}}}}`,
					`{"m":{"M":{"a":{"M":{"b":{"N":"9"}}},"d":{"N":"5"}}}}`,
				},
				{
					`SET n = :v`, `{}`, `{":v":{"N":"9"}}`,
					`{"n":{"N":"1"}}`,
					`{"n":{"N":"9"}}`,
				},
			},
		},
		{
			name: "ItemUpdatedValuesNested",
			item: `{"l":{"L":[{"N":"1"},{"N":"2"},{"N":"3"}]},"m":{"M":{"a":{"N":"1"},"b":{"N":"2"}}},"pk":{"S":"a"}}`,
			cases: []recorded{
				{
					`SET m.a = :v`, `{}`, `{":v":{"N":"9"}}`,
					`{"m":{"M":{"a":{"N":"1"}}}}`,
					`{"m":{"M":{"a":{"N":"9"}}}}`,
				},
				{
					`SET l[1] = :v`, `{}`, `{":v":{"N":"9"}}`,
					`{"l":{"L":[{"N":"2"}]}}`,
					`{"l":{"L":[{"N":"9"}]}}`,
				},
				{
					`REMOVE m.b`, `{}`, `{}`,
					`{"m":{"M":{"b":{"N":"2"}}}}`,
					`{}`,
				},
				{
					`ADD m.n :one`, `{}`, `{":one":{"N":"1"}}`,
					`{}`,
					`{"m":{"M":{"n":{"N":"1"}}}}`,
				},
				{
					`ADD m.a :one`, `{}`, `{":one":{"N":"1"}}`,
					`{"m":{"M":{"a":{"N":"1"}}}}`,
					`{"m":{"M":{"a":{"N":"2"}}}}`,
				},
				{
					`SET m.c = :v`, `{}`, `{":v":{"N":"9"}}`,
					`{}`,
					`{"m":{"M":{"c":{"N":"9"}}}}`,
				},
				{
					`REMOVE l[2]`, `{}`, `{}`,
					`{"l":{"L":[{"N":"3"}]}}`,
					`{}`,
				},
				{
					`SET m.a = :v, l[0] = :v`, `{}`, `{":v":{"N":"9"}}`,
					`{"l":{"L":[{"N":"1"}]},"m":{"M":{"a":{"N":"1"}}}}`,
					`{"l":{"L":[{"N":"9"}]},"m":{"M":{"a":{"N":"9"}}}}`,
				},
				{
					`SET m.a = :v, m.b = :v`, `{}`, `{":v":{"N":"9"}}`,
					`{"m":{"M":{"a":{"N":"1"},"b":{"N":"2"}}}}`,
					`{"m":{"M":{"a":{"N":"9"},"b":{"N":"9"}}}}`,
				},
			},
		},
	} {
		for _, tc := range record.cases {
			for mode, want := range map[string]string{"UPDATED_OLD": tc.wantOld, "UPDATED_NEW": tc.wantNew} {
				updatedValuesPost(t, ts.URL, "PutItem", `{"TableName":"updated","Item":`+record.item+`}`)

				body := `{"TableName":"updated","Key":{"pk":{"S":"a"}},"UpdateExpression":"` + tc.expr + `","ReturnValues":"` + mode + `"`
				if tc.names != "{}" {
					body += `,"ExpressionAttributeNames":` + tc.names
				}

				if tc.values != "{}" {
					body += `,"ExpressionAttributeValues":` + tc.values
				}

				require.JSONEq(t, want, updatedValuesPost(t, ts.URL, "UpdateItem", body+"}"), "%s: %s [%s]", record.name, tc.expr, mode)
			}
		}
	}
}

// updatedValuesPost sends a raw request and returns the Attributes of the answer, sets sorted.
func updatedValuesPost(t *testing.T, url, op, body string) string {
	t.Helper()

	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("X-Amz-Target", targetPrefix+"."+op)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	defer func() { require.NoError(t, resp.Body.Close()) }()

	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))

	out := struct{ Attributes map[string]*AttributeValue }{Attributes: map[string]*AttributeValue{}}
	require.NoError(t, json.Unmarshal(raw, &out))

	for _, v := range out.Attributes {
		byValue := func(a, b *string) int { return strings.Compare(*a, *b) }
		slices.SortFunc(v.SS, byValue)
		slices.SortFunc(v.NS, byValue)
	}

	sorted, err := json.Marshal(out.Attributes)
	require.NoError(t, err)

	return string(sorted)
}
