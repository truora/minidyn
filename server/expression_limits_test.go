package server

import (
	"context"
	"fmt"
	"maps"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const (
	limTable = "orders"
	limKey   = "customer"
)

func newLimitsClient(t *testing.T) *dynamodb.Client {
	t.Helper()

	ts := httptest.NewServer(NewServer())
	t.Cleanup(ts.Close)

	cli := newTestDynamoClient(t, ts.URL)

	_, err := cli.CreateTable(context.Background(), &dynamodb.CreateTableInput{
		TableName:            aws.String(limTable),
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String(limKey), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String(limKey), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		BillingMode:          ddbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)

	return cli
}

// The expression limits of the AWS documentation, which DynamoDB Local enforces (#140), and the
// text DynamoDB Local gives an empty or a too long placeholder key (#362), on every operation
// that takes expressions.

const (
	limSizeCond   = "Invalid ConditionExpression: Expression size has exceeded the maximum allowed size; expression size: "
	limSizeFilter = "Invalid FilterExpression: Expression size has exceeded the maximum allowed size; expression size: "
	limSizeKeyCnd = "Invalid KeyConditionExpression: Expression size has exceeded the maximum allowed size; expression size: "
	limSizeUpdate = "Invalid UpdateExpression: Expression size has exceeded the maximum allowed size;"
	limSizeProj   = "Invalid ProjectionExpression: Expression size has exceeded the maximum allowed size;"
	limEmptyName  = "ExpressionAttributeNames contains invalid key: The expression attribute map contains an empty key;"
	limEmptyValue = "ExpressionAttributeValues contains invalid key: The expression attribute map contains an empty key;"
	limLongName   = "ExpressionAttributeNames contains invalid key: The expression attribute map contains a key that is too long; size of key: 256"
	limLongValue  = "ExpressionAttributeValues contains invalid key: The expression attribute map contains a key that is too long;"
	limNamesBig   = "ExpressionAttributeNames exceeds max size"
	limValuesBig  = "ExpressionAttributeValues exceeds max size"
)

type limitsAPI interface {
	GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	PutItem(ctx context.Context, in *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	DeleteItem(ctx context.Context, in *dynamodb.DeleteItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error)
	Query(ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	Scan(ctx context.Context, in *dynamodb.ScanInput, opts ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)
	BatchGetItem(ctx context.Context, in *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error)
	TransactGetItems(ctx context.Context, in *dynamodb.TransactGetItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error)
	TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
}

func limStr(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }

func limPad(base string, extra int) *string { return aws.String(base + strings.Repeat(" ", extra)) }

func limKeyOf(v string) map[string]ddbtypes.AttributeValue {
	return map[string]ddbtypes.AttributeValue{limKey: limStr(v)}
}

// limCall is one operation of limCase, built from the placeholders and expressions it is given.
type limCall func(api limitsAPI, p limParts) error

// limParts are the expression parameters a limCase puts in an operation. Each operation takes
// the ones it has: a Get has no values, a Put no update expression.
type limParts struct {
	names  map[string]string
	values map[string]ddbtypes.AttributeValue
	cond   *string // condition, filter and key condition of the operation
	update *string
	proj   *string
}

func limOps() map[string]limCall {
	ctx := context.Background()
	key := limKeyOf("alice")

	return map[string]limCall{
		"Put": func(api limitsAPI, p limParts) error {
			_, err := api.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(limTable), Item: key, ConditionExpression: p.cond, ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values})
			return err
		},
		"Update": func(api limitsAPI, p limParts) error {
			_, err := api.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String(limTable), Key: key, UpdateExpression: p.update, ConditionExpression: p.cond, ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values})
			return err
		},
		"Delete": func(api limitsAPI, p limParts) error {
			_, err := api.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(limTable), Key: key, ConditionExpression: p.cond, ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values})
			return err
		},
		"Get": func(api limitsAPI, p limParts) error {
			_, err := api.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(limTable), Key: key, ProjectionExpression: p.proj, ExpressionAttributeNames: p.names})
			return err
		},
		"Query": func(api limitsAPI, p limParts) error {
			values := map[string]ddbtypes.AttributeValue{":k": limStr("alice")}
			maps.Copy(values, p.values)

			_, err := api.Query(ctx, &dynamodb.QueryInput{TableName: aws.String(limTable), KeyConditionExpression: aws.String(limKey + " = :k"), FilterExpression: p.cond, ProjectionExpression: p.proj, ExpressionAttributeNames: p.names, ExpressionAttributeValues: values})
			return err
		},
		"Scan": func(api limitsAPI, p limParts) error {
			_, err := api.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(limTable), FilterExpression: p.cond, ProjectionExpression: p.proj, ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values})
			return err
		},
		"BatchGet": func(api limitsAPI, p limParts) error {
			_, err := api.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{limTable: {Keys: []map[string]ddbtypes.AttributeValue{key}, ProjectionExpression: p.proj, ExpressionAttributeNames: p.names}}})
			return err
		},
		"TransactGet": func(api limitsAPI, p limParts) error {
			_, err := api.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{{Get: &ddbtypes.Get{TableName: aws.String(limTable), Key: key, ProjectionExpression: p.proj, ExpressionAttributeNames: p.names}}}})
			return err
		},
		"TransactPut": func(api limitsAPI, p limParts) error {
			return limTransact(api, ddbtypes.TransactWriteItem{Put: &ddbtypes.Put{TableName: aws.String(limTable), Item: key, ConditionExpression: p.cond, ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values}})
		},
		"TransactUpdate": func(api limitsAPI, p limParts) error {
			return limTransact(api, ddbtypes.TransactWriteItem{Update: &ddbtypes.Update{TableName: aws.String(limTable), Key: key, UpdateExpression: p.update, ConditionExpression: p.cond, ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values}})
		},
		"TransactDelete": func(api limitsAPI, p limParts) error {
			return limTransact(api, ddbtypes.TransactWriteItem{Delete: &ddbtypes.Delete{TableName: aws.String(limTable), Key: key, ConditionExpression: p.cond, ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values}})
		},
		"TransactCheck": func(api limitsAPI, p limParts) error {
			return limTransact(api, ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{TableName: aws.String(limTable), Key: key, ConditionExpression: p.cond, ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values}})
		},
	}
}

func limTransact(api limitsAPI, item ddbtypes.TransactWriteItem) error {
	_, err := api.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{item}})

	return err
}

func requireLimitError(t *testing.T, err error, want string) {
	t.Helper()

	require.ErrorContains(t, err, "ValidationException")
	require.ErrorContains(t, err, want)
}

// An expression over 4096 bytes is rejected first among the checks of that expression, with its
// label, and before the unused names and values.
func TestExpressionSizeLimit(t *testing.T) {
	api := newLimitsClient(t)
	ops := limOps()

	tests := []struct {
		op    string
		parts limParts
		want  string
	}{
		{"Put", limParts{cond: limPad("attribute_exists(a)", 5000)}, limSizeCond + "5019"},
		{"Put", limParts{cond: limPad("(((", 5000)}, limSizeCond + "5003"},
		{"Put", limParts{cond: limPad("attribute_exists(#n)", 5000)}, limSizeCond + "5020"},
		{"Put", limParts{cond: limPad("a = :v", 5000)}, limSizeCond + "5006"},
		{"Put", limParts{cond: limPad("attribute_exists(a)", 5000), names: map[string]string{"#u": "x"}}, limSizeCond + "5019"},
		{"Put", limParts{cond: limPad("attribute_exists(a)", 5000), values: map[string]ddbtypes.AttributeValue{":u": limStr("x")}}, limSizeCond + "5019"},
		{"Update", limParts{update: limPad("REMOVE a", 5000)}, limSizeUpdate},
		{"Update", limParts{update: limPad("SET", 5000), cond: aws.String("(((")}, limSizeUpdate},
		{"Update", limParts{update: aws.String("REMOVE a"), cond: limPad("attribute_exists(a)", 5000)}, limSizeCond + "5019"},
		{"Update", limParts{update: limPad("REMOVE a", 5000), names: map[string]string{"#u": "x"}}, limSizeUpdate},
		{"Delete", limParts{cond: limPad("attribute_exists(a)", 5000)}, limSizeCond + "5019"},
		{"Get", limParts{proj: limPad("a", 5000)}, limSizeProj},
		{"Get", limParts{proj: limPad("a,,", 5000)}, limSizeProj},
		{"Get", limParts{proj: limPad("a", 5000), names: map[string]string{"#u": "x"}}, limSizeProj},
		{"Scan", limParts{cond: limPad("attribute_exists(a)", 5000)}, limSizeFilter + "5019"},
		{"Scan", limParts{proj: limPad("a", 5000)}, limSizeProj},
		{"Scan", limParts{cond: limPad("attribute_exists(a)", 5000), proj: limPad("a", 5000)}, limSizeFilter + "5019"},
		{"Scan", limParts{cond: limPad("attribute_exists(a)", 5000), names: map[string]string{"#u": "x"}}, limSizeFilter + "5019"},
		{"Query", limParts{cond: limPad("attribute_exists(a)", 5000)}, limSizeFilter + "5019"},
		{"Query", limParts{proj: limPad("a", 5000)}, limSizeProj},
		{"BatchGet", limParts{proj: limPad("a", 5000)}, limSizeProj},
		{"BatchGet", limParts{proj: limPad("a", 5000), names: map[string]string{"#u": "x"}}, limSizeProj},
		{"TransactGet", limParts{proj: limPad("a", 5000)}, limSizeProj},
		{"TransactGet", limParts{proj: limPad("a", 5000), names: map[string]string{"#u": "x"}}, limSizeProj},
		{"TransactPut", limParts{cond: limPad("attribute_exists(a)", 5000)}, limSizeCond + "5019"},
		{"TransactPut", limParts{cond: limPad("attribute_exists(a)", 5000), names: map[string]string{"#u": "x"}}, limSizeCond + "5019"},
		{"TransactUpdate", limParts{update: limPad("REMOVE a", 5000)}, limSizeUpdate},
		{"TransactUpdate", limParts{update: aws.String("REMOVE a"), cond: limPad("attribute_exists(a)", 5000)}, limSizeCond + "5019"},
		{"TransactDelete", limParts{cond: limPad("attribute_exists(a)", 5000)}, limSizeCond + "5019"},
		{"TransactCheck", limParts{cond: limPad("attribute_exists(a)", 5000)}, limSizeCond + "5019"},
		{"TransactCheck", limParts{cond: limPad("(((", 5000)}, limSizeCond + "5003"},
		{"TransactCheck", limParts{cond: limPad("attribute_exists(a)", 5000), names: map[string]string{"#u": "x"}}, limSizeCond + "5019"},
	}

	for _, tt := range tests {
		t.Run(tt.op+"/"+tt.want[:30]+strconv.Itoa(len(tt.parts.names)+len(tt.parts.values)), func(t *testing.T) {
			requireLimitError(t, ops[tt.op](api, tt.parts), tt.want)
		})
	}
}

// 4096 bytes are fine; the key condition of a Query has its own label.
func TestExpressionSizeLimitIsInclusive(t *testing.T) {
	api := newLimitsClient(t)
	ops := limOps()

	require.NoError(t, ops["Put"](api, limParts{cond: limPad("attribute_not_exists(a)", 4096-23)}))
	require.NoError(t, ops["Get"](api, limParts{proj: limPad("a", 4095)}))
	require.NoError(t, ops["Update"](api, limParts{update: limPad("REMOVE a", 4096-8)}))
	require.NoError(t, ops["Scan"](api, limParts{cond: limPad("attribute_exists(a)", 4096-19)}))

	_, err := api.Query(context.Background(), &dynamodb.QueryInput{
		TableName: aws.String(limTable), KeyConditionExpression: limPad(limKey+" = :k", 5000),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":k": limStr("alice")},
	})
	requireLimitError(t, err, limSizeKeyCnd)

	requireLimitError(t, ops["Put"](api, limParts{cond: limPad("attribute_not_exists(a)", 4097-23)}), limSizeCond+"4097")
}

// An empty placeholder key is worded as DynamoDB Local words it, and the empty key stays in the
// detail after ` | ` (#362).
func TestEmptyPlaceholderKey(t *testing.T) {
	api := newLimitsClient(t)
	ops := limOps()
	cond := aws.String("attribute_exists(a)")
	emptyNames := map[string]string{"": "x"}
	emptyValues := map[string]ddbtypes.AttributeValue{"": limStr("x")}

	tests := []struct {
		op    string
		parts limParts
		want  string
	}{
		{"Put", limParts{cond: cond, names: emptyNames}, limEmptyName},
		{"Put", limParts{cond: cond, values: emptyValues}, limEmptyValue},
		{"Update", limParts{update: aws.String("REMOVE a"), names: emptyNames}, limEmptyName},
		{"Update", limParts{update: aws.String("REMOVE a"), values: emptyValues}, limEmptyValue},
		{"Delete", limParts{cond: cond, names: emptyNames}, limEmptyName},
		{"Delete", limParts{cond: cond, values: emptyValues}, limEmptyValue},
		{"Get", limParts{proj: aws.String("a"), names: emptyNames}, limEmptyName},
		{"Query", limParts{cond: cond, names: emptyNames}, limEmptyName},
		{"Query", limParts{cond: cond, values: emptyValues}, limEmptyValue},
		{"Scan", limParts{cond: cond, names: emptyNames}, limEmptyName},
		{"Scan", limParts{cond: cond, values: emptyValues}, limEmptyValue},
		{"BatchGet", limParts{proj: aws.String("a"), names: emptyNames}, limEmptyName},
		{"TransactGet", limParts{proj: aws.String("a"), names: emptyNames}, limEmptyName},
		{"TransactPut", limParts{cond: cond, names: emptyNames}, limEmptyName},
		{"TransactPut", limParts{cond: cond, values: emptyValues}, limEmptyValue},
		{"TransactUpdate", limParts{update: aws.String("REMOVE a"), names: emptyNames}, limEmptyName},
		{"TransactUpdate", limParts{update: aws.String("REMOVE a"), values: emptyValues}, limEmptyValue},
		{"TransactDelete", limParts{cond: cond, names: emptyNames}, limEmptyName},
		{"TransactDelete", limParts{cond: cond, values: emptyValues}, limEmptyValue},
		{"TransactCheck", limParts{cond: cond, names: emptyNames}, limEmptyName},
		{"TransactCheck", limParts{cond: cond, values: emptyValues}, limEmptyValue},
		// The empty key is the lowest, so it comes before another invalid one of its map.
		{"Put", limParts{cond: cond, names: map[string]string{"": "x", "a-b": "y"}}, limEmptyName},
		// And names come before values.
		{"Put", limParts{cond: cond, names: emptyNames, values: emptyValues}, limEmptyName},
		// It comes before the size and the syntax of the expression.
		{"Put", limParts{cond: limPad("(((", 5000), names: emptyNames}, limEmptyName},
	}

	for i, tt := range tests {
		t.Run(tt.op+strconv.Itoa(i), func(t *testing.T) {
			err := ops[tt.op](api, tt.parts)
			requireLimitError(t, err, tt.want)
			require.ErrorContains(t, err, `| key: ""`)
		})
	}
}

// A placeholder is at most 255 bytes, its # or : included. Only the names' text says the size.
func TestTooLongPlaceholderKey(t *testing.T) {
	api := newLimitsClient(t)
	ops := limOps()
	longName := "#" + strings.Repeat("a", 255)
	longValue := ":" + strings.Repeat("a", 255)
	okName := "#" + strings.Repeat("a", 254)

	tests := []struct {
		op    string
		parts limParts
		want  string
	}{
		{"Put", limParts{cond: aws.String("attribute_exists(" + longName + ")"), names: map[string]string{longName: "x"}}, limLongName},
		{"Put", limParts{cond: aws.String("a = " + longValue), values: map[string]ddbtypes.AttributeValue{longValue: limStr("x")}}, limLongValue},
		{"Update", limParts{update: aws.String("REMOVE " + longName), names: map[string]string{longName: "x"}}, limLongName},
		{"Get", limParts{proj: aws.String(longName), names: map[string]string{longName: "x"}}, limLongName},
		{"Scan", limParts{cond: aws.String("attribute_exists(" + longName + ")"), names: map[string]string{longName: "x"}}, limLongName},
		{"Query", limParts{cond: aws.String("a = " + longValue), values: map[string]ddbtypes.AttributeValue{longValue: limStr("x")}}, limLongValue},
		{"BatchGet", limParts{proj: aws.String(longName), names: map[string]string{longName: "x"}}, limLongName},
		{"TransactPut", limParts{cond: aws.String("attribute_exists(" + longName + ")"), names: map[string]string{longName: "x"}}, limLongName},
		{"TransactCheck", limParts{cond: aws.String("a = " + longValue), values: map[string]ddbtypes.AttributeValue{longValue: limStr("x")}}, limLongValue},
	}

	for i, tt := range tests {
		t.Run(tt.op+strconv.Itoa(i), func(t *testing.T) {
			requireLimitError(t, ops[tt.op](api, tt.parts), tt.want)
		})
	}

	require.NoError(t, ops["Put"](api, limParts{cond: aws.String("attribute_not_exists(" + okName + ")"), names: map[string]string{okName: "x"}}))
}

// ExpressionAttributeNames and ExpressionAttributeValues are at most 2 MiB each, a key counted
// with its value. DynamoDB Local rejects a request over 1 MiB of expression, names and values
// together, which the documentation allows; minidyn follows the documentation (e2e/README.md).
func TestExpressionAttributesSizeLimit(t *testing.T) {
	api := newLimitsClient(t)
	ops := limOps()

	// 33 names of 65535 bytes are over 2 MiB, 31 are not. Each is used, as a request that uses
	// none of its names is rejected for that before.
	names := func(n int) map[string]string {
		m := make(map[string]string, n)
		for i := range n {
			m[fmt.Sprintf("#a%02d", i)] = fmt.Sprintf("%05d", i) + strings.Repeat("a", 65530)
		}

		return m
	}
	usedIn := func(m map[string]string, format string) *string {
		parts := make([]string, 0, len(m))
		for _, k := range slices.Sorted(maps.Keys(m)) {
			parts = append(parts, fmt.Sprintf(format, k))
		}

		return aws.String(strings.Join(parts, ", "))
	}
	proj := func(m map[string]string) *string { return usedIn(m, "%s") }
	removes := func(m map[string]string) *string { return aws.String("REMOVE " + *usedIn(m, "%s")) }
	exists := func(m map[string]string) *string {
		return aws.String(strings.ReplaceAll(*usedIn(m, "attribute_exists(%s)"), ", ", " AND "))
	}
	value := func(n int) map[string]ddbtypes.AttributeValue {
		return map[string]ddbtypes.AttributeValue{":v": limStr(strings.Repeat("x", n))}
	}
	over, exact := 2*1024*1024-1, 2*1024*1024-2
	big := names(33)

	tests := []struct {
		op    string
		parts limParts
		want  string
	}{
		{"Put", limParts{cond: aws.String("a = :v"), values: value(over)}, limValuesBig},
		{"Update", limParts{update: aws.String("SET a = :v"), values: value(over)}, limValuesBig},
		{"Delete", limParts{cond: aws.String("a = :v"), values: value(over)}, limValuesBig},
		{"Scan", limParts{cond: aws.String("a = :v"), values: value(over)}, limValuesBig},
		{"Query", limParts{cond: aws.String("a = :v"), values: value(over)}, limValuesBig},
		{"TransactPut", limParts{cond: aws.String("a = :v"), values: value(over)}, limValuesBig},
		{"TransactUpdate", limParts{update: aws.String("SET a = :v"), values: value(over)}, limValuesBig},
		{"TransactCheck", limParts{cond: aws.String("a = :v"), values: value(over)}, limValuesBig},
		{"Put", limParts{cond: exists(big), names: big}, limNamesBig},
		{"Update", limParts{update: removes(big), names: big}, limNamesBig},
		{"Delete", limParts{cond: exists(big), names: big}, limNamesBig},
		{"Get", limParts{proj: proj(big), names: big}, limNamesBig},
		{"Scan", limParts{cond: exists(big), names: big}, limNamesBig},
		{"Query", limParts{cond: exists(big), names: big}, limNamesBig},
		{"BatchGet", limParts{proj: proj(big), names: big}, limNamesBig},
		{"TransactGet", limParts{proj: proj(big), names: big}, limNamesBig},
		{"TransactPut", limParts{cond: exists(big), names: big}, limNamesBig},
		// Names come before values, and both before the expressions.
		{"Put", limParts{cond: aws.String(*exists(big) + " AND a = :v"), names: big, values: value(over)}, limNamesBig},
		{"Put", limParts{cond: aws.String("((( :v"), values: value(over)}, limValuesBig},
	}

	for i, tt := range tests {
		t.Run(tt.op+strconv.Itoa(i), func(t *testing.T) {
			requireLimitError(t, ops[tt.op](api, tt.parts), tt.want)
		})
	}

	// Exactly 2 MiB passes this check, and the 1 MiB of Local is not enforced.
	ok := names(31)

	require.NoError(t, ops["Scan"](api, limParts{cond: aws.String("a = :v"), values: value(exact)}))
	require.NoError(t, ops["Get"](api, limParts{proj: proj(ok), names: ok}))
}

// Names with no expression to use them are rejected before their keys, an empty one included.
func TestPlaceholderKeysWithoutExpression(t *testing.T) {
	api := newLimitsClient(t)
	ops := limOps()

	requireLimitError(t, ops["Get"](api, limParts{names: map[string]string{"": "x"}}),
		"ExpressionAttributeNames can only be specified when using expressions")
	requireLimitError(t, ops["Get"](api, limParts{names: map[string]string{"#b": "x", "#a": "x"}}),
		"keys: {#a, #b}")
	requireLimitError(t, ops["Put"](api, limParts{values: map[string]ddbtypes.AttributeValue{"": limStr("x")}}),
		"ExpressionAttributeValues can only be specified when using expressions")
}

// A number counts by DynamoDB's encoded size, about a byte per two digits, not by its text: a set
// of 58000 numbers of 38 digits, 2.2 MB of text and 1.16 MB encoded, passes the 2 MiB check and
// one of 105000, 2.1 MB encoded, does not (#394).
func TestNumberSetCountsByEncodedSize(t *testing.T) {
	api := newLimitsClient(t)
	ops := limOps()

	set := func(n int) map[string]ddbtypes.AttributeValue {
		numbers := make([]string, n)
		for i := range numbers {
			numbers[i] = fmt.Sprintf("1%037d", i)
		}

		return map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberNS{Value: numbers}}
	}

	requireLimitError(t, ops["Scan"](api, limParts{cond: aws.String("a = :v"), values: set(105000)}), limValuesBig)

	err := ops["Scan"](api, limParts{cond: aws.String("a = :v"), values: set(58000)})
	if err != nil {
		require.NotContains(t, err.Error(), limValuesBig)
	}
}
