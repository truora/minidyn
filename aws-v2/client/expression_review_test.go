package client

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const (
	reviewNameTooLarge  = "Attribute name is too large, must be less than 65536 bytes"
	reviewNamesNoExpr   = "ExpressionAttributeNames can only be specified when using expressions"
	reviewMissingKey    = "One of the required keys was not given a value"
	reviewSyntaxToken   = "Invalid ConditionExpression: Syntax error"
	reviewInvalidKeyMsg = "ExpressionAttributeNames contains invalid key"
)

// A TransactGetItems item is checked like a GetItem: the keys of the names, their entries and 2 MiB
// and the size of the projection come before the key of the item. Probed on DynamoDB Local (#140).
func TestTransactGetChecksExpressionsBeforeKey(t *testing.T) {
	api := newLimitsClient(t)
	ctx := context.Background()

	bigName := map[string]string{"#long": strings.Repeat("a", 65536)}
	badKey := map[string]ddbtypes.AttributeValue{"nope": limStr("x")}
	manyNames := make(map[string]string, 33)
	refs := make([]string, 0, 33)

	for i := range 33 {
		name := fmt.Sprintf("#a%02d", i)
		manyNames[name] = fmt.Sprintf("%05d", i) + strings.Repeat("a", 65530)
		refs = append(refs, name)
	}

	tests := []struct {
		name  string
		get   ddbtypes.Get
		names map[string]string
		want  string
	}{
		{"NamesWithoutProjectionAndBigName", ddbtypes.Get{}, bigName, reviewNamesNoExpr},
		{"EmptyKeyAndBigName", ddbtypes.Get{ProjectionExpression: aws.String("a")}, map[string]string{"": "x", "#long": bigName["#long"]}, limEmptyName},
		{"LongKeyAndBigName", ddbtypes.Get{ProjectionExpression: aws.String("a")}, map[string]string{"#" + strings.Repeat("a", 255): "x", "#long": bigName["#long"]}, limLongName},
		{"SyntaxKeyAndBigName", ddbtypes.Get{ProjectionExpression: aws.String("a")}, map[string]string{"#a-b": "x", "#long": bigName["#long"]}, `Syntax error; key: "#a-b"`},
		{"BigProjectionAndBadKey", ddbtypes.Get{ProjectionExpression: limPad("a", 5000), Key: badKey}, nil, limSizeProj},
		{"BigNamesAndBadKey", ddbtypes.Get{ProjectionExpression: aws.String(strings.Join(refs, ",")), Key: badKey}, manyNames, limNamesBig},
		{"BigNameAndBadKey", ddbtypes.Get{ProjectionExpression: aws.String("#long"), Key: badKey}, bigName, reviewNameTooLarge},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			get := tt.get
			get.TableName = aws.String(limTable)
			get.ExpressionAttributeNames = tt.names

			if get.Key == nil {
				get.Key = limKeyOf("alice")
			}

			_, err := api.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{{Get: &get}}})
			requireLimitError(t, err, tt.want)
		})
	}

	// the key alone cancels the transaction, with its text and no reasons (#181)
	t.Run("BadKeyAlone", func(t *testing.T) {
		_, err := api.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{
			{Get: &ddbtypes.Get{TableName: aws.String(limTable), Key: badKey}},
		}})

		var canceled *ddbtypes.TransactionCanceledException

		require.ErrorAs(t, err, &canceled)
		require.Contains(t, aws.ToString(canceled.Message), reviewMissingKey)
		require.Nil(t, canceled.CancellationReasons)
	})
}

// A PutItem checks the entries of ExpressionAttributeNames before their 2 MiB, and the primary key
// of the item before both (#140).
func TestPutChecksNamesAndKeyBeforeAttributesSize(t *testing.T) {
	api := newLimitsClient(t)
	ctx := context.Background()
	bigValues := map[string]ddbtypes.AttributeValue{":v": limStr(strings.Repeat("x", 2200000))}
	bigName := map[string]string{"#a": strings.Repeat("a", 2200000)}
	noKey := map[string]ddbtypes.AttributeValue{"other": limStr("x")}

	tests := []struct {
		name  string
		input dynamodb.PutItemInput
		want  string
	}{
		{"BigNameValueOverTwoMiB", dynamodb.PutItemInput{Item: limKeyOf("alice"), ConditionExpression: aws.String("attribute_not_exists(#a)"), ExpressionAttributeNames: bigName}, reviewNameTooLarge},
		{"MissingKeyBeforeBigValues", dynamodb.PutItemInput{Item: noKey, ConditionExpression: aws.String("a = :v"), ExpressionAttributeValues: bigValues}, reviewMissingKey},
		{"MissingKeyBeforeBigNames", dynamodb.PutItemInput{Item: noKey, ConditionExpression: aws.String("attribute_not_exists(#a)"), ExpressionAttributeNames: bigName}, reviewMissingKey},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := tt.input
			input.TableName = aws.String(limTable)

			_, err := api.PutItem(ctx, &input)
			requireLimitError(t, err, tt.want)
		})
	}
}

// An expression of whitespace only is an expression, as in DynamoDB Local: its size is checked, a
// blank one is a syntax error, and names sent with it are not "without an expression" (#140).
func TestBlankExpressionIsAnExpression(t *testing.T) {
	api := newLimitsClient(t)
	ops := limOps()
	names := map[string]string{"#a": "x"}
	blank := limPad("", 5000)

	tests := []struct {
		name  string
		op    string
		parts limParts
		want  string
	}{
		{"PutCondition", "Put", limParts{cond: blank}, limSizeCond},
		{"PutConditionWithNames", "Put", limParts{cond: blank, names: names}, limSizeCond},
		{"PutOneSpaceWithNames", "Put", limParts{cond: aws.String(" "), names: names}, reviewSyntaxToken},
		{"UpdateExpression", "Update", limParts{update: blank}, limSizeUpdate},
		{"DeleteConditionWithNames", "Delete", limParts{cond: blank, names: names}, limSizeCond},
		{"GetProjection", "Get", limParts{proj: blank}, limSizeProj},
		{"GetProjectionWithNames", "Get", limParts{proj: blank, names: names}, limSizeProj},
		{"ScanFilter", "Scan", limParts{cond: blank}, limSizeFilter},
		{"ScanFilterWithNames", "Scan", limParts{cond: blank, names: names}, limSizeFilter},
		{"QueryProjection", "Query", limParts{proj: blank}, limSizeProj},
		{"QueryFilter", "Query", limParts{cond: blank}, limSizeFilter},
		{"BatchGetProjectionWithNames", "BatchGet", limParts{proj: blank, names: names}, limSizeProj},
		{"TransactGetProjectionWithNames", "TransactGet", limParts{proj: blank, names: names}, limSizeProj},
		{"TransactPutCondition", "TransactPut", limParts{cond: blank}, limSizeCond},
		{"TransactPutConditionWithNames", "TransactPut", limParts{cond: blank, names: names}, limSizeCond},
		{"TransactDeleteCondition", "TransactDelete", limParts{cond: blank}, limSizeCond},
		{"TransactCheckCondition", "TransactCheck", limParts{cond: blank}, limSizeCond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ops[tt.op](api, tt.parts)
			requireLimitError(t, err, tt.want)
			require.NotContains(t, err.Error(), "ValidationException: ValidationException")
		})
	}
}
