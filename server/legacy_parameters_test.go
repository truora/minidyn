package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const (
	legacyMessage = "minidyn does not support the legacy parameter "
	// mixedMessage is DynamoDB Local's answer to a legacy parameter next to a ConditionExpression (#447).
	mixedMessage = "Can not use both expression and non-expression parameters in the same request: " +
		"Non-expression parameters: {Expected} Expression parameters: {ConditionExpression}"
	namesWithoutExpressionMessage = "ExpressionAttributeNames can only be specified when using expressions"
)

func legacyCondition(value string) ddbtypes.Condition {
	return ddbtypes.Condition{
		ComparisonOperator: ddbtypes.ComparisonOperatorEq,
		AttributeValueList: []ddbtypes.AttributeValue{&ddbtypes.AttributeValueMemberS{Value: value}},
	}
}

// minidyn rejects the legacy, non-expression parameters instead of ignoring them (#156), in every
// operation that takes them.
func TestServerLegacyParametersAreRejected(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()

	_, err := cli.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("orders"),
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("customer"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("customer"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		BillingMode:          ddbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)

	key := map[string]ddbtypes.AttributeValue{"customer": &ddbtypes.AttributeValueMemberS{Value: "alice"}}
	item := map[string]ddbtypes.AttributeValue{
		"customer": &ddbtypes.AttributeValueMemberS{Value: "alice"},
		"note":     &ddbtypes.AttributeValueMemberS{Value: "first"},
	}
	_, err = cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: item})
	require.NoError(t, err)

	expected := map[string]ddbtypes.ExpectedAttributeValue{"customer": {Exists: aws.Bool(false)}}
	table := aws.String("orders")
	keyValues := map[string]ddbtypes.AttributeValue{":c": &ddbtypes.AttributeValueMemberS{Value: "alice"}}

	tests := []struct {
		name string
		call func() error
		want string
	}{
		{"PutItemExpected", func() error {
			_, callErr := cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: key, Expected: expected})
			return callErr
		}, "Expected; use ConditionExpression"},
		{"PutItemConditionalOperator", func() error {
			_, callErr := cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: key, ConditionalOperator: ddbtypes.ConditionalOperatorOr})
			return callErr
		}, "ConditionalOperator; use ConditionExpression"},
		{"UpdateItemExpected", func() error {
			_, callErr := cli.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: table, Key: key, Expected: expected})
			return callErr
		}, "Expected; use ConditionExpression"},
		{"UpdateItemAttributeUpdates", func() error {
			_, callErr := cli.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: key,
				AttributeUpdates: map[string]ddbtypes.AttributeValueUpdate{
					"note": {Action: ddbtypes.AttributeActionPut, Value: &ddbtypes.AttributeValueMemberS{Value: "second"}},
				},
			})
			return callErr
		}, "AttributeUpdates; use UpdateExpression"},
		{"DeleteItemExpected", func() error {
			_, callErr := cli.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key, Expected: expected})
			return callErr
		}, "Expected; use ConditionExpression"},
		{"GetItemAttributesToGet", func() error {
			_, callErr := cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key, AttributesToGet: []string{"note"}})
			return callErr
		}, "AttributesToGet; use ProjectionExpression"},
		{"BatchGetItemAttributesToGet", func() error {
			_, callErr := cli.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
				"orders": {Keys: []map[string]ddbtypes.AttributeValue{key}, AttributesToGet: []string{"note"}},
			}})
			return callErr
		}, "AttributesToGet; use ProjectionExpression"},
		{"QueryKeyConditions", func() error {
			_, callErr := cli.Query(ctx, &dynamodb.QueryInput{
				TableName: table, KeyConditions: map[string]ddbtypes.Condition{"customer": legacyCondition("alice")},
			})
			return callErr
		}, "KeyConditions; use KeyConditionExpression"},
		{"QueryKeyConditionsWithExpression", func() error {
			_, callErr := cli.Query(ctx, &dynamodb.QueryInput{
				TableName:                 table,
				KeyConditions:             map[string]ddbtypes.Condition{"customer": legacyCondition("alice")},
				KeyConditionExpression:    aws.String("customer = :c"),
				ExpressionAttributeValues: keyValues,
			})
			return callErr
		}, "KeyConditions; use KeyConditionExpression"},
		{"QueryQueryFilter", func() error {
			_, callErr := cli.Query(ctx, &dynamodb.QueryInput{
				TableName:                 table,
				KeyConditionExpression:    aws.String("customer = :c"),
				ExpressionAttributeValues: keyValues,
				QueryFilter:               map[string]ddbtypes.Condition{"note": legacyCondition("x")},
			})
			return callErr
		}, "QueryFilter; use FilterExpression"},
		{"QueryAttributesToGet", func() error {
			_, callErr := cli.Query(ctx, &dynamodb.QueryInput{
				TableName:                 table,
				KeyConditionExpression:    aws.String("customer = :c"),
				ExpressionAttributeValues: keyValues,
				AttributesToGet:           []string{"note"},
			})
			return callErr
		}, "AttributesToGet; use ProjectionExpression"},
		{"ScanScanFilter", func() error {
			_, callErr := cli.Scan(ctx, &dynamodb.ScanInput{
				TableName: table, ScanFilter: map[string]ddbtypes.Condition{"note": legacyCondition("x")},
			})
			return callErr
		}, "ScanFilter; use FilterExpression"},
		{"ScanAttributesToGet", func() error {
			_, callErr := cli.Scan(ctx, &dynamodb.ScanInput{TableName: table, AttributesToGet: []string{"note"}})
			return callErr
		}, "AttributesToGet; use ProjectionExpression"},
		{"ScanConditionalOperator", func() error {
			_, callErr := cli.Scan(ctx, &dynamodb.ScanInput{TableName: table, ConditionalOperator: ddbtypes.ConditionalOperatorOr})
			return callErr
		}, "ConditionalOperator; use FilterExpression"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			callErr := tt.call()
			require.Error(t, callErr)
			require.ErrorContains(t, callErr, "ValidationException")
			require.ErrorContains(t, callErr, legacyMessage+tt.want)
		})
	}

	got, err := cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key})
	require.NoError(t, err)
	require.Equal(t, "first", got.Item["note"].(*ddbtypes.AttributeValueMemberS).Value)
}

// A parameter that is present and empty is none: DynamoDB reads an empty map or list as absent,
// and so does the decoder here, which cannot tell it from a missing one (#156).
func TestServerLegacyParametersEmptyAreNotRejected(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	status, body := postRawJSON(t, ts.URL, "CreateTable", `{"TableName":"orders","BillingMode":"PAY_PER_REQUEST",`+
		`"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],`+
		`"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}`)
	require.Equal(t, http.StatusOK, status, body)

	tests := []struct {
		target string
		body   string
	}{
		{"PutItem", `{"TableName":"orders","Item":{"id":{"S":"1"}},"Expected":{}}`},
		{"UpdateItem", `{"TableName":"orders","Key":{"id":{"S":"1"}},"AttributeUpdates":{},"UpdateExpression":"SET a = :a","ExpressionAttributeValues":{":a":{"S":"x"}}}`},
		{"UpdateItem", `{"TableName":"orders","Key":{"id":{"S":"1"}},"Expected":{},"UpdateExpression":"SET a = :a","ExpressionAttributeValues":{":a":{"S":"y"}}}`},
		{"DeleteItem", `{"TableName":"orders","Key":{"id":{"S":"2"}},"Expected":{}}`},
		{"GetItem", `{"TableName":"orders","Key":{"id":{"S":"1"}},"AttributesToGet":[]}`},
		{"Scan", `{"TableName":"orders","ScanFilter":{},"AttributesToGet":[]}`},
		{"Query", `{"TableName":"orders","KeyConditions":{},"KeyConditionExpression":"id = :i","ExpressionAttributeValues":{":i":{"S":"1"}}}`},
		{"BatchGetItem", `{"RequestItems":{"orders":{"Keys":[{"id":{"S":"1"}}],"AttributesToGet":null}}}`},
	}

	for _, tt := range tests {
		t.Run(tt.target, func(t *testing.T) {
			code, answer := postRawJSON(t, ts.URL, tt.target, tt.body)
			require.Equal(t, http.StatusOK, code, answer)
		})
	}

	status, body = postRawJSON(t, ts.URL, "PutItem", `{"TableName":"orders","Item":{"id":{"S":"1"}},"Expected":{"id":{"Exists":false}}}`)
	require.Equal(t, http.StatusBadRequest, status, body)
	require.Contains(t, body, "ValidationException")
	require.Contains(t, body, legacyMessage+"Expected; use ConditionExpression")
}

// Where DynamoDB Local reports the mixed-parameter error is where minidyn reports a legacy
// parameter (#156): a GetItem and a BatchGetItem before the table is looked up, a write after it.
func TestServerLegacyParametersPosition(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()

	_, err := cli.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("orders"),
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("customer"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("customer"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		BillingMode:          ddbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)

	key := map[string]ddbtypes.AttributeValue{"customer": &ddbtypes.AttributeValueMemberS{Value: "alice"}}
	expected := map[string]ddbtypes.ExpectedAttributeValue{"customer": {Exists: aws.Bool(false)}}

	_, err = cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("missing"), Key: key, AttributesToGet: []string{"note"}})
	require.ErrorContains(t, err, legacyMessage+"AttributesToGet")

	_, err = cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("x"), Key: key, AttributesToGet: []string{"note"}})
	require.ErrorContains(t, err, "Invalid table/index name")

	_, err = cli.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
		"x": {Keys: []map[string]ddbtypes.AttributeValue{key}, AttributesToGet: []string{"note"}},
	}})
	require.ErrorContains(t, err, legacyMessage+"AttributesToGet")

	_, err = cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("missing"), Item: key, Expected: expected})
	require.ErrorContains(t, err, "ResourceNotFoundException")

	_, err = cli.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String("orders"), Key: map[string]ddbtypes.AttributeValue{"zz": &ddbtypes.AttributeValueMemberS{Value: "1"}},
		Expected: expected,
	})
	require.ErrorContains(t, err, legacyMessage+"Expected")

	_, err = cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: key, ReturnValues: "ALL_NEW", Expected: expected})
	require.ErrorContains(t, err, "Return values set to invalid value")
}

// A write with a legacy parameter and a placeholder that is undeclared or unused reports, as Local
// does, the missing table and ReturnValues first, then the legacy parameter, then the placeholders
// (#156). Probed on Local 3.3.2: Expected with an undeclared #a in the ConditionExpression is the
// mixed-parameter error, a missing table or a bad ReturnValues wins over it.
func TestServerLegacyParametersComeBeforeThePlaceholders(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()
	makeBasicTable(t, cli, "orders", "customer")

	key := map[string]ddbtypes.AttributeValue{"customer": &ddbtypes.AttributeValueMemberS{Value: "alice"}}
	expected := map[string]ddbtypes.ExpectedAttributeValue{"customer": {Exists: aws.Bool(false)}}
	undeclared := aws.String("attribute_exists(#a)")
	unused := map[string]string{"#a": "name"}
	badKey := map[string]string{"a": "name"}

	puts := func(table string, mut func(*dynamodb.PutItemInput)) error {
		in := &dynamodb.PutItemInput{TableName: aws.String(table), Item: key, Expected: expected}
		mut(in)
		_, err := cli.PutItem(ctx, in)

		return err
	}
	deletes := func(table string, mut func(*dynamodb.DeleteItemInput)) error {
		in := &dynamodb.DeleteItemInput{TableName: aws.String(table), Key: key, Expected: expected}
		mut(in)
		_, err := cli.DeleteItem(ctx, in)

		return err
	}

	updates := func(table string, mut func(*dynamodb.UpdateItemInput)) error {
		in := &dynamodb.UpdateItemInput{
			TableName: aws.String(table), Key: key,
			AttributeUpdates: map[string]ddbtypes.AttributeValueUpdate{"name": {Action: ddbtypes.AttributeActionPut, Value: &ddbtypes.AttributeValueMemberS{Value: "x"}}},
		}
		mut(in)
		_, err := cli.UpdateItem(ctx, in)

		return err
	}

	tests := []struct {
		name string
		err  error
		want string
	}{
		// Local reports names sent with no condition ahead of the legacy parameter, which it accepts
		// alone, and the mixed-parameter error ahead of the placeholders of a condition (#447).
		{"PutUndeclaredName", puts("orders", func(in *dynamodb.PutItemInput) { in.ConditionExpression = undeclared }), mixedMessage},
		{"PutUnusedName", puts("orders", func(in *dynamodb.PutItemInput) { in.ExpressionAttributeNames = unused }), namesWithoutExpressionMessage},
		{"PutBadNameKey", puts("orders", func(in *dynamodb.PutItemInput) { in.ExpressionAttributeNames = badKey }), namesWithoutExpressionMessage},
		// An expression sent as "" is no expression for the mixed-parameter error: Local reports its
		// own error, not the legacy parameter's.
		{"PutEmptyCondition", puts("orders", func(in *dynamodb.PutItemInput) { in.ConditionExpression = aws.String("") }), "Invalid ConditionExpression: The expression can not be empty"},
		{"DeleteEmptyCondition", deletes("orders", func(in *dynamodb.DeleteItemInput) { in.ConditionExpression = aws.String("") }), "Invalid ConditionExpression: The expression can not be empty"},
		{"PutUnusedNameMissingTable", puts("missing", func(in *dynamodb.PutItemInput) { in.ExpressionAttributeNames = unused }), "ResourceNotFoundException"},
		{"PutBadNameKeyMissingTable", puts("missing", func(in *dynamodb.PutItemInput) { in.ExpressionAttributeNames = badKey }), "ResourceNotFoundException"},
		{"PutUnusedNameBadReturnValues", puts("orders", func(in *dynamodb.PutItemInput) {
			in.ExpressionAttributeNames = unused
			in.ReturnValues = "ALL_NEW"
		}), "Return values set to invalid value"},
		{"UpdateUnusedNameMissingTable", updates("missing", func(in *dynamodb.UpdateItemInput) { in.ExpressionAttributeNames = unused }), "ResourceNotFoundException"},
		{"UpdateExpectedUnusedNameMissingTable", updates("missing", func(in *dynamodb.UpdateItemInput) {
			in.AttributeUpdates = nil
			in.Expected = expected
			in.ExpressionAttributeNames = unused
		}), "ResourceNotFoundException"},
		{"UpdateBadNameKeyMissingTable", updates("missing", func(in *dynamodb.UpdateItemInput) { in.ExpressionAttributeNames = badKey }), "ResourceNotFoundException"},
		{"UpdateBadRVOCCFMissingTable", updates("missing", func(in *dynamodb.UpdateItemInput) { in.ReturnValuesOnConditionCheckFailure = "FOO" }), "ResourceNotFoundException"},
		{"UpdateBadReturnValuesMissingTable", updates("missing", func(in *dynamodb.UpdateItemInput) { in.ReturnValues = "FOO" }), "ResourceNotFoundException"},
		// Local reports names sent with no expression ahead of the legacy parameter, which it accepts
		// when no expression is next to it (#243).
		{"UpdateUnusedName", updates("orders", func(in *dynamodb.UpdateItemInput) { in.ExpressionAttributeNames = unused }), namesWithoutExpressionMessage},
		{"DeleteUndeclaredName", deletes("orders", func(in *dynamodb.DeleteItemInput) { in.ConditionExpression = undeclared }), mixedMessage},
		{"DeleteUnusedName", deletes("orders", func(in *dynamodb.DeleteItemInput) { in.ExpressionAttributeNames = unused }), namesWithoutExpressionMessage},
		{"DeleteBadNameKey", deletes("orders", func(in *dynamodb.DeleteItemInput) { in.ExpressionAttributeNames = badKey }), namesWithoutExpressionMessage},
		{"DeleteUnusedNameMissingTable", deletes("missing", func(in *dynamodb.DeleteItemInput) { in.ExpressionAttributeNames = unused }), "ResourceNotFoundException"},
		{"DeleteBadNameKeyMissingTable", deletes("missing", func(in *dynamodb.DeleteItemInput) { in.ExpressionAttributeNames = badKey }), "ResourceNotFoundException"},
		{"DeleteUnusedNameBadReturnValues", deletes("orders", func(in *dynamodb.DeleteItemInput) {
			in.ExpressionAttributeNames = unused
			in.ReturnValues = "ALL_NEW"
		}), "Return values set to invalid value"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.ErrorContains(t, tt.err, tt.want)
		})
	}
}

// A BatchGetItem reports a legacy parameter before ReturnConsumedCapacity, as Local reports the
// mixed-parameter error ahead of everything, and before an emulated failure, which comes after the
// validation of the input (D13).
func TestServerBatchGetItemLegacyParametersComeFirst(t *testing.T) {
	srv := NewServer()
	ts := httptest.NewServer(srv)

	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()
	makeBasicTable(t, cli, "orders", "customer")

	legacy := map[string]ddbtypes.KeysAndAttributes{
		"orders": {
			Keys:            []map[string]ddbtypes.AttributeValue{{"customer": &ddbtypes.AttributeValueMemberS{Value: "alice"}}},
			AttributesToGet: []string{"note"},
		},
	}

	t.Run("an invalid ReturnConsumedCapacity", func(t *testing.T) {
		_, err := cli.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: legacy, ReturnConsumedCapacity: "FOO"})
		require.ErrorContains(t, err, legacyMessage+"AttributesToGet")
	})

	t.Run("an emulated failure", func(t *testing.T) {
		srv.EmulateFailure(FailureConditionInternalServerError)
		defer srv.EmulateFailure(FailureConditionNone)

		_, err := cli.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: legacy})
		require.ErrorContains(t, err, legacyMessage+"AttributesToGet")
	})
}
