package server

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The differential test compares the two front ends with each other, so a field that both adapters
// drop alike is invisible to it. These cases run the same requests on both and assert absolute
// values and texts, written out as DynamoDB Local says them, that neither front end supplies.

const tsaDeleteText = "Resource cannot be deleted as it is currently protected against deletion. Disable deletion protection first."

func tsaKey(name string) []ddbtypes.KeySchemaElement {
	return []ddbtypes.KeySchemaElement{{AttributeName: aws.String(name), KeyType: ddbtypes.KeyTypeHash}}
}

func tsaDefs(name string) []ddbtypes.AttributeDefinition {
	return []ddbtypes.AttributeDefinition{{AttributeName: aws.String(name), AttributeType: ddbtypes.ScalarAttributeTypeS}}
}

func tsaLimits(read, write int64) *ddbtypes.OnDemandThroughput {
	return &ddbtypes.OnDemandThroughput{MaxReadRequestUnits: aws.Int64(read), MaxWriteRequestUnits: aws.Int64(write)}
}

func tsaThroughput(read, write int64) *ddbtypes.ProvisionedThroughput {
	return &ddbtypes.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(read), WriteCapacityUnits: aws.Int64(write)}
}

// tsaLimitUnits is the read and write limits of an on-demand throughput, nil-safe: a missing one
// reads as {0, 0} so that an assertion fails on it rather than panicking.
func tsaLimitUnits(limits *ddbtypes.OnDemandThroughput) []int64 {
	if limits == nil {
		return []int64{0, 0}
	}

	return []int64{aws.ToInt64(limits.MaxReadRequestUnits), aws.ToInt64(limits.MaxWriteRequestUnits)}
}

// tsaUnits is the read and write units of a provisioned throughput, nil-safe like tsaLimitUnits.
func tsaUnits(pt *ddbtypes.ProvisionedThroughputDescription) []int64 {
	if pt == nil {
		return []int64{0, 0}
	}

	return []int64{aws.ToInt64(pt.ReadCapacityUnits), aws.ToInt64(pt.WriteCapacityUnits)}
}

func tsaDescribe(t *testing.T, f dfFront, name string) *ddbtypes.TableDescription {
	t.Helper()

	out, err := f.DescribeTable(bg, &dynamodb.DescribeTableInput{TableName: aws.String(name)})
	require.NoError(t, err)

	return out.Table
}

func TestBothFrontEndsCreateAProtectedOnDemandTableWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()

			out, err := f.CreateTable(bg, &dynamodb.CreateTableInput{
				TableName:                 aws.String("settings"),
				KeySchema:                 tsaKey("pk"),
				AttributeDefinitions:      tsaDefs("pk"),
				BillingMode:               ddbtypes.BillingModePayPerRequest,
				DeletionProtectionEnabled: aws.Bool(true),
				OnDemandThroughput:        tsaLimits(100, 50),
			})
			require.NoError(t, err)
			require.True(t, aws.ToBool(out.TableDescription.DeletionProtectionEnabled))
			require.Equal(t, []int64{100, 50}, tsaLimitUnits(out.TableDescription.OnDemandThroughput))

			desc := tsaDescribe(t, f, "settings")
			require.True(t, aws.ToBool(desc.DeletionProtectionEnabled))
			require.Equal(t, []int64{100, 50}, tsaLimitUnits(desc.OnDemandThroughput))

			_, err = f.DeleteTable(bg, &dynamodb.DeleteTableInput{TableName: aws.String("settings")})
			requireServerAPIError(t, err, "ValidationException", tsaDeleteText)

			_, err = f.UpdateTable(bg, &dynamodb.UpdateTableInput{TableName: aws.String("settings"), DeletionProtectionEnabled: aws.Bool(false)})
			require.NoError(t, err)

			_, err = f.DeleteTable(bg, &dynamodb.DeleteTableInput{TableName: aws.String("settings")})
			require.NoError(t, err)
		})
	}
}

func TestBothFrontEndsUpdateTableSettingsWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			table := aws.String("settings")

			_, err := f.CreateTable(bg, &dynamodb.CreateTableInput{
				TableName:             table,
				KeySchema:             tsaKey("pk"),
				AttributeDefinitions:  tsaDefs("pk"),
				BillingMode:           ddbtypes.BillingModeProvisioned,
				ProvisionedThroughput: tsaThroughput(5, 5),
			})
			require.NoError(t, err)

			t.Run("the provisioned throughput is replaced", func(t *testing.T) {
				out, err := f.UpdateTable(bg, &dynamodb.UpdateTableInput{TableName: table, ProvisionedThroughput: tsaThroughput(6, 4)})
				require.NoError(t, err)
				require.Equal(t, []int64{6, 4}, tsaUnits(out.TableDescription.ProvisionedThroughput))

				desc := tsaDescribe(t, f, "settings")
				require.Equal(t, []int64{6, 4}, tsaUnits(desc.ProvisionedThroughput))
			})

			t.Run("the on-demand limits are replaced", func(t *testing.T) {
				_, err := f.UpdateTable(bg, &dynamodb.UpdateTableInput{
					TableName: table, BillingMode: ddbtypes.BillingModePayPerRequest, OnDemandThroughput: tsaLimits(10, 20),
				})
				require.NoError(t, err)

				desc := tsaDescribe(t, f, "settings")
				require.Equal(t, ddbtypes.BillingModePayPerRequest, desc.BillingModeSummary.BillingMode)
				require.Equal(t, []int64{10, 20}, tsaLimitUnits(desc.OnDemandThroughput))
			})

			t.Run("an update with nothing to update", func(t *testing.T) {
				_, err := f.UpdateTable(bg, &dynamodb.UpdateTableInput{TableName: table})
				requireServerAPIError(t, err, "ValidationException", "Nothing to update")
			})

			t.Run("a setting minidyn does not model is something to update", func(t *testing.T) {
				_, err := f.UpdateTable(bg, &dynamodb.UpdateTableInput{TableName: table, TableClass: ddbtypes.TableClassStandardInfrequentAccess})
				require.NoError(t, err)
			})
		})
	}
}

func TestBothFrontEndsRejectLegacyWriteAndQueryParametersWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			table := aws.String("orders")

			_, err := f.CreateTable(bg, &dynamodb.CreateTableInput{
				TableName:            table,
				KeySchema:            tsaKey("customer"),
				AttributeDefinitions: tsaDefs("customer"),
				BillingMode:          ddbtypes.BillingModePayPerRequest,
			})
			require.NoError(t, err)

			key := map[string]ddbtypes.AttributeValue{"customer": avS("alice")}
			_, err = f.PutItem(bg, &dynamodb.PutItemInput{
				TableName: table, Item: map[string]ddbtypes.AttributeValue{"customer": avS("alice"), "note": avS("first")},
			})
			require.NoError(t, err)

			expected := map[string]ddbtypes.ExpectedAttributeValue{"customer": {Exists: aws.Bool(false)}}
			condition := map[string]ddbtypes.Condition{
				"note": {ComparisonOperator: ddbtypes.ComparisonOperatorEq, AttributeValueList: []ddbtypes.AttributeValue{avS("x")}},
			}
			keyCondition := map[string]ddbtypes.Condition{
				"customer": {ComparisonOperator: ddbtypes.ComparisonOperatorEq, AttributeValueList: []ddbtypes.AttributeValue{avS("alice")}},
			}
			values := map[string]ddbtypes.AttributeValue{":c": avS("alice")}
			search := func(mut func(*dynamodb.QueryInput)) error {
				in := &dynamodb.QueryInput{
					TableName: table, KeyConditionExpression: aws.String("customer = :c"), ExpressionAttributeValues: values,
				}
				mut(in)
				_, callErr := f.Query(bg, in)

				return callErr
			}

			tests := []struct {
				name string
				call func() error
				want string
			}{
				{"DeleteItem Expected", func() error {
					_, callErr := f.DeleteItem(bg, &dynamodb.DeleteItemInput{TableName: table, Key: key, Expected: expected})
					return callErr
				}, "Expected; use ConditionExpression"},
				{"DeleteItem ConditionalOperator", func() error {
					_, callErr := f.DeleteItem(bg, &dynamodb.DeleteItemInput{TableName: table, Key: key, ConditionalOperator: ddbtypes.ConditionalOperatorOr})
					return callErr
				}, "ConditionalOperator; use ConditionExpression"},
				{"UpdateItem Expected", func() error {
					_, callErr := f.UpdateItem(bg, &dynamodb.UpdateItemInput{TableName: table, Key: key, Expected: expected})
					return callErr
				}, "Expected; use ConditionExpression"},
				{"UpdateItem ConditionalOperator", func() error {
					_, callErr := f.UpdateItem(bg, &dynamodb.UpdateItemInput{TableName: table, Key: key, ConditionalOperator: ddbtypes.ConditionalOperatorOr})
					return callErr
				}, "ConditionalOperator; use ConditionExpression"},
				{"UpdateItem AttributeUpdates", func() error {
					_, callErr := f.UpdateItem(bg, &dynamodb.UpdateItemInput{
						TableName: table, Key: key,
						AttributeUpdates: map[string]ddbtypes.AttributeValueUpdate{"note": {Action: ddbtypes.AttributeActionPut, Value: avS("second")}},
					})
					return callErr
				}, "AttributeUpdates; use UpdateExpression"},
				{"Query KeyConditions", func() error {
					_, callErr := f.Query(bg, &dynamodb.QueryInput{TableName: table, KeyConditions: keyCondition})
					return callErr
				}, "KeyConditions; use KeyConditionExpression"},
				{"Query QueryFilter", func() error {
					return search(func(in *dynamodb.QueryInput) { in.QueryFilter = condition })
				}, "QueryFilter; use FilterExpression"},
				{"Query AttributesToGet", func() error {
					return search(func(in *dynamodb.QueryInput) { in.AttributesToGet = []string{"note"} })
				}, "AttributesToGet; use ProjectionExpression"},
				{"Query ConditionalOperator", func() error {
					return search(func(in *dynamodb.QueryInput) { in.ConditionalOperator = ddbtypes.ConditionalOperatorOr })
				}, "ConditionalOperator; use FilterExpression"},
			}

			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					requireServerAPIError(t, tt.call(), "ValidationException", legacyMessage+tt.want)
				})
			}

			got, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: table, Key: key})
			require.NoError(t, err)
			require.Equal(t, avS("first"), got.Item["note"], "no rejected request changed the item")
		})
	}
}

func TestBothFrontEndsRejectAQuerySelectWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			table := aws.String("orders")

			_, err := f.CreateTable(bg, &dynamodb.CreateTableInput{
				TableName:            table,
				KeySchema:            tsaKey("customer"),
				AttributeDefinitions: tsaDefs("customer"),
				BillingMode:          ddbtypes.BillingModePayPerRequest,
			})
			require.NoError(t, err)

			query := func(mode ddbtypes.Select) error {
				_, err := f.Query(bg, &dynamodb.QueryInput{
					TableName:                 table,
					KeyConditionExpression:    aws.String("customer = :c"),
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":c": avS("alice")},
					Select:                    mode,
				})

				return err
			}

			requireServerAPIError(t, query("BOGUS"), "ValidationException",
				"Select must be ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES, COUNT, or SPECIFIC_ATTRIBUTES")
			requireServerAPIError(t, query(ddbtypes.SelectSpecificAttributes), "ValidationException",
				"Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES")
			requireServerAPIError(t, query(ddbtypes.SelectAllProjectedAttributes), "ValidationException",
				"ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName")
			require.NoError(t, query(ddbtypes.SelectCount))
			require.NoError(t, query(ddbtypes.SelectAllAttributes))
		})
	}
}

func TestBothFrontEndsAnswerATransactGetOfAPresentAndAMissingKeyWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			table := aws.String("pokemons")

			_, err := f.CreateTable(bg, &dynamodb.CreateTableInput{
				TableName:            table,
				KeySchema:            tsaKey("id"),
				AttributeDefinitions: tsaDefs("id"),
				BillingMode:          ddbtypes.BillingModePayPerRequest,
			})
			require.NoError(t, err)

			_, err = f.PutItem(bg, &dynamodb.PutItemInput{
				TableName: table, Item: map[string]ddbtypes.AttributeValue{"id": avS("001"), "name": avS("Bulbasaur")},
			})
			require.NoError(t, err)

			out, err := f.TransactGetItems(bg, &dynamodb.TransactGetItemsInput{
				TransactItems: []ddbtypes.TransactGetItem{
					{Get: &ddbtypes.Get{TableName: table, Key: map[string]ddbtypes.AttributeValue{"id": avS("001")}}},
					{Get: &ddbtypes.Get{TableName: table, Key: map[string]ddbtypes.AttributeValue{"id": avS("002")}}},
				},
				ReturnConsumedCapacity: ddbtypes.ReturnConsumedCapacityTotal,
			})
			require.NoError(t, err)
			require.NotNil(t, out)

			require.Len(t, out.Responses, 2)
			require.Equal(t, map[string]ddbtypes.AttributeValue{"id": avS("001"), "name": avS("Bulbasaur")}, out.Responses[0].Item)
			require.Empty(t, out.Responses[1].Item)

			require.Equal(t, []ddbtypes.ConsumedCapacity{{TableName: table, CapacityUnits: aws.Float64(4), ReadCapacityUnits: aws.Float64(4)}}, out.ConsumedCapacity)
		})
	}
}
