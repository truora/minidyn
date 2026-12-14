package server

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// More steps of the differential test, for the settings of a table and for the parameters of the
// single-item operations. Each one sets a field that only one adapter line carries to the engine,
// next to a front end that carries it by another line, so that dropping the line from either
// makes the answers differ. They stand where the front-end tests of tables and single items stood
// (#456): those tests set the same fields, and each is checked here once for both front ends.

func dfSettingsTable(name string) *dynamodb.CreateTableInput {
	return &dynamodb.CreateTableInput{
		TableName:            aws.String(name),
		KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash}},
		AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS}},
	}
}

func dfThroughput(read, write int64) *types.ProvisionedThroughput {
	return &types.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(read), WriteCapacityUnits: aws.Int64(write)}
}

func dfLimits(read, write int64) *types.OnDemandThroughput {
	return &types.OnDemandThroughput{MaxReadRequestUnits: aws.Int64(read), MaxWriteRequestUnits: aws.Int64(write)}
}

// dfSettingSteps create tables with each setting a CreateTable and an UpdateTable carry, and
// describe them: ProvisionedThroughput, OnDemandThroughput, DeletionProtectionEnabled and the
// settings that are accepted and ignored (UnsupportedChanges).
func dfSettingSteps() []step {
	const (
		prov = "provisioned"
		ond  = "ondemand"
		bad  = "outofrange"
	)

	return []step{
		createT("create a provisioned table", func() *dynamodb.CreateTableInput {
			in := dfSettingsTable(prov)
			in.BillingMode = types.BillingModeProvisioned
			in.ProvisionedThroughput = dfThroughput(5, 7)

			return in
		}),
		describeT("describe the provisioned table", prov),
		updateT("update the throughput", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(prov), ProvisionedThroughput: dfThroughput(6, 4)}
		}),
		updateT("update to the throughput it has", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(prov), ProvisionedThroughput: dfThroughput(6, 4)}
		}),
		updateT("update to on demand with limits and protection", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{
				TableName: aws.String(prov), BillingMode: types.BillingModePayPerRequest,
				DeletionProtectionEnabled: aws.Bool(true), OnDemandThroughput: dfLimits(10, 20),
			}
		}),
		describeT("describe the on demand table", prov),
		updateT("update the limits alone", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(prov), OnDemandThroughput: dfLimits(30, 40)}
		}),
		updateT("update with a limit out of range", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(prov), OnDemandThroughput: dfLimits(0, 5)}
		}),
		updateT("update with only the read limit", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{
				TableName: aws.String(prov), OnDemandThroughput: &types.OnDemandThroughput{MaxReadRequestUnits: aws.Int64(50)},
			}
		}),
		updateT("update with a setting that is accepted and ignored", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(prov), TableClass: types.TableClassStandardInfrequentAccess}
		}),
		updateT("update with nothing to update", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(prov)}
		}),
		deleteT("delete the protected table", prov),
		updateT("remove the protection", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(prov), DeletionProtectionEnabled: aws.Bool(false)}
		}),
		deleteT("delete the table", prov),
		createT("create an on demand table with limits and protection", func() *dynamodb.CreateTableInput {
			in := dfSettingsTable(ond)
			in.BillingMode = types.BillingModePayPerRequest
			in.DeletionProtectionEnabled = aws.Bool(true)
			in.OnDemandThroughput = dfLimits(100, 50)

			return in
		}),
		describeT("describe the on demand table with limits", ond),
		deleteT("delete the on demand table that is protected", ond),
		createT("create with a limit out of range", func() *dynamodb.CreateTableInput {
			in := dfSettingsTable(bad)
			in.BillingMode = types.BillingModePayPerRequest
			in.OnDemandThroughput = dfLimits(0, 5)

			return in
		}),
		describeT("describe the table that was rejected", bad),
	}
}

// dfItemParameterSteps send, to the single-item operations and to Query and Scan, the parameters
// that only one line of each adapter maps: the legacy ones (alone, so that no other legacy
// parameter makes the request fail first), the names next to no expression, an empty
// UpdateExpression, ConsistentRead, ReturnConsumedCapacity and ReturnItemCollectionMetrics.
func dfItemParameterSteps() []step {
	pkIsA := func() map[string]types.AttributeValue { return avs(":p", avS("a")) }
	nOver := map[string]types.Condition{
		"n": {ComparisonOperator: types.ComparisonOperatorGt, AttributeValueList: []types.AttributeValue{avN("10")}},
	}

	return with(
		put("put with a ConditionalOperator alone", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("p", "1", "x", "1"), ConditionalOperator: types.ConditionalOperatorAnd,
			}
		}),
		upd("update with a ConditionalOperator alone", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("SET n = :n"),
				ExpressionAttributeValues: avs(":n", avN("1")), ConditionalOperator: types.ConditionalOperatorOr,
			}
		}),
		del("delete with a ConditionalOperator alone", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{TableName: aws.String(tbl), Key: key("a", "1"), ConditionalOperator: types.ConditionalOperatorAnd}
		}),
		query("query with a ConditionalOperator alone", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: pkIsA(),
				ConditionalOperator: types.ConditionalOperatorAnd,
			}
		}),
		query("query with a QueryFilter alone", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: pkIsA(),
				QueryFilter: nOver,
			}
		}),
		query("query with AttributesToGet alone", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: pkIsA(),
				AttributesToGet: []string{"sk", "n"},
			}
		}),
		scan("scan with a ScanFilter alone", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), ScanFilter: nOver}
		}),
		scan("scan with AttributesToGet alone", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), AttributesToGet: []string{"pk", "n"}}
		}),
		scan("scan with a ConditionalOperator alone", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), ConditionalOperator: types.ConditionalOperatorAnd}
		}),
		get("get with AttributesToGet alone", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{TableName: aws.String(tbl), Key: key("a", "1"), AttributesToGet: []string{"pk", "n"}}
		}),
		get("get with a consistent read", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), ConsistentRead: aws.Bool(true),
				ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal,
			}
		}),
		get("get with an eventually consistent read", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), ConsistentRead: aws.Bool(false),
				ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal,
			}
		}),
		upd("update with an empty UpdateExpression", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("")}
		}),
		upd("update with an unused name", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("SET n = :n"),
				ExpressionAttributeValues: avs(":n", avN("1")), ExpressionAttributeNames: map[string]string{"#x": "n"},
			}
		}),
		del("delete with names and no expression", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), ExpressionAttributeNames: map[string]string{"#n": "n"},
			}
		}),
		put("put with empty names next to a condition", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("p", "3", "x", "1"), ConditionExpression: aws.String("attribute_not_exists(pk)"),
				ExpressionAttributeNames: map[string]string{},
			}
		}),
		del("delete with empty names next to a condition", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), ConditionExpression: aws.String("attribute_exists(pk)"),
				ExpressionAttributeNames: map[string]string{},
			}
		}),
		del("delete with a condition on a name that fails", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), ConditionExpression: aws.String("#n = :n"),
				ExpressionAttributeNames: map[string]string{"#n": "n"}, ExpressionAttributeValues: avs(":n", avN("999")),
			}
		}),
		del("delete with a condition on a name that holds", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), ConditionExpression: aws.String("#n = :n"),
				ExpressionAttributeNames: map[string]string{"#n": "n"}, ExpressionAttributeValues: avs(":n", avN("10")),
				ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes,
			}
		}),
		del("delete returning consumed capacity of the table and its indexes", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{
				TableName: aws.String(tbl), Key: key("a", "2"), ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes,
				ReturnValues: types.ReturnValueAllOld,
			}
		}),
		put("put with ReturnItemCollectionMetrics", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("p", "2", "x", "1"),
				ReturnItemCollectionMetrics: types.ReturnItemCollectionMetricsSize,
			}
		}),
		upd("update with ReturnItemCollectionMetrics", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("p", "2"), UpdateExpression: aws.String("SET n = :n"),
				ExpressionAttributeValues: avs(":n", avN("2")), ReturnItemCollectionMetrics: types.ReturnItemCollectionMetricsSize,
			}
		}),
		del("delete with ReturnItemCollectionMetrics", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{
				TableName: aws.String(tbl), Key: key("p", "2"), ReturnItemCollectionMetrics: types.ReturnItemCollectionMetricsSize,
			}
		}),
		// A legacy parameter that is present and empty is none, in every operation that takes it (#156).
		put("put with an empty Expected", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("p", "9", "x", "1"), Expected: map[string]types.ExpectedAttributeValue{},
			}
		}),
		upd("update with an empty AttributeUpdates", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("p", "9"), UpdateExpression: aws.String("SET n = :n"),
				ExpressionAttributeValues: avs(":n", avN("2")), AttributeUpdates: map[string]types.AttributeValueUpdate{},
			}
		}),
		get("get with an empty AttributesToGet", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{TableName: aws.String(tbl), Key: key("p", "9"), AttributesToGet: []string{}}
		}),
		scan("scan with an empty ScanFilter and AttributesToGet", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{
				TableName: aws.String(tbl), ScanFilter: map[string]types.Condition{}, AttributesToGet: []string{},
			}
		}),
		query("query with empty KeyConditions", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: pkIsA(),
				KeyConditions: map[string]types.Condition{},
			}
		}),
		query("query with an empty QueryFilter and AttributesToGet", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: pkIsA(),
				QueryFilter: map[string]types.Condition{}, AttributesToGet: []string{},
			}
		}),
		bget("batch get with an empty AttributesToGet", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				tbl: {Keys: []map[string]types.AttributeValue{key("p", "9")}, AttributesToGet: []string{}},
			}}
		}),
		upd("update with an empty Expected", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("p", "9"), UpdateExpression: aws.String("SET n = :n"),
				ExpressionAttributeValues: avs(":n", avN("3")), Expected: map[string]types.ExpectedAttributeValue{},
			}
		}),
		del("delete with an empty Expected", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{
				TableName: aws.String(tbl), Key: key("p", "9"), Expected: map[string]types.ExpectedAttributeValue{},
			}
		}),
	)
}

// dfListTablesSteps page through the table names with a start name: one that exists, one with a
// limit, one that names no table, and a limit that ends exactly at the last name.
func dfListTablesSteps() []step {
	list := func(name string, start *string, limit *int32) step {
		return listT(name, func() *dynamodb.ListTablesInput {
			return &dynamodb.ListTablesInput{ExclusiveStartTableName: start, Limit: limit}
		})
	}

	create := func(name string) step {
		return createT("create "+name, func() *dynamodb.CreateTableInput {
			in := dfSettingsTable(name)
			in.BillingMode = types.BillingModePayPerRequest

			return in
		})
	}

	return []step{
		create("alpha"),
		create("bravo"),
		create("charlie"),
		list("list from an existing table", aws.String("alpha"), nil),
		list("list from a table with a limit of one", aws.String("alpha"), aws.Int32(1)),
		list("list from the next table with a limit of one", aws.String("bravo"), aws.Int32(1)),
		list("list from the last table", aws.String("charlie"), nil),
		list("list from a name that is no table", aws.String("bba"), nil),
		list("list from a name that is no table with a limit", aws.String("bba"), aws.Int32(1)),
		list("list from a name that is too short", aws.String("b"), nil),
		list("list with a limit that ends at the last name", aws.String("alpha"), aws.Int32(2)),
		list("list with a limit of the whole list", nil, aws.Int32(3)),
	}
}
