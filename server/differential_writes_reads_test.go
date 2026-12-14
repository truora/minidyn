package server

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// More steps of the differential test, for the transactions, batches, Query and Scan. Each one sets
// a field that only one adapter line carries to the engine, next to a front end that carries it by
// another line, so that dropping the line from either makes the answers differ. They stand where the
// front-end tests of those operations stood (#456): those tests set the same fields, and each is
// checked here once for both front ends.

func dfNames(kv ...string) map[string]string {
	m := map[string]string{}

	for i := 0; i < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}

	return m
}

func dfTransactGetOf(pk, sk string) types.TransactGetItem {
	return types.TransactGetItem{Get: &types.Get{TableName: aws.String(tbl), Key: key(pk, sk)}}
}

func dfQueryOf(mod func(in *dynamodb.QueryInput)) func() *dynamodb.QueryInput {
	return func() *dynamodb.QueryInput {
		in := &dynamodb.QueryInput{
			TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
			ExpressionAttributeValues: map[string]types.AttributeValue{":p": avS("a")},
		}
		mod(in)

		return in
	}
}

func dfSearchSteps() []step {
	onIndex := func(in *dynamodb.QueryInput) {
		in.IndexName = aws.String(gsiG)
		in.KeyConditionExpression = aws.String("g = :p")
		in.ExpressionAttributeValues = map[string]types.AttributeValue{":p": avS("x")}
	}

	return with(
		query("a consistent read of the table, billed", dfQueryOf(func(in *dynamodb.QueryInput) {
			in.ConsistentRead = aws.Bool(true)
			in.ReturnConsumedCapacity = types.ReturnConsumedCapacityTotal
		})),
		query("an eventually consistent read of the table, billed", dfQueryOf(func(in *dynamodb.QueryInput) {
			in.ConsistentRead = aws.Bool(false)
			in.ReturnConsumedCapacity = types.ReturnConsumedCapacityTotal
		})),
		query("a consistent read of an index", dfQueryOf(func(in *dynamodb.QueryInput) {
			onIndex(in)
			in.ConsistentRead = aws.Bool(true)
		})),
		query("an eventually consistent read of an index", dfQueryOf(func(in *dynamodb.QueryInput) {
			onIndex(in)
			in.ConsistentRead = aws.Bool(false)
		})),
		scan("a consistent scan of the table, billed", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), ConsistentRead: aws.Bool(true), ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal}
		}),
		scan("an eventually consistent scan of the table, billed", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), ConsistentRead: aws.Bool(false), ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal}
		}),
		scan("a consistent scan of an index", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), IndexName: aws.String(gsiG), ConsistentRead: aws.Bool(true)}
		}),
		scan("an eventually consistent scan of an index", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), IndexName: aws.String(gsiG), ConsistentRead: aws.Bool(false)}
		}),
		query("a limit of zero", dfQueryOf(func(in *dynamodb.QueryInput) { in.Limit = aws.Int32(0) })),
		query("a negative limit", dfQueryOf(func(in *dynamodb.QueryInput) { in.Limit = aws.Int32(-1) })),
		query("a limit of one", dfQueryOf(func(in *dynamodb.QueryInput) { in.Limit = aws.Int32(1) })),
		query("no limit", dfQueryOf(func(in *dynamodb.QueryInput) {})),
		scan("a scan limit of zero", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), Limit: aws.Int32(0)}
		}),
		scan("a negative scan limit", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), Limit: aws.Int32(-1)}
		}),
		scan("a scan limit of one", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), Limit: aws.Int32(1)}
		}),
		query("an empty key condition", dfQueryOf(func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("")
			in.ExpressionAttributeValues = nil
		})),
		query("an empty filter", dfQueryOf(func(in *dynamodb.QueryInput) { in.FilterExpression = aws.String("") })),
		query("an empty projection", dfQueryOf(func(in *dynamodb.QueryInput) { in.ProjectionExpression = aws.String("") })),
		scan("an empty scan filter", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), FilterExpression: aws.String("")}
		}),
		scan("a filter and a projection with names", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{
				TableName: aws.String(tbl), FilterExpression: aws.String("#g = :g"), ProjectionExpression: aws.String("pk, #n"),
				ExpressionAttributeNames:  dfNames("#g", "g", "#n", "n"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":g": avS("x")},
			}
		}),
		scan("a name that nothing uses", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), ExpressionAttributeNames: dfNames("#g", "g")}
		}),
	)
}

func dfBatchGetSteps() []step {
	return with(
		bget("a projection with names", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				tbl: {
					Keys:                     []map[string]types.AttributeValue{key("a", "1"), key("b", "2")},
					ProjectionExpression:     aws.String("pk, #n"),
					ExpressionAttributeNames: dfNames("#n", "n"),
				},
			}}
		}),
		bget("a name that nothing uses", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				tbl: {Keys: []map[string]types.AttributeValue{key("a", "1")}, ExpressionAttributeNames: dfNames("#n", "n")},
			}}
		}),
		bget("a consistent read", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				tbl: {Keys: []map[string]types.AttributeValue{key("a", "1")}, ConsistentRead: aws.Bool(true)},
			}, ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal}
		}),
	)
}

func dfTransactSteps() []step {
	nameN := func() map[string]string { return dfNames("#n", "n") }
	namePK := func() map[string]string { return dfNames("#pk", "pk") }
	cur := func(v string) map[string]types.AttributeValue { return map[string]types.AttributeValue{":cur": avN(v)} }

	return with(
		tget("a projection with names", func() *dynamodb.TransactGetItemsInput {
			return &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{{Get: &types.Get{
				TableName: aws.String(tbl), Key: key("a", "1"), ProjectionExpression: aws.String("pk, #n"),
				ExpressionAttributeNames: dfNames("#n", "n"),
			}}}}
		}),
		tget("a name that nothing uses", func() *dynamodb.TransactGetItemsInput {
			return &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{{Get: &types.Get{
				TableName: aws.String(tbl), Key: key("a", "1"), ExpressionAttributeNames: dfNames("#n", "n"),
			}}}}
		}),
		tget("an entry with no get", func() *dynamodb.TransactGetItemsInput {
			return &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{dfTransactGetOf("a", "1"), {}}}
		}),
		twrite("names in every kind of item", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{
					TableName: aws.String(tbl), Item: user("t", "1", "x", "1"),
					ConditionExpression: aws.String("attribute_not_exists(#pk)"), ExpressionAttributeNames: namePK(),
				}},
				{Update: &types.Update{
					TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("SET #n = #n + :one"),
					ConditionExpression:       aws.String("#n = :cur"),
					ExpressionAttributeNames:  nameN(),
					ExpressionAttributeValues: map[string]types.AttributeValue{":one": avN("1"), ":cur": avN("10")},
				}},
				{Delete: &types.Delete{
					TableName: aws.String(tbl), Key: key("a", "2"),
					ConditionExpression: aws.String("#n = :cur"), ExpressionAttributeNames: nameN(), ExpressionAttributeValues: cur("20"),
				}},
				{ConditionCheck: &types.ConditionCheck{
					TableName: aws.String(tbl), Key: key("b", "1"),
					ConditionExpression: aws.String("#n = :cur"), ExpressionAttributeNames: nameN(), ExpressionAttributeValues: cur("40"),
				}},
			}}
		}),
		scan("what the transaction wrote", func() *dynamodb.ScanInput { return &dynamodb.ScanInput{TableName: aws.String(tbl)} }),
		twrite("an update whose condition fails, and its item back", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{{Update: &types.Update{
				TableName: aws.String(tbl), Key: key("a", "3"), UpdateExpression: aws.String("SET #n = :one"),
				ConditionExpression:                 aws.String("#n = :cur"),
				ExpressionAttributeNames:            nameN(),
				ExpressionAttributeValues:           map[string]types.AttributeValue{":one": avN("1"), ":cur": avN("999")},
				ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
			}}}}
		}),
		twrite("an update whose condition fails, and no item back", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{{Update: &types.Update{
				TableName: aws.String(tbl), Key: key("a", "3"), UpdateExpression: aws.String("SET #n = :one"),
				ConditionExpression:                 aws.String("#n = :cur"),
				ExpressionAttributeNames:            nameN(),
				ExpressionAttributeValues:           map[string]types.AttributeValue{":one": avN("1"), ":cur": avN("999")},
				ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureNone,
			}}}}
		}),
		twrite("a delete whose condition fails, and its item back", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{{Delete: &types.Delete{
				TableName: aws.String(tbl), Key: key("a", "3"), ConditionExpression: aws.String("#n = :cur"),
				ExpressionAttributeNames: nameN(), ExpressionAttributeValues: cur("999"),
				ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
			}}}}
		}),
		twrite("a put whose condition fails, and its item back", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{{Put: &types.Put{
				TableName: aws.String(tbl), Item: user("a", "3", "x", "1"), ConditionExpression: aws.String("attribute_not_exists(#pk)"),
				ExpressionAttributeNames:            namePK(),
				ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
			}}}}
		}),
		twrite("a condition check without a condition", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{{ConditionCheck: &types.ConditionCheck{
				TableName: aws.String(tbl), Key: key("a", "3"),
			}}}}
		}),
		twrite("an invalid mode on an update", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{{Update: &types.Update{
				TableName: aws.String(tbl), Key: key("a", "3"), UpdateExpression: aws.String("SET n = :one"),
				ExpressionAttributeValues:           map[string]types.AttributeValue{":one": avN("1")},
				ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailure("BOGUS"),
			}}}}
		}),
		twrite("an invalid mode on a delete", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{{Delete: &types.Delete{
				TableName: aws.String(tbl), Key: key("a", "3"), ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailure("BOGUS"),
			}}}}
		}),
		twrite("an invalid mode on a put", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{{Put: &types.Put{
				TableName: aws.String(tbl), Item: user("t", "9", "x", "1"), ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailure("BOGUS"),
			}}}}
		}),
		twrite("an invalid mode on a condition check", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{{ConditionCheck: &types.ConditionCheck{
				TableName: aws.String(tbl), Key: key("a", "3"), ConditionExpression: aws.String("attribute_exists(pk)"),
				ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailure("BOGUS"),
			}}}}
		}),
	)
}
