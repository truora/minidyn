package server

import (
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// More cases of the differential test: the knobs, table ARNs, the Return* parameters, every kind of
// attribute value, local and global secondary indexes, Select, the legacy parameters and a table
// name that is not there.

const userARN = "arn:aws:dynamodb:us-east-1:123456789012:table/users"

// kn is a step that turns a knob; its answer is the error of the knob, if it has one.
func kn(name string, run func(f dfFront) error) step {
	return step{name: name, run: func(f dfFront) result { return result{err: run(f)} }}
}

func getUser(name, pk, sk string) step {
	return get(name, func() *dynamodb.GetItemInput {
		return &dynamodb.GetItemInput{TableName: aws.String(tbl), Key: key(pk, sk)}
	})
}

func scanUsers(name string) step {
	return scan(name, func() *dynamodb.ScanInput { return &dynamodb.ScanInput{TableName: aws.String(tbl)} })
}

func queryUsers(name string) step {
	return query(name, func() *dynamodb.QueryInput {
		return &dynamodb.QueryInput{
			TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
			ExpressionAttributeValues: avs(":p", avS("a")),
		}
	})
}

func putUser(name, pk, sk string) step {
	return put(name, func() *dynamodb.PutItemInput {
		return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user(pk, sk, "x", "1")}
	})
}

func updateUser(name, pk, sk string) step {
	return upd(name, func() *dynamodb.UpdateItemInput {
		return &dynamodb.UpdateItemInput{
			TableName: aws.String(tbl), Key: key(pk, sk), UpdateExpression: aws.String("SET n = :n"),
			ExpressionAttributeValues: avs(":n", avN("5")),
		}
	})
}

func deleteUser(name, pk, sk string) step {
	return del(name, func() *dynamodb.DeleteItemInput {
		return &dynamodb.DeleteItemInput{TableName: aws.String(tbl), Key: key(pk, sk)}
	})
}

func batchGetUsers(name string, keys ...map[string]types.AttributeValue) step {
	return bget(name, func() *dynamodb.BatchGetItemInput {
		return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{tbl: {Keys: keys}}}
	})
}

func batchPutUsers(name string, pks ...string) step {
	return bwrite(name, func() *dynamodb.BatchWriteItemInput {
		reqs := make([]types.WriteRequest, len(pks))
		for i, pk := range pks {
			reqs[i] = types.WriteRequest{PutRequest: &types.PutRequest{Item: user(pk, "1", "x", "1")}}
		}

		return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{tbl: reqs}}
	})
}

func transactPutUsers(name string, pks ...string) step {
	return twrite(name, func() *dynamodb.TransactWriteItemsInput {
		items := make([]types.TransactWriteItem, len(pks))
		for i, pk := range pks {
			items[i] = types.TransactWriteItem{Put: &types.Put{TableName: aws.String(tbl), Item: user(pk, "1", "x", "1")}}
		}

		return &dynamodb.TransactWriteItemsInput{TransactItems: items}
	})
}

func transactGetUsers(name string, k map[string]types.AttributeValue) step {
	return tget(name, func() *dynamodb.TransactGetItemsInput {
		return &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
			{Get: &types.Get{TableName: aws.String(tbl), Key: k}},
		}}
	})
}

// everyOperationOnUsers is one call of each operation that names the users table, for the cases that
// arm a failure and look at what it reaches.
func everyOperationOnUsers(prefix string) []step {
	return []step{
		getUser(prefix+" get", "a", "1"),
		putUser(prefix+" put", "k", "1"),
		updateUser(prefix+" update", "a", "1"),
		deleteUser(prefix+" delete", "k", "1"),
		queryUsers(prefix + " query"),
		scanUsers(prefix + " scan"),
		batchGetUsers(prefix+" batch get", key("a", "1")),
		batchPutUsers(prefix+" batch write", "k"),
		transactGetUsers(prefix+" transact get", key("a", "1")),
		transactPutUsers(prefix+" transact write", "k"),
		describeT(prefix+" describe", tbl),
		listT(prefix+" list", func() *dynamodb.ListTablesInput { return &dynamodb.ListTablesInput{} }),
	}
}

func knobSteps() []step {
	steps := with(createT("create orders", func() *dynamodb.CreateTableInput { return tableIn(tbl2) }))

	steps = append(steps, kn("arm the global failure", func(f dfFront) error { f.failure(true); return nil }))
	steps = append(steps, everyOperationOnUsers("global failure:")...)
	steps = append(steps,
		createT("global failure: create table still succeeds", func() *dynamodb.CreateTableInput { return tableIn("third") }),
		kn("clear the global failure", func(f dfFront) error { f.failure(false); return nil }),
		getUser("works again", "a", "1"),
		kn("arm the failure of users", func(f dfFront) error { f.tableFailure(tbl, "", true); return nil }),
	)
	steps = append(steps, everyOperationOnUsers("table failure:")...)
	steps = append(steps,
		updateT("table failure: update table", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(tbl), DeletionProtectionEnabled: aws.Bool(true)}
		}),
		deleteT("table failure: delete table", tbl),
		put("table failure: another table works", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl2), Item: user("o", "1", "x", "1")}
		}),
		bwrite("table failure: a batch that touches the table", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
				tbl:  {{PutRequest: &types.PutRequest{Item: user("k", "2", "x", "1")}}},
				tbl2: {{PutRequest: &types.PutRequest{Item: user("o", "2", "x", "1")}}},
			}}
		}),
		kn("clear the failure of users", func(f dfFront) error { f.tableFailure(tbl, "", false); return nil }),
		kn("arm the failure of an index", func(f dfFront) error { f.tableFailure(tbl, gsiG, true); return nil }),
		query("index failure: the index", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), IndexName: aws.String(gsiG), KeyConditionExpression: aws.String("g = :g"),
				ExpressionAttributeValues: avs(":g", avS("x")),
			}
		}),
		scan("index failure: scan of the index", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), IndexName: aws.String(gsiG)}
		}),
		queryUsers("index failure: the table"),
		getUser("index failure: get", "a", "1"),
		describeT("index failure: describe", tbl),
		kn("clear the failure of the index", func(f dfFront) error { f.tableFailure(tbl, gsiG, false); return nil }),
		queryUsers("cleared"),
	)

	return steps
}

func unprocessedSteps() []step {
	even := func(n int) bool { return n%2 == 0 }

	return with(
		kn("leave the even sub-requests of users unprocessed", func(f dfFront) error { f.leaveUnprocessed(tbl, even); return nil }),
		batchPutUsers("batch write of three", "u0", "u1", "u2"),
		scanUsers("only the odd one was written"),
		batchGetUsers("batch get of three", key("a", "1"), key("a", "2"), key("a", "3")),
		bwrite("deletes are matched too", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{tbl: {
				{DeleteRequest: &types.DeleteRequest{Key: key("a", "1")}},
				{DeleteRequest: &types.DeleteRequest{Key: key("a", "2")}},
			}}}
		}),
		bwrite("a table named by name and by ARN", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
				tbl:     {{PutRequest: &types.PutRequest{Item: user("n0", "1", "x", "1")}}, {PutRequest: &types.PutRequest{Item: user("n1", "1", "x", "1")}}},
				userARN: {{PutRequest: &types.PutRequest{Item: user("n2", "1", "x", "1")}}, {PutRequest: &types.PutRequest{Item: user("n3", "1", "x", "1")}}},
			}}
		}),
		scanUsers("what the merged batch wrote"),
		bget("a batch get that names the table by name and by ARN", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				tbl:     {Keys: []map[string]types.AttributeValue{key("a", "1"), key("a", "2")}},
				userARN: {Keys: []map[string]types.AttributeValue{key("a", "3"), key("b", "1")}},
			}}
		}),
		put("single operations are unaffected", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user("s", "1", "x", "1")}
		}),
		kn("clear the matcher of users", func(f dfFront) error { f.leaveUnprocessed(tbl, nil); return nil }),
		batchPutUsers("batch write with no matcher", "v0", "v1"),
		kn("leave every sub-request unprocessed", func(f dfFront) error { f.leaveUnprocessed(tbl, func(int) bool { return true }); return nil }),
		batchPutUsers("a batch that leaves everything", "w0", "w1"),
		kn("clear every matcher", func(f dfFront) error { f.clearUnprocessed(); return nil }),
		batchPutUsers("batch write after clearing", "w0", "w1"),
		kn("leave the sub-requests whose pk is skip unprocessed", func(f dfFront) error {
			f.leaveUnprocessedWhere(tbl, func(_ int, item map[string]types.AttributeValue) bool {
				pk, ok := item["pk"].(*types.AttributeValueMemberS)

				return ok && pk.Value == "skip"
			})

			return nil
		}),
		batchPutUsers("the matcher decides on the pk of the item", "skip", "keep", "x0"),
		scanUsers("only the items whose pk is not skip were written"),
		kn("clear the matcher by pk with nil", func(f dfFront) error { f.leaveUnprocessedWhere(tbl, nil); return nil }),
		batchPutUsers("batch write after clearing the matcher by pk", "skip", "y0", "y1"),
	)
}

func clockSteps() []step {
	t0 := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	at := func(d time.Duration) func(dfFront) error {
		return func(f dfFront) error { f.tokenClock(func() time.Time { return t0.Add(d) }); return nil }
	}
	token := func(name, pk string) step {
		return twrite(name, func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{
				ClientRequestToken: aws.String("token-clock"),
				TransactItems: []types.TransactWriteItem{
					{Put: &types.Put{TableName: aws.String(tbl), Item: user(pk, "1", "x", "1")}},
				},
			}
		})
	}

	return with(
		kn("the clock is at t0", at(0)),
		token("first use of the token", "c0"),
		kn("five minutes later", at(5*time.Minute)),
		token("the same request inside the window", "c0"),
		token("another request with the same token inside the window", "c1"),
		kn("eleven minutes later", at(11*time.Minute)),
		token("the same token after the window", "c1"),
		kn("back to the wall clock", func(f dfFront) error { f.tokenClock(nil); return nil }),
		token("a token of the past", "c2"),
	)
}

func indexDelaySteps() []step {
	addIndex := func(name string) step {
		return updateT(name, func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{
				TableName: aws.String(tbl),
				AttributeDefinitions: []types.AttributeDefinition{
					{AttributeName: aws.String("n"), AttributeType: types.ScalarAttributeTypeN},
				},
				GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{{Create: &types.CreateGlobalSecondaryIndexAction{
					IndexName: aws.String("by-n-" + name[:1]),
					KeySchema: []types.KeySchemaElement{
						{AttributeName: aws.String("n"), KeyType: types.KeyTypeHash},
					},
					Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
				}}},
			}
		})
	}

	return with(
		kn("an index takes an hour to activate", func(f dfFront) error { f.indexDelay(time.Hour); return nil }),
		addIndex("a adds an index that stays creating"),
		describeT("the index is creating", tbl),
		query("the creating index cannot be queried", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), IndexName: aws.String("by-n-a"), KeyConditionExpression: aws.String("n = :n"),
				ExpressionAttributeValues: avs(":n", avN("10")),
			}
		}),
		kn("no delay", func(f dfFront) error { f.indexDelay(0); return nil }),
		addIndex("b adds an index that is active at once"),
		describeT("the index is active", tbl),
		query("the active index can be queried", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), IndexName: aws.String("by-n-b"), KeyConditionExpression: aws.String("n = :n"),
				ExpressionAttributeValues: avs(":n", avN("10")),
			}
		}),
	)
}

func clearTableSteps() []step {
	return with(
		kn("clear users", func(f dfFront) error { return f.clearTable(tbl) }),
		scanUsers("nothing is left"),
		queryUsers("the table is still there"),
		query("the index is empty too", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), IndexName: aws.String(gsiG), KeyConditionExpression: aws.String("g = :g"),
				ExpressionAttributeValues: avs(":g", avS("x")),
			}
		}),
		describeT("the description", tbl),
		putUser("the table takes items again", "a", "1"),
		kn("clear a missing table", func(f dfFront) error { return f.clearTable(unknownTable) }),
	)
}

func arnSteps() []step {
	return with(
		describeT("describe by ARN", userARN),
		get("get by ARN", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{TableName: aws.String(userARN), Key: key("a", "1"), ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal}
		}),
		bwrite("batch write by ARN", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
				userARN: {{PutRequest: &types.PutRequest{Item: user("r", "1", "x", "1")}}},
			}, ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal}
		}),
		bget("batch get by ARN", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				userARN: {Keys: []map[string]types.AttributeValue{key("r", "1")}},
			}, ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal}
		}),
		tget("transact get by ARN", func() *dynamodb.TransactGetItemsInput {
			return &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
				{Get: &types.Get{TableName: aws.String(userARN), Key: key("r", "1")}},
			}}
		}),
		twrite("transact write by ARN", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: aws.String(userARN), Item: user("r", "2", "x", "1")}},
			}, ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal}
		}),
		describeT("describe by a malformed ARN", "arn:aws:dynamodb:us-east-1:123456789012:table/"),
		describeT("describe by the ARN of a missing table", "arn:aws:dynamodb:us-east-1:123456789012:table/missing"),
	)
}

// nilTableNameSteps send every operation without a TableName.
func nilTableNameSteps() []step {
	return with(
		createT("create", func() *dynamodb.CreateTableInput {
			in := tableIn(tbl2)
			in.TableName = nil

			return in
		}),
		updateT("update table", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{DeletionProtectionEnabled: aws.Bool(true)}
		}),
		step{name: "describe", run: func(f dfFront) result { return call(f.DescribeTable(bg, &dynamodb.DescribeTableInput{})) }},
		step{name: "delete table", run: func(f dfFront) result { return call(f.DeleteTable(bg, &dynamodb.DeleteTableInput{})) }},
		put("put", func() *dynamodb.PutItemInput { return &dynamodb.PutItemInput{Item: user("a", "9", "x", "1")} }),
		get("get", func() *dynamodb.GetItemInput { return &dynamodb.GetItemInput{Key: key("a", "1")} }),
		upd("update", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{Key: key("a", "1"), UpdateExpression: aws.String("REMOVE tags")}
		}),
		del("delete", func() *dynamodb.DeleteItemInput { return &dynamodb.DeleteItemInput{Key: key("a", "1")} }),
		query("query", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: avs(":p", avS("a"))}
		}),
		scan("scan", func() *dynamodb.ScanInput { return &dynamodb.ScanInput{} }),
		tget("transact get", func() *dynamodb.TransactGetItemsInput {
			return &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{{Get: &types.Get{Key: key("a", "1")}}}}
		}),
		twrite("transact put", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{{Put: &types.Put{Item: user("a", "9", "x", "1")}}}}
		}),
		twrite("transact update", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Update: &types.Update{Key: key("a", "1"), UpdateExpression: aws.String("REMOVE tags")}},
			}}
		}),
		twrite("transact delete", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{{Delete: &types.Delete{Key: key("a", "1")}}}}
		}),
		twrite("transact check", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{ConditionCheck: &types.ConditionCheck{Key: key("a", "1"), ConditionExpression: aws.String("attribute_exists(pk)")}},
			}}
		}),
	)
}

func returnParameterSteps() []step {
	failing := aws.String("attribute_exists(nothing)")

	return with(
		put("put with a failing condition", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user("a", "1", "x", "1"), ConditionExpression: failing}
		}),
		put("put with a failing condition returning the item", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("a", "1", "x", "1"), ConditionExpression: failing,
				ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
			}
		}),
		put("put with an invalid ReturnConsumedCapacity", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user("a", "1", "x", "1"), ReturnConsumedCapacity: "BOGUS"}
		}),
		put("put with an invalid ReturnItemCollectionMetrics", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user("a", "1", "x", "1"), ReturnItemCollectionMetrics: "BOGUS"}
		}),
		put("put with an invalid ReturnValuesOnConditionCheckFailure", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("a", "1", "x", "1"), ReturnValuesOnConditionCheckFailure: "BOGUS",
			}
		}),
		del("delete with a failing condition returning the item", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), ConditionExpression: failing,
				ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
			}
		}),
		del("delete with an invalid ReturnConsumedCapacity", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{TableName: aws.String(tbl), Key: key("a", "1"), ReturnConsumedCapacity: "BOGUS"}
		}),
		upd("update with an invalid ReturnConsumedCapacity", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("REMOVE tags"), ReturnConsumedCapacity: "BOGUS",
			}
		}),
		get("get with an invalid ReturnConsumedCapacity", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{TableName: aws.String(tbl), Key: key("a", "1"), ReturnConsumedCapacity: "BOGUS"}
		}),
		query("query with an invalid ReturnConsumedCapacity", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
				ExpressionAttributeValues: avs(":p", avS("a")), ReturnConsumedCapacity: "BOGUS",
			}
		}),
		scan("scan with an invalid ReturnConsumedCapacity", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), ReturnConsumedCapacity: "BOGUS"}
		}),
		bwrite("batch write with an invalid ReturnConsumedCapacity", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
				tbl: {{PutRequest: &types.PutRequest{Item: user("q", "1", "x", "1")}}},
			}, ReturnConsumedCapacity: "BOGUS"}
		}),
		bget("batch get with an invalid ReturnConsumedCapacity", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				tbl: {Keys: []map[string]types.AttributeValue{key("a", "1")}},
			}, ReturnConsumedCapacity: "BOGUS"}
		}),
		twrite("transact write with an invalid ReturnConsumedCapacity", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: aws.String(tbl), Item: user("q", "1", "x", "1")}},
			}, ReturnConsumedCapacity: "BOGUS"}
		}),
		twrite("transact put with a failing condition returning the item", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{
					TableName: aws.String(tbl), Item: user("a", "1", "x", "1"), ConditionExpression: failing,
					ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
				}},
			}}
		}),
		twrite("transact put with an invalid ReturnValuesOnConditionCheckFailure", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: aws.String(tbl), Item: user("q", "1", "x", "1"), ReturnValuesOnConditionCheckFailure: "BOGUS"}},
			}}
		}),
		put("put with consumed capacity of the indexes", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user("i", "1", "x", "1"), ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes}
		}),
		upd("update with consumed capacity of the indexes", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("SET g = :g"),
				ExpressionAttributeValues: avs(":g", avS("moved")), ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes,
			}
		}),
		del("delete with consumed capacity of the indexes", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{TableName: aws.String(tbl), Key: key("a", "2"), ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes}
		}),
		scan("scan with consumed capacity of the indexes", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), IndexName: aws.String(gsiG), ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes}
		}),
		bwrite("batch write with consumed capacity of the indexes", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
				tbl: {
					{PutRequest: &types.PutRequest{Item: user("q", "1", "x", "1")}},
					{DeleteRequest: &types.DeleteRequest{Key: key("b", "1")}},
				},
			}, ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes}
		}),
		bget("batch get with consumed capacity of the indexes", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				tbl: {Keys: []map[string]types.AttributeValue{key("a", "1"), key("b", "2")}},
			}, ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes}
		}),
		twrite("transact write with consumed capacity of the indexes", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: aws.String(tbl), Item: user("t", "1", "x", "1")}},
				{Delete: &types.Delete{TableName: aws.String(tbl), Key: key("b", "2")}},
			}, ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes}
		}),
		tget("transact get with consumed capacity of the indexes", func() *dynamodb.TransactGetItemsInput {
			return &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
				{Get: &types.Get{TableName: aws.String(tbl), Key: key("a", "3")}},
			}, ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes}
		}),
		put("put with item collection metrics", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user("m", "1", "x", "1"), ReturnItemCollectionMetrics: types.ReturnItemCollectionMetricsSize}
		}),
		upd("update with item collection metrics", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "3"), UpdateExpression: aws.String("REMOVE tags"),
				ReturnItemCollectionMetrics: types.ReturnItemCollectionMetricsSize,
			}
		}),
		del("delete with item collection metrics", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{TableName: aws.String(tbl), Key: key("b", "1"), ReturnItemCollectionMetrics: types.ReturnItemCollectionMetricsSize}
		}),
		bwrite("batch write with item collection metrics", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
				tbl: {{PutRequest: &types.PutRequest{Item: user("m", "2", "x", "1")}}},
			}, ReturnItemCollectionMetrics: types.ReturnItemCollectionMetricsSize}
		}),
		twrite("transact write with item collection metrics", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: aws.String(tbl), Item: user("m", "3", "x", "1")}},
			}, ReturnItemCollectionMetrics: types.ReturnItemCollectionMetricsSize}
		}),
	)
}

// everyKind is an item with a value of every kind DynamoDB has, and the empty ones.
func everyKind(pk string) map[string]types.AttributeValue {
	return avs(
		"pk", avS(pk), "sk", avS("1"), "g", avS("x"),
		"s", avS("text"),
		"empty string", avS(""),
		"n", avN("-12.5e3"),
		"b", &types.AttributeValueMemberB{Value: []byte{0, 1, 2}},
		"bool", &types.AttributeValueMemberBOOL{Value: false},
		"null", &types.AttributeValueMemberNULL{Value: true},
		"ss", &types.AttributeValueMemberSS{Value: []string{"a", "b", "c"}},
		"ns", &types.AttributeValueMemberNS{Value: []string{"1", "2.5", "3"}},
		"bs", &types.AttributeValueMemberBS{Value: [][]byte{{1}, {2, 2}}},
		"list", &types.AttributeValueMemberL{Value: []types.AttributeValue{avS("a"), avN("1"), &types.AttributeValueMemberBOOL{Value: true}}},
		"empty list", &types.AttributeValueMemberL{Value: []types.AttributeValue{}},
		"map", &types.AttributeValueMemberM{Value: avs("inner", &types.AttributeValueMemberL{Value: []types.AttributeValue{avS("x")}})},
		"empty map", &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{}},
	)
}

func attributeKindSteps() []step {
	return with(
		put("put every kind", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: everyKind("k"), ReturnValues: types.ReturnValueAllOld}
		}),
		put("put every kind again, returning the old item", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: everyKind("k"), ReturnValues: types.ReturnValueAllOld}
		}),
		getUser("get every kind", "k", "1"),
		get("get with a projection of the kinds", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{
				TableName: aws.String(tbl), Key: key("k", "1"), ProjectionExpression: aws.String("ss, #m.inner[0], #el, #es"),
				ExpressionAttributeNames: map[string]string{"#m": "map", "#el": "empty list", "#es": "empty string"},
			}
		}),
		scan("scan every kind", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{
				TableName: aws.String(tbl), FilterExpression: aws.String("pk = :p"), ExpressionAttributeValues: avs(":p", avS("k")),
			}
		}),
		upd("update every kind", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("k", "1"),
				UpdateExpression:         aws.String("ADD ss :ss, ns :ns DELETE bs :bs SET #l = list_append(#l, :l), #m.extra = :e REMOVE #b"),
				ExpressionAttributeNames: map[string]string{"#l": "list", "#m": "map", "#b": "b"},
				ExpressionAttributeValues: avs(
					":ss", &types.AttributeValueMemberSS{Value: []string{"d"}},
					":ns", &types.AttributeValueMemberNS{Value: []string{"4"}},
					":bs", &types.AttributeValueMemberBS{Value: [][]byte{{1}}},
					":l", &types.AttributeValueMemberL{Value: []types.AttributeValue{avN("2")}},
					":e", &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{}},
				),
				ReturnValues: types.ReturnValueAllNew,
			}
		}),
		put("put an empty set", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: avs(
				"pk", avS("e"), "sk", avS("1"), "g", avS("x"), "ss", &types.AttributeValueMemberSS{Value: []string{}},
			)}
		}),
		put("put a set with a duplicate", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: avs(
				"pk", avS("e"), "sk", avS("1"), "g", avS("x"), "ss", &types.AttributeValueMemberSS{Value: []string{"a", "a"}},
			)}
		}),
		put("put an item with a nil attribute", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: map[string]types.AttributeValue{
				"pk": avS("e"), "sk": avS("1"), "g": avS("x"), "nothing": nil,
			}}
		}),
		put("put an empty string key", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: avs("pk", avS(""), "sk", avS("1"), "g", avS("x"))}
		}),
		put("put nil set, list and map members", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: avs(
				"pk", avS("nm"), "sk", avS("1"), "g", avS("x"),
				"ss", &types.AttributeValueMemberSS{}, "l", &types.AttributeValueMemberL{}, "m", &types.AttributeValueMemberM{},
			)}
		}),
		batchGetUsers("batch get every kind", key("k", "1")),
		transactGetUsers("transact get after a rewrite", key("k", "1")),
		bwrite("batch write every kind", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
				tbl: {{PutRequest: &types.PutRequest{Item: everyKind("kb")}}},
			}}
		}),
		twrite("transact write every kind", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: aws.String(tbl), Item: everyKind("kt")}},
			}}
		}),
		scan("scan after the batch and the transaction", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{
				TableName: aws.String(tbl), FilterExpression: aws.String("begins_with(pk, :p)"), ExpressionAttributeValues: avs(":p", avS("k")),
			}
		}),
		createT("create a table with a binary key", func() *dynamodb.CreateTableInput {
			return &dynamodb.CreateTableInput{
				TableName:            aws.String(tbl2),
				KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash}},
				AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeB}},
				BillingMode:          types.BillingModePayPerRequest,
			}
		}),
		put("put an empty binary key", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl2), Item: avs("pk", &types.AttributeValueMemberB{Value: []byte{}})}
		}),
	)
}

func lsiSteps() []step {
	steps := []step{
		createT("create with a local secondary index", func() *dynamodb.CreateTableInput { return tableWithLSI(tbl) }),
		describeT("describe it", tbl),
	}

	for _, it := range []struct{ pk, sk, n string }{{"a", "1", "30"}, {"a", "2", "10"}, {"a", "3", "20"}, {"b", "1", "5"}} {
		steps = append(steps, put("put "+it.pk+it.sk, func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user(it.pk, it.sk, "x", it.n), ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes}
		}))
	}

	steps = append(steps, describeT("describe after the puts", tbl))

	lsiQuery := func(name string, mutate func(*dynamodb.QueryInput)) step {
		return query(name, func() *dynamodb.QueryInput {
			in := &dynamodb.QueryInput{
				TableName: aws.String(tbl), IndexName: aws.String(lsiN), KeyConditionExpression: aws.String("pk = :p"),
				ExpressionAttributeValues: avs(":p", avS("a")), ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes,
			}
			mutate(in)

			return in
		})
	}

	return append(steps,
		lsiQuery("query the index", func(*dynamodb.QueryInput) {}),
		lsiQuery("query the index descending", func(in *dynamodb.QueryInput) { in.ScanIndexForward = aws.Bool(false) }),
		lsiQuery("query the index with a range", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("pk = :p AND n > :n")
			in.ExpressionAttributeValues[":n"] = avN("10")
		}),
		lsiQuery("query the index with a page", func(in *dynamodb.QueryInput) { in.Limit = aws.Int32(2) }),
		lsiQuery("query the index with a consistent read", func(in *dynamodb.QueryInput) { in.ConsistentRead = aws.Bool(true) }),
		scan("scan the index", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), IndexName: aws.String(lsiN)}
		}),
		upd("move an item in the index", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("SET n = :n"),
				ExpressionAttributeValues: avs(":n", avN("1")), ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes,
			}
		}),
		lsiQuery("query after the move", func(*dynamodb.QueryInput) {}),
		createT("create with an index key that is not defined", func() *dynamodb.CreateTableInput {
			in := tableWithLSI(tbl2)
			in.AttributeDefinitions = in.AttributeDefinitions[:3]

			return in
		}),
		createT("create with an index on another hash key", func() *dynamodb.CreateTableInput {
			in := tableWithLSI(tbl2)
			in.LocalSecondaryIndexes[0].KeySchema[0].AttributeName = aws.String("g")

			return in
		}),
	)
}

func selectSteps() []step {
	return with(
		query("select all attributes", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
				ExpressionAttributeValues: avs(":p", avS("a")), Select: types.SelectAllAttributes,
			}
		}),
		query("select all projected attributes of the table", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
				ExpressionAttributeValues: avs(":p", avS("a")), Select: types.SelectAllProjectedAttributes,
			}
		}),
		query("select all projected attributes of the index", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), IndexName: aws.String(gsiG), KeyConditionExpression: aws.String("g = :g"),
				ExpressionAttributeValues: avs(":g", avS("x")), Select: types.SelectAllProjectedAttributes,
			}
		}),
		query("select specific attributes", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"), ProjectionExpression: aws.String("sk, n"),
				ExpressionAttributeValues: avs(":p", avS("a")), Select: types.SelectSpecificAttributes,
			}
		}),
		query("select specific attributes with nothing to select", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
				ExpressionAttributeValues: avs(":p", avS("a")), Select: types.SelectSpecificAttributes,
			}
		}),
		query("select count with a projection", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"), ProjectionExpression: aws.String("sk"),
				ExpressionAttributeValues: avs(":p", avS("a")), Select: types.SelectCount,
			}
		}),
		query("select count with a filter and a limit", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"), FilterExpression: aws.String("n > :n"),
				ExpressionAttributeValues: avs(":p", avS("a"), ":n", avN("10")), Select: types.SelectCount, Limit: aws.Int32(2),
			}
		}),
		query("an invalid select", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
				ExpressionAttributeValues: avs(":p", avS("a")), Select: "BOGUS",
			}
		}),
		scan("scan select all attributes", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), Select: types.SelectAllAttributes}
		}),
		scan("scan select all projected attributes of the table", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), Select: types.SelectAllProjectedAttributes}
		}),
		scan("scan select all projected attributes of the index", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), IndexName: aws.String(gsiG), Select: types.SelectAllProjectedAttributes}
		}),
		scan("scan select specific attributes", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), ProjectionExpression: aws.String("pk"), Select: types.SelectSpecificAttributes}
		}),
		scan("scan select count with a filter", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{
				TableName: aws.String(tbl), FilterExpression: aws.String("g = :g"), ExpressionAttributeValues: avs(":g", avS("x")),
				Select: types.SelectCount,
			}
		}),
		scan("scan select count with a projection", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), ProjectionExpression: aws.String("pk"), Select: types.SelectCount}
		}),
	)
}

func gsiLifecycleSteps() []step {
	create := func(name, index string) step {
		return updateT(name, func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{
				TableName: aws.String(tbl),
				AttributeDefinitions: []types.AttributeDefinition{
					{AttributeName: aws.String("n"), AttributeType: types.ScalarAttributeTypeN},
				},
				GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{{Create: &types.CreateGlobalSecondaryIndexAction{
					IndexName: aws.String(index),
					KeySchema: []types.KeySchemaElement{
						{AttributeName: aws.String("n"), KeyType: types.KeyTypeHash},
					},
					Projection: &types.Projection{ProjectionType: types.ProjectionTypeInclude, NonKeyAttributes: []string{"g"}},
				}}},
			}
		})
	}
	byN := func(name, index string) step {
		return query(name, func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), IndexName: aws.String(index), KeyConditionExpression: aws.String("n = :n"),
				ExpressionAttributeValues: avs(":n", avN("20")), ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes,
			}
		})
	}

	return with(
		create("create an index", "by-n"),
		describeT("describe with the new index", tbl),
		byN("query the new index", "by-n"),
		create("create it again", "by-n"),
		create("create an index named like the table's", gsiG),
		updateUser("update an item, which is in the new index", "a", "2"),
		byN("query after the update", "by-n"),
		updateT("delete the index", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(tbl), GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{
				{Delete: &types.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("by-n")}},
			}}
		}),
		describeT("describe without it", tbl),
		byN("query the deleted index", "by-n"),
		updateT("delete a missing index", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(tbl), GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{
				{Delete: &types.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("by-n")}},
			}}
		}),
		updateT("change the billing mode", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{
				TableName: aws.String(tbl), BillingMode: types.BillingModeProvisioned,
				ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(3), WriteCapacityUnits: aws.Int64(4)},
			}
		}),
		describeT("describe with the throughput", tbl),
	)
}

func legacySteps() []step {
	return with(
		put("put with Expected", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("l", "1", "x", "1"),
				Expected: map[string]types.ExpectedAttributeValue{"pk": {Exists: aws.Bool(false)}},
			}
		}),
		put("put with Expected and a value", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("l", "1", "x", "2"),
				Expected: map[string]types.ExpectedAttributeValue{"n": {Value: avN("1")}},
			}
		}),
		put("put with Expected, a comparison and OR", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("l", "1", "x", "3"), ConditionalOperator: types.ConditionalOperatorOr,
				Expected: map[string]types.ExpectedAttributeValue{
					"n":  {ComparisonOperator: types.ComparisonOperatorGt, AttributeValueList: []types.AttributeValue{avN("100")}},
					"pk": {ComparisonOperator: types.ComparisonOperatorBeginsWith, AttributeValueList: []types.AttributeValue{avS("l")}},
				},
			}
		}),
		put("put with Expected and a condition expression", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("l", "1", "x", "3"), ConditionExpression: aws.String("attribute_exists(pk)"),
				Expected: map[string]types.ExpectedAttributeValue{"pk": {Exists: aws.Bool(true)}},
			}
		}),
		upd("update with AttributeUpdates", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("l", "1"), ReturnValues: types.ReturnValueAllNew,
				AttributeUpdates: map[string]types.AttributeValueUpdate{
					"n":   {Action: types.AttributeActionAdd, Value: avN("5")},
					"new": {Action: types.AttributeActionPut, Value: avS("v")},
					"g":   {Action: types.AttributeActionDelete},
				},
			}
		}),
		upd("update with AttributeUpdates and Expected", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("l", "1"),
				AttributeUpdates: map[string]types.AttributeValueUpdate{"new": {Action: types.AttributeActionPut, Value: avS("w")}},
				Expected:         map[string]types.ExpectedAttributeValue{"new": {Value: avS("nope")}},
			}
		}),
		upd("update with AttributeUpdates and an UpdateExpression", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("l", "1"), UpdateExpression: aws.String("REMOVE new"),
				AttributeUpdates: map[string]types.AttributeValueUpdate{"new": {Action: types.AttributeActionPut, Value: avS("w")}},
			}
		}),
		del("delete with Expected", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{
				TableName: aws.String(tbl), Key: key("l", "1"),
				Expected: map[string]types.ExpectedAttributeValue{"n": {Value: avN("0")}},
			}
		}),
		query("query with KeyConditions", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl),
				KeyConditions: map[string]types.Condition{
					"pk": {ComparisonOperator: types.ComparisonOperatorEq, AttributeValueList: []types.AttributeValue{avS("a")}},
					"sk": {ComparisonOperator: types.ComparisonOperatorGe, AttributeValueList: []types.AttributeValue{avS("2")}},
				},
			}
		}),
		query("query with KeyConditions and a QueryFilter", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl),
				KeyConditions: map[string]types.Condition{
					"pk": {ComparisonOperator: types.ComparisonOperatorEq, AttributeValueList: []types.AttributeValue{avS("a")}},
				},
				QueryFilter: map[string]types.Condition{
					"n": {ComparisonOperator: types.ComparisonOperatorGt, AttributeValueList: []types.AttributeValue{avN("10")}},
				},
				AttributesToGet: []string{"sk", "n"},
			}
		}),
		query("query with KeyConditions and a KeyConditionExpression", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: avs(":p", avS("a")),
				KeyConditions: map[string]types.Condition{
					"pk": {ComparisonOperator: types.ComparisonOperatorEq, AttributeValueList: []types.AttributeValue{avS("a")}},
				},
			}
		}),
		scan("scan with a ScanFilter", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{
				TableName: aws.String(tbl), ConditionalOperator: types.ConditionalOperatorAnd,
				ScanFilter: map[string]types.Condition{
					"g": {ComparisonOperator: types.ComparisonOperatorEq, AttributeValueList: []types.AttributeValue{avS("x")}},
					"n": {ComparisonOperator: types.ComparisonOperatorLt, AttributeValueList: []types.AttributeValue{avN("35")}},
				},
				AttributesToGet: []string{"pk", "sk"},
			}
		}),
		get("get with AttributesToGet", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{TableName: aws.String(tbl), Key: key("a", "1"), AttributesToGet: []string{"pk", "n"}, ConsistentRead: aws.Bool(true)}
		}),
		bget("batch get with AttributesToGet", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				tbl: {Keys: []map[string]types.AttributeValue{key("a", "1")}, AttributesToGet: []string{"pk", "n"}, ConsistentRead: aws.Bool(true)},
			}}
		}),
	)
}
