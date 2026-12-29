package server

import (
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The differential test compares the two front ends with each other, so a ReturnConsumedCapacity
// that both stop passing on, or a ConsumedCapacity that both stop mapping, is invisible to it. These
// cases run the same requests on both front ends and assert the units DynamoDB bills, written out:
// an item under 1 KB reads for 0.5 units (1 when consistent) and writes for 1, and a transactional
// read or write costs 2 (twice a consistent read, twice a write).

const invalidModeText = "1 validation error detected: Value 'FOO' at 'returnConsumedCapacity' failed to " +
	"satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"

// seedCapacityTables creates the table plain (key id) with the item 001, the table pokemons (key id)
// with a global secondary index by-type and the item 001 of type grass, and the table orders (keys
// customer and sk) with a local secondary index by-status and the item alice/1.
func seedCapacityTables(t *testing.T, f dfFront) {
	t.Helper()

	ids := []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}}
	idDef := ddbtypes.AttributeDefinition{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS}
	attr := func(name string) ddbtypes.AttributeDefinition {
		return ddbtypes.AttributeDefinition{AttributeName: aws.String(name), AttributeType: ddbtypes.ScalarAttributeTypeS}
	}

	for _, in := range []*dynamodb.CreateTableInput{
		{
			TableName: aws.String("plain"), KeySchema: ids,
			AttributeDefinitions: []ddbtypes.AttributeDefinition{idDef}, BillingMode: ddbtypes.BillingModePayPerRequest,
		},
		{
			TableName: aws.String("pokemons"), KeySchema: ids,
			AttributeDefinitions: []ddbtypes.AttributeDefinition{idDef, attr("type")}, BillingMode: ddbtypes.BillingModePayPerRequest,
			GlobalSecondaryIndexes: []ddbtypes.GlobalSecondaryIndex{{
				IndexName:  aws.String("by-type"),
				KeySchema:  []ddbtypes.KeySchemaElement{{AttributeName: aws.String("type"), KeyType: ddbtypes.KeyTypeHash}},
				Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
			}},
		},
		{
			TableName: aws.String("orders"),
			KeySchema: []ddbtypes.KeySchemaElement{
				{AttributeName: aws.String("customer"), KeyType: ddbtypes.KeyTypeHash},
				{AttributeName: aws.String("sk"), KeyType: ddbtypes.KeyTypeRange},
			},
			AttributeDefinitions: []ddbtypes.AttributeDefinition{attr("customer"), attr("sk"), attr("status")},
			BillingMode:          ddbtypes.BillingModePayPerRequest,
			LocalSecondaryIndexes: []ddbtypes.LocalSecondaryIndex{{
				IndexName: aws.String("by-status"),
				KeySchema: []ddbtypes.KeySchemaElement{
					{AttributeName: aws.String("customer"), KeyType: ddbtypes.KeyTypeHash},
					{AttributeName: aws.String("status"), KeyType: ddbtypes.KeyTypeRange},
				},
				Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
			}},
		},
	} {
		_, err := f.CreateTable(bg, in)
		require.NoError(t, err)
	}

	for table, item := range map[string]map[string]ddbtypes.AttributeValue{
		"plain":    {"id": avS("001")},
		"pokemons": {"id": avS("001"), "type": avS("grass")},
		"orders":   {"customer": avS("alice"), "sk": avS("1"), "status": avS("new")},
	} {
		_, err := f.PutItem(bg, &dynamodb.PutItemInput{TableName: aws.String(table), Item: item})
		require.NoError(t, err)
	}
}

// capacityOp is one operation that takes ReturnConsumedCapacity, run on the table plain; units is
// what it bills in TOTAL mode.
type capacityOp struct {
	name  string
	units float64
	call  func(f dfFront, mode ddbtypes.ReturnConsumedCapacity) ([]ddbtypes.ConsumedCapacity, error)
}

func oneConsumed(c *ddbtypes.ConsumedCapacity) []ddbtypes.ConsumedCapacity {
	if c == nil {
		return nil
	}

	return []ddbtypes.ConsumedCapacity{*c}
}

func capacityOps() []capacityOp {
	return append(capacityItemOps(), capacityBatchOps()...)
}

func capacityItemOps() []capacityOp {
	plain := aws.String("plain")
	key := map[string]ddbtypes.AttributeValue{"id": avS("001")}
	id := map[string]ddbtypes.AttributeValue{":id": avS("001")}

	return []capacityOp{
		{"GetItem", 0.5, func(f dfFront, m ddbtypes.ReturnConsumedCapacity) ([]ddbtypes.ConsumedCapacity, error) {
			out, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: plain, Key: key, ReturnConsumedCapacity: m})
			if err != nil {
				return nil, err
			}

			return oneConsumed(out.ConsumedCapacity), nil
		}},
		{"GetItem consistent", 1, func(f dfFront, m ddbtypes.ReturnConsumedCapacity) ([]ddbtypes.ConsumedCapacity, error) {
			out, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: plain, Key: key, ConsistentRead: aws.Bool(true), ReturnConsumedCapacity: m})
			if err != nil {
				return nil, err
			}

			return oneConsumed(out.ConsumedCapacity), nil
		}},
		{"PutItem", 1, func(f dfFront, m ddbtypes.ReturnConsumedCapacity) ([]ddbtypes.ConsumedCapacity, error) {
			out, err := f.PutItem(bg, &dynamodb.PutItemInput{
				TableName: plain, Item: map[string]ddbtypes.AttributeValue{"id": avS("002")}, ReturnConsumedCapacity: m,
			})
			if err != nil {
				return nil, err
			}

			return oneConsumed(out.ConsumedCapacity), nil
		}},
		{"UpdateItem", 1, func(f dfFront, m ddbtypes.ReturnConsumedCapacity) ([]ddbtypes.ConsumedCapacity, error) {
			out, err := f.UpdateItem(bg, &dynamodb.UpdateItemInput{
				TableName: plain, Key: key, UpdateExpression: aws.String("SET #n = :n"),
				ExpressionAttributeNames:  map[string]string{"#n": "name"},
				ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":n": avS("x")},
				ReturnConsumedCapacity:    m,
			})
			if err != nil {
				return nil, err
			}

			return oneConsumed(out.ConsumedCapacity), nil
		}},
		{"DeleteItem", 1, func(f dfFront, m ddbtypes.ReturnConsumedCapacity) ([]ddbtypes.ConsumedCapacity, error) {
			out, err := f.DeleteItem(bg, &dynamodb.DeleteItemInput{TableName: plain, Key: key, ReturnConsumedCapacity: m})
			if err != nil {
				return nil, err
			}

			return oneConsumed(out.ConsumedCapacity), nil
		}},
		{"Query", 0.5, func(f dfFront, m ddbtypes.ReturnConsumedCapacity) ([]ddbtypes.ConsumedCapacity, error) {
			out, err := f.Query(bg, &dynamodb.QueryInput{
				TableName: plain, KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeValues: id, ReturnConsumedCapacity: m,
			})
			if err != nil {
				return nil, err
			}

			return oneConsumed(out.ConsumedCapacity), nil
		}},
		{"Scan", 0.5, func(f dfFront, m ddbtypes.ReturnConsumedCapacity) ([]ddbtypes.ConsumedCapacity, error) {
			out, err := f.Scan(bg, &dynamodb.ScanInput{TableName: plain, ReturnConsumedCapacity: m})
			if err != nil {
				return nil, err
			}

			return oneConsumed(out.ConsumedCapacity), nil
		}},
	}
}

func capacityBatchOps() []capacityOp {
	plain := aws.String("plain")
	key := map[string]ddbtypes.AttributeValue{"id": avS("001")}

	return []capacityOp{
		{"BatchGetItem", 0.5, func(f dfFront, m ddbtypes.ReturnConsumedCapacity) ([]ddbtypes.ConsumedCapacity, error) {
			out, err := f.BatchGetItem(bg, &dynamodb.BatchGetItemInput{
				RequestItems:           map[string]ddbtypes.KeysAndAttributes{"plain": {Keys: []map[string]ddbtypes.AttributeValue{key}}},
				ReturnConsumedCapacity: m,
			})
			if err != nil {
				return nil, err
			}

			return out.ConsumedCapacity, nil
		}},
		{"BatchGetItem consistent", 1, func(f dfFront, m ddbtypes.ReturnConsumedCapacity) ([]ddbtypes.ConsumedCapacity, error) {
			out, err := f.BatchGetItem(bg, &dynamodb.BatchGetItemInput{
				RequestItems: map[string]ddbtypes.KeysAndAttributes{
					"plain": {Keys: []map[string]ddbtypes.AttributeValue{key}, ConsistentRead: aws.Bool(true)},
				},
				ReturnConsumedCapacity: m,
			})
			if err != nil {
				return nil, err
			}

			return out.ConsumedCapacity, nil
		}},
		{"BatchWriteItem", 1, func(f dfFront, m ddbtypes.ReturnConsumedCapacity) ([]ddbtypes.ConsumedCapacity, error) {
			out, err := f.BatchWriteItem(bg, &dynamodb.BatchWriteItemInput{
				RequestItems: map[string][]ddbtypes.WriteRequest{"plain": {
					{PutRequest: &ddbtypes.PutRequest{Item: map[string]ddbtypes.AttributeValue{"id": avS("002")}}},
				}},
				ReturnConsumedCapacity: m,
			})
			if err != nil {
				return nil, err
			}

			return out.ConsumedCapacity, nil
		}},
		{"TransactGetItems", 2, func(f dfFront, m ddbtypes.ReturnConsumedCapacity) ([]ddbtypes.ConsumedCapacity, error) {
			out, err := f.TransactGetItems(bg, &dynamodb.TransactGetItemsInput{
				TransactItems:          []ddbtypes.TransactGetItem{{Get: &ddbtypes.Get{TableName: plain, Key: key}}},
				ReturnConsumedCapacity: m,
			})
			if err != nil {
				return nil, err
			}

			return out.ConsumedCapacity, nil
		}},
		{"TransactWriteItems", 2, func(f dfFront, m ddbtypes.ReturnConsumedCapacity) ([]ddbtypes.ConsumedCapacity, error) {
			out, err := f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{
				TransactItems: []ddbtypes.TransactWriteItem{{Put: &ddbtypes.Put{
					TableName: plain, Item: map[string]ddbtypes.AttributeValue{"id": avS("002")},
				}}},
				ReturnConsumedCapacity: m,
			})
			if err != nil {
				return nil, err
			}

			return out.ConsumedCapacity, nil
		}},
	}
}

func TestBothFrontEndsBillConsumedCapacityOfEveryOperationWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			for _, op := range capacityOps() {
				t.Run(op.name, func(t *testing.T) {
					// An operation changes what the next one finds: each runs on a fresh front end.
					fresh := func() dfFront {
						f := build()
						seedCapacityTables(t, f)

						return f
					}

					got, err := op.call(fresh(), ddbtypes.ReturnConsumedCapacityTotal)
					require.NoError(t, err)
					require.Len(t, got, 1, "TOTAL reports one table")
					require.Equal(t, "plain", aws.ToString(got[0].TableName))
					require.Equal(t, op.units, aws.ToFloat64(got[0].CapacityUnits))
					require.Nil(t, got[0].Table, "TOTAL has no breakdown")

					// DynamoDB reports the read or write units of the transactional operations only.
					var read, write *float64

					switch op.name {
					case "TransactGetItems":
						read = &op.units
					case "TransactWriteItems":
						write = &op.units
					}

					require.Equal(t, read, got[0].ReadCapacityUnits)
					require.Equal(t, write, got[0].WriteCapacityUnits)

					for _, mode := range []ddbtypes.ReturnConsumedCapacity{"", ddbtypes.ReturnConsumedCapacityNone} {
						got, err = op.call(fresh(), mode)
						require.NoError(t, err)
						require.Empty(t, got, "mode %q reports nothing", mode)
					}

					// UpdateItem's text has no prefix (#463)
					prefix := "1 validation error detected: "
					if op.name == "UpdateItem" {
						prefix = ""
					}

					_, err = op.call(fresh(), "FOO")
					requireServerAPIError(t, err, "ValidationException", prefix+strings.TrimPrefix(invalidModeText, "1 validation error detected: "))

					_, err = op.call(fresh(), "total")
					requireServerAPIError(t, err, "ValidationException", prefix+"Value 'total' at 'returnConsumedCapacity' failed to "+
						"satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]")
				})
			}
		})
	}
}

func TestBothFrontEndsBreakDownConsumedCapacityByIndexWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			indexes := ddbtypes.ReturnConsumedCapacityIndexes

			t.Run("a Put into a table with a global secondary index", func(t *testing.T) {
				f := build()
				seedCapacityTables(t, f)

				out, err := f.PutItem(bg, &dynamodb.PutItemInput{
					TableName: aws.String("pokemons"), ReturnConsumedCapacity: indexes,
					Item: map[string]ddbtypes.AttributeValue{"id": avS("002"), "type": avS("fire")},
				})
				require.NoError(t, err)

				cc := out.ConsumedCapacity
				require.Equal(t, "pokemons", aws.ToString(cc.TableName))
				require.Equal(t, 2.0, aws.ToFloat64(cc.CapacityUnits))
				require.Equal(t, 1.0, aws.ToFloat64(cc.Table.CapacityUnits))
				require.Len(t, cc.GlobalSecondaryIndexes, 1)
				require.Equal(t, 1.0, aws.ToFloat64(cc.GlobalSecondaryIndexes["by-type"].CapacityUnits))
				require.Empty(t, cc.LocalSecondaryIndexes)

				// DynamoDB, and DynamoDB Local, leave the read and write fields out at every level.
				require.Nil(t, cc.ReadCapacityUnits)
				require.Nil(t, cc.WriteCapacityUnits)
				require.Nil(t, cc.Table.ReadCapacityUnits)
				require.Nil(t, cc.Table.WriteCapacityUnits)
				require.Nil(t, cc.GlobalSecondaryIndexes["by-type"].ReadCapacityUnits)
				require.Nil(t, cc.GlobalSecondaryIndexes["by-type"].WriteCapacityUnits)
			})

			t.Run("a Put into a table with a local secondary index", func(t *testing.T) {
				f := build()
				seedCapacityTables(t, f)

				out, err := f.PutItem(bg, &dynamodb.PutItemInput{
					TableName: aws.String("orders"), ReturnConsumedCapacity: indexes,
					Item: map[string]ddbtypes.AttributeValue{"customer": avS("alice"), "sk": avS("2"), "status": avS("new")},
				})
				require.NoError(t, err)

				cc := out.ConsumedCapacity
				require.Equal(t, 2.0, aws.ToFloat64(cc.CapacityUnits))
				require.Equal(t, 1.0, aws.ToFloat64(cc.Table.CapacityUnits))
				require.Len(t, cc.LocalSecondaryIndexes, 1)
				require.Equal(t, 1.0, aws.ToFloat64(cc.LocalSecondaryIndexes["by-status"].CapacityUnits))
				require.Empty(t, cc.GlobalSecondaryIndexes)
				require.Nil(t, cc.ReadCapacityUnits)
				require.Nil(t, cc.WriteCapacityUnits)
				require.Nil(t, cc.Table.ReadCapacityUnits)
				require.Nil(t, cc.Table.WriteCapacityUnits)
				require.Nil(t, cc.LocalSecondaryIndexes["by-status"].ReadCapacityUnits)
				require.Nil(t, cc.LocalSecondaryIndexes["by-status"].WriteCapacityUnits)
			})

			t.Run("a Query of a global secondary index", func(t *testing.T) {
				f := build()
				seedCapacityTables(t, f)

				out, err := f.Query(bg, &dynamodb.QueryInput{
					TableName: aws.String("pokemons"), IndexName: aws.String("by-type"), ReturnConsumedCapacity: indexes,
					KeyConditionExpression:    aws.String("#t = :t"),
					ExpressionAttributeNames:  map[string]string{"#t": "type"},
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":t": avS("grass")},
				})
				require.NoError(t, err)

				cc := out.ConsumedCapacity
				require.Equal(t, 0.5, aws.ToFloat64(cc.CapacityUnits))
				require.NotNil(t, cc.Table, "the table is reported even when an index served the request")
				require.Equal(t, 0.0, aws.ToFloat64(cc.Table.CapacityUnits))
				require.Equal(t, 0.5, aws.ToFloat64(cc.GlobalSecondaryIndexes["by-type"].CapacityUnits))
			})

			t.Run("a BatchWriteItem and a TransactWriteItems that delete from a table with an index", func(t *testing.T) {
				f := build()
				seedCapacityTables(t, f)

				batch, err := f.BatchWriteItem(bg, &dynamodb.BatchWriteItemInput{
					ReturnConsumedCapacity: indexes,
					RequestItems: map[string][]ddbtypes.WriteRequest{"pokemons": {
						{DeleteRequest: &ddbtypes.DeleteRequest{Key: map[string]ddbtypes.AttributeValue{"id": avS("001")}}},
					}},
				})
				require.NoError(t, err)
				require.Len(t, batch.ConsumedCapacity, 1)
				require.Equal(t, 2.0, aws.ToFloat64(batch.ConsumedCapacity[0].CapacityUnits))
				require.Equal(t, 1.0, aws.ToFloat64(batch.ConsumedCapacity[0].Table.CapacityUnits))
				require.Equal(t, 1.0, aws.ToFloat64(batch.ConsumedCapacity[0].GlobalSecondaryIndexes["by-type"].CapacityUnits))

				f = build()
				seedCapacityTables(t, f)

				txn, err := f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{
					ReturnConsumedCapacity: indexes,
					TransactItems: []ddbtypes.TransactWriteItem{{Delete: &ddbtypes.Delete{
						TableName: aws.String("pokemons"), Key: map[string]ddbtypes.AttributeValue{"id": avS("001")},
					}}},
				})
				require.NoError(t, err)
				require.Len(t, txn.ConsumedCapacity, 1)
				require.Equal(t, []ddbtypes.ConsumedCapacity{{
					TableName: aws.String("pokemons"), CapacityUnits: aws.Float64(3), WriteCapacityUnits: aws.Float64(3),
					Table: &ddbtypes.Capacity{CapacityUnits: aws.Float64(2), WriteCapacityUnits: aws.Float64(2)},
					GlobalSecondaryIndexes: map[string]ddbtypes.Capacity{
						"by-type": {CapacityUnits: aws.Float64(1), WriteCapacityUnits: aws.Float64(1)},
					},
				}}, txn.ConsumedCapacity)
			})
		})
	}
}
