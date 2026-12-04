package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// TestE2E_BatchGetItemBillsTheStoredItem pins that BatchGetItem bills each item by its stored
// size, whatever the ProjectionExpression (#282), as GetItem does (#245): a 20 KB item read
// with a projection of one small attribute is 5 read units, 2.5 eventually consistent.
func TestE2E_BatchGetItemBillsTheStoredItem(t *testing.T) {
	for _, consistent := range []bool{false, true} {
		for _, mode := range []dynamodbtypes.ReturnConsumedCapacity{
			dynamodbtypes.ReturnConsumedCapacityTotal, dynamodbtypes.ReturnConsumedCapacityIndexes,
		} {
			name := string(mode)
			if consistent {
				name += "/consistent"
			}

			t.Run(name, func(t *testing.T) {
				RunE2E(t, func(t *testing.T, client *dynamodb.Client) capacityDetail {
					t.Helper()
					ctx := context.Background()
					parityCreatePokemonTable(ctx, t, client)
					capacityBigItem(ctx, t, client, "big", 20000)

					out, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
						ReturnConsumedCapacity: mode,
						RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
							parityPokemonTable: {
								Keys:                     []map[string]dynamodbtypes.AttributeValue{capacityKey("big")},
								ProjectionExpression:     aws.String("#t"),
								ExpressionAttributeNames: map[string]string{"#t": "type"},
								ConsistentRead:           aws.Bool(consistent),
							},
						},
					})
					require.NoError(t, err)
					require.Len(t, out.ConsumedCapacity, 1)

					return detailCapacity(&out.ConsumedCapacity[0])
				})
			})
		}
	}
}

// TestE2E_TransactGetItemsBillsTheStoredItem pins that TransactGetItems bills each Get by the
// stored size, whatever the ProjectionExpression (#282), as GetItem does (#245) and doubled for
// the transaction: a 20 KB item read with a projection of one small attribute is 10 units.
func TestE2E_TransactGetItemsBillsTheStoredItem(t *testing.T) {
	for _, mode := range []dynamodbtypes.ReturnConsumedCapacity{
		dynamodbtypes.ReturnConsumedCapacityTotal, dynamodbtypes.ReturnConsumedCapacityIndexes,
	} {
		t.Run(string(mode), func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) capacityDetail {
				t.Helper()
				ctx := context.Background()
				parityCreatePokemonTable(ctx, t, client)
				capacityBigItem(ctx, t, client, "big", 20000)

				out, err := client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{
					ReturnConsumedCapacity: mode,
					TransactItems: []dynamodbtypes.TransactGetItem{{Get: &dynamodbtypes.Get{
						TableName:                aws.String(parityPokemonTable),
						Key:                      capacityKey("big"),
						ProjectionExpression:     aws.String("#t"),
						ExpressionAttributeNames: map[string]string{"#t": "type"},
					}}},
				})
				require.NoError(t, err)
				require.Len(t, out.ConsumedCapacity, 1)

				return detailCapacity(&out.ConsumedCapacity[0])
			})
		})
	}
}

// batchBillingUnits runs fn against a pay-per-request table keyed by id and returns the TOTAL
// capacity units of the single ConsumedCapacity entry it reports.
func batchBillingUnits(t *testing.T, client *dynamodb.Client, fn func(ctx context.Context) ([]dynamodbtypes.ConsumedCapacity, error)) float64 {
	t.Helper()
	ctx := context.Background()
	parityCreatePokemonTable(ctx, t, client)

	ccs, err := fn(ctx)
	require.NoError(t, err)
	require.Len(t, ccs, 1)

	return aws.ToFloat64(ccs[0].CapacityUnits)
}

func batchGetMissing(client *dynamodb.Client, consistent bool) func(ctx context.Context) ([]dynamodbtypes.ConsumedCapacity, error) {
	return func(ctx context.Context) ([]dynamodbtypes.ConsumedCapacity, error) {
		out, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
			ReturnConsumedCapacity: dynamodbtypes.ReturnConsumedCapacityTotal,
			RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				parityPokemonTable: {
					Keys:           []map[string]dynamodbtypes.AttributeValue{capacityKey("missing")},
					ConsistentRead: aws.Bool(consistent),
				},
			},
		})
		if err != nil {
			return nil, err
		}

		return out.ConsumedCapacity, nil
	}
}

// TestE2E_ConsumedCapacityBatchGetMissingItem pins an intentional divergence from DynamoDB
// Local (reported as awslabs/amazon-dynamodb-local-samples#7). A BatchGetItem of a key that is
// not stored is billed by minidyn as the docs bill a GetItem of one, the minimum read: 0.5
// units eventually consistent, 1 with ConsistentRead. DynamoDB Local bills 0.
func TestE2E_ConsumedCapacityBatchGetMissingItem(t *testing.T) {
	for _, consistent := range []bool{false, true} {
		name, wantMinidyn := "eventually-consistent", 0.5
		if consistent {
			name, wantMinidyn = "consistent", 1.0
		}

		t.Run(name, func(t *testing.T) {
			t.Run("minidyn", func(t *testing.T) {
				c := newTracedSDKClient(t, setupMinidynEndpoint(t), &traceRecorder{})
				require.Equal(t, wantMinidyn, batchBillingUnits(t, c, batchGetMissing(c, consistent)))
			})

			t.Run("dynamodb-local", func(t *testing.T) {
				c := newTracedSDKClient(t, setupDynamoDBLocalEndpoint(t), &traceRecorder{})
				require.Equal(t, 0.0, batchBillingUnits(t, c, batchGetMissing(c, consistent)))
			})
		})
	}
}

// TestE2E_ConsumedCapacityBatchDeleteMissingItem pins an intentional divergence from DynamoDB
// Local (awslabs/amazon-dynamodb-local-samples#7). A BatchWriteItem delete of a key that is not
// stored is billed 1 by minidyn, as the DeleteItem of it is billed by both engines. DynamoDB
// Local bills 2.
func TestE2E_ConsumedCapacityBatchDeleteMissingItem(t *testing.T) {
	del := func(client *dynamodb.Client) func(ctx context.Context) ([]dynamodbtypes.ConsumedCapacity, error) {
		return func(ctx context.Context) ([]dynamodbtypes.ConsumedCapacity, error) {
			out, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
				ReturnConsumedCapacity: dynamodbtypes.ReturnConsumedCapacityTotal,
				RequestItems: map[string][]dynamodbtypes.WriteRequest{
					parityPokemonTable: {{DeleteRequest: &dynamodbtypes.DeleteRequest{Key: capacityKey("missing")}}},
				},
			})
			if err != nil {
				return nil, err
			}

			return out.ConsumedCapacity, nil
		}
	}

	t.Run("minidyn", func(t *testing.T) {
		c := newTracedSDKClient(t, setupMinidynEndpoint(t), &traceRecorder{})
		require.Equal(t, 1.0, batchBillingUnits(t, c, del(c)))
	})

	t.Run("dynamodb-local", func(t *testing.T) {
		c := newTracedSDKClient(t, setupDynamoDBLocalEndpoint(t), &traceRecorder{})
		require.Equal(t, 2.0, batchBillingUnits(t, c, del(c)))
	})
}

// TestE2E_ConsumedCapacityTransactWriteTwoPuts pins an intentional divergence from DynamoDB
// Local 3.3.2 (awslabs/amazon-dynamodb-local-samples#31). A TransactWriteItems of two small puts
// is billed 4 by minidyn, two write units per item as the transactions guide says. DynamoDB
// Local bills 2 (2.6.1 billed 4).
func TestE2E_ConsumedCapacityTransactWriteTwoPuts(t *testing.T) {
	puts := func(client *dynamodb.Client) func(ctx context.Context) ([]dynamodbtypes.ConsumedCapacity, error) {
		return func(ctx context.Context) ([]dynamodbtypes.ConsumedCapacity, error) {
			put := func(id string) dynamodbtypes.TransactWriteItem {
				return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
					TableName: aws.String(parityPokemonTable),
					Item:      map[string]dynamodbtypes.AttributeValue{"id": capacityStrValue(id)},
				}}
			}

			out, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				ReturnConsumedCapacity: dynamodbtypes.ReturnConsumedCapacityTotal,
				TransactItems:          []dynamodbtypes.TransactWriteItem{put("a"), put("b")},
			})
			if err != nil {
				return nil, err
			}

			return out.ConsumedCapacity, nil
		}
	}

	t.Run("minidyn", func(t *testing.T) {
		c := newTracedSDKClient(t, setupMinidynEndpoint(t), &traceRecorder{})
		require.Equal(t, 4.0, batchBillingUnits(t, c, puts(c)))
	})

	t.Run("dynamodb-local", func(t *testing.T) {
		c := newTracedSDKClient(t, setupDynamoDBLocalEndpoint(t), &traceRecorder{})
		require.Equal(t, 2.0, batchBillingUnits(t, c, puts(c)))
	})
}
