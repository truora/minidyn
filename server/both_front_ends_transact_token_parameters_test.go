package server

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// What a ClientRequestToken is bound to, as real DynamoDB answers it (#470, records
// TxnTokenTableARN, R2CapTokenReplayBilling, TxnTokenReplayCapacity, TxnTokenMismatchVsUnusedName).

const msgTokenMismatch = "IdempotentParameterMismatchException: " +
	"Specified idempotent token was used with different request parameters within the idempotency window"

func tokenWrite(ref, sk string, mode ddbtypes.ReturnConsumedCapacity) *dynamodb.TransactWriteItemsInput {
	return &dynamodb.TransactWriteItemsInput{
		ClientRequestToken: aws.String("tok"), ReturnConsumedCapacity: mode,
		TransactItems: []ddbtypes.TransactWriteItem{{Put: &ddbtypes.Put{TableName: aws.String(ref), Item: orderKey(sk)}}},
	}
}

func TestBothFrontEndsBindATokenAsRealDynamoDB(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			started := func(t *testing.T, ref string, mode ddbtypes.ReturnConsumedCapacity) dfFront {
				t.Helper()

				f := build()
				seedOrders(t, f)

				_, err := f.TransactWriteItems(bg, tokenWrite(ref, "order#9", mode))
				require.NoError(t, err)

				return f
			}

			t.Run("the name and the ARN are the same parameter", func(t *testing.T) {
				for _, refs := range [][2]string{{"orders", arnOfOrders}, {arnOfOrders, "orders"}} {
					f := started(t, refs[0], ddbtypes.ReturnConsumedCapacityTotal)

					out, err := f.TransactWriteItems(bg, tokenWrite(refs[1], "order#9", ddbtypes.ReturnConsumedCapacityTotal))
					require.NoError(t, err)
					require.Len(t, out.ConsumedCapacity, 1)
					require.Equal(t, "orders", aws.ToString(out.ConsumedCapacity[0].TableName))
					require.InDelta(t, 2.0, aws.ToFloat64(out.ConsumedCapacity[0].ReadCapacityUnits), 0)
				}
			})

			t.Run("another ReturnConsumedCapacity is a mismatch", func(t *testing.T) {
				f := started(t, "orders", "")

				_, err := f.TransactWriteItems(bg, tokenWrite("orders", "order#9", ddbtypes.ReturnConsumedCapacityTotal))
				require.ErrorContains(t, err, msgTokenMismatch)

				_, err = f.TransactWriteItems(bg, tokenWrite("orders", "order#9", ddbtypes.ReturnConsumedCapacityNone))
				require.NoError(t, err, "absent and NONE are the same")
			})

			t.Run("ReturnItemCollectionMetrics is not compared", func(t *testing.T) {
				f := started(t, "orders", "")

				in := tokenWrite("orders", "order#9", "")
				in.ReturnItemCollectionMetrics = ddbtypes.ReturnItemCollectionMetricsSize

				_, err := f.TransactWriteItems(bg, in)
				require.NoError(t, err)
			})

			t.Run("an unused name or value and a bad key come before the token", func(t *testing.T) {
				f := started(t, "orders", "")

				for want, mutate := range map[string]func(p *ddbtypes.Put){
					"unused in expressions: keys: {#n}": func(p *ddbtypes.Put) { p.ExpressionAttributeNames = map[string]string{"#n": "name"} },
					"unused in expressions: keys: {:v}": func(p *ddbtypes.Put) {
						p.ExpressionAttributeValues = map[string]ddbtypes.AttributeValue{":v": avS("x")}
					},
					"ExpressionAttributeNames contains invalid key": func(p *ddbtypes.Put) { p.ExpressionAttributeNames = map[string]string{"n": "name"} },
				} {
					in := tokenWrite("orders", "order#8", "")
					in.TransactItems[0].Put.ConditionExpression = aws.String("attribute_not_exists(sk)")
					mutate(in.TransactItems[0].Put)

					_, err := f.TransactWriteItems(bg, in)
					require.ErrorContains(t, err, want)
					require.ErrorContains(t, err, "ValidationException")
				}

				// any other problem of the expressions keeps its place, after the token
				in := tokenWrite("orders", "order#8", "")
				in.TransactItems[0].Put.ConditionExpression = aws.String("attribute_not_exists(")

				_, err := f.TransactWriteItems(bg, in)
				require.ErrorContains(t, err, msgTokenMismatch)
			})
		})
	}
}
