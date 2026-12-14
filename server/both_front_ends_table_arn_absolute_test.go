package server

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The AWS API reference says of every TableName that "You can also provide the Amazon Resource Name
// (ARN) of the table in this parameter". Each front end resolves the ARN of the table before it
// calls the engine; these cases call each single-table operation with the ARN and assert what the
// same call by name gives, on both front ends, with absolute values.

// arnOfOrders is the ARN of the table orders: the region and the account are not checked.
const arnOfOrders = "arn:aws:dynamodb:us-east-1:123456789012:table/orders"

func orderItem(sk, status string) map[string]ddbtypes.AttributeValue {
	return map[string]ddbtypes.AttributeValue{"customer": avS("alice"), "sk": avS(sk), "status": avS(status)}
}

// tableARNCalls are the eight single-table operations, each called with the table named by ref.
func tableARNCalls() map[string]func(f dfFront, ref string) error {
	table := aws.String

	return map[string]func(f dfFront, ref string) error{
		"PutItem": func(f dfFront, ref string) error {
			_, err := f.PutItem(bg, &dynamodb.PutItemInput{TableName: table(ref), Item: orderItem("order#9", "new")})

			return err
		},
		"GetItem": func(f dfFront, ref string) error {
			_, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: table(ref), Key: orderKey("order#1")})

			return err
		},
		"DeleteItem": func(f dfFront, ref string) error {
			_, err := f.DeleteItem(bg, &dynamodb.DeleteItemInput{TableName: table(ref), Key: orderKey("order#4")})

			return err
		},
		"UpdateItem": func(f dfFront, ref string) error {
			_, err := f.UpdateItem(bg, &dynamodb.UpdateItemInput{
				TableName: table(ref), Key: orderKey("order#2"), UpdateExpression: aws.String("SET #s = :s"),
				ExpressionAttributeNames:  map[string]string{"#s": "status"},
				ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":s": avS("done")},
			})

			return err
		},
		"Query": func(f dfFront, ref string) error {
			_, err := f.Query(bg, &dynamodb.QueryInput{
				TableName: table(ref), KeyConditionExpression: aws.String("customer = :c"),
				ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":c": avS("alice")},
			})

			return err
		},
		"Scan": func(f dfFront, ref string) error {
			_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: table(ref)})

			return err
		},
		"DescribeTable": func(f dfFront, ref string) error {
			_, err := f.DescribeTable(bg, &dynamodb.DescribeTableInput{TableName: table(ref)})

			return err
		},
		"DeleteTable": func(f dfFront, ref string) error {
			_, err := f.DeleteTable(bg, &dynamodb.DeleteTableInput{TableName: table(ref)})

			return err
		},
	}
}

func TestBothFrontEndsTakeATableARNAsATableNameWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			arn := aws.String(arnOfOrders)

			t.Run("PutItem writes the item the name finds", func(t *testing.T) {
				f := build()
				seedOrders(t, f)

				_, err := f.PutItem(bg, &dynamodb.PutItemInput{TableName: arn, Item: orderItem("order#9", "new")})
				require.NoError(t, err)

				got, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: aws.String("orders"), Key: orderKey("order#9")})
				require.NoError(t, err)
				require.Equal(t, orderItem("order#9", "new"), got.Item)
			})

			t.Run("GetItem reads the item", func(t *testing.T) {
				f := build()
				seedOrders(t, f)

				got, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: arn, Key: orderKey("order#1")})
				require.NoError(t, err)
				require.Equal(t, orderItem("order#1", "shipped"), got.Item)
			})

			t.Run("DeleteItem deletes the item the name found", func(t *testing.T) {
				f := build()
				seedOrders(t, f)

				out, err := f.DeleteItem(bg, &dynamodb.DeleteItemInput{
					TableName: arn, Key: orderKey("order#4"), ReturnValues: ddbtypes.ReturnValueAllOld,
				})
				require.NoError(t, err)
				require.Equal(t, orderItem("order#4", "pending"), out.Attributes)

				got, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: aws.String("orders"), Key: orderKey("order#4")})
				require.NoError(t, err)
				require.Empty(t, got.Item)
			})

			t.Run("UpdateItem updates the item", func(t *testing.T) {
				f := build()
				seedOrders(t, f)

				out, err := f.UpdateItem(bg, &dynamodb.UpdateItemInput{
					TableName: arn, Key: orderKey("order#2"), UpdateExpression: aws.String("SET #s = :s"),
					ExpressionAttributeNames:  map[string]string{"#s": "status"},
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":s": avS("done")},
					ReturnValues:              ddbtypes.ReturnValueAllNew,
				})
				require.NoError(t, err)
				require.Equal(t, orderItem("order#2", "done"), out.Attributes)
			})

			t.Run("Query reads the partition", func(t *testing.T) {
				f := build()
				seedOrders(t, f)

				out, err := f.Query(bg, &dynamodb.QueryInput{
					TableName: arn, KeyConditionExpression: aws.String("customer = :c AND sk = :sk"),
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":c": avS("alice"), ":sk": avS("order#3")},
				})
				require.NoError(t, err)
				require.Equal(t, []map[string]ddbtypes.AttributeValue{orderItem("order#3", "shipped")}, out.Items)
				require.Equal(t, int32(1), out.Count)
			})

			t.Run("Scan reads the table", func(t *testing.T) {
				f := build()
				seedOrders(t, f)

				out, err := f.Scan(bg, &dynamodb.ScanInput{TableName: arn})
				require.NoError(t, err)
				require.Equal(t, int32(4), out.Count)
				require.ElementsMatch(t, []map[string]ddbtypes.AttributeValue{
					orderItem("order#1", "shipped"), orderItem("order#2", "pending"),
					orderItem("order#3", "shipped"), orderItem("order#4", "pending"),
				}, out.Items)
			})

			t.Run("DescribeTable describes the table by its name", func(t *testing.T) {
				f := build()
				seedOrders(t, f)

				out, err := f.DescribeTable(bg, &dynamodb.DescribeTableInput{TableName: arn})
				require.NoError(t, err)
				require.Equal(t, "orders", aws.ToString(out.Table.TableName))
				require.Equal(t, ddbtypes.TableStatusActive, out.Table.TableStatus)
			})

			t.Run("DeleteTable deletes the table the name found", func(t *testing.T) {
				f := build()
				seedOrders(t, f)

				out, err := f.DeleteTable(bg, &dynamodb.DeleteTableInput{TableName: arn})
				require.NoError(t, err)
				require.Equal(t, "orders", aws.ToString(out.TableDescription.TableName))

				_, err = f.DescribeTable(bg, &dynamodb.DescribeTableInput{TableName: aws.String("orders")})
				require.ErrorContains(t, err, "ResourceNotFoundException")
			})

			t.Run("a failure armed for the table hits every operation by its ARN", func(t *testing.T) {
				for op, call := range tableARNCalls() {
					t.Run(op, func(t *testing.T) {
						f := build()
						seedOrders(t, f)
						f.tableFailure("orders", "", true)

						require.ErrorContains(t, call(f, arnOfOrders), "emulated error")
					})
				}
			})
		})
	}
}

func orderKey(sk string) map[string]ddbtypes.AttributeValue {
	return map[string]ddbtypes.AttributeValue{"customer": avS("alice"), "sk": avS(sk)}
}
