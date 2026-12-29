package server

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The table ARNs that real DynamoDB refuses without knowing who calls (#470, records
// R2TableARNRegionAccount and TxnTableARN): the partition, an empty region or account, and the ARN
// of an index or of a stream. minidyn has no region or account, so any of those stays accepted.

const arnFormatConstraint = "Valid ARN format is 'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', " +
	"where Resource name must have length less than or equal to 255, Resource name must have length greater than or equal to 3, " +
	"Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"

var refusedARNs = map[string]string{
	"arn:aws-cn:dynamodb:cn-north-1:123456789012:table/orders":                            "Invalid AWS partition",
	"arn:aws-us-gov:dynamodb:us-gov-west-1:123456789012:table/orders":                     "Invalid AWS partition",
	"arn:aws:dynamodb:us-east-1::table/orders":                                            "Invalid subscriber ID",
	"arn:aws:dynamodb::123456789012:table/orders":                                         arnFormatConstraint,
	"arn:aws:dynamodb:us-east-1:123456789012:table/orders/index/by-status":                arnFormatConstraint,
	"arn:aws:dynamodb:us-east-1:123456789012:table/orders/stream/2026-12-10T18:06:57.222": arnFormatConstraint,
}

func arnRefusal(ref, path, constraint string) string {
	return "ValidationException: 1 validation error detected: Value '" + ref + "' at '" + path + "' failed to satisfy constraint: " + constraint
}

func TestBothFrontEndsRefuseTableARNsAsRealDynamoDB(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			seedOrders(t, f)

			for ref, constraint := range refusedARNs {
				for op, call := range tableARNCalls() {
					require.ErrorContains(t, call(f, ref), arnRefusal(ref, "tableName", constraint), op)
				}

				key := orderKey("order#1")

				_, err := f.BatchGetItem(bg, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
					ref: {Keys: []map[string]ddbtypes.AttributeValue{key}},
				}})
				require.ErrorContains(t, err, arnRefusal(ref, "tableName", constraint))

				_, err = f.BatchWriteItem(bg, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{
					ref: {{DeleteRequest: &ddbtypes.DeleteRequest{Key: key}}},
				}})
				require.ErrorContains(t, err, arnRefusal(ref, "tableName", constraint))

				_, err = f.TransactGetItems(bg, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{
					{Get: &ddbtypes.Get{TableName: aws.String(ref), Key: key}},
				}})
				require.ErrorContains(t, err, arnRefusal(ref, "transactItems.1.member.get.tableName", constraint))

				for member, item := range transactWriteMembers(ref) {
					_, err = f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{
						TransactItems: []ddbtypes.TransactWriteItem{item},
					})
					require.ErrorContains(t, err, arnRefusal(ref, "transactItems.1.member."+member+".tableName", constraint))

					// the table comes before an invalid ReturnConsumedCapacity too (#463)
					_, err = f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{
						TransactItems: []ddbtypes.TransactWriteItem{item}, ReturnConsumedCapacity: "FOO",
					})
					require.ErrorContains(t, err, arnRefusal(ref, "transactItems.1.member."+member+".tableName", constraint))
				}
			}
		})
	}
}

// transactWriteMembers is one item of each kind on the table ref, by the name of its member.
func transactWriteMembers(ref string) map[string]ddbtypes.TransactWriteItem {
	table, key := aws.String(ref), orderKey("order#1")

	return map[string]ddbtypes.TransactWriteItem{
		"put": {Put: &ddbtypes.Put{TableName: table, Item: key}},
		"update": {Update: &ddbtypes.Update{
			TableName: table, Key: key, UpdateExpression: aws.String("REMOVE note"),
		}},
		"delete": {Delete: &ddbtypes.Delete{TableName: table, Key: key}},
		"conditionCheck": {ConditionCheck: &ddbtypes.ConditionCheck{
			TableName: table, Key: key, ConditionExpression: aws.String("attribute_exists(sk)"),
		}},
	}
}
