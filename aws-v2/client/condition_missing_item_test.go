package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A condition sees an empty item when no item has the key: attribute_exists is false for any
// attribute, key attributes included, and attribute_not_exists is true. A ConditionCheck answers as
// the condition of a Put, Update or Delete, in a transaction and alone (#416).
func TestConditionOnMissingItem(t *testing.T) {
	ctx := context.Background()
	client := NewClient()

	require.NoError(t, AddTable(ctx, client, tableName, "id", "sk"))

	tbl := aws.String(tableName)
	n := 0
	key := func() map[string]dynamodbtypes.AttributeValue {
		n++

		return map[string]dynamodbtypes.AttributeValue{
			"id": &dynamodbtypes.AttributeValueMemberS{Value: "missing"},
			"sk": &dynamodbtypes.AttributeValueMemberS{Value: string(rune('a' + n))},
		}
	}
	values := map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberS{Value: "x"}}

	transact := func(item dynamodbtypes.TransactWriteItem) error {
		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			TransactItems: []dynamodbtypes.TransactWriteItem{item},
		})

		return err
	}

	ops := map[string]func(cond string) error{
		"TxCheck": func(cond string) error {
			return transact(dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName: tbl, Key: key(), ConditionExpression: aws.String(cond),
			}})
		},
		"TxPut": func(cond string) error {
			return transact(dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
				TableName: tbl, Item: key(), ConditionExpression: aws.String(cond),
			}})
		},
		"TxUpdate": func(cond string) error {
			return transact(dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
				TableName: tbl, Key: key(), UpdateExpression: aws.String("SET v = :v"),
				ConditionExpression: aws.String(cond), ExpressionAttributeValues: values,
			}})
		},
		"TxDelete": func(cond string) error {
			return transact(dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{
				TableName: tbl, Key: key(), ConditionExpression: aws.String(cond),
			}})
		},
		"PutItem": func(cond string) error {
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: tbl, Item: key(), ConditionExpression: aws.String(cond)})

			return err
		},
		"UpdateItem": func(cond string) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: tbl, Key: key(), UpdateExpression: aws.String("SET v = :v"),
				ConditionExpression: aws.String(cond), ExpressionAttributeValues: values,
			})

			return err
		},
		"DeleteItem": func(cond string) error {
			_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: tbl, Key: key(), ConditionExpression: aws.String(cond)})

			return err
		},
	}

	conditions := map[string]bool{ // condition => passes
		"attribute_exists(id)":      false,
		"attribute_exists(sk)":      false,
		"attribute_exists(oth)":     false,
		"attribute_not_exists(id)":  true,
		"attribute_not_exists(sk)":  true,
		"attribute_not_exists(oth)": true,
	}

	for name, run := range ops {
		for cond, passes := range conditions {
			t.Run(name+" "+cond, func(t *testing.T) {
				err := run(cond)
				if passes {
					require.NoError(t, err)

					return
				}

				require.Error(t, err)
				require.Contains(t, err.Error(), "ConditionalCheckFailed")
			})
		}
	}
}
