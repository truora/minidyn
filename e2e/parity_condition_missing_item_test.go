package e2e

import (
	"context"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// A condition is evaluated against the item that has the key of the request. When there is no such
// item the condition sees an empty item: attribute_exists(<any attribute>) is false, key attributes
// included, and attribute_not_exists(<any attribute>) is true. The answer is the same in a
// TransactWriteItems ConditionCheck, in the condition of its Put, Update and Delete, and in the
// ConditionExpression of PutItem, UpdateItem and DeleteItem (#416).
func TestE2E_ConditionOnMissingItem(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		ctx := context.Background()
		ekCreateTables(ctx, t, client)

		n := 0

		return conditionOnMissingItem(ctx, t, client, emptyKeyTable, func() ekItem {
			n++

			return ekItem{"pk": ekS("missing"), "sk": ekS(strconv.Itoa(n))}
		}, []string{
			"attribute_exists(pk)",
			"attribute_exists(sk)",
			"attribute_not_exists(pk)",
			"attribute_not_exists(sk)",
			"attribute_exists(oth)",
			"attribute_not_exists(oth)",
		})
	})
}

// A table with a hash key only answers the same, with other items stored.
func TestE2E_ConditionOnMissingItem_HashKeyOnly(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		ctx := context.Background()
		parityCreatePokemonTable(ctx, t, client)
		parityCreatePokemon(ctx, t, client, parityPokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})

		n := 0

		return conditionOnMissingItem(ctx, t, client, parityPokemonTable, func() ekItem {
			n++

			return ekItem{"id": ekS("missing" + strconv.Itoa(n))}
		}, []string{
			"attribute_exists(id)",
			"attribute_not_exists(id)",
			"attribute_exists(oth)",
			"attribute_not_exists(oth)",
		})
	})
}

func conditionOnMissingItem(ctx context.Context, t *testing.T, client *dynamodb.Client, table string, fresh func() ekItem, conditions []string) []string {
	t.Helper()

	tbl := aws.String(table)

	type op struct {
		name string
		run  func(cond string) error
	}

	ops := []op{
		{"TxCheck", func(cond string) error {
			return transactOne(ctx, client, dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName: tbl, Key: fresh(), ConditionExpression: aws.String(cond),
			}})
		}},
		{"TxPut", func(cond string) error {
			return transactOne(ctx, client, dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
				TableName: tbl, Item: fresh(), ConditionExpression: aws.String(cond),
			}})
		}},
		{"TxUpdate", func(cond string) error {
			return transactOne(ctx, client, dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
				TableName: tbl, Key: fresh(), UpdateExpression: aws.String("SET v = :v"),
				ConditionExpression:       aws.String(cond),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": ekS("x")},
			}})
		}},
		{"TxDelete", func(cond string) error {
			return transactOne(ctx, client, dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{
				TableName: tbl, Key: fresh(), ConditionExpression: aws.String(cond),
			}})
		}},
		{"PutItem", func(cond string) error {
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: tbl, Item: fresh(), ConditionExpression: aws.String(cond),
			})

			return err
		}},
		{"UpdateItem", func(cond string) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: tbl, Key: fresh(), UpdateExpression: aws.String("SET v = :v"),
				ConditionExpression:       aws.String(cond),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": ekS("x")},
			})

			return err
		}},
		{"DeleteItem", func(cond string) error {
			_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: tbl, Key: fresh(), ConditionExpression: aws.String(cond),
			})

			return err
		}},
	}

	out := make([]string, 0, len(ops)*len(conditions))

	for _, o := range ops {
		for _, cond := range conditions {
			out = append(out, o.name+" "+cond+" => "+cancellationString(o.run(cond)))
		}
	}

	if testing.Verbose() {
		for _, l := range out {
			t.Log(l)
		}
	}

	return out
}

func transactOne(ctx context.Context, client *dynamodb.Client, item dynamodbtypes.TransactWriteItem) error {
	_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []dynamodbtypes.TransactWriteItem{item},
	})

	return err
}
