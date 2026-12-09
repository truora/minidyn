package e2e

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// An UpdateItem that sends a Key and no UpdateExpression is valid (#438): DynamoDB creates an item
// that holds only the key, or leaves the stored item as it is, honors ReturnValues and the
// condition, and bills the write. An UpdateExpression sent as "" is still an error.

// uweItem renders an item as its sorted attributes, "-" for none.
func uweItem(item map[string]dynamodbtypes.AttributeValue) string {
	if len(item) == 0 {
		return "-"
	}

	parts := make([]string, 0, len(item))
	for name, value := range item {
		parts = append(parts, name+"="+parityAttrValueString(value))
	}

	sort.Strings(parts)

	return strings.Join(parts, ",")
}

// uweUpdate runs an UpdateItem on the key k1 of the pokemon table, seeded or not, and reports
// what it answered and what the table holds afterwards.
func uweUpdate(seeded bool, mod func(*dynamodb.UpdateItemInput)) func(t *testing.T, client *dynamodb.Client) string {
	return func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		ctx := context.Background()

		parityCreatePokemonTable(ctx, t, client)

		if seeded {
			parityCreatePokemon(ctx, t, client, parityPokemon{ID: "k1", Type: "grass", Name: "x"})
		}

		in := &dynamodb.UpdateItemInput{
			TableName: aws.String(parityPokemonTable), Key: map[string]dynamodbtypes.AttributeValue{"id": capacityStrValue("k1")},
		}
		if mod != nil {
			mod(in)
		}

		out, err := client.UpdateItem(ctx, in)
		if err != nil {
			return fuzzErrString(err) + " | " + uweItem(parityGetPokemon(ctx, t, client, "k1"))
		}

		return fmt.Sprintf("ok attributes=%s capacity=%+v | %s",
			uweItem(out.Attributes), exactCapacity(out.ConsumedCapacity), uweItem(parityGetPokemon(ctx, t, client, "k1")))
	}
}

func TestE2E_UpdateItemWithoutUpdateExpression(t *testing.T) {
	returnValues := func(rv dynamodbtypes.ReturnValue) func(*dynamodb.UpdateItemInput) {
		return func(in *dynamodb.UpdateItemInput) { in.ReturnValues = rv }
	}
	condition := func(expr string, rv dynamodbtypes.ReturnValue) func(*dynamodb.UpdateItemInput) {
		return func(in *dynamodb.UpdateItemInput) {
			in.ConditionExpression = aws.String(expr)
			in.ReturnValues = rv
		}
	}
	capacityMode := func(in *dynamodb.UpdateItemInput) {
		in.ReturnConsumedCapacity = dynamodbtypes.ReturnConsumedCapacityTotal
		in.ReturnValues = dynamodbtypes.ReturnValueAllNew
	}
	emptyExpression := func(in *dynamodb.UpdateItemInput) { in.UpdateExpression = aws.String("") }

	tests := []struct {
		name   string
		seeded bool
		mod    func(*dynamodb.UpdateItemInput)
	}{
		{"MissingItemKeyOnly", false, nil},
		{"SeededItemKeyOnly", true, nil},
		{"MissingItemAllNew", false, returnValues(dynamodbtypes.ReturnValueAllNew)},
		{"SeededItemAllNew", true, returnValues(dynamodbtypes.ReturnValueAllNew)},
		{"MissingItemAllOld", false, returnValues(dynamodbtypes.ReturnValueAllOld)},
		{"SeededItemAllOld", true, returnValues(dynamodbtypes.ReturnValueAllOld)},
		{"MissingItemUpdatedNew", false, returnValues(dynamodbtypes.ReturnValueUpdatedNew)},
		{"SeededItemUpdatedNew", true, returnValues(dynamodbtypes.ReturnValueUpdatedNew)},
		{"MissingItemUpdatedOld", false, returnValues(dynamodbtypes.ReturnValueUpdatedOld)},
		{"SeededItemUpdatedOld", true, returnValues(dynamodbtypes.ReturnValueUpdatedOld)},
		{"MissingItemConditionAttributeNotExists", false, condition("attribute_not_exists(id)", "")},
		{"SeededItemConditionAttributeExistsAllNew", true, condition("attribute_exists(id)", dynamodbtypes.ReturnValueAllNew)},
		{"SeededItemConditionFails", true, condition("attribute_not_exists(id)", "")},
		{"MissingItemConditionFails", false, condition("attribute_exists(id)", "")},
		{"MissingItemConsumedCapacity", false, capacityMode},
		{"SeededItemConsumedCapacity", true, capacityMode},
		{"EmptyUpdateExpression", false, emptyExpression},
		{"EmptyUpdateExpressionSeeded", true, emptyExpression},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, uweUpdate(tt.seeded, tt.mod)) })
	}
}

// The Update of a TransactWriteItems without an UpdateExpression does the same: it creates the item
// with its key or leaves the stored one, and its condition is evaluated.
func TestE2E_TransactUpdateWithoutUpdateExpression(t *testing.T) {
	run := func(seeded bool, condition string) func(t *testing.T, client *dynamodb.Client) string {
		return func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()

			ctx := context.Background()

			parityCreatePokemonTable(ctx, t, client)

			if seeded {
				parityCreatePokemon(ctx, t, client, parityPokemon{ID: "k1", Type: "grass", Name: "x"})
			}

			update := &dynamodbtypes.Update{
				TableName: aws.String(parityPokemonTable), Key: map[string]dynamodbtypes.AttributeValue{"id": capacityStrValue("k1")},
			}
			if condition != "" {
				update.ConditionExpression = aws.String(condition)
			}

			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				TransactItems: []dynamodbtypes.TransactWriteItem{{Update: update}},
			})

			return fuzzErrString(err) + " | " + uweItem(parityGetPokemon(ctx, t, client, "k1"))
		}
	}

	tests := []struct {
		name      string
		seeded    bool
		condition string
	}{
		{"MissingItem", false, ""},
		{"SeededItem", true, ""},
		{"MissingItemConditionAttributeNotExists", false, "attribute_not_exists(id)"},
		{"SeededItemConditionAttributeExists", true, "attribute_exists(id)"},
		{"SeededItemConditionFails", true, "attribute_not_exists(id)"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, run(tt.seeded, tt.condition)) })
	}
}
