package e2e

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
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

// uweQueryIndex renders the items of an index whose hash key attr is val, in the order the index
// gives them, ";" apart, "-" for none.
func uweQueryIndex(ctx context.Context, t *testing.T, client *dynamodb.Client, table, index, attr, val string) string {
	t.Helper()

	out, err := client.Query(ctx, &dynamodb.QueryInput{
		TableName:                 aws.String(table),
		IndexName:                 aws.String(index),
		KeyConditionExpression:    aws.String("#k = :v"),
		ExpressionAttributeNames:  map[string]string{"#k": attr},
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": capacityStrValue(val)},
	})
	require.NoError(t, err)

	parts := make([]string, 0, len(out.Items))
	for _, item := range out.Items {
		parts = append(parts, uweItem(item))
	}

	if len(parts) == 0 {
		return "-"
	}

	return strings.Join(parts, ";")
}

// uweFailure renders an error as the engines compare it: the item a failed condition returns
// (ReturnValuesOnConditionCheckFailure) is part of it, for UpdateItem and for each reason of a
// canceled transaction.
func uweFailure(err error) string {
	var failed *dynamodbtypes.ConditionalCheckFailedException
	if errors.As(err, &failed) {
		return "ConditionalCheckFailed item=" + uweItem(failed.Item)
	}

	var canceled *dynamodbtypes.TransactionCanceledException
	if errors.As(err, &canceled) {
		parts := make([]string, 0, len(canceled.CancellationReasons))
		for _, reason := range canceled.CancellationReasons {
			parts = append(parts, aws.ToString(reason.Code)+" item="+uweItem(reason.Item))
		}

		return "TransactionCanceled [" + strings.Join(parts, "; ") + "]"
	}

	return fuzzErrString(err)
}

// The shapes of #438 the cases above do not reach (#449): the condition returning the item it
// failed on, a condition that uses names and values, and a table with indexes or a range key,
// where the no-op update must keep the item in them and bill what DynamoDB bills.
func TestE2E_UpdateWithoutUpdateExpressionShapes(t *testing.T) {
	key := map[string]dynamodbtypes.AttributeValue{"id": capacityStrValue("k1")}
	names := map[string]string{"#n": "name"}
	values := map[string]dynamodbtypes.AttributeValue{":v": capacityStrValue("x")}
	wrong := map[string]dynamodbtypes.AttributeValue{":v": capacityStrValue("other")}

	// run seeds the pokemon table (with its by-type index when indexed) and runs one call.
	run := func(indexed, seeded bool, call func(ctx context.Context, c *dynamodb.Client) string) func(t *testing.T, client *dynamodb.Client) string {
		return func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()

			ctx := context.Background()

			if indexed {
				parityCreatePokemonTableWithByTypeIndex(ctx, t, client)
			} else {
				parityCreatePokemonTable(ctx, t, client)
			}

			if seeded {
				parityCreatePokemon(ctx, t, client, parityPokemon{ID: "k1", Type: "grass", Name: "x"})
			}

			got := call(ctx, client) + " | " + uweItem(parityGetPokemon(ctx, t, client, "k1"))
			if indexed {
				got += " | by-type=" + uweQueryIndex(ctx, t, client, parityPokemonTable, parityByTypeIndexName, "type", "grass")
			}

			return got
		}
	}

	update := func(mod func(*dynamodb.UpdateItemInput)) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.UpdateItemInput{TableName: aws.String(parityPokemonTable), Key: key}
			mod(in)

			out, err := c.UpdateItem(ctx, in)
			if err != nil {
				return uweFailure(err)
			}

			return fmt.Sprintf("ok attributes=%s capacity=%+v breakdown=%+v",
				uweItem(out.Attributes), exactCapacity(out.ConsumedCapacity), snapshotBreakdown(out.ConsumedCapacity))
		}
	}

	transact := func(mod func(*dynamodbtypes.Update)) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			u := &dynamodbtypes.Update{TableName: aws.String(parityPokemonTable), Key: key}
			mod(u)

			_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				TransactItems: []dynamodbtypes.TransactWriteItem{{Update: u}},
			})

			return uweFailure(err)
		}
	}

	indexes := func(in *dynamodb.UpdateItemInput) {
		in.ReturnConsumedCapacity = dynamodbtypes.ReturnConsumedCapacityIndexes
		in.ReturnValues = dynamodbtypes.ReturnValueAllNew
	}
	failing := func(in *dynamodb.UpdateItemInput) {
		in.ConditionExpression = aws.String("attribute_not_exists(id)")
		in.ReturnValuesOnConditionCheckFailure = dynamodbtypes.ReturnValuesOnConditionCheckFailureAllOld
	}
	withNames := func(in *dynamodb.UpdateItemInput) {
		in.ConditionExpression = aws.String("#n = :v")
		in.ExpressionAttributeNames, in.ExpressionAttributeValues = names, values
		in.ReturnValues = dynamodbtypes.ReturnValueAllNew
	}
	withNamesFailing := func(in *dynamodb.UpdateItemInput) {
		withNames(in)
		in.ExpressionAttributeValues = wrong
		in.ReturnValuesOnConditionCheckFailure = dynamodbtypes.ReturnValuesOnConditionCheckFailureAllOld
	}

	tests := []struct {
		name    string
		indexed bool
		seeded  bool
		call    func(ctx context.Context, c *dynamodb.Client) string
	}{
		{"IndexedSeededConsumedCapacityIndexes", true, true, update(indexes)},
		{"IndexedMissingConsumedCapacityIndexes", true, false, update(indexes)},
		{"UpdateConditionFailsAllOldSeeded", false, true, update(failing)},
		{"UpdateConditionFailsAllOldMissing", false, false, update(func(in *dynamodb.UpdateItemInput) {
			failing(in)
			in.ConditionExpression = aws.String("attribute_exists(id)")
		})},
		{"TransactConditionFailsAllOldSeeded", false, true, transact(func(u *dynamodbtypes.Update) {
			u.ConditionExpression = aws.String("attribute_not_exists(id)")
			u.ReturnValuesOnConditionCheckFailure = dynamodbtypes.ReturnValuesOnConditionCheckFailureAllOld
		})},
		{"TransactConditionFailsNoneSeeded", false, true, transact(func(u *dynamodbtypes.Update) {
			u.ConditionExpression = aws.String("attribute_not_exists(id)")
		})},
		{"UpdateConditionWithNamesAndValuesSeeded", false, true, update(withNames)},
		{"UpdateConditionWithNamesAndValuesFailsSeeded", false, true, update(withNamesFailing)},
		{"UpdateConditionWithNamesAndValuesMissing", false, false, update(withNames)},
		{"TransactConditionWithNamesAndValuesSeeded", false, true, transact(func(u *dynamodbtypes.Update) {
			u.ConditionExpression = aws.String("#n = :v")
			u.ExpressionAttributeNames, u.ExpressionAttributeValues = names, values
		})},
		{"TransactConditionWithNamesAndValuesFailsSeeded", false, true, transact(func(u *dynamodbtypes.Update) {
			u.ConditionExpression = aws.String("#n = :v")
			u.ExpressionAttributeNames, u.ExpressionAttributeValues = names, wrong
			u.ReturnValuesOnConditionCheckFailure = dynamodbtypes.ReturnValuesOnConditionCheckFailureAllOld
		})},
		{"UpdateNamesWithoutConditionSeeded", false, true, update(func(in *dynamodb.UpdateItemInput) { in.ExpressionAttributeNames = names })},
		{"UpdateValuesWithoutConditionSeeded", false, true, update(func(in *dynamodb.UpdateItemInput) { in.ExpressionAttributeValues = values })},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, run(tt.indexed, tt.seeded, tt.call)) })
	}
}

// A table with a range key, and with a global and a local index: the key is both attributes, the
// stored item stays in the indexes, and the no-op update bills what DynamoDB bills (#449).
func TestE2E_UpdateWithoutUpdateExpressionCompositeKey(t *testing.T) {
	key := ekItem{"pk": ekS("a"), "sk": ekS("1")}
	seed := ekItem{"pk": ekS("a"), "sk": ekS("1"), "g": ekS("gv"), "gs": ekS("gsv"), "l": ekS("lv"), "other": ekS("o")}

	run := func(seeded bool, mod func(*dynamodb.UpdateItemInput)) func(t *testing.T, client *dynamodb.Client) string {
		return func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()

			ctx := context.Background()
			ekCreateTables(ctx, t, client)

			if seeded {
				_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(emptyKeyTable), Item: seed})
				require.NoError(t, err)
			}

			in := &dynamodb.UpdateItemInput{TableName: aws.String(emptyKeyTable), Key: key}
			mod(in)

			out, err := client.UpdateItem(ctx, in)

			got, getErr := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(emptyKeyTable), Key: key, ConsistentRead: aws.Bool(true)})
			require.NoError(t, getErr)

			// The stored item stays in the indexes it is in, and a key-only one is in none.
			stored := uweItem(got.Item) + " | by-g=" + uweQueryIndex(ctx, t, client, emptyKeyTable, "by-g", "g", "gv") +
				" | by-l=" + uweQueryIndex(ctx, t, client, emptyKeyTable, "by-l", "pk", "a")

			if err != nil {
				return uweFailure(err) + " | " + stored
			}

			return fmt.Sprintf("ok attributes=%s capacity=%+v breakdown=%+v | %s",
				uweItem(out.Attributes), exactCapacity(out.ConsumedCapacity), snapshotBreakdown(out.ConsumedCapacity), stored)
		}
	}

	allNew := func(in *dynamodb.UpdateItemInput) { in.ReturnValues = dynamodbtypes.ReturnValueAllNew }
	indexes := func(in *dynamodb.UpdateItemInput) {
		in.ReturnValues = dynamodbtypes.ReturnValueAllNew
		in.ReturnConsumedCapacity = dynamodbtypes.ReturnConsumedCapacityIndexes
	}
	failing := func(in *dynamodb.UpdateItemInput) {
		in.ConditionExpression = aws.String("attribute_not_exists(pk)")
		in.ReturnValuesOnConditionCheckFailure = dynamodbtypes.ReturnValuesOnConditionCheckFailureAllOld
	}

	tests := []struct {
		name   string
		seeded bool
		mod    func(*dynamodb.UpdateItemInput)
	}{
		{"MissingItemKeyOnly", false, func(*dynamodb.UpdateItemInput) {}},
		{"SeededItemKeyOnly", true, func(*dynamodb.UpdateItemInput) {}},
		{"MissingItemAllNew", false, allNew},
		{"SeededItemAllNew", true, allNew},
		{"MissingItemConsumedCapacityIndexes", false, indexes},
		{"SeededItemConsumedCapacityIndexes", true, indexes},
		{"SeededItemConditionFailsAllOld", true, failing},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, run(tt.seeded, tt.mod)) })
	}
}
