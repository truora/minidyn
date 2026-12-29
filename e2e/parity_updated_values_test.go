package e2e

import (
	"context"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// updatedValuesItem is the item the UPDATED_OLD / UPDATED_NEW cases start from.
func updatedValuesItem() map[string]dynamodbtypes.AttributeValue {
	item := fuzzNestedDeleteAddItem()
	item["n"] = fzN("1")
	item["s"] = fzS("a")
	item["ss"] = &dynamodbtypes.AttributeValueMemberSS{Value: []string{"x", "y", "w"}}
	item["ns"] = &dynamodbtypes.AttributeValueMemberNS{Value: []string{"1", "2"}}
	item["es"] = &dynamodbtypes.AttributeValueMemberSS{Value: []string{"x", "y"}}

	return item
}

type updatedValuesCase struct {
	expr   string
	upsert bool
}

// updatedValuesCases are update expressions run on updatedValuesItem (or on a missing item
// when upsert is set). Every expression writes each path once, so the cases never hit #164.
var updatedValuesCases = []updatedValuesCase{
	// Written attributes are returned even when the value does not change (#165).
	{expr: "SET #n = if_not_exists(#n, :one), #s = :str"},
	{expr: "SET #s = #s"},
	{expr: "SET #n = :one"},
	{expr: "SET #ss = :sxy"},
	// Untouched attributes, sets included, are never returned.
	{expr: "SET nickname = :str"},
	{expr: "SET #n = #n + :one"},
	// REMOVE, including a missing attribute.
	{expr: "REMOVE #s"},
	{expr: "REMOVE #nope"},
	{expr: "REMOVE #s, #n"},
	// ADD creating or growing an attribute.
	{expr: "ADD #new :one"},
	{expr: "ADD #n :one"},
	{expr: "ADD #new :sz"},
	{expr: "ADD #ss :sz"},
	{expr: "ADD #ss :sx"},
	// DELETE shrinking, emptying or missing a set.
	{expr: "DELETE #ss :sx"},
	{expr: "DELETE #ss :sz"},
	{expr: "DELETE #nope :sx"},
	{expr: "DELETE #ns :n1"},
	{expr: "DELETE es :sxy"},
	// Nested paths that do not exist: nothing is returned. See TestE2E_UpdatedValuesNestedDivergence for
	// those that do.
	{expr: "REMOVE #m.#nope"},
	{expr: "SET #l[9] = :str"},
	{expr: "REMOVE #l[9]"},
	// Upsert of a missing item.
	{expr: "SET #n = :one, #s = :str", upsert: true},
	{expr: "REMOVE #n", upsert: true},
	{expr: "ADD #n :one", upsert: true},
	{expr: "DELETE #ss :sx", upsert: true},
	{expr: "SET #m.#n = :one", upsert: true},
}

// updatedValuesRun runs every case with UPDATED_OLD and UPDATED_NEW and reports the returned
// attributes (sets sorted), or the normalized error.
func updatedValuesRun(cases []updatedValuesCase) func(t *testing.T, client *dynamodb.Client) any {
	return func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()

		return updatedValuesRunCases(t, client, cases)
	}
}

func updatedValuesRunCases(t *testing.T, client *dynamodb.Client, cases []updatedValuesCase) any {
	t.Helper()
	ctx := context.Background()

	fuzzSetup(ctx, t, client)

	var out []string

	for _, c := range cases {
		for _, rv := range []dynamodbtypes.ReturnValue{dynamodbtypes.ReturnValueUpdatedOld, dynamodbtypes.ReturnValueUpdatedNew} {
			_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(fuzzTable), Key: fuzzKey("a", "1")})
			require.NoError(t, err)

			if !c.upsert {
				_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(fuzzTable), Item: updatedValuesItem()})
				require.NoError(t, err)
			}

			in := fuzzNestedDeleteAddInput(c.expr)
			in.ReturnValues = rv

			res, err := client.UpdateItem(ctx, in)
			if err != nil {
				out = append(out, fmt.Sprintf("%s [%s] => %s", c.expr, rv, fuzzErrString(err)))

				continue
			}

			out = append(out, fmt.Sprintf("%s [%s] => %s", c.expr, rv,
				fuzzAttrJSON(&dynamodbtypes.AttributeValueMemberM{Value: parityNormalizeItemSets(res.Attributes)})))
		}
	}

	return out
}

// TestE2E_UpdatedValues pins UPDATED_OLD / UPDATED_NEW (#165): they return the attributes the
// update expression writes, whether or not the value changed.
func TestE2E_UpdatedValues(t *testing.T) {
	t.Run("WrittenAttributes", func(t *testing.T) {
		RunE2E(t, updatedValuesRun(updatedValuesCases))
	})

	// DynamoDB rejects a path written twice (#164).
	t.Run("PathWrittenTwice", func(t *testing.T) {
		RunE2E(t, updatedValuesRun([]updatedValuesCase{
			{expr: "SET #n = :one, #n = :one"},
			{expr: "SET #m.#n = :one, #m = :str"},
		}))
	})
}

// Intentional divergence (#465): for a write to a nested path, minidyn returns only the written paths,
// as real DynamoDB does (R2WriteUpdatedValues, ItemUpdatedValuesNested). DynamoDB Local returns the
// whole top-level attribute, when the path exists before (UPDATED_OLD) or after (UPDATED_NEW).
func TestE2E_UpdatedValuesNestedDivergence(t *testing.T) {
	ctx := context.Background()
	minidyn, local := newSDKClient(t, setupMinidynEndpoint(t)), newSDKClient(t, setupDynamoDBLocalEndpoint(t))

	const (
		none  = "{}"
		setXY = `*types.AttributeValueMemberSS{"Value":["x","y"]}`
		setY  = `*types.AttributeValueMemberSS{"Value":["y"]}`
		set12 = `*types.AttributeValueMemberNS{"Value":["1","2"]}`
	)

	attrs := func(item map[string]dynamodbtypes.AttributeValue) string {
		return fuzzAttrJSON(&dynamodbtypes.AttributeValueMemberM{Value: parityNormalizeItemSets(item)})
	}

	cases := []struct{ expr, wantOld, wantNew string }{
		{"SET #m.#n = :one", "{m:{n:N(1)}}", "{m:{n:N(1)}}"},
		{"SET #m.#n = #m.#n", "{m:{n:N(1)}}", "{m:{n:N(1)}}"},
		{"SET #m.#new = :str", none, "{m:{new:S(x)}}"},
		{"SET #m.#n = :one, #n = :one", "{m:{n:N(1)},n:N(1)}", "{m:{n:N(1)},n:N(1)}"},
		{"SET #m.#n = :one, #m.#s = :str", "{m:{n:N(1),s:S(a)}}", "{m:{n:N(1),s:S(x)}}"},
		{"REMOVE #m.#s", "{m:{s:S(a)}}", none},
		{"ADD #m.#n :one", "{m:{n:N(1)}}", "{m:{n:N(2)}}"},
		{"ADD #m.#new :one", none, "{m:{new:N(1)}}"},
		{"DELETE #m.#ss :sx", "{m:{ss:" + setXY + "}}", "{m:{ss:" + setY + "}}"},
		{"DELETE #m.#ss :sxy", "{m:{ss:" + setXY + "}}", none},
		{"SET #l[1] = :one", "{l:[N(1)]}", "{l:[N(1)]}"},
		{"SET #l[1] = :str", "{l:[N(1)]}", "{l:[S(x)]}"},
		{"SET #l[4] = :str", none, "{l:[S(x)]}"},
		// The elements come in list order, not in the order of the expression.
		{"SET #l[3] = :one, #l[1] = :str", "{l:[N(1),S(a)]}", "{l:[S(x),N(1)]}"},
		// A removal moves the next elements down, and the new value is the one now at the index.
		{"REMOVE #l[0]", "{l:[" + setXY + "]}", "{l:[N(1)]}"},
		{"REMOVE #l[0], #l[1]", "{l:[" + setXY + ",N(1)]}", "{l:[" + set12 + ",S(a)]}"},
		{"REMOVE #l[3]", "{l:[S(a)]}", none},
		{"REMOVE #l[2], #l[3]", "{l:[" + set12 + ",S(a)]}", none},
		{"ADD #l[1] :one", "{l:[N(1)]}", "{l:[N(2)]}"},
		{"DELETE #l[0] :sx", "{l:[" + setXY + "]}", "{l:[" + setY + "]}"},
	}

	// update runs expr on a fresh item. It returns the Attributes of the answer, and the item before
	// (UPDATED_OLD) or after (UPDATED_NEW) the update.
	update := func(client *dynamodb.Client, expr string, rv dynamodbtypes.ReturnValue) (got, item map[string]dynamodbtypes.AttributeValue) {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(fuzzTable), Item: updatedValuesItem()})
		require.NoError(t, err)

		in := fuzzNestedDeleteAddInput(expr)
		in.ReturnValues = rv

		out, err := client.UpdateItem(ctx, in)
		require.NoError(t, err, expr)

		if rv == dynamodbtypes.ReturnValueUpdatedOld {
			return out.Attributes, updatedValuesItem()
		}

		stored, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(fuzzTable), Key: fuzzKey("a", "1")})
		require.NoError(t, err)

		return out.Attributes, stored.Item
	}

	for _, client := range []*dynamodb.Client{minidyn, local} {
		fuzzSetup(ctx, t, client)
	}

	for _, tc := range cases {
		for rv, want := range map[dynamodbtypes.ReturnValue]string{
			dynamodbtypes.ReturnValueUpdatedOld: tc.wantOld, dynamodbtypes.ReturnValueUpdatedNew: tc.wantNew,
		} {
			sparse, _ := update(minidyn, tc.expr, rv)
			require.Equal(t, want, attrs(sparse), "minidyn %s [%s]", tc.expr, rv)

			// Local returns the same attributes, each one whole.
			got, item := update(local, tc.expr, rv)

			whole := map[string]dynamodbtypes.AttributeValue{}
			for name := range sparse {
				whole[name] = item[name]
			}

			require.Equal(t, attrs(whole), attrs(got), "Local %s [%s]", tc.expr, rv)
		}
	}
}

// TestE2E_UpdateAllOldMissingItem pins ALL_OLD on an UpdateItem that creates the item (#214):
// there was no old item, so DynamoDB returns no Attributes. An existing item returns all of
// its attributes as they were before the update.
func TestE2E_UpdateAllOldMissingItem(t *testing.T) {
	run := func(withItem bool, condition string) func(t *testing.T, client *dynamodb.Client) any {
		return func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()
			ctx := context.Background()

			fuzzSetup(ctx, t, client)

			if withItem {
				_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(fuzzTable), Item: updatedValuesItem()})
				require.NoError(t, err)
			}

			var out []string

			for _, rv := range []dynamodbtypes.ReturnValue{
				dynamodbtypes.ReturnValueAllOld,
				dynamodbtypes.ReturnValueAllNew,
			} {
				in := fuzzNestedDeleteAddInput("SET #s = :str")
				in.ReturnValues = rv

				if condition != "" {
					in.ConditionExpression = aws.String(condition)
				}

				res, err := client.UpdateItem(ctx, in)
				if err != nil {
					out = append(out, fmt.Sprintf("[%s] => %s", rv, fuzzErrString(err)))

					continue
				}

				out = append(out, fmt.Sprintf("[%s] => %s", rv,
					fuzzAttrJSON(&dynamodbtypes.AttributeValueMemberM{Value: parityNormalizeItemSets(res.Attributes)})))
			}

			return out
		}
	}

	t.Run("MissingItem", func(t *testing.T) { RunE2E(t, run(false, "")) })
	t.Run("MissingItemWithCondition", func(t *testing.T) {
		RunE2E(t, run(false, "attribute_not_exists(#s)"))
	})
	t.Run("ExistingItem", func(t *testing.T) { RunE2E(t, run(true, "")) })
}
