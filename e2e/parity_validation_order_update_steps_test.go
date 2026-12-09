package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// The steps of the order of UpdateItem (#243), one pair of problems at a time, that
// TestE2E_ValidationOrderCore does not pin: ReturnValues and the key against the maps sent with
// no expression and the keys of the placeholders, the keys against the numbers, the update's
// target on the table's key against the unused names and values and RVOCCF, RVOCCF against the
// update's own problems, and the unused names against the unused values.
func TestE2E_ValidationOrderUpdateSteps(t *testing.T) { //nolint:gocognit // one table of independent parity cases
	tbl := aws.String(emptyKeyTable)
	okKey := ekItem{"pk": ekS("a"), "sk": ekS("1")}
	noSK := ekItem{"pk": ekS("a")}
	badNumber := &dynamodbtypes.AttributeValueMemberN{Value: "abc"}
	rvoccf := dynamodbtypes.ReturnValuesOnConditionCheckFailure("BOGUS")
	unusedName := map[string]string{"#u": "u"}
	uy := ekItem{":u": ekS("y")}
	vx := ekItem{":v": ekS("x")}
	unusedV := ekItem{":v": ekS("x"), ":u": ekS("y")}

	update := func(key ekItem, expr string, names map[string]string, vals ekItem, mod func(*dynamodb.UpdateItemInput)) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.UpdateItemInput{TableName: tbl, Key: key, ExpressionAttributeNames: names, ExpressionAttributeValues: vals}
			if expr != "" {
				in.UpdateExpression = aws.String(expr)
			}

			if mod != nil {
				mod(in)
			}

			_, err := c.UpdateItem(ctx, in)

			return fuzzErrString(err)
		}
	}
	withRVOCCF := func(in *dynamodb.UpdateItemInput) { in.ReturnValuesOnConditionCheckFailure = rvoccf }
	withBadRV := func(in *dynamodb.UpdateItemInput) { in.ReturnValues = dynamodbtypes.ReturnValue("BOGUS") }

	tests := []struct {
		name string
		fn   func(ctx context.Context, c *dynamodb.Client) string
	}{
		{"UpdateBadReturnValuesValuesNoExpression", update(okKey, "", nil, uy, withBadRV)},
		{"UpdateBadReturnValuesNamesNoExpression", update(okKey, "", unusedName, nil, withBadRV)},
		{"UpdateMissingKeyValuesNoExpression", update(noSK, "", nil, uy, nil)},
		{"UpdateMissingKeyBadNameKey", update(noSK, "SET #a = :v", map[string]string{"a": "a"}, vx, nil)},
		{"UpdateMissingKeyBadValueKey", update(noSK, "SET n = :a", nil, ekItem{"a": ekS("x")}, nil)},
		{"UpdateMissingKeyBadNumber", update(noSK, "SET n = :v", nil, ekItem{":v": badNumber}, nil)},
		{"UpdateMissingKeyUnusedValue", update(noSK, "SET n = :v", nil, unusedV, nil)},
		{"UpdateMissingKeySyntaxError", update(noSK, "SET", nil, nil, nil)},
		{"UpdateBadValueKeyBadNumber", update(okKey, "SET n = :v", nil, ekItem{":v": badNumber, "a": ekS("x")}, nil)},
		{"UpdateBadNameKeyBadNumber", update(okKey, "SET n = :v", map[string]string{"a": "a"}, ekItem{":v": badNumber}, nil)},
		{"UpdateBadValueKeyUnusedName", update(okKey, "SET n = :v", unusedName, ekItem{":v": ekS("x"), "a": ekS("x")}, nil)},
		{"UpdateBadValueKeyRVOCCF", update(okKey, "SET n = :v", nil, ekItem{":v": ekS("x"), "a": ekS("x")}, withRVOCCF)},
		{"UpdateBadNameKeySyntaxError", update(okKey, "SET", map[string]string{"a": "a"}, nil, nil)},
		{"UpdateTargetKeyUnusedValue", update(okKey, "SET pk = :v", nil, unusedV, nil)},
		{"UpdateTargetKeyUnusedName", update(okKey, "SET pk = :v", unusedName, vx, nil)},
		{"UpdateTargetKeyRVOCCF", update(okKey, "SET pk = :v", nil, vx, withRVOCCF)},
		{"UpdateTargetKeySyntaxCondition", update(okKey, "SET pk = :v", nil, vx, func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("n = ") })},
		{"UpdateOverlapRVOCCF", update(okKey, "SET a = :v, a = :v", nil, vx, withRVOCCF)},
		{"UpdateParenthesesRVOCCF", update(okKey, "SET a = ((:v))", nil, vx, withRVOCCF)},
		{"UpdateOperandErrorRVOCCF", update(okKey, "SET a = :v + :v", nil, vx, withRVOCCF)},
		{"UpdateTwoClausesRVOCCF", update(okKey, "SET a = :v SET b = :v", nil, vx, withRVOCCF)},
		{"UpdateConditionSyntaxRVOCCF", update(okKey, "SET a = :v", nil, vx, func(in *dynamodb.UpdateItemInput) { withRVOCCF(in); in.ConditionExpression = aws.String("n = ") })},
		{"UpdateUnusedNameUnusedValue", update(okKey, "SET a = :v", unusedName, unusedV, nil)},
		{"UpdateUnusedValueBadReturnValues", update(okKey, "SET a = :v", nil, unusedV, withBadRV)},
		{"UpdateUnusedValueUndefinedConditionValue", update(okKey, "SET a = :v", nil, unusedV, func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("n = :x") })},
		{"UpdateUnusedValueUsedByCondition", update(okKey, "SET a = :v", nil, unusedV, func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("n = :u") })},
		// a nested key path of the condition comes before RVOCCF, which comes before a target on the key
		{"UpdateConditionNestedKeyRVOCCF", update(okKey, "SET a = :v", nil, vx, func(in *dynamodb.UpdateItemInput) { withRVOCCF(in); in.ConditionExpression = aws.String("pk.x = :v") })},
		{"UpdateConditionNestedKeyIndexRVOCCF", update(okKey, "SET a = :v", nil, vx, func(in *dynamodb.UpdateItemInput) { withRVOCCF(in); in.ConditionExpression = aws.String("pk[0] = :v") })},
		{"UpdateConditionNestedKeyNameRVOCCF", update(okKey, "SET a = :v", map[string]string{"#p": "pk"}, vx, func(in *dynamodb.UpdateItemInput) {
			withRVOCCF(in)
			in.ConditionExpression = aws.String("attribute_exists(#p.x)")
		})},
		{"UpdateConditionNestedKeyUnusedValue", update(okKey, "SET a = :v", nil, unusedV, func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("pk.x = :v") })},
		{"UpdateUnusedSubstringValue", update(okKey, "SET a = :vv", nil, ekItem{":v": ekS("x"), ":vv": ekS("y")}, nil)},
		{"UpdateUnusedSubstringName", update(okKey, "SET #aa = :v", map[string]string{"#a": "a", "#aa": "b"}, vx, nil)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, voRun(tt.fn)) })
	}

	// A transaction's Update item reports a placeholder that only appears inside a longer one.
	t.Run("TransactUpdateUnusedSubstringValue", func(t *testing.T) {
		RunE2E(t, voRun(func(ctx context.Context, c *dynamodb.Client) string {
			_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				Update: &dynamodbtypes.Update{
					TableName: tbl, Key: okKey, UpdateExpression: aws.String("SET a = :vv"),
					ExpressionAttributeValues: ekItem{":v": ekS("x"), ":vv": ekS("y")},
				},
			}}})

			return fuzzErrString(err)
		}))
	})

	t.Run("TransactUpdateUnusedSubstringName", func(t *testing.T) {
		RunE2E(t, voRun(func(ctx context.Context, c *dynamodb.Client) string {
			_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				Update: &dynamodbtypes.Update{
					TableName: tbl, Key: okKey, UpdateExpression: aws.String("SET #aa = :v"),
					ExpressionAttributeNames:  map[string]string{"#a": "a", "#aa": "b"},
					ExpressionAttributeValues: vx,
				},
			}}})

			return fuzzErrString(err)
		}))
	})

	// The names or values map sent as {} is still checked by the front ends, ahead of the table and
	// of the other checks (known issue of #243, PR 3): Local looks at the table, ReturnValues, the
	// legacy parameters and the key first.
	emptyMaps := func(table *string, key ekItem, mod func(*dynamodb.UpdateItemInput)) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.UpdateItemInput{
				TableName: table, Key: key, UpdateExpression: aws.String("SET a = :v"),
				ExpressionAttributeNames: map[string]string{}, ExpressionAttributeValues: vx,
			}
			if mod != nil {
				mod(in)
			}

			_, err := c.UpdateItem(ctx, in)

			return fuzzErrString(err)
		}
	}
	emptyValues := func(table *string, key ekItem, mod func(*dynamodb.UpdateItemInput)) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.UpdateItemInput{
				TableName: table, Key: key, UpdateExpression: aws.String("REMOVE a"),
				ExpressionAttributeValues: ekItem{},
			}
			if mod != nil {
				mod(in)
			}

			_, err := c.UpdateItem(ctx, in)

			return fuzzErrString(err)
		}
	}
	missing := aws.String("no-such-table")
	legacy := func(in *dynamodb.UpdateItemInput) {
		in.Expected = map[string]dynamodbtypes.ExpectedAttributeValue{"n": {Exists: aws.Bool(false)}}
	}

	known := []struct {
		name string
		fn   func(ctx context.Context, c *dynamodb.Client) string
	}{
		{"UpdateEmptyNamesMissingTable", emptyMaps(missing, okKey, nil)},
		{"UpdateEmptyNamesBadReturnValues", emptyMaps(tbl, okKey, withBadRV)},
		{"UpdateEmptyNamesWrongKey", emptyMaps(tbl, noSK, nil)},
		{"UpdateEmptyNamesLegacyExpected", emptyMaps(tbl, okKey, legacy)},
		{"UpdateEmptyValuesMissingTable", emptyValues(missing, okKey, nil)},
		{"UpdateEmptyValuesBadReturnValues", emptyValues(tbl, okKey, withBadRV)},
		{"UpdateEmptyValuesWrongKey", emptyValues(tbl, noSK, nil)},
		{"UpdateEmptyValuesLegacyExpected", emptyValues(tbl, okKey, legacy)},
	}

	for _, tt := range known {
		t.Run(tt.name, func(t *testing.T) { RunE2EKnown(t, "#243", voRun(tt.fn)) })
	}
}
