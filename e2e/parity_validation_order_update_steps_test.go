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
// update's own problems, and the unused names against the unused values. minidyn reports an invalid
// RVOCCF ahead of all of them, as real DynamoDB does (#463).
func TestE2E_ValidationOrderUpdateSteps(t *testing.T) { //nolint:gocognit // one table of independent parity cases
	ahead := map[string]enumAhead{
		"UpdateBadValueKeyRVOCCF":             {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: ExpressionAttributeValues contains invalid key: Syntax error; key: \"a\""},
		"UpdateTargetKeyRVOCCF":               {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure"))},
		"UpdateOverlapRVOCCF":                 {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Invalid UpdateExpression: Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [a], path two: [a]"},
		"UpdateParenthesesRVOCCF":             {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Invalid UpdateExpression: The expression has redundant parentheses;"},
		"UpdateOperandErrorRVOCCF":            {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Invalid UpdateExpression: Incorrect operand type for operator or function; operator or function: +, operand type: S"},
		"UpdateTwoClausesRVOCCF":              {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Invalid UpdateExpression: The \"SET\" section can only be used once in an update expression;"},
		"UpdateConditionSyntaxRVOCCF":         {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"= \""},
		"UpdateConditionNestedKeyRVOCCF":      {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: pk"},
		"UpdateConditionNestedKeyIndexRVOCCF": {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: pk"},
		"UpdateConditionNestedKeyNameRVOCCF":  {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: pk"},
	}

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

	// An AttributeUpdates (or another legacy parameter) next to names or values only, and to an
	// expression, is answered as Local does: the maps sent with no expression, then Local's own
	// error for a legacy parameter next to an expression. AttributeUpdates alone is still rejected
	// by minidyn (TestE2E_LegacyParametersAreRejectedOnlyInMinidyn).
	withAU := func(in *dynamodb.UpdateItemInput) {
		in.AttributeUpdates = map[string]dynamodbtypes.AttributeValueUpdate{"n": {Action: dynamodbtypes.AttributeActionPut, Value: ekS("x")}}
	}
	withExpected := func(in *dynamodb.UpdateItemInput) {
		in.Expected = map[string]dynamodbtypes.ExpectedAttributeValue{"n": {Exists: aws.Bool(false)}}
	}
	withAUAndExpected := func(in *dynamodb.UpdateItemInput) { withAU(in); withExpected(in) }

	tests := []struct {
		name string
		fn   func(ctx context.Context, c *dynamodb.Client) string
	}{
		{"UpdateAttributeUpdatesValuesNoExpression", update(okKey, "", nil, uy, withAU)},
		{"UpdateAttributeUpdatesNamesNoExpression", update(okKey, "", unusedName, nil, withAU)},
		{"UpdateAttributeUpdatesExpressionAndValues", update(okKey, "SET a = :v", nil, vx, withAU)},
		{"UpdateAttributeUpdatesExpressionWrongKey", update(noSK, "REMOVE a", nil, nil, withAU)},
		{"UpdateAttributeUpdatesExpressionBadReturnValues", update(okKey, "REMOVE a", nil, nil, func(in *dynamodb.UpdateItemInput) { withAU(in); withBadRV(in) })},
		{"UpdateAttributeUpdatesExpectedExpression", update(okKey, "REMOVE a", nil, nil, withAUAndExpected)},
		{"UpdateExpectedUpdateAndConditionExpressions", update(okKey, "REMOVE a", nil, nil, func(in *dynamodb.UpdateItemInput) {
			withExpected(in)
			in.ConditionExpression = aws.String("attribute_exists(pk)")
		})},
		{"UpdateAttributeUpdatesConditionExpression", update(okKey, "", nil, nil, func(in *dynamodb.UpdateItemInput) {
			withAU(in)
			in.ConditionExpression = aws.String("attribute_exists(pk)")
		})},
		{"UpdateConditionalOperatorExpression", update(okKey, "REMOVE a", nil, nil, func(in *dynamodb.UpdateItemInput) {
			in.ConditionalOperator = dynamodbtypes.ConditionalOperatorAnd
		})},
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
		t.Run(tt.name, func(t *testing.T) { runEnumOrder(t, ahead, tt.name, "", voRun(tt.fn)) })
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

	// The names or values map sent as {} comes after the table, ReturnValues, the legacy parameters
	// and the key (#243).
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

	emptyMapTests := []struct {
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

	for _, tt := range emptyMapTests {
		t.Run(tt.name, func(t *testing.T) { runEnumOrder(t, ahead, tt.name, "", voRun(tt.fn)) })
	}
}
