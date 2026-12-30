package e2e

import (
	"context"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The order DynamoDB runs the checks of a request in (empty and mistyped key values, the
// bounds of a BETWEEN, the placeholders of the expressions), and a write an index rejects
// leaving nothing behind. They use the tables of parity_empty_key_values_test.go, plus
// "ekn" with pk S / sk N.

func voN(v string) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberN{Value: v}
}

func voRun(fn func(ctx context.Context, c *dynamodb.Client) string) func(t *testing.T, client *dynamodb.Client) string {
	return func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()
		ctx := context.Background()

		ekCreateTables(ctx, t, client)

		_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
			TableName:   aws.String("ekn"),
			BillingMode: dynamodbtypes.BillingModePayPerRequest,
			KeySchema: []dynamodbtypes.KeySchemaElement{
				ekKey("pk", dynamodbtypes.KeyTypeHash), ekKey("sk", dynamodbtypes.KeyTypeRange),
			},
			AttributeDefinitions: []dynamodbtypes.AttributeDefinition{
				ekAttr("pk", dynamodbtypes.ScalarAttributeTypeS), ekAttr("sk", dynamodbtypes.ScalarAttributeTypeN),
			},
		})
		require.NoError(t, err)

		return fn(ctx, client)
	}
}

// voState reads the stored item and what the by-g index holds for g1, to see a rejected
// write left both as they were.
func voState(ctx context.Context, c *dynamodb.Client) string {
	got, err := c.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(emptyKeyTable), Key: ekItem{"pk": ekS("a"), "sk": ekS("1")}, ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return "get: " + fuzzErrString(err)
	}

	q, err := c.Query(ctx, &dynamodb.QueryInput{
		TableName: aws.String(emptyKeyTable), IndexName: aws.String("by-g"),
		KeyConditionExpression: aws.String("g = :g"), ExpressionAttributeValues: ekItem{":g": ekS("g1")},
	})
	if err != nil {
		return "query: " + fuzzErrString(err)
	}

	return fmt.Sprintf("g=%s n=%s index items=%d", parityAttrValueString(got.Item["g"]), parityAttrValueString(got.Item["n"]), len(q.Items))
}

func TestE2E_ValidationOrder_Writes(t *testing.T) {
	ahead := map[string]enumAhead{
		"UpdateInvalidRVOCCFUndefinedValue":     {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :x"},
		"UpdateInvalidRVOCCFUnusedValue":        {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Value provided in ExpressionAttributeValues unused in expressions: keys: {:unused}"},
		"UpdateInvalidRVOCCFUndeclaredName":     {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Invalid UpdateExpression: An expression attribute name used in the document path is not defined; attribute name: #n"},
		"UpdateInvalidRVOCCFSyntaxError":        {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"SET\""},
		"UpdateEmptyKeyInvalidRVOCCF":           {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: sk"},
		"UpdateMissingRangeKeyInvalidRVOCCF":    {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: The number of conditions on the keys is invalid"},
		"UpdateValidKeyInvalidRVOCCF":           {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure"))},
		"UpdateInvalidReturnValuesUnknownTable": {enumBare("Return values set to invalid value"), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
	}

	tbl := aws.String(emptyKeyTable)
	e := ekS("")
	okKey := ekItem{"pk": ekS("a"), "sk": ekS("1")}
	emptySK := ekItem{"pk": ekS("a"), "sk": e}
	noSK := ekItem{"pk": ekS("a")}

	put := func(table string, in ekItem, mod func(*dynamodb.PutItemInput)) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			p := &dynamodb.PutItemInput{TableName: aws.String(table), Item: in}
			if mod != nil {
				mod(p)
			}

			_, err := c.PutItem(ctx, p)

			return fuzzErrString(err)
		}
	}
	update := func(key ekItem, expr string, vals ekItem, mod func(*dynamodb.UpdateItemInput)) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			u := &dynamodb.UpdateItemInput{TableName: tbl, Key: key, UpdateExpression: aws.String(expr), ExpressionAttributeValues: vals}
			if mod != nil {
				mod(u)
			}

			_, err := c.UpdateItem(ctx, u)

			return fuzzErrString(err)
		}
	}
	del := func(key ekItem, mod func(*dynamodb.DeleteItemInput)) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			d := &dynamodb.DeleteItemInput{TableName: tbl, Key: key}
			if mod != nil {
				mod(d)
			}

			_, err := c.DeleteItem(ctx, d)

			return fuzzErrString(err)
		}
	}
	vx := ekItem{":v": ekS("x")}
	rvoccf := dynamodbtypes.ReturnValuesOnConditionCheckFailure("BOGUS")
	unknownTableUpdate := func(mod func(*dynamodb.UpdateItemInput)) func(ctx context.Context, c *dynamodb.Client) string {
		return update(okKey, "SET n = :v", vx, func(u *dynamodb.UpdateItemInput) {
			u.TableName = aws.String("no-such-table")
			mod(u)
		})
	}
	badRV := func(u *dynamodb.UpdateItemInput) { u.ReturnValues = dynamodbtypes.ReturnValue("BOGUS") }
	badRVAndRVOCCF := func(u *dynamodb.UpdateItemInput) {
		u.ReturnValues = dynamodbtypes.ReturnValue("BOGUS")
		u.ReturnValuesOnConditionCheckFailure = rvoccf
	}

	tests := []struct {
		name string
		fn   func(ctx context.Context, c *dynamodb.Client) string
	}{
		// UpdateItem: ReturnValues, the key, the placeholders, then RVOCCF, as Local does (#243):
		// the cases with an invalid RVOCCF together with a placeholder problem are the
		// UpdateInvalidRVOCCF* ones below.
		{"UpdateInvalidRVOCCFUndefinedValue", update(okKey, "SET n = :x", nil, func(u *dynamodb.UpdateItemInput) { u.ReturnValuesOnConditionCheckFailure = rvoccf })},
		{"UpdateInvalidRVOCCFUnusedValue", update(okKey, "SET n = :v", ekItem{":v": ekS("x"), ":unused": ekS("y")}, func(u *dynamodb.UpdateItemInput) { u.ReturnValuesOnConditionCheckFailure = rvoccf })},
		{"UpdateInvalidRVOCCFUndeclaredName", update(okKey, "SET #n = :v", vx, func(u *dynamodb.UpdateItemInput) { u.ReturnValuesOnConditionCheckFailure = rvoccf })},
		{"UpdateInvalidRVOCCFSyntaxError", update(okKey, "SET", nil, func(u *dynamodb.UpdateItemInput) { u.ReturnValuesOnConditionCheckFailure = rvoccf })},
		{"UpdateEmptyKeyUndefinedValue", update(emptySK, "SET n = :v", nil, nil)},
		{"UpdateEmptyKeyUndeclaredName", update(emptySK, "SET #n = :v", vx, nil)},
		{"UpdateEmptyKeySyntaxError", update(emptySK, "SET", nil, nil)},
		{"UpdateEmptyKeyUnusedValue", update(emptySK, "SET n = :v", ekItem{":v": ekS("x"), ":unused": ekS("y")}, nil)},
		{"UpdateEmptyKeyInvalidRVOCCF", update(emptySK, "SET n = :v", vx, func(u *dynamodb.UpdateItemInput) { u.ReturnValuesOnConditionCheckFailure = rvoccf })},
		{"UpdateMissingRangeKeyUndefinedValue", update(noSK, "SET n = :v", nil, nil)},
		{"UpdateMissingRangeKeyInvalidRVOCCF", update(noSK, "SET n = :v", vx, func(u *dynamodb.UpdateItemInput) { u.ReturnValuesOnConditionCheckFailure = rvoccf })},
		{"UpdateEmptyKeyTargetsKeyAndUndefinedValue", update(emptySK, "SET pk = :v", nil, nil)},
		{"UpdateValidKeyInvalidRVOCCF", update(okKey, "SET n = :v", vx, func(u *dynamodb.UpdateItemInput) { u.ReturnValuesOnConditionCheckFailure = rvoccf })},
		{"UpdateValidKeyInvalidReturnValues", update(okKey, "SET n = :v", vx, badRV)},
		{"UpdateEmptyKeyInvalidReturnValues", update(emptySK, "SET n = :v", vx, badRV)},
		{"UpdateMissingRangeKeyInvalidReturnValues", update(noSK, "SET n = :v", vx, badRV)},
		{"UpdateInvalidReturnValuesUndefinedValue", update(okKey, "SET n = :v", nil, badRV)},
		{"UpdateInvalidReturnValuesUndeclaredName", update(okKey, "SET #n = :v", vx, badRV)},
		{"UpdateInvalidReturnValuesSyntaxError", update(okKey, "SET", nil, badRV)},
		{"UpdateInvalidReturnValuesInvalidRVOCCF", update(okKey, "SET n = :v", vx, badRVAndRVOCCF)},
		{"UpdateInvalidReturnValuesEmptyKeyInvalidRVOCCF", update(emptySK, "SET n = :v", vx, badRVAndRVOCCF)},
		{"UpdateLowercaseReturnValues", update(okKey, "SET n = :v", vx, func(u *dynamodb.UpdateItemInput) { u.ReturnValues = dynamodbtypes.ReturnValue("all_new") })},
		{"UpdateInvalidReturnValuesUnusedValue", update(okKey, "SET n = :v", ekItem{":v": ekS("x"), ":unused": ekS("y")}, badRV)},
		{"UpdateInvalidReturnValuesUnknownTable", unknownTableUpdate(badRV)},
		// DeleteItem: the key, then the placeholders
		{"DeleteEmptyKeyUndefinedValue", del(emptySK, func(d *dynamodb.DeleteItemInput) { d.ConditionExpression = aws.String("n = :x") })},
		{"DeleteEmptyKeyUndeclaredName", del(emptySK, func(d *dynamodb.DeleteItemInput) { d.ConditionExpression = aws.String("attribute_exists(#n)") })},
		{"DeleteEmptyKeySyntaxError", del(emptySK, func(d *dynamodb.DeleteItemInput) { d.ConditionExpression = aws.String("attribute_exists(") })},
		{"DeleteEmptyKeyUnusedValue", del(emptySK, func(d *dynamodb.DeleteItemInput) { d.ExpressionAttributeValues = ekItem{":unused": ekS("y")} })},
		{"DeleteEmptyKeyInvalidRVOCCF", del(emptySK, func(d *dynamodb.DeleteItemInput) { d.ReturnValuesOnConditionCheckFailure = rvoccf })},
		{"DeleteEmptyKeyInvalidReturnValues", del(emptySK, func(d *dynamodb.DeleteItemInput) { d.ReturnValues = dynamodbtypes.ReturnValue("ALL_NEW") })},
		{"DeleteMissingRangeKeyUndefinedValue", del(noSK, func(d *dynamodb.DeleteItemInput) { d.ConditionExpression = aws.String("n = :x") })},
		// PutItem: the key values, then the placeholders
		{"PutEmptyKeyUndefinedValue", put(emptyKeyTable, emptySK, func(p *dynamodb.PutItemInput) { p.ConditionExpression = aws.String("n = :x") })},
		{"PutEmptyKeyUndeclaredName", put(emptyKeyTable, emptySK, func(p *dynamodb.PutItemInput) { p.ConditionExpression = aws.String("attribute_not_exists(#n)") })},
		{"PutEmptyGSIKeyUndefinedValue", put(emptyKeyTable, ekItem{"pk": ekS("a"), "sk": ekS("2"), "g": e}, func(p *dynamodb.PutItemInput) { p.ConditionExpression = aws.String("n = :x") })},
		// the index keys are reported local indexes first
		{"PutEmptyLSIKeyAndEmptyGSIKey", put(emptyKeyTable, ekItem{"pk": ekS("a"), "sk": ekS("2"), "g": e, "l": e}, nil)},
		{"PutEmptyTableKeyAndEmptyGSIKey", put(emptyKeyTable, ekItem{"pk": e, "sk": ekS("1"), "g": e}, nil)},
		{"PutEmptyGSIHashAndEmptyGSIRange", put(emptyKeyTable, ekItem{"pk": ekS("a"), "sk": ekS("2"), "g": e, "gs": e}, nil)},
		{"UpdateSetEmptyLSIKeyAndEmptyGSIKey", func(ctx context.Context, c *dynamodb.Client) string {
			return update(okKey, "SET g = :v, l = :v", ekItem{":v": e}, nil)(ctx, c)
		}},
		// a write an index rejects leaves the item and the index as they were
		{"PutGSIKeyWrongTypeThenState", func(ctx context.Context, c *dynamodb.Client) string {
			_ = put(emptyKeyTable, ekItem{"pk": ekS("a"), "sk": ekS("1"), "g": voN("5"), "n": ekS("changed")}, nil)(ctx, c)

			return voState(ctx, c)
		}},
		{"UpdateGSIKeyWrongTypeThenState", func(ctx context.Context, c *dynamodb.Client) string {
			_ = update(okKey, "SET g = :v, n = :w", ekItem{":v": voN("5"), ":w": ekS("changed")}, nil)(ctx, c)

			return voState(ctx, c)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { runEnumOrder(t, ahead, tt.name, "", voRun(tt.fn)) })
	}
}

// A Query with an invalid Select and a problem in its key condition: DynamoDB reports the
// key condition first (empty value, type mismatch, reversed BETWEEN bounds, a structurally
// wrong condition), and the placeholders before both. (A syntax error in the key condition
// is not covered: minidyn reports it only while evaluating items.)
func TestE2E_ValidationOrder_QuerySelect(t *testing.T) {
	type queryFn = func(ctx context.Context, c *dynamodb.Client) string

	query := func(index, cond string, vals ekItem, mod func(*dynamodb.QueryInput)) queryFn {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.QueryInput{
				TableName: aws.String(emptyKeyTable), KeyConditionExpression: aws.String(cond), ExpressionAttributeValues: vals,
			}
			if index != "" {
				in.IndexName = aws.String(index)
			}

			mod(in)

			out, err := c.Query(ctx, in)
			if err != nil {
				return fuzzErrString(err)
			}

			return fmt.Sprintf("ok items=%d", len(out.Items))
		}
	}
	sel := func(s dynamodbtypes.Select) func(*dynamodb.QueryInput) {
		return func(in *dynamodb.QueryInput) { in.Select = s }
	}
	between := "pk = :p AND sk BETWEEN :a AND :b"
	// Select values DynamoDB rejects for a Query of the table, one per kind of error.
	selects := []struct {
		name string
		mod  func(*dynamodb.QueryInput)
	}{
		{"AllProjectedOnTable", sel(dynamodbtypes.SelectAllProjectedAttributes)},
		{"SpecificWithoutProjection", sel(dynamodbtypes.SelectSpecificAttributes)},
		{"CountWithProjection", func(in *dynamodb.QueryInput) {
			in.Select = dynamodbtypes.SelectCount
			in.ProjectionExpression = aws.String("pk")
		}},
		{"Unknown", sel(dynamodbtypes.Select("BOGUS"))},
	}
	keyProblems := []struct {
		name  string
		index string
		cond  string
		vals  ekItem
	}{
		{"ValidKey", "", "pk = :p", ekItem{":p": ekS("a")}},
		{"EmptyHash", "", "pk = :p", ekItem{":p": ekS("")}},
		{"EmptyRange", "", "pk = :p AND sk = :s", ekItem{":p": ekS("a"), ":s": ekS("")}},
		{"HashTypeMismatch", "", "pk = :p", ekItem{":p": voN("1")}},
		{"RangeTypeMismatch", "", "pk = :p AND sk = :s", ekItem{":p": ekS("a"), ":s": voN("1")}},
		{"BetweenReversed", "", between, ekItem{":p": ekS("a"), ":a": ekS("z"), ":b": ekS("a")}},
		{"BetweenMixedTypes", "", between, ekItem{":p": ekS("a"), ":a": ekS("z"), ":b": voN("1")}},
		{"NotTheKeyAttribute", "", "g = :p", ekItem{":p": ekS("a")}},
		{"IndexEmptyHash", "by-g", "g = :p", ekItem{":p": ekS("")}},
		{"UndefinedValue", "", "pk = :p", nil},
		{"UndeclaredName", "", "#n = :p", ekItem{":p": ekS("a")}},
	}

	for _, s := range selects {
		for _, k := range keyProblems {
			fn := query(k.index, k.cond, k.vals, s.mod)

			t.Run(k.name+"_"+s.name, func(t *testing.T) { RunE2E(t, voRun(fn)) })
		}
	}
}

func TestE2E_ValidationOrder_BetweenBounds(t *testing.T) {
	e := ekS("")

	query := func(table, index, cond string, vals ekItem) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.QueryInput{
				TableName: aws.String(table), KeyConditionExpression: aws.String(cond), ExpressionAttributeValues: vals,
			}
			if index != "" {
				in.IndexName = aws.String(index)
			}

			out, err := c.Query(ctx, in)
			if err != nil {
				return fuzzErrString(err)
			}

			return fmt.Sprintf("ok items=%d", len(out.Items))
		}
	}
	between := "pk = :p AND sk BETWEEN :a AND :b"

	tests := []struct {
		name string
		fn   func(ctx context.Context, c *dynamodb.Client) string
	}{
		{"NReversed", query("ekn", "", between, ekItem{":p": ekS("a"), ":a": voN("10"), ":b": voN("9")})},
		{"NReversedDecimals", query("ekn", "", between, ekItem{":p": ekS("a"), ":a": voN("1.5"), ":b": voN("1.25")})},
		{"NReversedTrailingZero", query("ekn", "", between, ekItem{":p": ekS("a"), ":a": voN("10.0"), ":b": voN("9")})},
		{"NReversedExponent", query("ekn", "", between, ekItem{":p": ekS("a"), ":a": voN("1e1"), ":b": voN("9")})},
		{"NReversedNegative", query("ekn", "", between, ekItem{":p": ekS("a"), ":a": voN("-1"), ":b": voN("-2")})},
		{"NInOrderNumerically", query("ekn", "", between, ekItem{":p": ekS("a"), ":a": voN("9"), ":b": voN("10")})},
		{"NEqualSpellings", query("ekn", "", between, ekItem{":p": ekS("a"), ":a": voN("10"), ":b": voN("10.0")})},
		{"BReversed", query(emptyKeyBinTable, "", between, ekItem{":p": ekB(1), ":a": ekB(2), ":b": ekB(1)})},
		{"BEmptyHigh", query(emptyKeyBinTable, "", between, ekItem{":p": ekB(1), ":a": ekB(1), ":b": ekB()})},
		{"MixedSAndN", query(emptyKeyTable, "", between, ekItem{":p": ekS("a"), ":a": ekS("z"), ":b": voN("1")})},
		{"MixedNAndS", query(emptyKeyTable, "", between, ekItem{":p": ekS("a"), ":a": voN("1"), ":b": ekS("a")})},
		{"ReversedBoundsEmptyHash", query(emptyKeyTable, "", between, ekItem{":p": e, ":a": ekS("z"), ":b": ekS("a")})},
		{"ReversedBoundsHashTypeMismatch", query(emptyKeyTable, "", between, ekItem{":p": voN("1"), ":a": ekS("z"), ":b": ekS("a")})},
		{"ReversedWrongTypedBounds", query(emptyKeyTable, "", between, ekItem{":p": ekS("a"), ":a": voN("10"), ":b": voN("9")})},
		{"MixedBoundsEmptyHash", query(emptyKeyTable, "", between, ekItem{":p": e, ":a": ekS("z"), ":b": voN("1")})},
		{"GSIReversedBoundsEmptyHash", query(emptyKeyTable, "by-g", "g = :p AND gs BETWEEN :a AND :b", ekItem{":p": e, ":a": ekS("z"), ":b": ekS("a")})},
		{"GSIReversedBounds", query(emptyKeyTable, "by-g", "g = :p AND gs BETWEEN :a AND :b", ekItem{":p": ekS("g1"), ":a": ekS("b"), ":b": ekS("a")})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, voRun(tt.fn)) })
	}
}

// A GetItem checks its ProjectionExpression (the syntax, then the names it uses) before the
// key, and after the table exists.
func TestE2E_ValidationOrder_GetItemProjection(t *testing.T) {
	e := ekS("")
	okKey := ekItem{"pk": ekS("a"), "sk": ekS("1")}
	missingKey := ekItem{"pk": ekS("zz"), "sk": ekS("1")}
	emptySK := ekItem{"pk": ekS("a"), "sk": e}
	noSK := ekItem{"pk": ekS("a")}
	wrongType := ekItem{"pk": ekS("a"), "sk": voN("1")}
	extraAttr := ekItem{"pk": ekS("a"), "sk": ekS("1"), "x": ekS("y")}
	names := map[string]string{"#n": "g"}

	get := func(table string, key ekItem, projection string, names map[string]string) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.GetItemInput{TableName: aws.String(table), Key: key, ExpressionAttributeNames: names}
			if projection != "" {
				in.ProjectionExpression = aws.String(projection)
			}

			out, err := c.GetItem(ctx, in)
			if err != nil {
				return fuzzErrString(err)
			}

			return fmt.Sprintf("ok item=%s", nmItemString(out.Item))
		}
	}

	// BatchGetItem is the opposite of GetItem: DynamoDB reports a key problem before the
	// ProjectionExpression.
	batchGet := func(projection string, keys ...ekItem) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			out, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				emptyKeyTable: {Keys: keys, ProjectionExpression: aws.String(projection)},
			}})
			if err != nil {
				return fuzzErrString(err)
			}

			return fmt.Sprintf("ok items=%d", len(out.Responses[emptyKeyTable]))
		}
	}

	tests := []struct {
		name string
		fn   func(ctx context.Context, c *dynamodb.Client) string
	}{
		{"BatchGetEmptyKeyUndeclaredName", batchGet("#x", emptySK)},
		{"BatchGetEmptyKeySyntaxError", batchGet("g,,", emptySK)},
		{"BatchGetMissingRangeKeyUndeclaredName", batchGet("#x", noSK)},
		// DynamoDB validates every key of the table before the projection.
		{"BatchGetOkThenEmptyKeyUndeclaredName", batchGet("#x", okKey, emptySK)},
		{"BatchGetOkThenEmptyKeySyntaxError", batchGet("g,,", okKey, emptySK)},
		{"BatchGetOkThenMissingRangeKey", batchGet("#x", okKey, noSK)},
		{"EmptyKeyUndeclaredName", get(emptyKeyTable, emptySK, "#x", nil)},
		{"EmptyKeySyntaxError", get(emptyKeyTable, emptySK, "g,,", nil)},
		{"EmptyKeyUndeclaredNameInPath", get(emptyKeyTable, emptySK, "g.#x", nil)},
		{"EmptyKeyDeclaredName", get(emptyKeyTable, emptySK, "#n", names)},
		{"EmptyKeyValidProjection", get(emptyKeyTable, emptySK, "g", nil)},
		{"MissingRangeKeyUndeclaredName", get(emptyKeyTable, noSK, "#x", nil)},
		{"MissingRangeKeySyntaxError", get(emptyKeyTable, noSK, "g,,", nil)},
		{"MissingRangeKeyValidProjection", get(emptyKeyTable, noSK, "g", nil)},
		{"WrongTypeKeyUndeclaredName", get(emptyKeyTable, wrongType, "#x", nil)},
		{"WrongTypeKeySyntaxError", get(emptyKeyTable, wrongType, "g,,", nil)},
		{"ExtraKeyAttributeUndeclaredName", get(emptyKeyTable, extraAttr, "#x", nil)},
		{"EmptyBinaryKeyUndeclaredName", get(emptyKeyBinTable, ekItem{"pk": ekB(), "sk": ekB(1)}, "#x", nil)},
		{"InvalidNumberKeyUndeclaredName", get("ekn", ekItem{"pk": ekS("a"), "sk": voN("abc")}, "#x", nil)},
		{"InvalidNumberKeyValidProjection", get("ekn", ekItem{"pk": ekS("a"), "sk": voN("abc")}, "g", nil)},
		{"ValidKeyUndeclaredName", get(emptyKeyTable, okKey, "#x", nil)},
		{"ValidKeySyntaxError", get(emptyKeyTable, okKey, "g,,", nil)},
		{"MissingItemUndeclaredName", get(emptyKeyTable, missingKey, "#x", nil)},
		{"MissingItemSyntaxError", get(emptyKeyTable, missingKey, "g,,", nil)},
		{"ValidKeyValidProjection", get(emptyKeyTable, okKey, "gs, #n", names)},
		{"UnknownTableUndeclaredName", get("no-such-table", okKey, "#x", nil)},
		{"UnknownTableEmptyKey", get("no-such-table", emptySK, "g", nil)},
		{"UnusedNameEmptyKey", get(emptyKeyTable, emptySK, "g", names)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, recordedTexts(voRun(tt.fn))) })
	}
}

// A Query or Scan naming an index the table does not have is rejected before the rest of
// the request is looked at or any item is read. These cases pin where that error sits
// among the other problems a request can have.
func TestE2E_ValidationOrder_UnknownIndex(t *testing.T) {
	type searchFn = func(ctx context.Context, c *dynamodb.Client) string

	query := func(index, cond string, vals ekItem, mod func(*dynamodb.QueryInput)) searchFn {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.QueryInput{
				TableName: aws.String(emptyKeyTable), IndexName: aws.String(index),
				KeyConditionExpression: aws.String(cond), ExpressionAttributeValues: vals,
			}
			if mod != nil {
				mod(in)
			}

			out, err := c.Query(ctx, in)
			if err != nil {
				return fuzzErrString(err)
			}

			return fmt.Sprintf("ok items=%d", len(out.Items))
		}
	}
	scan := func(index string, mod func(*dynamodb.ScanInput)) searchFn {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.ScanInput{TableName: aws.String(emptyKeyTable), IndexName: aws.String(index)}
			if mod != nil {
				mod(in)
			}

			out, err := c.Scan(ctx, in)
			if err != nil {
				return fuzzErrString(err)
			}

			return fmt.Sprintf("ok items=%d", len(out.Items))
		}
	}
	// The key condition is the one a query of the table would accept, as the index is unknown.
	const cond = "pk = :p"

	validVals := ekItem{":p": ekS("a")}
	badSelect := func(in *dynamodb.QueryInput) { in.Select = dynamodbtypes.Select("BOGUS") }
	consistent := func(in *dynamodb.QueryInput) { in.ConsistentRead = aws.Bool(true) }

	tests := []struct {
		name string
		fn   searchFn
	}{
		{"QueryUnknownIndex", query("nope", cond, validVals, nil)},
		{"ScanUnknownIndex", scan("nope", nil)},
		{"QueryUnknownIndexEmptyHash", query("nope", cond, ekItem{":p": ekS("")}, nil)},
		{"QueryUnknownIndexHashTypeMismatch", query("nope", cond, ekItem{":p": voN("1")}, nil)},
		{"QueryUnknownIndexBetweenReversed", query("nope", "pk = :p AND sk BETWEEN :a AND :b",
			ekItem{":p": ekS("a"), ":a": ekS("z"), ":b": ekS("a")}, nil)},
		{"QueryUnknownIndexNotTheKeyAttribute", query("nope", "g = :p", validVals, nil)},
		{"QueryUnknownIndexUndeclaredName", query("nope", "#n = :p", validVals, nil)},
		{"QueryUnknownIndexUndefinedValue", query("nope", cond, nil, nil)},
		{"QueryUnknownIndexInvalidSelect", query("nope", cond, validVals, badSelect)},
		{"QueryUnknownIndexAllProjectedSelect", query("nope", cond, validVals, func(in *dynamodb.QueryInput) {
			in.Select = dynamodbtypes.SelectAllProjectedAttributes
		})},
		{"QueryUnknownIndexConsistentRead", query("nope", cond, validVals, consistent)},
		{"QueryUnknownIndexUnusedName", query("nope", cond, validVals, func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeNames = map[string]string{"#u": "g"}
		})},
		{"QueryUnknownIndexUnusedValue", query("nope", cond, ekItem{":p": ekS("a"), ":u": ekS("x")}, nil)},
		{"QueryUnknownIndexInvalidNameAlias", query("nope", cond, validVals, func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeNames = map[string]string{"bad": "g"}
		})},
		{"QueryUnknownIndexUndeclaredFilterName", query("nope", cond, validVals, func(in *dynamodb.QueryInput) {
			in.FilterExpression = aws.String("#f = :p")
		})},
		{"ScanUnknownIndexUndeclaredName", scan("nope", func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("#n = :v")
			in.ExpressionAttributeValues = ekItem{":v": ekS("x")}
		})},
		{"ScanUnknownIndexUndefinedValue", scan("nope", func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("g = :v")
		})},
		{"ScanUnknownIndexInvalidSelect", scan("nope", func(in *dynamodb.ScanInput) {
			in.Select = dynamodbtypes.Select("BOGUS")
		})},
		{"ScanUnknownIndexConsistentRead", scan("nope", func(in *dynamodb.ScanInput) {
			in.ConsistentRead = aws.Bool(true)
		})},
		{"ScanUnknownIndexUnusedName", scan("nope", func(in *dynamodb.ScanInput) {
			in.ExpressionAttributeNames = map[string]string{"#u": "g"}
		})},
		// A missing table is reported before the unknown index and the pre-check of the names.
		{"QueryMissingTableUnknownIndex", func(ctx context.Context, c *dynamodb.Client) string {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: aws.String("missing"), IndexName: aws.String("nope"),
				KeyConditionExpression: aws.String(cond), ExpressionAttributeValues: validVals,
			})

			return fuzzErrString(err)
		}},
		{"QueryMissingTableUnusedName", func(ctx context.Context, c *dynamodb.Client) string {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: aws.String("missing"), KeyConditionExpression: aws.String(cond),
				ExpressionAttributeValues: validVals, ExpressionAttributeNames: map[string]string{"#u": "g"},
			})

			return fuzzErrString(err)
		}},
		{"ScanMissingTableUnusedName", func(ctx context.Context, c *dynamodb.Client) string {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{
				TableName: aws.String("missing"), ExpressionAttributeNames: map[string]string{"#u": "g"},
			})

			return fuzzErrString(err)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, voRun(tt.fn)) })
	}
}

// A Query or Scan of a GSI with ConsistentRead true is rejected, and only then: the table
// and an LSI take it. The error comes after the unknown index and the placeholders and
// before everything else of the request, which the cases below pin one by one. They use the
// select table: gko is a keys-only GSI, lko a keys-only LSI.
func TestE2E_ValidationOrder_GSIConsistentRead(t *testing.T) {
	type searchFn = func(ctx context.Context, c *dynamodb.Client) string

	str := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }

	query := func(index, cond string, vals map[string]dynamodbtypes.AttributeValue, consistent *bool, mod func(*dynamodb.QueryInput)) searchFn {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.QueryInput{
				TableName: aws.String(paritySelectTableName), KeyConditionExpression: aws.String(cond),
				ExpressionAttributeValues: vals, ConsistentRead: consistent,
			}
			if index != "" {
				in.IndexName = aws.String(index)
			}

			if mod != nil {
				mod(in)
			}

			out, err := c.Query(ctx, in)
			if err != nil {
				return fuzzErrString(err)
			}

			return fmt.Sprintf("ok items=%d", len(out.Items))
		}
	}
	scan := func(index string, consistent *bool, mod func(*dynamodb.ScanInput)) searchFn {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.ScanInput{TableName: aws.String(paritySelectTableName), ConsistentRead: consistent}
			if index != "" {
				in.IndexName = aws.String(index)
			}

			if mod != nil {
				mod(in)
			}

			out, err := c.Scan(ctx, in)
			if err != nil {
				return fuzzErrString(err)
			}

			return fmt.Sprintf("ok items=%d", len(out.Items))
		}
	}
	run := func(fn searchFn) func(t *testing.T, client *dynamodb.Client) string {
		return func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()
			ctx := context.Background()

			paritySelectTable(ctx, t, client)

			return fn(ctx, client)
		}
	}

	yes, no := aws.Bool(true), aws.Bool(false)
	gVals := map[string]dynamodbtypes.AttributeValue{":v": str("g")}
	pVals := map[string]dynamodbtypes.AttributeValue{":v": str("p")}
	const gCond, pCond = "g = :v", "pk = :v"
	startKey := map[string]dynamodbtypes.AttributeValue{"pk": str("p"), "sk": str("s"), "g": str("g")}

	tests := []struct {
		name string
		fn   searchFn
	}{
		{"QueryGSITrue", query("gko", gCond, gVals, yes, nil)},
		{"QueryGSIFalse", query("gko", gCond, gVals, no, nil)},
		{"QueryGSIUnset", query("gko", gCond, gVals, nil, nil)},
		{"ScanGSITrue", scan("gko", yes, nil)},
		{"ScanGSIFalse", scan("gko", no, nil)},
		{"ScanGSIUnset", scan("gko", nil, nil)},
		{"QueryLSITrue", query("lko", pCond, pVals, yes, nil)},
		{"ScanLSITrue", scan("lko", yes, nil)},
		{"QueryTableTrue", query("", pCond, pVals, yes, nil)},
		{"ScanTableTrue", scan("", yes, nil)},

		// After the unknown index and the placeholders.
		{"QueryUnknownIndexTrue", query("nope", gCond, gVals, yes, nil)},
		{"ScanUnknownIndexTrue", scan("nope", yes, nil)},
		{"QueryGSITrueUnusedName", query("gko", gCond, gVals, yes, func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeNames = map[string]string{"#u": "g"}
		})},
		{"QueryGSITrueUnusedValue", query("gko", gCond, map[string]dynamodbtypes.AttributeValue{":v": str("g"), ":u": str("x")}, yes, nil)},
		{"QueryGSITrueDuplicateSetValue", query("gko", gCond, map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberSS{Value: []string{"a", "a"}}}, yes, nil)},
		{"ScanGSITrueDuplicateSetValue", scan("gko", yes, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("g = :v")
			in.ExpressionAttributeValues = map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberSS{Value: []string{"a", "a"}}}
		})},
		{"ScanGSITrueUnusedValue", scan("gko", yes, func(in *dynamodb.ScanInput) {
			in.ExpressionAttributeValues = map[string]dynamodbtypes.AttributeValue{":u": str("x")}
		})},
		{"QueryGSITrueUndefinedValue", query("gko", gCond, nil, yes, nil)},
		{"QueryGSITrueUndeclaredName", query("gko", "#n = :v", gVals, yes, nil)},
		{"ScanGSITrueUnusedName", scan("gko", yes, func(in *dynamodb.ScanInput) {
			in.ExpressionAttributeNames = map[string]string{"#u": "g"}
		})},
		{"ScanGSITrueUndefinedValue", scan("gko", yes, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("g = :v")
		})},
		{"ScanGSITrueUndeclaredName", scan("gko", yes, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("#n = :v")
			in.ExpressionAttributeValues = map[string]dynamodbtypes.AttributeValue{":v": str("x")}
		})},

		// Before the key condition, the projection, Select, the start key and Limit.
		{"QueryGSITrueEmptyHash", query("gko", gCond, map[string]dynamodbtypes.AttributeValue{":v": str("")}, yes, nil)},
		{"QueryGSITrueHashTypeMismatch", query("gko", gCond, map[string]dynamodbtypes.AttributeValue{":v": voN("1")}, yes, nil)},
		{"QueryGSITrueNotTheKeyAttribute", query("gko", "pk = :v", gVals, yes, nil)},
		{"QueryGSITrueNonProjectedProjection", query("gko", gCond, gVals, yes, func(in *dynamodb.QueryInput) {
			in.ProjectionExpression = aws.String("b")
		})},
		{"ScanGSITrueNonProjectedProjection", scan("gko", yes, func(in *dynamodb.ScanInput) {
			in.ProjectionExpression = aws.String("b")
		})},
		{"QueryGSITrueNonProjectedFilter", query("gko", gCond, gVals, yes, func(in *dynamodb.QueryInput) {
			in.FilterExpression = aws.String("b = :b")
			in.ExpressionAttributeValues = map[string]dynamodbtypes.AttributeValue{":v": str("g"), ":b": str("b")}
		})},
		{"QueryGSITrueInvalidSelect", query("gko", gCond, gVals, yes, func(in *dynamodb.QueryInput) {
			in.Select = dynamodbtypes.Select("BOGUS")
		})},
		{"ScanGSITrueInvalidSelect", scan("gko", yes, func(in *dynamodb.ScanInput) {
			in.Select = dynamodbtypes.Select("BOGUS")
		})},
		{"QueryGSITrueSpecificWithoutProjection", query("gko", gCond, gVals, yes, func(in *dynamodb.QueryInput) {
			in.Select = dynamodbtypes.SelectSpecificAttributes
		})},
		{"QueryGSITrueInvalidStartKey", query("gko", gCond, gVals, yes, func(in *dynamodb.QueryInput) {
			in.ExclusiveStartKey = map[string]dynamodbtypes.AttributeValue{"pk": str("p")}
		})},
		{"ScanGSITrueInvalidStartKey", scan("gko", yes, func(in *dynamodb.ScanInput) {
			in.ExclusiveStartKey = map[string]dynamodbtypes.AttributeValue{"pk": str("p")}
		})},
		{"QueryGSITrueValidStartKey", query("gko", gCond, gVals, yes, func(in *dynamodb.QueryInput) {
			in.ExclusiveStartKey = startKey
		})},
		// A Query reports an invalid Limit ahead of ConsistentRead, a Scan after it (#242).
		{"QueryGSITrueLimit0", query("gko", gCond, gVals, yes, func(in *dynamodb.QueryInput) {
			in.Limit = aws.Int32(0)
		})},
		{"ScanGSITrueNegativeLimit", scan("gko", yes, func(in *dynamodb.ScanInput) {
			in.Limit = aws.Int32(-1)
		})},
		// Without ConsistentRead the same requests report their own error.
		{"QueryGSIFalseEmptyHash", query("gko", gCond, map[string]dynamodbtypes.AttributeValue{":v": str("")}, no, nil)},
		{"ScanGSIFalseNonProjectedProjection", scan("gko", no, func(in *dynamodb.ScanInput) {
			in.ProjectionExpression = aws.String("b")
		})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, run(tt.fn)) })
	}
}

// Local words an invalid ExpressionAttributeValues entry of a Query and of a Scan alike, after the
// name of the value, and by the type of a duplicate set (#247). A set with no member is not
// covered: minidyn accepts it everywhere.
func TestE2E_ValidationOrder_SearchValueErrors(t *testing.T) {
	type searchFn func(ctx context.Context, c *dynamodb.Client, vals map[string]dynamodbtypes.AttributeValue) string

	query := func(ctx context.Context, c *dynamodb.Client, vals map[string]dynamodbtypes.AttributeValue) string {
		_, err := c.Query(ctx, &dynamodb.QueryInput{
			TableName:                 aws.String(paritySelectTableName),
			KeyConditionExpression:    aws.String("pk = :p"),
			FilterExpression:          aws.String("x = :v"),
			ExpressionAttributeValues: vals,
		})

		return fuzzErrString(err)
	}
	scan := func(ctx context.Context, c *dynamodb.Client, vals map[string]dynamodbtypes.AttributeValue) string {
		_, err := c.Scan(ctx, &dynamodb.ScanInput{
			TableName:                 aws.String(paritySelectTableName),
			FilterExpression:          aws.String("x = :v"),
			ExpressionAttributeValues: vals,
		})

		return fuzzErrString(err)
	}

	bad := map[string]dynamodbtypes.AttributeValue{
		"DuplicateSet":    &dynamodbtypes.AttributeValueMemberSS{Value: []string{"a", "a"}},
		"InvalidNumber":   &dynamodbtypes.AttributeValueMemberN{Value: "abc"},
		"NumberOverflow":  &dynamodbtypes.AttributeValueMemberN{Value: "1e126"},
		"DuplicateNumSet": &dynamodbtypes.AttributeValueMemberNS{Value: []string{"1", "1"}},
		"NestedDuplicate": &dynamodbtypes.AttributeValueMemberL{Value: []dynamodbtypes.AttributeValue{&dynamodbtypes.AttributeValueMemberSS{Value: []string{"a", "a"}}}},
		"DuplicateBinSet": &dynamodbtypes.AttributeValueMemberBS{Value: [][]byte{{1}, {1}}},
	}

	for name, v := range bad {
		for _, search := range []struct {
			kind string
			fn   searchFn
		}{{"Query", query}, {"Scan", scan}} {
			vals := map[string]dynamodbtypes.AttributeValue{":v": v}
			if search.kind == "Query" {
				vals[":p"] = fzS("p")
			}

			t.Run(search.kind+name, func(t *testing.T) {
				RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) string {
					t.Helper()
					ctx := context.Background()

					paritySelectTable(ctx, t, client)

					return search.fn(ctx, client, vals)
				}))
			})
		}
	}
}

// filterKeyReq is one Query or Scan of the select table for TestE2E_ValidationOrder_FilterKeyAttributes.
type filterKeyReq struct {
	table  string // the select table when empty
	index  string
	filter string
	names  map[string]string
	mod    func(*dynamodb.QueryInput)
	smod   func(*dynamodb.ScanInput)
	scan   bool
}

// filterKeyRangeTableName is a table whose GSI gkr has a hash (g) and a range (gr) key, which
// no index of the select table has.
const filterKeyRangeTableName = "selr"

// filterKeyConds is the key condition, and the value it compares to, of a Query on each index.
var filterKeyConds = map[string][2]string{
	"": {"pk = :p", "p"}, "gko": {"g = :p", "g"}, "ginc": {"g = :p", "g"},
	"lko": {"pk = :p", "p"}, "linc": {"pk = :p", "p"}, "gkr": {"g = :p", "g"},
}

func filterKeyStr(v string) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberS{Value: v}
}

// run sends the request and returns the error text, or the number of items.
func (r filterKeyReq) run(ctx context.Context, c *dynamodb.Client) string {
	vals := map[string]dynamodbtypes.AttributeValue{":v": filterKeyStr("x")}

	table := paritySelectTableName
	if r.table != "" {
		table = r.table
	}

	var (
		items int
		err   error
	)

	if r.scan {
		in := &dynamodb.ScanInput{
			TableName: aws.String(table), FilterExpression: aws.String(r.filter),
			ExpressionAttributeValues: vals, ExpressionAttributeNames: r.names,
		}
		if r.index != "" {
			in.IndexName = aws.String(r.index)
		}

		if r.smod != nil {
			r.smod(in)
		}

		var out *dynamodb.ScanOutput

		if out, err = c.Scan(ctx, in); err == nil {
			items = len(out.Items)
		}
	} else {
		cond := filterKeyConds[r.index]
		vals[":p"] = filterKeyStr(cond[1])

		in := &dynamodb.QueryInput{
			TableName: aws.String(table), KeyConditionExpression: aws.String(cond[0]),
			FilterExpression: aws.String(r.filter), ExpressionAttributeValues: vals,
			ExpressionAttributeNames: r.names,
		}
		if r.index != "" {
			in.IndexName = aws.String(r.index)
		}

		if r.mod != nil {
			r.mod(in)
		}

		var out *dynamodb.QueryOutput

		if out, err = c.Query(ctx, in); err == nil {
			items = len(out.Items)
		}
	}

	if err != nil {
		return fuzzErrString(err)
	}

	return fmt.Sprintf("ok items=%d", items)
}

// filterKeyAttributeCases lists which attributes count, per target, for a Query and a Scan.
func filterKeyAttributeCases(tests map[string]filterKeyReq) {
	filters := map[string]string{
		"Pk": "pk = :v", "Sk": "sk = :v", "G": "g = :v", "L": "l = :v", "A": "a = :v",
		"PkSk": "pk = :v AND sk = :v", "SkPk": "sk = :v AND pk = :v", "LPk": "l = :v AND pk = :v",
		"LSk": "l = :v AND sk = :v", "LG": "l = :v AND g = :v", "GL": "g = :v AND l = :v",
		"PkTwice": "pk = :v OR pk <> :v", "ExistsPk": "attribute_exists(pk) AND a = :v", "ExistsG": "attribute_not_exists(g) AND a = :v",
		"SizeSk": "size(sk) > :v", "ContainsL": "contains(l, :v)", "Not": "NOT (sk = :v)",
		"BThenPk": "b = :v AND pk = :v", "PkThenB": "pk = :v AND b = :v",
	}

	for _, scan := range []bool{false, true} {
		op := "Query"
		if scan {
			op = "Scan"
		}

		for _, idx := range []string{"", "gko", "ginc", "lko", "linc"} {
			for name, f := range filters {
				tests[op+"/"+idx+"/"+name] = filterKeyReq{index: idx, filter: f, scan: scan}
			}

			for name, attr := range map[string]string{"NamedPk": "pk", "NamedL": "l", "NamedPlain": "a"} {
				tests[op+"/"+idx+"/"+name] = filterKeyReq{
					index: idx, filter: "#k = :v", names: map[string]string{"#k": attr}, scan: scan,
				}
			}
		}
	}
}

// filterKeyRangeTable creates filterKeyRangeTableName: the key pk/sk, the GSI gkr (KEYS_ONLY)
// on g/gr, and the item p/s, unless empty.
func filterKeyRangeTable(ctx context.Context, t *testing.T, client *dynamodb.Client, empty bool) {
	t.Helper()

	s := func(n string) dynamodbtypes.AttributeDefinition {
		return dynamodbtypes.AttributeDefinition{AttributeName: aws.String(n), AttributeType: dynamodbtypes.ScalarAttributeTypeS}
	}
	ks := func(n string, k dynamodbtypes.KeyType) dynamodbtypes.KeySchemaElement {
		return dynamodbtypes.KeySchemaElement{AttributeName: aws.String(n), KeyType: k}
	}
	h, r := dynamodbtypes.KeyTypeHash, dynamodbtypes.KeyTypeRange

	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String(filterKeyRangeTableName),
		BillingMode:          dynamodbtypes.BillingModePayPerRequest,
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{s("pk"), s("sk"), s("g"), s("gr")},
		KeySchema:            []dynamodbtypes.KeySchemaElement{ks("pk", h), ks("sk", r)},
		GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{{
			IndexName: aws.String("gkr"), KeySchema: []dynamodbtypes.KeySchemaElement{ks("g", h), ks("gr", r)},
			Projection: &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll},
		}},
	})
	require.NoError(t, err)

	if empty {
		return
	}

	_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(filterKeyRangeTableName),
		Item: map[string]dynamodbtypes.AttributeValue{
			"pk": filterKeyStr("p"), "sk": filterKeyStr("s"), "g": filterKeyStr("g"),
			"gr": filterKeyStr("r"), "a": filterKeyStr("a"),
		},
	})
	require.NoError(t, err)
}

// filterKeyRangeCases pins the range key of a GSI with a hash and a range key: the table keys
// are plain attributes there, and the index hash key is named before its range key.
func filterKeyRangeCases(tests map[string]filterKeyReq) {
	filters := map[string]string{
		"Gr": "gr = :v", "G": "g = :v", "A": "a = :v", "Pk": "pk = :v", "Sk": "sk = :v",
		"GrThenG": "gr = :v AND g = :v", "GThenGr": "g = :v AND gr = :v",
		"AThenGr": "a = :v AND gr = :v", "GrThenA": "gr = :v AND a = :v",
		"PkThenGr": "pk = :v AND gr = :v", "GrThenPk": "gr = :v AND pk = :v",
		"ExistsGr": "attribute_exists(gr) AND a = :v", "SizeGr": "size(gr) > :v", "NotGr": "NOT (gr = :v)",
	}

	for _, scan := range []bool{false, true} {
		op := "Query"
		if scan {
			op = "Scan"
		}

		for name, f := range filters {
			tests["Range/"+op+"/"+name] = filterKeyReq{table: filterKeyRangeTableName, index: "gkr", filter: f, scan: scan}
		}

		tests["Range/"+op+"/NamedGr"] = filterKeyReq{
			table: filterKeyRangeTableName, index: "gkr", filter: "#k = :v", names: map[string]string{"#k": "gr"}, scan: scan,
		}
	}
}

// filterKeyOrderCases pins where the check sits, on the table, a GSI and an LSI. Each case
// brings a second problem; target.key is a key attribute and target.other one that is not.
func filterKeyOrderCases(tests map[string]filterKeyReq) {
	num := &dynamodbtypes.AttributeValueMemberN{Value: "1"}
	startKey := func(m map[string]dynamodbtypes.AttributeValue) func(*dynamodb.QueryInput) {
		return func(in *dynamodb.QueryInput) { in.ExclusiveStartKey = m }
	}
	set := func(name string, v dynamodbtypes.AttributeValue) func(*dynamodb.QueryInput) {
		return func(in *dynamodb.QueryInput) { in.ExpressionAttributeValues[name] = v }
	}
	sel := func(s dynamodbtypes.Select, projection string) func(*dynamodb.QueryInput) {
		return func(in *dynamodb.QueryInput) {
			in.Select = s
			if projection != "" {
				in.ProjectionExpression = aws.String(projection)
			}
		}
	}

	for _, target := range []struct{ idx, key, other string }{
		{"", "pk = :v", "sk = :v"}, {"gko", "g = :v", "l = :v"}, {"lko", "l = :v", "g = :v"},
	} {
		idx, key := target.idx, target.key
		with := func(name, filter string, mod func(*dynamodb.QueryInput)) {
			tests["Order/"+idx+"/"+name] = filterKeyReq{index: idx, filter: filter, mod: mod}
		}

		with("KeyAndNotProjected", target.other+" AND "+key, nil)
		with("NotProjectedAndKey", key+" AND "+target.other, nil)
		with("BadKeyCondition", key, func(in *dynamodb.QueryInput) { in.KeyConditionExpression = aws.String("zz = :p") })
		with("EmptyKeyValue", key, set(":p", filterKeyStr("")))
		with("KeyTypeMismatch", key, set(":p", num))
		with("UndeclaredFilterName", "#q = :v AND "+key, nil)
		with("UndefinedFilterValue", key+" AND "+strings.Replace(target.other, ":v", ":nope", 1), nil)
		with("UnusedValue", key, set(":u", filterKeyStr("u")))
		with("UnusedName", key, func(in *dynamodb.QueryInput) { in.ExpressionAttributeNames = map[string]string{"#u": "u"} })
		with("ProjectionSyntaxError", key, sel("", "a,"))
		with("ProjectionUndeclaredName", key, sel("", "#x"))
		with("ProjectionNotProjected", key, sel("", "b"))
		with("InvalidSelect", key, sel("BOGUS", ""))
		with("SpecificWithoutProjection", key, sel(dynamodbtypes.SelectSpecificAttributes, ""))
		with("CountWithProjection", key, sel(dynamodbtypes.SelectCount, "a"))
		with("AllProjectedOnTable", key, sel(dynamodbtypes.SelectAllProjectedAttributes, ""))
		with("ConsistentRead", key, func(in *dynamodb.QueryInput) { in.ConsistentRead = aws.Bool(true) })
		with("StartKeyMissingAttribute", key, startKey(map[string]dynamodbtypes.AttributeValue{"pk": filterKeyStr("p")}))
		with("StartKeyWrongType", key, startKey(map[string]dynamodbtypes.AttributeValue{
			"pk": num, "sk": filterKeyStr("s"), "g": filterKeyStr("g"), "l": filterKeyStr("l"),
		}))
		with("StartKeyOffCondition", key, startKey(map[string]dynamodbtypes.AttributeValue{
			"pk": filterKeyStr("zz"), "sk": filterKeyStr("s"), "g": filterKeyStr("zz"), "l": filterKeyStr("l"),
		}))
	}

	tests["Order/UnknownIndex"] = filterKeyReq{index: "nope", filter: "pk = :v"}
	tests["Order/UnknownIndexG"] = filterKeyReq{index: "nope", filter: "g = :v"}
}

// A Query whose FilterExpression names a key attribute of the table or index it reads is
// rejected (#255), naming the first one in key schema order (hash, then range): the table's
// pk and sk, the pk and l of an LSI, only the g, and the range key if it has one, of a GSI (the
// table's keys are plain attributes there). A Scan has no such rule. The check comes after the placeholders, the
// key condition and the start key, and before Select, the "does not project" check of #202
// and the projection of a GSI. A GSI's ConsistentRead error comes before it. They use the
// select table: pk/sk, GSIs gko and ginc on g, LSIs lko and linc on pk/l; and a second table
// with the GSI gkr on g/gr. It also pins a nested path on a key attribute (#316), which Local
// rejects first, in a Query and a Scan, in the filter, the projection and the key condition.
func TestE2E_ValidationOrder_FilterKeyAttributes(t *testing.T) {
	tests := map[string]filterKeyReq{}
	filterKeyAttributeCases(tests)
	filterKeyOrderCases(tests)
	filterKeyRangeCases(tests)
	filterKeyNestedCases(tests)
	filterKeyNestedExprCases(tests)
	filterKeyNestedOrderCases(tests)
	filterKeyNestedNonKeyCases(tests)

	names := make([]string, 0, len(tests))
	for name := range tests {
		names = append(names, name)
	}

	sort.Strings(names)

	for _, empty := range []bool{false, true} {
		suffix := "WithItem"
		if empty {
			suffix = "EmptyTable"
		}

		t.Run(suffix, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				ctx := context.Background()

				paritySelectTable(ctx, t, client)
				filterKeyRangeTable(ctx, t, client, empty)

				if empty {
					_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
						TableName: aws.String(paritySelectTableName),
						Key: map[string]dynamodbtypes.AttributeValue{
							"pk": filterKeyStr("p"), "sk": filterKeyStr("s"),
						},
					})
					require.NoError(t, err)
				}

				out := make([]string, 0, len(names))
				for _, name := range names {
					out = append(out, name+": "+tests[name].run(ctx, client))
				}

				return out
			})
		})
	}
}

// A value placeholder as the first operand of begins_with, with size() as the other, is rejected
// by DynamoDB Local with "Incorrect operand type for operator or function", ahead of any nested
// path in the filter or the projection (#188). "sk BETWEEN :p AND size(x)" is pinned with the
// other key conditions above.
func TestE2E_ValidationOrder_BeginsWithValueFirstSize(t *testing.T) {
	for _, idx := range []string{"", "gko"} {
		t.Run("Index"+idx, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				ctx := context.Background()

				paritySelectTable(ctx, t, client)
				filterKeyRangeTable(ctx, t, client, false)

				plain := filterKeyReq{index: idx, filter: "a = :v", mod: func(in *dynamodb.QueryInput) {
					in.KeyConditionExpression = aws.String(strings.Replace(filterKeyConds[idx][0], " = :p", "", 1) + " = :p AND begins_with(:p, size(x))")
				}}
				nestedFilter := plain
				nestedFilter.filter = "g.x = :v"

				return []string{plain.run(ctx, client), nestedFilter.run(ctx, client)}
			})
		})
	}
}

// An UpdateExpression is validated in full (syntax, list index range, undeclared names, undefined
// values, number values) before the ConditionExpression is looked at, whatever the problem in
// each (#296). The matrix pairs every problem of the update with every problem of the condition
// on UpdateItem and on a TransactWriteItems Update, and adds an unused name or value to a few
// pairs. The tables are made once and every request of the matrix runs against them; the result
// is one line per request, so a difference names the pair.
type ubcProblem struct {
	name   string
	expr   string
	names  map[string]string
	values ekItem
}

type ubcRequest struct {
	name string
	u, c ubcProblem
	x    ubcProblem
}

func ubcRequests() []ubcRequest {
	vOK := ekS("x")
	badNum := voN("not-a-number")

	updates := []ubcProblem{
		{"Valid", "SET n = :v", nil, ekItem{":v": vOK}},
		{"Syntax", "SET", nil, nil},
		{"ListIndexRange", "SET l[2147483648] = :v", nil, ekItem{":v": vOK}},
		{"PlaceholderIdx", "SET l[:i] = :v", nil, ekItem{":v": vOK}},
		{"LeadingZeroIdx", "SET l[01] = :v", nil, ekItem{":v": vOK}},
		{"UndefinedValue", "SET n = :uv", nil, nil},
		{"UndeclaredName", "SET #un = :v", nil, ekItem{":v": vOK}},
		{"InvalidNumber", "SET n = :bad", nil, ekItem{":bad": badNum}},
		{"RangeAndSyntax", "SET l[2147483648] = :v, =", nil, ekItem{":v": vOK}},
		{"UndeclaredNameAndUndefinedValue", "SET #un = :uv", nil, nil},
		{"Blank", "   ", nil, nil},
		{"WrongArity", "SET n = if_not_exists(n)", nil, nil},
		{"WrongArityUndeclaredName", "SET #un = if_not_exists(n)", nil, nil},
		{"WrongArityUndefinedValue", "SET n = if_not_exists(:uv)", nil, nil},
	}
	conditions := []ubcProblem{
		{"Valid", "n = :c", nil, ekItem{":c": vOK}},
		{"Syntax", "attribute_exists(", nil, nil},
		{"ListIndexRange", "l[2147483648] = :c", nil, ekItem{":c": vOK}},
		{"PlaceholderIdx", "l[:i] = :c", nil, ekItem{":c": vOK}},
		{"LeadingZeroIdx", "l[01] = :c", nil, ekItem{":c": vOK}},
		{"UndefinedValue", "n = :cu", nil, nil},
		{"UndeclaredName", "attribute_exists(#cn)", nil, nil},
		{"InvalidNumber", "n = :cbad", nil, ekItem{":cbad": badNum}},
		{"RangeAndSyntax", "l[2147483648] = :c AND =", nil, ekItem{":c": vOK}},
		{"UndeclaredNameAndUndefinedValue", "attribute_exists(#cn) AND n = :cu", nil, nil},
		{"Blank", "   ", nil, nil},
	}
	extras := []ubcProblem{
		{"UnusedValue", "", nil, ekItem{":unused": vOK}},
		{"UnusedName", "", map[string]string{"#unused": "z"}, nil},
	}

	var reqs []ubcRequest

	for _, u := range updates {
		for _, c := range conditions {
			// DynamoDB Local's choice between two invalid numbers is unstable from run to run
			// (:bad and :cbad were both seen, on UpdateItem and on the transactional Update), so
			// the pair is not compared.
			if u.name == "InvalidNumber" && c.name == "InvalidNumber" {
				continue
			}

			reqs = append(reqs, ubcRequest{name: u.name + "|" + c.name, u: u, c: c})
		}
	}

	for _, x := range extras {
		for _, pair := range [][2]int{{0, 0}, {2, 0}, {0, 2}, {3, 0}, {0, 3}, {5, 0}, {6, 0}, {5, 2}, {6, 3}, {5, 3}} {
			u, c := updates[pair[0]], conditions[pair[1]]
			reqs = append(reqs, ubcRequest{name: u.name + "|" + c.name + "|" + x.name, u: u, c: c, x: x})
		}
	}

	return reqs
}

func (r ubcRequest) placeholders() (map[string]string, ekItem) {
	names := map[string]string{}
	values := ekItem{}

	for _, p := range []ubcProblem{r.u, r.c, r.x} {
		maps.Copy(names, p.names)
		maps.Copy(values, p.values)
	}

	if len(names) == 0 {
		names = nil
	}

	if len(values) == 0 {
		values = nil
	}

	return names, values
}

// answers runs the request as an UpdateItem and as a TransactWriteItems Update. A syntax error is
// compared in full, with the "Invalid UpdateExpression:" or "Invalid ConditionExpression:" label
// that shows which expression was reported, and the token and context (#188).
func (r ubcRequest) answers(ctx context.Context, cl *dynamodb.Client) string {
	key := ekItem{"pk": ekS("a"), "sk": ekS("1")}
	names, values := r.placeholders()

	_, uerr := cl.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(emptyKeyTable), Key: key,
		UpdateExpression: aws.String(r.u.expr), ConditionExpression: aws.String(r.c.expr),
		ExpressionAttributeNames: names, ExpressionAttributeValues: values,
	})

	_, terr := cl.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []dynamodbtypes.TransactWriteItem{{Update: &dynamodbtypes.Update{
			TableName: aws.String(emptyKeyTable), Key: key,
			UpdateExpression: aws.String(r.u.expr), ConditionExpression: aws.String(r.c.expr),
			ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		}}},
	})

	return fmt.Sprintf("%s\n  UpdateItem: %s\n  Transact:   %s\n", r.name, fuzzErrString(uerr), fuzzErrString(terr))
}

func TestE2E_ValidationOrder_UpdateBeforeCondition(t *testing.T) {
	reqs := ubcRequests()

	RunE2E(t, recordedTexts(voRun(func(ctx context.Context, cl *dynamodb.Client) string {
		var out strings.Builder

		for _, r := range reqs {
			out.WriteString(r.answers(ctx, cl))
		}

		if os.Getenv("MINIDYN_E2E_DUMP") != "" {
			t.Logf("answers:\n%s", out.String())
		}

		return out.String()
	})))
}

// An undeclared #name or an undefined :value is reported before an unused name or value on every
// operation that takes expressions, not only on UpdateItem (#296): a projection of GetItem and
// BatchGetItem (names only, they take no values), the condition of PutItem and DeleteItem.
func TestE2E_ValidationOrder_UndeclaredBeforeUnusedAllOperations(t *testing.T) {
	okKey := ekItem{"pk": ekS("a"), "sk": ekS("1")}
	unusedName := map[string]string{"#unused": "z"}
	unusedValue := ekItem{":unused": ekS("x")}

	type problem struct {
		name   string
		expr   string
		names  map[string]string
		values ekItem
	}

	// Each problem has one undeclared name or undefined value and one unused name or value.
	projections := []problem{
		{"UndeclaredAndUnusedName", "#x", unusedName, nil},
		{"UndeclaredInPathAndUnusedName", "g.#x", unusedName, nil},
		{"UnusedNameOnly", "g", unusedName, nil},
	}
	conditions := []problem{
		{"UndeclaredAndUnusedName", "attribute_exists(#cn)", unusedName, nil},
		{"UndeclaredAndUnusedValue", "attribute_exists(#cn)", nil, unusedValue},
		{"UndefinedAndUnusedValue", "n = :cu", nil, unusedValue},
		{"UndefinedAndUnusedName", "n = :cu", unusedName, nil},
		{"UndeclaredUndefinedAndUnusedBoth", "attribute_exists(#cn) AND n = :cu", unusedName, unusedValue},
		{"UnusedValueOnly", "attribute_exists(pk)", nil, unusedValue},
		{"UnusedNameOnly", "attribute_exists(pk)", unusedName, nil},
	}

	run := func(ctx context.Context, cl *dynamodb.Client) string {
		var out strings.Builder

		line := func(op, name string, err error) {
			fmt.Fprintf(&out, "%s/%s: %s\n", op, name, fuzzErrString(err))
		}

		for _, p := range projections {
			_, err := cl.GetItem(ctx, &dynamodb.GetItemInput{
				TableName: aws.String(emptyKeyTable), Key: okKey,
				ProjectionExpression: aws.String(p.expr), ExpressionAttributeNames: p.names,
			})
			line("GetItem", p.name, err)

			_, err = cl.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				emptyKeyTable: {Keys: []ekItem{okKey}, ProjectionExpression: aws.String(p.expr), ExpressionAttributeNames: p.names},
			}})
			line("BatchGetItem", p.name, err)
		}

		for _, p := range conditions {
			_, err := cl.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String(emptyKeyTable), Item: okKey,
				ConditionExpression: aws.String(p.expr), ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values,
			})
			line("PutItem", p.name, err)

			_, err = cl.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: aws.String(emptyKeyTable), Key: okKey,
				ConditionExpression: aws.String(p.expr), ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values,
			})
			line("DeleteItem", p.name, err)
		}

		return out.String()
	}

	RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		answers := voRun(run)(t, client)
		if os.Getenv("MINIDYN_E2E_DUMP") != "" {
			t.Logf("answers:\n%s", answers)
		}

		return answers
	})
}

// A whitespace-only expression is present, not absent, so DynamoDB Local reports a syntax error
// for it even where the condition fails or the item does not exist (#296).
func TestE2E_ValidationOrder_BlankExpressions(t *testing.T) {
	key := ekItem{"pk": ekS("a"), "sk": ekS("1")}

	run := func(ctx context.Context, cl *dynamodb.Client) string {
		var out strings.Builder

		for _, cond := range []string{"   ", "\t", "attribute_exists(pk)"} {
			_, err := cl.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String(emptyKeyTable), Item: key, ConditionExpression: aws.String(cond),
			})
			fmt.Fprintf(&out, "PutItem %q: %s\n", cond, fuzzErrString(err))

			_, err = cl.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: aws.String(emptyKeyTable), Key: key, ConditionExpression: aws.String(cond),
			})
			fmt.Fprintf(&out, "DeleteItem %q: %s\n", cond, fuzzErrString(err))
		}

		return out.String()
	}

	RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		answers := voRun(run)(t, client)
		if os.Getenv("MINIDYN_E2E_DUMP") != "" {
			t.Logf("answers:\n%s", answers)
		}

		return answers
	})
}

// searchErrCase is one Query or Scan of the select table for TestE2E_ValidationOrder_SearchRequestErrors.
// want is the text the request must fail with, on both engines: the first error in Local's order
// among the ones the request has. A Query starts from "pk = :p" and a Scan from no expression, so a
// case adds only the fields it needs.
type searchErrCase struct {
	name  string
	query func(*dynamodb.QueryInput)
	scan  func(*dynamodb.ScanInput)
	want  string
}

func searchVals(kv ...string) map[string]dynamodbtypes.AttributeValue {
	out := map[string]dynamodbtypes.AttributeValue{}

	for i := 0; i < len(kv); i += 2 {
		out[kv[i]] = &dynamodbtypes.AttributeValueMemberS{Value: kv[i+1]}
	}

	return out
}

// searchErrCases lists requests with two or more problems, so that each adjacent pair of Local's
// order is pinned (#242): the Query order is Limit, the index, names and values without an
// expression, the keys of the names and of the values, the number values, then each expression in
// full (filter, projection, key condition), the unused names and values, a missing key condition,
// ConsistentRead on a GSI and the checks of the key condition's shape. A Scan checks ConsistentRead
// on a GSI right after the index, then the names and values without an expression, and then Limit.
// A syntax error is compared in full, with its token and context (#188), so the position and the
// text both have to match.
func searchErrCases() []searchErrCase {
	const (
		limit      = "Limit must be greater than or equal to 1"
		noIndex    = "The table does not have the specified index: nope"
		consistent = "Consistent reads are not supported on global secondary indexes"
		namesOnly  = "ExpressionAttributeNames can only be specified when using expressions"
		valuesOnly = "ExpressionAttributeValues can only be specified when using expressions"
		badNameKey = `ExpressionAttributeNames contains invalid key: Syntax error; key: "#a-b"`
		badValKey  = `ExpressionAttributeValues contains invalid key: Syntax error; key: ":a-b"`
		badNumber  = "A value provided cannot be converted into a number"
		filterSyn  = "Invalid FilterExpression: Syntax error"
		projSyn    = "Invalid ProjectionExpression: Syntax error"
		kcSyn      = "Invalid KeyConditionExpression: Syntax error"
		undeclName = "An expression attribute name used in the document path is not defined; attribute name: #n"
		undefValue = "An expression attribute value used in expression is not defined; attribute value: :zz"
		unusedName = "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"
		unusedVal  = "Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}"
		noKeyCond  = "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request."
		shape      = "Query condition missed key schema element"
		startKey   = "Exclusive Start Key must have same size as table's key schema"
		operands   = "Invalid FilterExpression: Incorrect number of operands for operator or function; operator or function: attribute_exists, number of operands: 2"
		rangeErr   = "Invalid FilterExpression: List index is not within the allowable range; index: [99999999999]"
	)

	badN := &dynamodbtypes.AttributeValueMemberN{Value: "abc"}
	bad := map[string]dynamodbtypes.AttributeValue{"zz": &dynamodbtypes.AttributeValueMemberS{Value: "x"}}

	// q is a Query that has the key condition and the values of p, and what mod adds.
	q := func(mod func(*dynamodb.QueryInput)) func(*dynamodb.QueryInput) {
		return func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("pk = :p")
			in.ExpressionAttributeValues = searchVals(":p", "p")
			mod(in)
		}
	}
	// qNoKey is a Query without a key condition.
	qNoKey := func(mod func(*dynamodb.QueryInput)) func(*dynamodb.QueryInput) {
		return func(in *dynamodb.QueryInput) { mod(in) }
	}
	filter := func(in *dynamodb.QueryInput, expr string) { in.FilterExpression = aws.String(expr) }
	zero, neg := aws.Int32(0), aws.Int32(-1)

	return []searchErrCase{
		// Query: Limit comes first, before the index, ConsistentRead and the expressions.
		{"QueryLimit0", q(func(in *dynamodb.QueryInput) { in.Limit = zero }), nil, limit},
		{"QueryLimitNegative", q(func(in *dynamodb.QueryInput) { in.Limit = neg }), nil, limit},
		{"QueryLimit0BeforeUnknownIndex", q(func(in *dynamodb.QueryInput) { in.Limit = zero; in.IndexName = aws.String("nope") }), nil, limit},
		{"QueryLimit0BeforeConsistentGSI", qNoKey(func(in *dynamodb.QueryInput) {
			in.Limit = zero
			in.IndexName = aws.String("gko")
			in.ConsistentRead = aws.Bool(true)
		}), nil, limit},
		{"QueryLimit0BeforeNamesWithoutExpression", qNoKey(func(in *dynamodb.QueryInput) {
			in.Limit = zero
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
		}), nil, limit},
		{"QueryLimit0BeforeBadNameKey", q(func(in *dynamodb.QueryInput) {
			in.Limit = zero
			in.ExpressionAttributeNames = map[string]string{"#a-b": "x"}
		}), nil, limit},
		{"QueryLimit0BeforeFilterSyntax", q(func(in *dynamodb.QueryInput) { in.Limit = zero; filter(in, "x = = :p") }), nil, limit},
		{"QueryLimit0BeforeKeyCondSyntax", func(in *dynamodb.QueryInput) {
			in.Limit = zero
			in.KeyConditionExpression = aws.String("pk = = :p")
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, limit},
		{"QueryLimitOne", q(func(in *dynamodb.QueryInput) { in.Limit = aws.Int32(1); filter(in, "x = = :p") }), nil, filterSyn},

		// Query: the index, then names and values that no expression can use.
		{"QueryUnknownIndexBeforeNamesWithoutExpression", qNoKey(func(in *dynamodb.QueryInput) {
			in.IndexName = aws.String("nope")
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
		}), nil, noIndex},
		{"QueryNamesWithoutExpression", qNoKey(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
		}), nil, namesOnly},
		{"QueryNamesBeforeValuesWithoutExpression", qNoKey(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
			in.ExpressionAttributeValues = searchVals(":u", "x")
		}), nil, namesOnly},
		{"QueryValuesWithoutExpression", qNoKey(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeValues = searchVals(":u", "x")
		}), nil, valuesOnly + ": FilterExpression and KeyConditionExpression are null"},
		{"QueryValuesWithoutFilterOrKeyCondition", qNoKey(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeValues = searchVals(":u", "x")
			in.ProjectionExpression = aws.String("a")
		}), nil, valuesOnly + ": FilterExpression and KeyConditionExpression are null"},
		{"QueryNamesWithOnlyProjection", qNoKey(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
			in.ProjectionExpression = aws.String("a")
		}), nil, unusedName},
		{"QueryValuesWithoutExpressionBeforeBadNumber", qNoKey(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeValues = map[string]dynamodbtypes.AttributeValue{":u": badN}
		}), nil, valuesOnly + ": FilterExpression and KeyConditionExpression are null"},
		{"QueryNamesWithoutExpressionBeforeBadKeys", qNoKey(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeNames = map[string]string{"#a-b": "x"}
			in.ExpressionAttributeValues = searchVals(":a-b", "x")
		}), nil, namesOnly},

		// Query: the keys of the names, then of the values, then the number values.
		{"QueryBadNameKey", q(func(in *dynamodb.QueryInput) { in.ExpressionAttributeNames = map[string]string{"#a-b": "x"} }), nil, badNameKey},
		{"QueryBadValueKey", q(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeValues[":a-b"] = &dynamodbtypes.AttributeValueMemberS{Value: "x"}
		}), nil, badValKey},
		{"QueryBadNameKeyBeforeBadValueKey", q(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeNames = map[string]string{"#a-b": "x"}
			in.ExpressionAttributeValues[":a-b"] = &dynamodbtypes.AttributeValueMemberS{Value: "x"}
		}), nil, badNameKey},
		{"QueryBadValueKeyBeforeBadNumber", q(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeValues[":a-b"] = &dynamodbtypes.AttributeValueMemberS{Value: "x"}
			in.ExpressionAttributeValues[":c"] = badN
		}), nil, badValKey},
		{"QueryBadNameKeyBeforeKeyCondSyntax", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("pk = = :p")
			in.ExpressionAttributeNames = map[string]string{"#a-b": "x"}
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, badNameKey},
		{"QueryBadNumberBeforeFilterSyntax", q(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeValues[":c"] = badN
			filter(in, "x = = :p")
		}), nil, badNumber},
		{"QueryNameKeyWithoutHash", q(func(in *dynamodb.QueryInput) { in.ExpressionAttributeNames = map[string]string{"x": "x"} }), nil, `ExpressionAttributeNames contains invalid key: Syntax error; key: "x"`},
		{"QueryValueKeyWithoutColon", q(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeValues["v"] = &dynamodbtypes.AttributeValueMemberS{Value: "x"}
		}), nil, `ExpressionAttributeValues contains invalid key: Syntax error; key: "v"`},

		// Query: each expression in full, filter then projection then key condition.
		{"QueryFilterSyntaxOnly", q(func(in *dynamodb.QueryInput) { filter(in, "x = = :p") }), nil, filterSyn},
		{"QueryFilterSyntaxBeforeProjection", q(func(in *dynamodb.QueryInput) {
			filter(in, "x = = :p")
			in.ProjectionExpression = aws.String("(")
		}), nil, filterSyn},
		{"QueryFilterSyntaxBeforeKeyCond", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("pk = = :p")
			in.FilterExpression = aws.String("x = = :p")
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, filterSyn},
		{"QueryFilterSyntaxBeforeItsUndeclaredName", q(func(in *dynamodb.QueryInput) { filter(in, "#n = = :p") }), nil, filterSyn},
		{"QueryFilterOperandsBeforeItsUndeclaredName", q(func(in *dynamodb.QueryInput) { filter(in, "attribute_exists(x, y) AND #n = :p") }), nil, operands},
		{"QueryFilterOperandsBeforeItsUndefinedValue", q(func(in *dynamodb.QueryInput) { filter(in, "attribute_exists(x, y) AND x = :zz") }), nil, operands},
		{"QueryFilterSyntaxBeforeOperands", q(func(in *dynamodb.QueryInput) { filter(in, "attribute_exists(x, y) AND = :p") }), nil, filterSyn},
		{"QueryFilterRangeBeforeOperands", q(func(in *dynamodb.QueryInput) { filter(in, "attribute_exists(x, y) AND l[99999999999] = :p") }), nil, rangeErr},
		{"QueryFilterRangeBeforeItsUndeclaredName", q(func(in *dynamodb.QueryInput) { filter(in, "l[99999999999] = :p AND #n = :p") }), nil, rangeErr},
		{"QueryFilterSyntaxAfterRange", q(func(in *dynamodb.QueryInput) { filter(in, "l[99999999999] = :p AND = :p") }), nil, filterSyn},
		{"QueryFilterUndeclaredNameFirstInText", q(func(in *dynamodb.QueryInput) { filter(in, "#n = :zz") }), nil, "Invalid FilterExpression: " + undeclName},
		{"QueryFilterUndefinedValueFirstInText", q(func(in *dynamodb.QueryInput) { filter(in, "x = :zz AND #n = :p") }), nil, "Invalid FilterExpression: " + undefValue},
		{"QueryFilterUndeclaredNameBeforeProjectionSyntax", q(func(in *dynamodb.QueryInput) {
			filter(in, "#n = :p")
			in.ProjectionExpression = aws.String("(")
		}), nil, "Invalid FilterExpression: " + undeclName},
		{"QueryFilterUndefinedValueBeforeProjectionUndeclaredName", q(func(in *dynamodb.QueryInput) {
			filter(in, "x = :zz")
			in.ProjectionExpression = aws.String("#n")
		}), nil, "Invalid FilterExpression: " + undefValue},
		{"QueryFilterOperandsBeforeProjectionUndeclaredName", q(func(in *dynamodb.QueryInput) {
			filter(in, "attribute_exists(x, y)")
			in.ProjectionExpression = aws.String("#n")
		}), nil, operands},
		{"QueryFilterUndefinedValueBeforeKeyCondUndeclaredName", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("#n = :p")
			in.FilterExpression = aws.String("x = :zz")
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, "Invalid FilterExpression: " + undefValue},
		{"QueryFilterSyntaxBeforeKeyCondUndeclaredName", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("#n = :p")
			in.FilterExpression = aws.String("x = = :p")
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, filterSyn},
		{"QueryFilterUndeclaredNameBeforeKeyCondRange", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("pk = :p AND l[99999999999] = :p")
			in.FilterExpression = aws.String("#n = :p")
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, "Invalid FilterExpression: " + undeclName},
		{"QueryFilterListIndexBeforeProjection", q(func(in *dynamodb.QueryInput) {
			filter(in, "l[:i] = :p")
			in.ProjectionExpression = aws.String("(")
		}), nil, filterSyn},
		{"QueryProjectionListIndexAfterFilterUndeclaredName", q(func(in *dynamodb.QueryInput) {
			filter(in, "#n = :p")
			in.ProjectionExpression = aws.String("l[:i]")
		}), nil, "Invalid FilterExpression: " + undeclName},
		{"QueryProjectionSyntaxBeforeKeyCondSyntax", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("pk = = :p")
			in.ProjectionExpression = aws.String("(")
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, projSyn},
		{"QueryProjectionUndeclaredNameBeforeKeyCondUndeclaredName", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("#k = :p")
			in.ProjectionExpression = aws.String("#n")
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, "Invalid ProjectionExpression: An expression attribute name used in the document path is not defined; attribute name: #n"},
		{"QueryProjectionRangeBeforeItsUndeclaredName", q(func(in *dynamodb.QueryInput) {
			in.ProjectionExpression = aws.String("#n, l[99999999999]")
		}), nil, "Invalid ProjectionExpression: List index is not within the allowable range; index: [99999999999]"},
		{"QueryKeyCondSyntax", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("pk = = :p")
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, kcSyn},
		{"QueryKeyCondSyntaxBeforeItsUndeclaredName", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("#n = = :p")
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, kcSyn},
		{"QueryKeyCondSyntaxBeforeUnusedName", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("pk = = :p")
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, kcSyn},
		{"QueryKeyCondSyntaxBeforeKeyShape", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("sk = = :p")
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, kcSyn},
		{"QueryKeyCondSyntaxBeforeFilterKeyAttribute", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("pk = = :p")
			in.FilterExpression = aws.String("sk = :p")
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, kcSyn},
		{"QueryKeyCondSyntaxBeforeProjectionNotProjected", func(in *dynamodb.QueryInput) {
			in.IndexName = aws.String("gko")
			in.KeyConditionExpression = aws.String("g = = :p")
			in.ProjectionExpression = aws.String("b")
			in.ExpressionAttributeValues = searchVals(":p", "g")
		}, nil, kcSyn},
		{"QueryKeyCondSyntaxBeforeStartKey", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("pk = = :p")
			in.ExpressionAttributeValues = searchVals(":p", "p")
			in.ExclusiveStartKey = bad
		}, nil, kcSyn},
		{"QueryKeyCondOperandsBeforeUnusedValue", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("pk = :p AND begins_with(sk)")
			in.ExpressionAttributeValues = searchVals(":p", "p", ":u", "x")
		}, nil, "Invalid KeyConditionExpression: Incorrect number of operands for operator or function; operator or function: begins_with, number of operands: 1"},
		{"QueryKeyCondUndeclaredNameBeforeUnusedValue", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("#n = :p")
			in.ExpressionAttributeValues = searchVals(":p", "p", ":u", "x")
		}, nil, "Invalid KeyConditionExpression: " + undeclName},

		// Query: unused names, then unused values, then the rest.
		{"QueryUnusedName", q(func(in *dynamodb.QueryInput) { in.ExpressionAttributeNames = map[string]string{"#u": "x"} }), nil, unusedName},
		{"QueryUnusedValue", q(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeValues[":u"] = &dynamodbtypes.AttributeValueMemberS{Value: "x"}
		}), nil, unusedVal},
		{"QueryUnusedNameBeforeUnusedValue", q(func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
			in.ExpressionAttributeValues[":u"] = &dynamodbtypes.AttributeValueMemberS{Value: "x"}
		}), nil, unusedName},
		{"QueryUnusedValueBeforeKeyShape", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("sk = :p")
			in.ExpressionAttributeValues = searchVals(":p", "p", ":u", "x")
		}, nil, unusedVal},
		{"QueryUnusedValueIsATokenNotASubstring", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("pk = :pp")
			in.ExpressionAttributeValues = searchVals(":pp", "p", ":p", "p")
		}, nil, "Value provided in ExpressionAttributeValues unused in expressions: keys: {:p}"},

		// Query: a missing key condition comes after the unused values and before everything below.
		{"QueryNoKeyCondition", qNoKey(func(in *dynamodb.QueryInput) {}), nil, noKeyCond},
		{"QueryNoKeyConditionWithFilter", qNoKey(func(in *dynamodb.QueryInput) {
			filter(in, "x = :u")
			in.ExpressionAttributeValues = searchVals(":u", "x")
		}), nil, noKeyCond},
		{"QueryNoKeyConditionWithProjection", qNoKey(func(in *dynamodb.QueryInput) { in.ProjectionExpression = aws.String("a") }), nil, noKeyCond},
		{"QueryFilterSyntaxBeforeNoKeyCondition", qNoKey(func(in *dynamodb.QueryInput) {
			filter(in, "= :u")
			in.ExpressionAttributeValues = searchVals(":u", "x")
		}), nil, filterSyn},
		{"QueryProjectionSyntaxBeforeNoKeyCondition", qNoKey(func(in *dynamodb.QueryInput) { in.ProjectionExpression = aws.String("(") }), nil, projSyn},
		{"QueryUnusedNameBeforeNoKeyCondition", qNoKey(func(in *dynamodb.QueryInput) {
			filter(in, "x = :u")
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
			in.ExpressionAttributeValues = searchVals(":u", "x")
		}), nil, unusedName},
		{"QueryNoKeyConditionBeforeConsistentGSI", qNoKey(func(in *dynamodb.QueryInput) {
			in.IndexName = aws.String("gko")
			in.ConsistentRead = aws.Bool(true)
		}), nil, noKeyCond},
		{"QueryNoKeyConditionBeforeStartKey", qNoKey(func(in *dynamodb.QueryInput) { in.ExclusiveStartKey = bad }), nil, noKeyCond},
		{"QueryNoKeyConditionBeforeStartKeyNumber", qNoKey(func(in *dynamodb.QueryInput) {
			in.ExclusiveStartKey = map[string]dynamodbtypes.AttributeValue{"pk": badN}
		}), nil, noKeyCond},
		{"QueryNoKeyConditionBeforeSelect", qNoKey(func(in *dynamodb.QueryInput) { in.Select = dynamodbtypes.Select("BOGUS") }), nil, noKeyCond},
		{"QueryFilterSyntaxBeforeStartKeyNumber", q(func(in *dynamodb.QueryInput) {
			filter(in, "= :p")
			in.ExclusiveStartKey = map[string]dynamodbtypes.AttributeValue{"pk": badN}
		}), nil, filterSyn},
		{"QueryConsistentGSIBeforeKeyShape", func(in *dynamodb.QueryInput) {
			in.IndexName = aws.String("gko")
			in.ConsistentRead = aws.Bool(true)
			in.KeyConditionExpression = aws.String("pk = :p")
			in.ExpressionAttributeValues = searchVals(":p", "g")
		}, nil, consistent},
		{"QueryKeyShape", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("sk = :p")
			in.ExpressionAttributeValues = searchVals(":p", "p")
		}, nil, shape},

		// Scan: the index, ConsistentRead on a GSI, names and values without an expression, Limit.
		{"ScanLimit0", nil, func(in *dynamodb.ScanInput) { in.Limit = zero }, limit},
		{"ScanLimitNegative", nil, func(in *dynamodb.ScanInput) { in.Limit = neg }, limit},
		{"ScanUnknownIndexBeforeLimit0", nil, func(in *dynamodb.ScanInput) { in.Limit = zero; in.IndexName = aws.String("nope") }, noIndex},
		{"ScanConsistentGSIBeforeLimit0", nil, func(in *dynamodb.ScanInput) {
			in.Limit = zero
			in.IndexName = aws.String("gko")
			in.ConsistentRead = aws.Bool(true)
		}, consistent},
		{"ScanConsistentGSIBeforeNamesWithoutExpression", nil, func(in *dynamodb.ScanInput) {
			in.IndexName = aws.String("gko")
			in.ConsistentRead = aws.Bool(true)
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
		}, consistent},
		{"ScanUnknownIndexBeforeNamesWithoutExpression", nil, func(in *dynamodb.ScanInput) {
			in.IndexName = aws.String("nope")
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
		}, noIndex},
		{"ScanNamesWithoutExpressionBeforeLimit0", nil, func(in *dynamodb.ScanInput) {
			in.Limit = zero
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
		}, namesOnly},
		{"ScanValuesWithoutExpressionBeforeLimit0", nil, func(in *dynamodb.ScanInput) {
			in.Limit = zero
			in.ExpressionAttributeValues = searchVals(":u", "x")
		}, valuesOnly},
		{"ScanNamesBeforeValuesWithoutExpression", nil, func(in *dynamodb.ScanInput) {
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
			in.ExpressionAttributeValues = searchVals(":u", "x")
		}, namesOnly},
		{"ScanValuesWithOnlyProjection", nil, func(in *dynamodb.ScanInput) {
			in.ExpressionAttributeValues = searchVals(":u", "x")
			in.ProjectionExpression = aws.String("a")
		}, valuesOnly},
		{"ScanNamesWithOnlyProjection", nil, func(in *dynamodb.ScanInput) {
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
			in.ProjectionExpression = aws.String("a")
		}, unusedName},
		{"ScanLimit0BeforeBadNameKey", nil, func(in *dynamodb.ScanInput) {
			in.Limit = zero
			in.FilterExpression = aws.String("x = x")
			in.ExpressionAttributeNames = map[string]string{"#a-b": "x"}
		}, limit},
		{"ScanLimit0BeforeFilterSyntax", nil, func(in *dynamodb.ScanInput) {
			in.Limit = zero
			in.FilterExpression = aws.String("= x")
		}, limit},
		{"ScanLimit0BeforeStartKey", nil, func(in *dynamodb.ScanInput) { in.Limit = neg; in.ExclusiveStartKey = bad }, limit},
		{"ScanLimit0BeforeSegment", nil, func(in *dynamodb.ScanInput) { in.Limit = zero; in.Segment = aws.Int32(0) }, limit},

		// Scan: keys of the names and values, number values, then the filter and the projection.
		{"ScanBadNameKey", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("x = x")
			in.ExpressionAttributeNames = map[string]string{"#a-b": "x"}
		}, badNameKey},
		{"ScanBadNameKeyBeforeBadValueKey", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("x = :v")
			in.ExpressionAttributeNames = map[string]string{"#a-b": "x"}
			in.ExpressionAttributeValues = searchVals(":v", "x", ":a-b", "x")
		}, badNameKey},
		{"ScanBadValueKeyBeforeBadNumber", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("x = :v")
			in.ExpressionAttributeValues = searchVals(":v", "x", ":a-b", "x")
			in.ExpressionAttributeValues[":c"] = badN
		}, badValKey},
		{"ScanBadNameKeyBeforeFilterSyntax", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("= :v")
			in.ExpressionAttributeNames = map[string]string{"#a-b": "x"}
			in.ExpressionAttributeValues = searchVals(":v", "x")
		}, badNameKey},
		{"ScanBadNumberBeforeFilterSyntax", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("= :v")
			in.ExpressionAttributeValues = map[string]dynamodbtypes.AttributeValue{":v": badN}
		}, badNumber},
		{"ScanFilterSyntax", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("x = = :v")
			in.ExpressionAttributeValues = searchVals(":v", "x")
		}, filterSyn},
		{"ScanFilterUndeclaredName", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("#n = :v")
			in.ExpressionAttributeValues = searchVals(":v", "x")
		}, "Invalid FilterExpression: " + undeclName},
		{"ScanFilterUndefinedValueFirstInText", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("x = :zz AND #n = :v")
			in.ExpressionAttributeValues = searchVals(":v", "x")
		}, "Invalid FilterExpression: " + undefValue},
		{"ScanFilterOperands", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("attribute_exists(x, y) AND #n = :v")
			in.ExpressionAttributeValues = searchVals(":v", "x")
		}, operands},
		{"ScanFilterListIndex", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("l[:i] = :v")
			in.ExpressionAttributeValues = searchVals(":v", "x")
		}, filterSyn},
		{"ScanFilterSyntaxBeforeProjectionSyntax", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("= :v")
			in.ProjectionExpression = aws.String("(")
			in.ExpressionAttributeValues = searchVals(":v", "x")
		}, filterSyn},
		{"ScanFilterUndefinedValueBeforeProjectionUndeclaredName", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("x = :zz")
			in.ProjectionExpression = aws.String("#n")
		}, "Invalid FilterExpression: " + undefValue},
		{"ScanProjectionSyntax", nil, func(in *dynamodb.ScanInput) { in.ProjectionExpression = aws.String("(") }, projSyn},
		// A blank expression is not an absent one: only "" is. Local fails each as a syntax error
		// (and a single name too), on an empty table as on a full one.
		{"ScanBlankFilter", nil, func(in *dynamodb.ScanInput) { in.FilterExpression = aws.String("   ") }, filterSyn},
		{"ScanBlankProjection", nil, func(in *dynamodb.ScanInput) { in.ProjectionExpression = aws.String("   ") }, projSyn},
		{"ScanSingleNameFilter", nil, func(in *dynamodb.ScanInput) { in.FilterExpression = aws.String("x") }, filterSyn},
		{"QueryBlankFilter", q(func(in *dynamodb.QueryInput) { filter(in, "   ") }), nil, filterSyn},
		{"QueryBlankProjection", q(func(in *dynamodb.QueryInput) { in.ProjectionExpression = aws.String("   ") }), nil, projSyn},
		{"QuerySingleNameFilter", q(func(in *dynamodb.QueryInput) { filter(in, "x") }), nil, filterSyn},
		{"QueryBlankKeyCondition", qNoKey(func(in *dynamodb.QueryInput) { in.KeyConditionExpression = aws.String("   ") }), nil, kcSyn},
		{"QuerySingleNameKeyCondition", qNoKey(func(in *dynamodb.QueryInput) { in.KeyConditionExpression = aws.String("pk") }), nil, kcSyn},
		{"ScanProjectionSyntaxBeforeUnusedName", nil, func(in *dynamodb.ScanInput) {
			in.ProjectionExpression = aws.String("(")
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
		}, projSyn},
		{"ScanFilterSyntaxBeforeUnusedValue", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("= :v")
			in.ExpressionAttributeValues = searchVals(":v", "x", ":u", "x")
		}, filterSyn},
		{"ScanUnusedNameBeforeUnusedValue", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("x = :v")
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
			in.ExpressionAttributeValues = searchVals(":v", "x", ":u", "x")
		}, unusedName},
		{"ScanUnusedValueBeforeStartKey", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("x = :v")
			in.ExpressionAttributeValues = searchVals(":v", "x", ":u", "x")
			in.ExclusiveStartKey = bad
		}, unusedVal},
		{"ScanFilterSyntaxBeforeStartKey", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("= :v")
			in.ExpressionAttributeValues = searchVals(":v", "x")
			in.ExclusiveStartKey = bad
		}, filterSyn},
		{"ScanFilterSyntaxBeforeStartKeyNumber", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("= :v")
			in.ExpressionAttributeValues = searchVals(":v", "x")
			in.ExclusiveStartKey = map[string]dynamodbtypes.AttributeValue{"pk": badN}
		}, filterSyn},
		{"ScanFilterSyntaxBeforeSelect", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("= :v")
			in.ExpressionAttributeValues = searchVals(":v", "x")
			in.Select = dynamodbtypes.Select("BOGUS")
		}, filterSyn},
		{"ScanFilterSyntaxBeforeSegment", nil, func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("= :v")
			in.ExpressionAttributeValues = searchVals(":v", "x")
			in.Segment = aws.Int32(0)
		}, filterSyn},
		{"ScanProjectionSyntaxBeforeNotProjected", nil, func(in *dynamodb.ScanInput) {
			in.IndexName = aws.String("gko")
			in.ProjectionExpression = aws.String("(")
		}, projSyn},
	}
}

// Local reports every request error before it reads an item, so each case fails the same way on a
// table with an item and on an empty one (#242).
func TestE2E_ValidationOrder_SearchRequestErrors(t *testing.T) {
	cases := searchErrCases()

	for _, empty := range []bool{false, true} {
		suffix := "WithItem"
		if empty {
			suffix = "EmptyTable"
		}

		t.Run(suffix, func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
						t.Helper()
						ctx := context.Background()

						paritySelectTable(ctx, t, client)

						if empty {
							_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
								TableName: aws.String(paritySelectTableName),
								Key:       map[string]dynamodbtypes.AttributeValue{"pk": fzS("p"), "sk": fzS("s")},
							})
							require.NoError(t, err)
						}

						var got string

						if tc.query != nil {
							in := &dynamodb.QueryInput{TableName: aws.String(paritySelectTableName)}
							tc.query(in)

							_, err := client.Query(ctx, in)
							got = fuzzErrString(err)
						} else {
							in := &dynamodb.ScanInput{TableName: aws.String(paritySelectTableName)}
							tc.scan(in)

							_, err := client.Scan(ctx, in)
							got = fuzzErrString(err)
						}

						// a bad number is worded as real DynamoDB words it by minidyn (#472)
						require.Contains(t, maskText(recordedTextMasks, engineOf(t), got), maskText(recordedTextMasks, engineLocal, tc.want))

						return maskText(recordedTextMasks, engineOf(t), got)
					})
				})
			}
		})
	}
}

// filterKeyNestedCases pins a nested path (pk.x, pk[0]) on a key attribute in a filter (#316):
// Local rejects it in a Query and a Scan alike. Each case is run on every target; nested is
// that target's nested key path, plain its key as a plain attribute and other an attribute that
// is not a key (not projected, on a GSI that keeps only keys).
func filterKeyNestedCases(tests map[string]filterKeyReq) {
	num := &dynamodbtypes.AttributeValueMemberN{Value: "1"}
	set := func(name string, v dynamodbtypes.AttributeValue) func(*dynamodb.QueryInput) {
		return func(in *dynamodb.QueryInput) { in.ExpressionAttributeValues[name] = v }
	}
	sel := func(s dynamodbtypes.Select, projection string) func(*dynamodb.QueryInput) {
		return func(in *dynamodb.QueryInput) {
			in.Select = s
			if projection != "" {
				in.ProjectionExpression = aws.String(projection)
			}
		}
	}
	startKey := func(m map[string]dynamodbtypes.AttributeValue) func(*dynamodb.QueryInput) {
		return func(in *dynamodb.QueryInput) { in.ExclusiveStartKey = m }
	}
	cond := func(c string) func(*dynamodb.QueryInput) {
		return func(in *dynamodb.QueryInput) { in.KeyConditionExpression = aws.String(c) }
	}

	for _, target := range []struct{ idx, nested, plain, other string }{
		{"", "pk.x = :v", "pk = :v", "sk = :v"},
		{"", "sk.x = :v", "sk = :v", "a = :v"},
		{"gko", "g.x = :v", "g = :v", "l = :v"},
		{"gko", "pk.x = :v", "pk = :v", "a = :v"},
		{"lko", "l.x = :v", "l = :v", "g = :v"},
		{"lko", "pk[0] = :v", "pk = :v", "g = :v"},
	} {
		idx, nested := target.idx, target.nested
		with := func(name, filter string, mod func(*dynamodb.QueryInput)) {
			tests["Nested/"+idx+"/"+nested+"/"+name] = filterKeyReq{index: idx, filter: filter, mod: mod}
		}

		with("Plain", nested, nil)
		with("PlainKeyThenNested", target.plain+" AND "+nested, nil)
		with("NestedThenPlainKey", nested+" AND "+target.plain, nil)
		with("NotProjectedThenNested", target.other+" AND "+nested, nil)
		with("NestedThenNotProjected", nested+" AND "+target.other, nil)
		with("UndeclaredFilterName", "#q = :v AND "+nested, nil)
		with("UndefinedFilterValue", nested+" AND "+strings.Replace(target.other, ":v", ":nope", 1), nil)
		with("UnusedValue", nested, set(":u", filterKeyStr("u")))
		with("UnusedName", nested, func(in *dynamodb.QueryInput) { in.ExpressionAttributeNames = map[string]string{"#u": "u"} })
		with("BadKeyCondition", nested, cond("zz = :p"))
		with("EmptyKeyValue", nested, set(":p", filterKeyStr("")))
		with("KeyTypeMismatch", nested, set(":p", num))
		with("ProjectionSyntaxError", nested, sel("", "a,"))
		with("ProjectionUndeclaredName", nested, sel("", "#x"))
		with("ProjectionNotProjected", nested, sel("", "b"))
		with("InvalidSelect", nested, sel("BOGUS", ""))
		with("SpecificWithoutProjection", nested, sel(dynamodbtypes.SelectSpecificAttributes, ""))
		with("CountWithProjection", nested, sel(dynamodbtypes.SelectCount, "a"))
		with("AllProjectedOnTable", nested, sel(dynamodbtypes.SelectAllProjectedAttributes, ""))
		with("ConsistentRead", nested, func(in *dynamodb.QueryInput) { in.ConsistentRead = aws.Bool(true) })
		with("StartKeyMissingAttribute", nested, startKey(map[string]dynamodbtypes.AttributeValue{"pk": filterKeyStr("p")}))
		with("StartKeyWrongType", nested, startKey(map[string]dynamodbtypes.AttributeValue{
			"pk": num, "sk": filterKeyStr("s"), "g": filterKeyStr("g"), "l": filterKeyStr("l"),
		}))
		with("StartKeyOffCondition", nested, startKey(map[string]dynamodbtypes.AttributeValue{
			"pk": filterKeyStr("zz"), "sk": filterKeyStr("s"), "g": filterKeyStr("zz"), "l": filterKeyStr("l"),
		}))

		tests["Nested/"+idx+"/"+nested+"/ScanPlain"] = filterKeyReq{index: idx, filter: nested, scan: true}
		tests["Nested/"+idx+"/"+nested+"/ScanBadSegment"] = filterKeyReq{
			index: idx, filter: nested, scan: true,
			smod: func(in *dynamodb.ScanInput) { in.Segment = aws.Int32(5); in.TotalSegments = aws.Int32(2) },
		}
		tests["Nested/"+idx+"/"+nested+"/ScanSegmentOnly"] = filterKeyReq{
			index: idx, filter: nested, scan: true,
			smod: func(in *dynamodb.ScanInput) { in.Segment = aws.Int32(1) },
		}
		tests["Nested/"+idx+"/"+nested+"/ScanInvalidSelect"] = filterKeyReq{
			index: idx, filter: nested, scan: true,
			smod: func(in *dynamodb.ScanInput) { in.Select = "BOGUS" },
		}
		tests["Nested/"+idx+"/"+nested+"/ScanCountWithProjection"] = filterKeyReq{
			index: idx, filter: nested, scan: true,
			smod: func(in *dynamodb.ScanInput) {
				in.Select = dynamodbtypes.SelectCount
				in.ProjectionExpression = aws.String("a")
			},
		}
		tests["Nested/"+idx+"/"+nested+"/ScanProjectionNotProjected"] = filterKeyReq{
			index: idx, filter: nested, scan: true,
			smod: func(in *dynamodb.ScanInput) { in.ProjectionExpression = aws.String("b") },
		}
		tests["Nested/"+idx+"/"+nested+"/ScanProjectionSyntax"] = filterKeyReq{
			index: idx, filter: nested, scan: true,
			smod: func(in *dynamodb.ScanInput) { in.ProjectionExpression = aws.String("a,") },
		}
		tests["Nested/"+idx+"/"+nested+"/ScanConsistentRead"] = filterKeyReq{
			index: idx, filter: nested, scan: true,
			smod: func(in *dynamodb.ScanInput) { in.ConsistentRead = aws.Bool(true) },
		}
		tests["Nested/"+idx+"/"+nested+"/ScanStartKey"] = filterKeyReq{
			index: idx, filter: nested, scan: true,
			smod: func(in *dynamodb.ScanInput) {
				in.ExclusiveStartKey = map[string]dynamodbtypes.AttributeValue{"pk": filterKeyStr("p")}
			},
		}
	}

	tests["Nested/UnknownIndex"] = filterKeyReq{index: "nope", filter: "pk.x = :v"}
	tests["Nested/ScanUnknownIndex"] = filterKeyReq{index: "nope", filter: "pk.x = :v", scan: true}
}

// filterKeyNestedExprCases probes nested key paths in the key condition and the projection.
func filterKeyNestedExprCases(tests map[string]filterKeyReq) {
	cond := func(c string, names map[string]string) func(*dynamodb.QueryInput) {
		return func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String(c)
			in.ExpressionAttributeNames = names
		}
	}
	proj := func(p string, names map[string]string) func(*dynamodb.QueryInput) {
		return func(in *dynamodb.QueryInput) {
			in.ProjectionExpression = aws.String(p)
			in.ExpressionAttributeNames = names
		}
	}
	sproj := func(p string, names map[string]string) func(*dynamodb.ScanInput) {
		return func(in *dynamodb.ScanInput) {
			in.ProjectionExpression = aws.String(p)
			in.ExpressionAttributeNames = names
		}
	}

	for _, idx := range []string{"", "gko", "lko"} {
		for name, c := range map[string]string{
			"KCHashDot": "pk.x = :p", "KCHashIdx": "pk[0] = :p", "KCGDot": "g.x = :p", "KCLDot": "l.x = :p",
			"KCRangeDot": "pk = :p AND sk.x = :p", "KCRangeLDot": "pk = :p AND l.x = :p", "KCGRange": "g = :p AND sk.x = :p",
			"KCBeginsDot":  "pk = :p AND begins_with(sk.x, :p)",
			"KCBothNested": "pk.x = :p AND sk.x = :p", "KCDotThenPlain": "pk.x = :p AND sk = :p",
		} {
			tests["NestedExpr/"+idx+"/"+name] = filterKeyReq{index: idx, filter: "a = :v", mod: cond(c, nil)}
			tests["NestedExpr/"+idx+"/"+name+"/WithNestedFilter"] = filterKeyReq{index: idx, filter: "g.x = :v", mod: cond(c, nil)}
		}

		tests["NestedExpr/"+idx+"/KCNamed"] = filterKeyReq{index: idx, filter: "a = :v", mod: cond("#k.x = :p", map[string]string{"#k": "pk"})}
		tests["NestedExpr/"+idx+"/KCNamedBoth"] = filterKeyReq{index: idx, filter: "a = :v", mod: cond("#k.#m = :p", map[string]string{"#k": "pk", "#m": "x"})}

		for name, p := range map[string]string{
			"PNone": "a", "PNonKeyDot": "a.x", "PPkDot": "pk.x", "PPkIdx": "pk[0]", "PSkDot": "sk.x", "PGDot": "g.x",
			"PLDot": "l.x", "PKeyAndDot": "pk, g.x", "PDotAndKey": "g.x, pk", "PNotProjected": "b, g.x",
		} {
			tests["NestedExpr/"+idx+"/"+name] = filterKeyReq{index: idx, filter: "a = :v", mod: proj(p, nil)}
			tests["NestedExpr/"+idx+"/"+name+"/Scan"] = filterKeyReq{index: idx, filter: "a = :v", scan: true, smod: sproj(p, nil)}
			tests["NestedExpr/"+idx+"/"+name+"/NestedFilter"] = filterKeyReq{index: idx, filter: "g.x = :v", mod: proj(p, nil)}
		}

		tests["NestedExpr/"+idx+"/PNamed"] = filterKeyReq{index: idx, filter: "a = :v", mod: proj("#k.x", map[string]string{"#k": "pk"})}
	}
}

// filterKeyNestedOrderCases pins where the nested key check of the key condition and the
// projection sits, per target. kcn is a nested key condition, pn a nested projection.
func filterKeyNestedOrderCases(tests map[string]filterKeyReq) {
	num := &dynamodbtypes.AttributeValueMemberN{Value: "1"}

	for _, target := range []struct{ idx, nf, kcn, pn, pn2, plain, other string }{
		{"", "pk.x = :v", "pk.x = :p", "sk.x", "pk.x", "pk = :v", "b = :v"},
		{"gko", "g.x = :v", "g.x = :p", "g.x", "pk.x", "g = :v", "b = :v"},
		{"lko", "l.x = :v", "pk.x = :p", "l.x", "g.x", "l = :v", "b = :v"},
	} {
		idx := target.idx
		add := func(name, filter string, mod func(*dynamodb.QueryInput)) {
			tests["NestedOrder/"+idx+"/"+name] = filterKeyReq{index: idx, filter: filter, mod: mod}
		}
		with := func(kc, proj string, extra func(*dynamodb.QueryInput)) func(*dynamodb.QueryInput) {
			return func(in *dynamodb.QueryInput) {
				if kc != "" {
					in.KeyConditionExpression = aws.String(kc)
				}

				if proj != "" {
					in.ProjectionExpression = aws.String(proj)
				}

				if extra != nil {
					extra(in)
				}
			}
		}
		cr := func(in *dynamodb.QueryInput) { in.ConsistentRead = aws.Bool(true) }
		sk := func(in *dynamodb.QueryInput) {
			in.ExclusiveStartKey = map[string]dynamodbtypes.AttributeValue{"pk": filterKeyStr("p")}
		}
		badSel := func(in *dynamodb.QueryInput) { in.Select = "BOGUS" }
		count := func(in *dynamodb.QueryInput) { in.Select = dynamodbtypes.SelectCount }
		emptyP := func(in *dynamodb.QueryInput) { in.ExpressionAttributeValues[":p"] = filterKeyStr("") }
		numP := func(in *dynamodb.QueryInput) { in.ExpressionAttributeValues[":p"] = num }

		add("CRProjSyntax", "a = :v", with("", "a,", cr))
		add("CRProjUndeclared", "a = :v", with("", "#x", cr))
		add("NestedFilterCRProjSyntax", target.nf, with("", "a,", cr))
		add("NestedFilterCRProjUndeclared", target.nf, with("", "#x", cr))
		add("NestedFilterCR", target.nf, with("", "", cr))

		add("KC", "a = :v", with(target.kcn, "", nil))
		add("KCProjSyntax", "a = :v", with(target.kcn, "a,", nil))
		add("KCProjUndeclared", "a = :v", with(target.kcn, "#x", nil))
		add("KCCR", "a = :v", with(target.kcn, "", cr))
		add("KCStartKey", "a = :v", with(target.kcn, "", sk))
		add("KCInvalidSelect", "a = :v", with(target.kcn, "", badSel))
		add("KCPlainKeyFilter", target.plain, with(target.kcn, "", nil))
		add("KCNotProjectedFilter", target.other, with(target.kcn, "", nil))
		add("KCNestedProjection", "a = :v", with(target.kcn, target.pn, nil))
		add("KCNotProjectedProjection", "a = :v", with(target.kcn, "b", nil))
		add("KCEmptyValue", "a = :v", with(target.kcn, "", emptyP))
		add("KCTypeMismatch", "a = :v", with(target.kcn, "", numP))
		add("KCNestedFilter", target.nf, with(target.kcn, "", nil))
		add("NestedFilterKCUndeclaredName", target.nf, with("#q = :p", "", nil))
		add("NestedProjectionKCUndefinedValue", "a = :v", with("pk = :nope", target.pn, nil))
		add("KCNestedFilterAndProjection", target.nf, with(target.kcn, target.pn2, nil))

		// A syntax error of one expression comes before a nested key path in another (#242, #316).
		add("NestedFilterKCSyntax", target.nf, with("pk = ", "", nil))
		add("NestedFilterKCSyntaxNestedProjection", target.nf, with("pk = ", target.pn, nil))
		add("FilterSyntaxNestedProjection", strings.TrimSuffix(target.nf, ":v"), with("", target.pn, nil))
		add("FilterSyntaxNestedKC", strings.TrimSuffix(target.nf, ":v"), with(target.kcn, "", nil))

		add("P", "a = :v", with("", target.pn, nil))
		add("PBadKC", "a = :v", with("zz = :p", target.pn, nil))
		add("PEmptyValue", "a = :v", with("", target.pn, emptyP))
		add("PTypeMismatch", "a = :v", with("", target.pn, numP))
		add("PStartKey", "a = :v", with("", target.pn, sk))
		add("PInvalidSelect", "a = :v", with("", target.pn, badSel))
		add("PCount", "a = :v", with("", target.pn, count))
		add("PSpecific", "a = :v", with("", target.pn, func(in *dynamodb.QueryInput) { in.Select = dynamodbtypes.SelectSpecificAttributes }))
		add("PCR", "a = :v", with("", target.pn, cr))
		add("PPlainKeyFilter", target.plain, with("", target.pn, nil))
		add("PNotProjectedFilter", target.other, with("", target.pn, nil))
		add("PNotProjectedProjection", "a = :v", with("", "b, "+target.pn, nil))
		add("PNestedFilter", target.nf, with("", target.pn2, nil))

		for name, p := range map[string]string{
			"PMulti1": "g.x, pk.x", "PMulti2": "pk.x, g.x", "PMulti3": "sk.x, pk.x", "PMulti4": "l.x, g.x",
			"PMulti5": "g.x, l.x", "PMulti6": "sk.x, g.x", "PMulti7": "l.x, sk.x", "PMulti8": "l.x, pk.x",
		} {
			add(name, "a = :v", with("", p, nil))
		}

		scan := func(name string, filter string, mod func(*dynamodb.ScanInput)) {
			tests["NestedOrder/"+idx+"/Scan"+name] = filterKeyReq{index: idx, filter: filter, scan: true, smod: mod}
		}
		sp := func(extra func(*dynamodb.ScanInput)) func(*dynamodb.ScanInput) {
			return func(in *dynamodb.ScanInput) {
				in.ProjectionExpression = aws.String(target.pn)
				if extra != nil {
					extra(in)
				}
			}
		}

		scan("P", "a = :v", sp(nil))
		scan("FilterSyntaxNestedProjection", strings.TrimSuffix(target.nf, ":v"), sp(nil))
		scan("PBadSegment", "a = :v", sp(func(in *dynamodb.ScanInput) { in.Segment = aws.Int32(5); in.TotalSegments = aws.Int32(2) }))
		scan("PSegmentOnly", "a = :v", sp(func(in *dynamodb.ScanInput) { in.Segment = aws.Int32(1) }))
		scan("PInvalidSelect", "a = :v", sp(func(in *dynamodb.ScanInput) { in.Select = "BOGUS" }))
		scan("PCount", "a = :v", sp(func(in *dynamodb.ScanInput) { in.Select = dynamodbtypes.SelectCount }))
		scan("PCR", "a = :v", sp(func(in *dynamodb.ScanInput) { in.ConsistentRead = aws.Bool(true) }))
		scan("PStartKey", "a = :v", sp(func(in *dynamodb.ScanInput) {
			in.ExclusiveStartKey = map[string]dynamodbtypes.AttributeValue{"pk": filterKeyStr("p")}
		}))
		scan("PNotProjectedProjection", "a = :v", func(in *dynamodb.ScanInput) { in.ProjectionExpression = aws.String("b, " + target.pn) })
		scan("PNestedFilter", target.nf, func(in *dynamodb.ScanInput) { in.ProjectionExpression = aws.String(target.pn2) })
		scan("PNotProjectedFilter", target.other, sp(nil))
	}
}

// filterKeyNestedNonKeyCases pins a nested path on an attribute that is not a key in a Query's
// key condition (a.x = :p), which Local rejects with its own text, and where that check sits
// among the others of the key condition. "{k}" is the target's key condition on its hash key.
func filterKeyNestedNonKeyCases(tests map[string]filterKeyReq) {
	cond := func(c string, names map[string]string) func(*dynamodb.QueryInput) {
		return func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String(c)
			in.ExpressionAttributeNames = names
		}
	}

	for _, idx := range []string{"", "gko", "lko"} {
		hash := strings.Replace(filterKeyConds[idx][0], " = :p", "", 1)

		for name, c := range map[string]string{
			"Alone": "a.x = :p", "ListIndex": "a[0] = :p", "Deep": "a.x.y = :p", "DeepList": "a[0].x = :p",
			"AfterKey": "{k} = :p AND a.x = :p", "BeforeKey": "a.x = :p AND {k} = :p",
			"WithRange": "{k} = :p AND sk.x = :p", "Less": "{k} = :p AND a.x < :p", "Between": "{k} = :p AND a.x BETWEEN :p AND :p",
			"BeginsWith": "{k} = :p AND begins_with(a.x, :p)", "BeginsWithValueFirst": "{k} = :p AND begins_with(:p, a.x)",
			"BetweenSize": "{k} = :p AND sk BETWEEN :p AND size(x)",
			"ValueSide":   ":p = a.x", "TwoNested": "a.x = :p AND b.y = :p", "NestedBothSides": "a.x = b.y",
			"AgainstName": "{k} = :p AND a.x = sk", "AgainstSize": "{k} = :p AND a.x = size(b)",
			"SizeThenNested": "size(b) = :p AND a.x = :p", "NestedThenSize": "a.x = :p AND size(b) = :p",
			"NoKeyAttributeThenNested": ":p = :p AND a.x = :p", "NestedThenNoKeyAttribute": "a.x = :p AND :p = :p",
			"InvalidOperatorThenNested": "{k} = :p AND sk <> :p AND a.x = :p", "NestedThenInvalidOperator": "a.x = :p AND {k} = :p AND sk <> :p",
			"NotEqualNested": "{k} = :p AND a.x <> :p", "Or": "a.x = :p OR {k} = :p", "Not": "NOT a.x = :p",
			"In": "a.x IN (:p, :p)", "AttributeExists": "{k} = :p AND attribute_exists(a.x)", "Contains": "{k} = :p AND contains(a.x, :p)",
			"ThreeConditions": "{k} = :p AND sk = :p AND a.x = :p", "TwoOnOneKey": "{k} = :p AND sk > :p AND sk < :p AND a.x = :p",
			"MissingKeyThenNested": "sk = :p AND a.x = :p", "ManyNamesThenNested": "{k} = sk AND a.x = :p",
			"NestedThenManyNames":          "a.x = :p AND {k} = sk",
			"DuplicateThenInvalidOperator": "{k} = :p AND sk > :p AND sk < :p AND sk <> :p",
			"DuplicateThenNoKeyAttribute":  "{k} = :p AND sk > :p AND sk < :p AND :p = :p",
			"DuplicateThenManyNames":       "{k} = :p AND sk > :p AND sk < :p AND sk = {k}",
			"DuplicateThenSize":            "{k} = :p AND sk > :p AND sk < :p AND size(b) = :p",
			"BeginsWithNestedValue":        "{k} = :p AND begins_with(sk, a.x)",
		} {
			c = strings.ReplaceAll(c, "{k}", hash)
			tests["NestedNonKey/"+idx+"/"+name] = filterKeyReq{index: idx, filter: "a = :v", mod: cond(c, nil)}
			tests["NestedNonKey/"+idx+"/"+name+"/NestedFilter"] = filterKeyReq{index: idx, filter: "g.x = :v", mod: cond(c, nil)}
			tests["NestedNonKey/"+idx+"/"+name+"/NestedProjection"] = filterKeyReq{index: idx, filter: "a = :v", mod: func(in *dynamodb.QueryInput) {
				cond(c, nil)(in)
				in.ProjectionExpression = aws.String("pk.x")
			}}
			tests["NestedNonKey/"+idx+"/"+name+"/ConsistentRead"] = filterKeyReq{index: idx, filter: "a = :v", mod: func(in *dynamodb.QueryInput) {
				cond(c, nil)(in)
				in.ConsistentRead = aws.Bool(true)
			}}
			tests["NestedNonKey/"+idx+"/"+name+"/StartKey"] = filterKeyReq{index: idx, filter: "a = :v", mod: func(in *dynamodb.QueryInput) {
				cond(c, nil)(in)
				in.ExclusiveStartKey = map[string]dynamodbtypes.AttributeValue{"pk": filterKeyStr("p")}
			}}
		}

		tests["NestedNonKey/"+idx+"/Named"] = filterKeyReq{index: idx, filter: "a = :v", mod: cond("#n.x = :p", map[string]string{"#n": "a"})}
		tests["NestedNonKey/"+idx+"/NamedBoth"] = filterKeyReq{index: idx, filter: "a = :v", mod: cond("#n.#m = :p", map[string]string{"#n": "a", "#m": "x"})}
		tests["NestedNonKey/"+idx+"/UndeclaredName"] = filterKeyReq{index: idx, filter: "a = :v", mod: cond("#n.x = :p", nil)}
		tests["NestedNonKey/"+idx+"/UndefinedValue"] = filterKeyReq{index: idx, filter: "a = :v", mod: cond("a.x = :nope", nil)}
	}
}

// nestedKeyIndex is an index of a table of TestE2E_ValidationOrder_NestedKeyIndexOrder.
type nestedKeyIndex struct {
	name, hash, rng string
	local           bool
}

// nestedKeyTables are tables whose nested key paths DynamoDB Local and minidyn must name in the
// same order. A filter that goes into every key attribute is rejected naming the first of them,
// then the next once that one is left out, and so on: the table's keys pk and sk, then the keys
// of the local indexes, then those of the global ones, the hash key of an index before its range
// key. Each table has one index of a kind, so the names do not matter: "zzz" is a local index and
// "aaa" a global one.
var nestedKeyTables = map[string][]nestedKeyIndex{
	"nkgsi":      {{name: "ix1", hash: "h1"}},
	"nkgsirange": {{name: "ix1", hash: "h1", rng: "r1"}},
	"nklsi":      {{name: "ix1", hash: "pk", rng: "l1", local: true}},
	"nklsigsi":   {{name: "ix1", hash: "h1"}, {name: "ix2", hash: "pk", rng: "l1", local: true}},
	"nkkinds":    {{name: "aaa", hash: "h1", rng: "r1"}, {name: "zzz", hash: "pk", rng: "l1", local: true}},
	"nkkindsrev": {{name: "zzz", hash: "h1", rng: "r1"}, {name: "aaa", hash: "pk", rng: "l1", local: true}},
}

// nestedKeyDivergentTables have several indexes of one kind, where DynamoDB Local goes through
// them in the order of a Java HashMap of their names ("ix2" comes before "ix1" before "ix3", and
// "idxB" before "idxA", whatever the order they were declared in; names that hash alike keep it)
// and minidyn in the order of their names. See nestedKeyDivergentOrder and "Intentional
// divergences" in e2e/README.md.
var nestedKeyDivergentTables = map[string][]nestedKeyIndex{
	"nkgsiabc":    {{name: "ix1", hash: "h1"}, {name: "ix3", hash: "h3"}, {name: "ix2", hash: "h2"}},
	"nkgsicba":    {{name: "ix2", hash: "h2"}, {name: "ix3", hash: "h3"}, {name: "ix1", hash: "h1"}},
	"nkgsiab":     {{name: "idxA", hash: "h1"}, {name: "idxB", hash: "h2"}},
	"nkgsiba":     {{name: "idxB", hash: "h2"}, {name: "idxA", hash: "h1"}},
	"nkgsirange2": {{name: "ix1", hash: "h1", rng: "r1"}, {name: "ix2", hash: "h2", rng: "r2"}},
	"nkmixed": {
		{name: "ix3", hash: "h3", rng: "r3"},
		{name: "ix1", hash: "pk", rng: "l1", local: true},
		{name: "ix2", hash: "pk", rng: "l2", local: true},
	},
	"nktie":  {{name: "BBBB", hash: "h1"}, {name: "AaBB", hash: "h2"}, {name: "AaAa", hash: "h3"}},
	"nktie2": {{name: "AaAa", hash: "h1"}, {name: "BBBB", hash: "h2"}, {name: "AaBB", hash: "h3"}},
	"nkmany": { // 13 indexes: Java's HashMap doubles its table at the 13th
		{name: "BABA", hash: "h1"},
		{name: "aBAaBAa", hash: "h2"},
		{name: "baBBBB", hash: "h3"},
		{name: "AbABbAA", hash: "h4"},
		{name: "abbBbb", hash: "h5"},
		{name: "abBAaa", hash: "h6"},
		{name: "aaAa", hash: "h7"},
		{name: "abAAb", hash: "h8"},
		{name: "BAba", hash: "h9"},
		{name: "AbaAbb", hash: "h10"},
		{name: "aBAABBa", hash: "h11"},
		{name: "aaBaab", hash: "h12"},
		{name: "BbAbA", hash: "h13"},
	},
	"nklocal": {
		{name: "aaBB", hash: "pk", rng: "l1", local: true},
		{name: "aaAab", hash: "pk", rng: "l2", local: true},
		{name: "ix1", hash: "h1"},
	},
}

// nestedKeyNamed picks the attribute out of the error of a nested key path.
var nestedKeyNamed = regexp.MustCompile(`must be scalars.*: (?:Key|IndexKey): (\w+)`)

func nestedKeyCreateTable(ctx context.Context, t *testing.T, client *dynamodb.Client, name string, indexes []nestedKeyIndex) []string {
	t.Helper()

	defs := map[string]bool{"pk": true, "sk": true}
	attrs := []string{"pk", "sk"}
	add := func(a string) {
		if !defs[a] {
			defs[a] = true
			attrs = append(attrs, a)
		}
	}
	key := func(a string, kt dynamodbtypes.KeyType) dynamodbtypes.KeySchemaElement {
		return dynamodbtypes.KeySchemaElement{AttributeName: aws.String(a), KeyType: kt}
	}
	all := &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll}

	in := &dynamodb.CreateTableInput{
		TableName:   aws.String(name),
		BillingMode: dynamodbtypes.BillingModePayPerRequest,
		KeySchema:   []dynamodbtypes.KeySchemaElement{key("pk", dynamodbtypes.KeyTypeHash), key("sk", dynamodbtypes.KeyTypeRange)},
	}

	for _, ix := range indexes {
		ks := []dynamodbtypes.KeySchemaElement{key(ix.hash, dynamodbtypes.KeyTypeHash)}

		add(ix.hash)

		if ix.rng != "" {
			ks = append(ks, key(ix.rng, dynamodbtypes.KeyTypeRange))
			add(ix.rng)
		}

		if ix.local {
			in.LocalSecondaryIndexes = append(in.LocalSecondaryIndexes, dynamodbtypes.LocalSecondaryIndex{
				IndexName: aws.String(ix.name), KeySchema: ks, Projection: all,
			})

			continue
		}

		in.GlobalSecondaryIndexes = append(in.GlobalSecondaryIndexes, dynamodbtypes.GlobalSecondaryIndex{
			IndexName: aws.String(ix.name), KeySchema: ks, Projection: all,
		})
	}

	for _, a := range attrs {
		in.AttributeDefinitions = append(in.AttributeDefinitions, dynamodbtypes.AttributeDefinition{
			AttributeName: aws.String(a), AttributeType: dynamodbtypes.ScalarAttributeTypeS,
		})
	}

	_, err := client.CreateTable(ctx, in)
	require.NoError(t, err)

	return attrs
}

// nestedKeyOrder returns the key attributes in the order a filter that goes into all of attrs
// has them named: the one in the error, then the one of the next error once that one is left out.
func nestedKeyOrder(ctx context.Context, client *dynamodb.Client, table string, attrs []string, scan bool) []string {
	remaining := slices.Clone(attrs)

	var order []string

	for len(remaining) > 0 {
		parts := make([]string, len(remaining))
		for i, a := range remaining {
			parts[i] = a + ".x = :v"
		}

		res := filterKeyReq{table: table, filter: strings.Join(parts, " AND "), scan: scan}.run(ctx, client)

		m := nestedKeyNamed.FindStringSubmatch(res)
		if m == nil {
			return append(order, res)
		}

		order = append(order, m[1])
		remaining = slices.DeleteFunc(remaining, func(a string) bool { return a == m[1] })
	}

	return order
}

// A nested path on a key attribute is rejected naming the first key attribute in the order of
// nestedKeyTables, which both engines follow. The key attribute is the same in a Query and in a
// Scan, and whichever index is read.
func TestE2E_ValidationOrder_NestedKeyIndexOrder(t *testing.T) {
	names := make([]string, 0, len(nestedKeyTables))
	for name := range nestedKeyTables {
		names = append(names, name)
	}

	sort.Strings(names)

	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()
		ctx := context.Background()

		var out []string

		for _, name := range names {
			attrs := nestedKeyCreateTable(ctx, t, client, name, nestedKeyTables[name])

			for _, scan := range []bool{true, false} {
				order := nestedKeyOrder(ctx, client, name, attrs, scan)
				out = append(out, fmt.Sprintf("%s scan=%v: %s", name, scan, strings.Join(order, " / ")))
			}
		}

		return out
	})
}

// nestedKeyDivergentOrder is the order each engine names the key attributes of the tables of
// nestedKeyDivergentTables in (the same in a Query and in a Scan): the table's keys, the local
// indexes' and the global ones', the indexes of a kind in Local's Java HashMap order and in
// minidyn's order of their names. It is an intentional divergence: DynamoDB does not document the
// order and the walk of a HashMap of index names is Local's implementation detail, so minidyn
// does not copy it (#316, listed on #224).
var nestedKeyDivergentOrder = map[string]struct{ minidyn, local string }{
	"nkgsiab":     {minidyn: "pk / sk / h1 / h2", local: "pk / sk / h2 / h1"},
	"nkgsiabc":    {minidyn: "pk / sk / h1 / h2 / h3", local: "pk / sk / h2 / h1 / h3"},
	"nkgsiba":     {minidyn: "pk / sk / h1 / h2", local: "pk / sk / h2 / h1"},
	"nkgsicba":    {minidyn: "pk / sk / h1 / h2 / h3", local: "pk / sk / h2 / h1 / h3"},
	"nkgsirange2": {minidyn: "pk / sk / h1 / r1 / h2 / r2", local: "pk / sk / h2 / r2 / h1 / r1"},
	"nklocal":     {minidyn: "pk / sk / l2 / l1 / h1", local: "pk / sk / l2 / l1 / h1"},
	"nkmany":      {minidyn: "pk / sk / h4 / h10 / h1 / h9 / h13 / h11 / h2 / h7 / h12 / h8 / h6 / h5 / h3", local: "pk / sk / h1 / h9 / h4 / h8 / h6 / h7 / h11 / h3 / h13 / h5 / h2 / h10 / h12"},
	"nkmixed":     {minidyn: "pk / sk / l1 / l2 / h3 / r3", local: "pk / sk / l2 / l1 / h3 / r3"},
	"nktie":       {minidyn: "pk / sk / h3 / h2 / h1", local: "pk / sk / h1 / h2 / h3"},
	"nktie2":      {minidyn: "pk / sk / h1 / h3 / h2", local: "pk / sk / h1 / h2 / h3"},
}

// TestE2E_ValidationOrder_NestedKeyIndexOrderDivergence asserts the order of nestedKeyDivergentOrder
// on each engine. They differ for most tables, as their names do not sort like Local's HashMap
// does (nklocal is one of the few where they happen to agree). See "Intentional divergences" in
// e2e/README.md.
func TestE2E_ValidationOrder_NestedKeyIndexOrderDivergence(t *testing.T) {
	names := make([]string, 0, len(nestedKeyDivergentTables))
	for name := range nestedKeyDivergentTables {
		names = append(names, name)
	}

	sort.Strings(names)

	for engine, endpoint := range map[string]func(*testing.T) string{
		"minidyn":        setupMinidynEndpoint,
		"dynamodb-local": setupDynamoDBLocalEndpoint,
	} {
		t.Run(engine, func(t *testing.T) {
			client := newSDKClient(t, endpoint(t))
			ctx := context.Background()

			for _, name := range names {
				attrs := nestedKeyCreateTable(ctx, t, client, name, nestedKeyDivergentTables[name])
				want := nestedKeyDivergentOrder[name].minidyn

				if engine == "dynamodb-local" {
					want = nestedKeyDivergentOrder[name].local
				}

				for _, scan := range []bool{true, false} {
					got := strings.Join(nestedKeyOrder(ctx, client, name, attrs, scan), " / ")
					require.Equal(t, want, got, "table %s, scan=%v", name, scan)
				}
			}
		})
	}
}
