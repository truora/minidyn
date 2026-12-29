package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// The steps of the order of PutItem, DeleteItem and GetItem (#243), one pair of problems at a
// time, that TestE2E_ValidationOrderCore does not pin: ReturnValues against the maps sent with no
// expression, those maps against the numbers of the item, the keys of the placeholders against
// the numbers of the condition values, those numbers against the syntax and the unused names and
// values, the key against the expression's problems, and a placeholder used only as part of
// another one ("#aa" does not use "#a").
type orderStep struct {
	name   string
	table  *string
	key    ekItem
	cond   string
	names  map[string]string
	vals   ekItem
	rv, mo string
	// known is the issue of a case where minidyn still differs.
	known string
}

func TestE2E_ValidationOrderCoreSteps(t *testing.T) { //nolint:gocognit // one table of independent parity cases
	ahead := map[string]enumAhead{
		"PutNamesNoCondRVOCCF":    {enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: ExpressionAttributeNames can only be specified when using expressions"},
		"DeleteNamesNoCondRVOCCF": {enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: ExpressionAttributeNames can only be specified when using expressions"},
	}

	tbl := aws.String(emptyKeyTable)
	missing := aws.String("no-such-table")
	okKey := ekItem{"pk": ekS("a"), "sk": ekS("1")}
	noSK := ekItem{"pk": ekS("a")}
	badNumber := &dynamodbtypes.AttributeValueMemberN{Value: "abc"}
	itemBadNumber := ekItem{"pk": ekS("a"), "sk": ekS("1"), "n": badNumber}
	bogus := "BOGUS"
	unusedName := map[string]string{"#u": "u"}
	badNameKey := map[string]string{"a": "a"}
	uy := ekItem{":u": ekS("y")}
	vx := ekItem{":v": ekS("x")}
	badNumberValue := ekItem{":v": badNumber}

	puts := []orderStep{
		{name: "PutBadRVValuesNoCond", table: tbl, key: okKey, vals: uy, rv: bogus},
		{name: "PutBadRVNamesNoCond", table: tbl, key: okKey, names: unusedName, rv: bogus},
		{name: "PutNamesNoCondMissingKey", table: tbl, key: noSK, names: unusedName},
		{name: "PutNamesNoCondRVOCCF", table: tbl, key: okKey, names: unusedName, mo: bogus},
		{name: "PutValuesNoCondItemBadNumber", table: tbl, key: itemBadNumber, vals: uy},
		{name: "PutNamesNoCondItemBadNumber", table: tbl, key: itemBadNumber, names: unusedName},
		{name: "PutBadValueKeyBadNumberValue", table: tbl, key: okKey, cond: "n = :v", vals: ekItem{":v": badNumber, "a": ekS("x")}},
		{name: "PutBadNameKeyBadNumberValue", table: tbl, key: okKey, cond: "n = :v", names: badNameKey, vals: badNumberValue},
		{name: "PutBadNumberValueUnusedValue", table: tbl, key: okKey, cond: "n = :v", vals: ekItem{":v": ekS("x"), ":u": badNumber}},
		{name: "PutBadNumberValueUnusedName", table: tbl, key: okKey, cond: "n = :v", names: unusedName, vals: badNumberValue},
		{name: "PutBadNumberValueSyntax", table: tbl, key: okKey, cond: "n = :v AND", vals: badNumberValue},
		{name: "PutRVOCCFBadNumberValue", table: tbl, key: okKey, cond: "n = :v", vals: badNumberValue, mo: bogus},
		{name: "PutUnusedSubstringName", table: tbl, key: okKey, cond: "#aa = :v", names: map[string]string{"#a": "a", "#aa": "b"}, vals: vx},
		{name: "PutUnusedSubstringValue", table: tbl, key: okKey, cond: "n = :vv", vals: ekItem{":v": ekS("x"), ":vv": ekS("y")}},
	}

	dels := []orderStep{
		{name: "DeleteBadRVValuesNoCond", table: tbl, key: okKey, vals: uy, rv: bogus},
		{name: "DeleteBadRVNamesNoCond", table: tbl, key: okKey, names: unusedName, rv: bogus},
		{name: "DeleteNamesNoCondRVOCCF", table: tbl, key: okKey, names: unusedName, mo: bogus},
		{name: "DeleteMissingKeyUnusedValue", table: tbl, key: noSK, cond: "attribute_exists(pk)", vals: uy},
		{name: "DeleteMissingKeyUnusedName", table: tbl, key: noSK, cond: "attribute_exists(pk)", names: unusedName},
		{name: "DeleteMissingKeySyntax", table: tbl, key: noSK, cond: "n = "},
		{name: "DeleteMissingKeyBadNumberValue", table: tbl, key: noSK, cond: "n = :v", vals: badNumberValue},
		{name: "DeleteRVOCCFBadValueKey", table: tbl, key: okKey, cond: "n = :a", vals: ekItem{"a": ekS("x")}, mo: bogus},
		{name: "DeleteBadValueKeyBadNumberValue", table: tbl, key: okKey, cond: "n = :v", vals: ekItem{":v": badNumber, "a": ekS("x")}},
		{name: "DeleteBadNameKeyBadNumberValue", table: tbl, key: okKey, cond: "n = :v", names: badNameKey, vals: badNumberValue},
		{name: "DeleteBadNumberValueUnusedValue", table: tbl, key: okKey, cond: "n = :v", vals: ekItem{":v": ekS("x"), ":u": badNumber}},
		{name: "DeleteBadNumberValueUnusedName", table: tbl, key: okKey, cond: "n = :v", names: unusedName, vals: badNumberValue},
		{name: "DeleteBadNumberValueSyntax", table: tbl, key: okKey, cond: "n = :v AND", vals: badNumberValue},
		{name: "DeleteUnusedSubstringName", table: tbl, key: okKey, cond: "#aa = :v", names: map[string]string{"#a": "a", "#aa": "b"}, vals: vx},
	}

	type get struct {
		name  string
		table *string
		proj  *string
		names map[string]string
		// known is the issue of a case where minidyn still differs.
		known string
	}

	gets := []get{
		{name: "GetNamesNoProjBadNameKey", table: tbl, names: badNameKey},
		{name: "GetNamesNoProjBadNameKeyMissingTable", table: missing, names: badNameKey},
		{name: "GetBadNameKeySyntax", table: tbl, proj: aws.String("#a,"), names: badNameKey},
		{name: "GetUnusedSubstringName", table: tbl, proj: aws.String("#aa"), names: map[string]string{"#a": "a", "#aa": "b"}},
		// Local reports the overlap of the two paths of a projection before an unused name (#435).
		{name: "GetOverlapUnusedName", table: tbl, proj: aws.String("a, a"), names: unusedName},
	}

	for _, p := range puts {
		t.Run(p.name, func(t *testing.T) {
			runMaskedEnumOrder(t, ahead, p.name, p.known, voRun(func(ctx context.Context, c *dynamodb.Client) string {
				in := &dynamodb.PutItemInput{
					TableName: p.table, Item: p.key, ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.vals,
					ReturnValues:                        dynamodbtypes.ReturnValue(p.rv),
					ReturnValuesOnConditionCheckFailure: dynamodbtypes.ReturnValuesOnConditionCheckFailure(p.mo),
				}
				if p.cond != "" {
					in.ConditionExpression = aws.String(p.cond)
				}

				_, err := c.PutItem(ctx, in)

				return fuzzErrString(err)
			}))
		})
	}

	for _, d := range dels {
		t.Run(d.name, func(t *testing.T) {
			runMaskedEnumOrder(t, ahead, d.name, d.known, voRun(func(ctx context.Context, c *dynamodb.Client) string {
				in := &dynamodb.DeleteItemInput{
					TableName: d.table, Key: d.key, ExpressionAttributeNames: d.names, ExpressionAttributeValues: d.vals,
					ReturnValues:                        dynamodbtypes.ReturnValue(d.rv),
					ReturnValuesOnConditionCheckFailure: dynamodbtypes.ReturnValuesOnConditionCheckFailure(d.mo),
				}
				if d.cond != "" {
					in.ConditionExpression = aws.String(d.cond)
				}

				_, err := c.DeleteItem(ctx, in)

				return fuzzErrString(err)
			}))
		})
	}

	for _, g := range gets {
		t.Run(g.name, func(t *testing.T) {
			RunE2EKnown(t, g.known, voRun(func(ctx context.Context, c *dynamodb.Client) string {
				_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: g.table, Key: okKey, ProjectionExpression: g.proj, ExpressionAttributeNames: g.names})

				return fuzzErrString(err)
			}))
		})
	}
}
