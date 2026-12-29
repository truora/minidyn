package e2e

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// A nested path (a map lookup or a list index) on a key attribute of the table or of any of its
// indexes is rejected in the ConditionExpression of a write and in an UpdateExpression (#322),
// as it is in the FilterExpression, ProjectionExpression and KeyConditionExpression of a Query
// or Scan (#316). A TransactWriteItems ConditionCheck is the exception: it evaluates the
// condition. DynamoDB checks the types of the operands of an update (ADD, DELETE, list_append, +)
// before it looks at the paths; minidyn checks them as it evaluates, so the cases below give
// those operands the right types. The table is "ekeys" of parity_empty_key_values_test.go: pk / sk, GSI by-g on
// g / gs, LSI by-l on pk / l.

func nkwTxErr(err error) string {
	if err == nil {
		return "ok"
	}

	var tce *dynamodbtypes.TransactionCanceledException
	if !errors.As(err, &tce) {
		return fuzzErrString(err)
	}

	parts := make([]string, 0, len(tce.CancellationReasons))
	for _, r := range tce.CancellationReasons {
		// Local words the message of a failed condition without the final period (a divergence
		// this test is not about), so only a rejection carries its message.
		msg := ""
		if aws.ToString(r.Code) == "ValidationError" {
			msg = aws.ToString(r.Message)
		}

		parts = append(parts, fmt.Sprintf("%s:%s", aws.ToString(r.Code), msg))
	}

	return "cancelled [" + strings.Join(parts, "; ") + "]"
}

func TestE2E_NestedKeyPathsInWrites(t *testing.T) { //nolint:gocognit // one table of many cases
	tbl := aws.String(emptyKeyTable)
	key := ekItem{"pk": ekS("a"), "sk": ekS("1")}
	missing := ekItem{"pk": ekS("zz"), "sk": ekS("1")}
	vals := ekItem{
		":v": ekS("x"), ":n": voN("1"),
		":ss": &dynamodbtypes.AttributeValueMemberSS{Value: []string{"x"}},
		":l":  &dynamodbtypes.AttributeValueMemberL{Value: []dynamodbtypes.AttributeValue{ekS("x")}},
	}
	only := func(names ...string) ekItem {
		out := ekItem{}
		for _, n := range names {
			out[n] = vals[n]
		}

		return out
	}

	type op struct {
		cond, upd string
		values    ekItem
		names     map[string]string
	}

	put := func(k ekItem, o op) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.PutItemInput{
				TableName: tbl, Item: ekItem{"pk": k["pk"], "sk": k["sk"], "g": ekS("g1")},
				ConditionExpression: aws.String(o.cond), ExpressionAttributeValues: o.values, ExpressionAttributeNames: o.names,
			}
			if len(o.values) == 0 {
				in.ExpressionAttributeValues = nil
			}

			_, err := c.PutItem(ctx, in)

			return fuzzErrString(err)
		}
	}
	del := func(k ekItem, o op) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.DeleteItemInput{
				TableName: tbl, Key: k, ConditionExpression: aws.String(o.cond),
				ExpressionAttributeValues: o.values, ExpressionAttributeNames: o.names,
			}
			if len(o.values) == 0 {
				in.ExpressionAttributeValues = nil
			}

			_, err := c.DeleteItem(ctx, in)

			return fuzzErrString(err)
		}
	}
	upd := func(k ekItem, o op) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.UpdateItemInput{
				TableName: tbl, Key: k, UpdateExpression: aws.String(o.upd),
				ExpressionAttributeValues: o.values, ExpressionAttributeNames: o.names,
			}
			if o.cond != "" {
				in.ConditionExpression = aws.String(o.cond)
			}

			if len(o.values) == 0 {
				in.ExpressionAttributeValues = nil
			}

			_, err := c.UpdateItem(ctx, in)

			return fuzzErrString(err)
		}
	}
	tx := func(kind string, k ekItem, o op) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			var item dynamodbtypes.TransactWriteItem

			vs := o.values
			if len(vs) == 0 {
				vs = nil
			}

			cond := aws.String(o.cond)
			if o.cond == "" {
				cond = nil
			}

			switch kind {
			case "put":
				item.Put = &dynamodbtypes.Put{
					TableName: tbl, Item: ekItem{"pk": k["pk"], "sk": k["sk"], "g": ekS("g1")},
					ConditionExpression: cond, ExpressionAttributeValues: vs, ExpressionAttributeNames: o.names,
				}
			case "delete":
				item.Delete = &dynamodbtypes.Delete{
					TableName: tbl, Key: k, ConditionExpression: cond,
					ExpressionAttributeValues: vs, ExpressionAttributeNames: o.names,
				}
			case "update":
				item.Update = &dynamodbtypes.Update{
					TableName: tbl, Key: k, UpdateExpression: aws.String(o.upd), ConditionExpression: cond,
					ExpressionAttributeValues: vs, ExpressionAttributeNames: o.names,
				}
			case "check":
				item.ConditionCheck = &dynamodbtypes.ConditionCheck{
					TableName: tbl, Key: k, ConditionExpression: aws.String(o.cond),
					ExpressionAttributeValues: vs, ExpressionAttributeNames: o.names,
				}
			}

			_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				TransactItems: []dynamodbtypes.TransactWriteItem{item},
			})

			return nkwTxErr(err)
		}
	}

	// The tables start with the item {a, 1} stored (ekCreateTables). The ExistingItem variants
	// rewrite it with a nested attribute and use its key; the MissingItem variants use the key
	// {zz, 1}, which is never stored. The outcome of a condition (and of an update) can depend
	// on that, so each is run both ways.
	existing := func(fn func(ctx context.Context, c *dynamodb.Client) string) func(ctx context.Context, c *dynamodb.Client) string {
		return func(ctx context.Context, c *dynamodb.Client) string {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: tbl, Item: ekItem{
				"pk": ekS("a"), "sk": ekS("1"), "g": ekS("g1"), "gs": ekS("s1"), "l": ekS("l1"),
				"a": &dynamodbtypes.AttributeValueMemberM{Value: ekItem{"x": ekS("x")}},
			}})
			if err != nil {
				return "seed: " + fuzzErrString(err)
			}

			return fn(ctx, c)
		}
	}

	type kase struct {
		name string
		fn   func(ctx context.Context, c *dynamodb.Client) string
	}

	var tests []kase

	add := func(name string, fn func(ctx context.Context, c *dynamodb.Client) string) {
		tests = append(tests, kase{name, fn})
	}

	conditions := []struct {
		name string
		op   op
	}{
		{"AttributeExistsPK", op{cond: "attribute_exists(pk.x)"}},
		{"AttributeExistsSK", op{cond: "attribute_exists(sk.x)"}},
		{"AttributeExistsGSIKey", op{cond: "attribute_exists(g.x)"}},
		{"AttributeExistsGSIRange", op{cond: "attribute_exists(gs.x)"}},
		{"AttributeNotExistsLSIList", op{cond: "attribute_not_exists(l[0])"}},
		{"CompareGSIKey", op{cond: "g.x = :v", values: only(":v")}},
		{"SizeGSIKey", op{cond: "size(g.x) > :n", values: only(":n")}},
		{"NameAlias", op{cond: "attribute_exists(#k.x)", names: map[string]string{"#k": "g"}}},
		{"NameAliasInPath", op{cond: "attribute_exists(g.#k)", names: map[string]string{"#k": "x"}}},
		{"ListThenMap", op{cond: "attribute_exists(pk[0].x)"}},
		{"NonKeyNested", op{cond: "a.x = :v", values: only(":v")}},
		{"WholeKeyIsFine", op{cond: "attribute_exists(pk)"}},
		{"SeveralKeysTableFirst", op{cond: "attribute_exists(g.x) AND attribute_exists(sk.x)"}},
		{"SeveralKeysLSIBeforeGSI", op{cond: "attribute_exists(g.x) AND attribute_exists(l.x)"}},
		{"NestedKeyThenUndefinedValue", op{cond: "attribute_exists(g.x) AND a = :v"}},
		{"UndefinedValueThenNestedKey", op{cond: "a = :v AND attribute_exists(g.x)"}},
		{"NestedKeyUndeclaredName", op{cond: "attribute_exists(g.x) AND attribute_exists(#u)"}},
		{"NestedKeyUnusedValue", op{cond: "attribute_exists(g.x)", values: only(":v")}},
		{"NestedKeyNonLiteralIndex", op{cond: "attribute_exists(g[:v])", values: only(":v")}},
		{"NestedKeySyntaxError", op{cond: "attribute_exists(g.x) AND"}},
		{"NestedKeyBadNumberValue", op{cond: "g.x = :v", values: ekItem{":v": &dynamodbtypes.AttributeValueMemberN{Value: "abc"}}}},
		// The operand count of a function is checked before the key paths (a control, then the
		// nested key paths that come after it).
		{"OperandCountAlone", op{cond: "begins_with(a)"}},
		{"NestedGSIKeyOperandCount", op{cond: "attribute_exists(g.x, :v)", values: only(":v")}},
		{"NestedPKOperandCount", op{cond: "attribute_exists(pk.x, :v)", values: only(":v")}},
		{"NestedGSIKeyThenOperandCount", op{cond: "attribute_exists(g.x) AND begins_with(a)"}},
		{"NestedPKThenOperandCount", op{cond: "attribute_exists(pk.x) AND begins_with(a)"}},
		{"OperandCountThenNestedGSIKey", op{cond: "begins_with(a) AND attribute_exists(g.x)"}},
	}

	for _, c := range conditions {
		u := c.op
		u.upd = "SET n = :w"
		u.values = ekItem{":w": ekS("w")}

		for k, v := range c.op.values {
			u.values[k] = v
		}

		for _, state := range []struct {
			label string
			k     ekItem
			wrap  func(func(ctx context.Context, c *dynamodb.Client) string) func(ctx context.Context, c *dynamodb.Client) string
		}{
			{"ExistingItem", key, existing},
			{"MissingItem", missing, func(fn func(ctx context.Context, c *dynamodb.Client) string) func(ctx context.Context, c *dynamodb.Client) string {
				return fn
			}},
		} {
			add("Put"+state.label+c.name, state.wrap(put(state.k, c.op)))
			add("Delete"+state.label+c.name, state.wrap(del(state.k, c.op)))
			add("Update"+state.label+c.name, state.wrap(upd(state.k, u)))
			add("TxPut"+state.label+c.name, state.wrap(tx("put", state.k, c.op)))
			add("TxDelete"+state.label+c.name, state.wrap(tx("delete", state.k, c.op)))
			add("TxUpdate"+state.label+c.name, state.wrap(tx("update", state.k, u)))
			add("TxCheck"+state.label+c.name, state.wrap(tx("check", state.k, c.op)))
		}
	}

	updates := []struct {
		name string
		op   op
	}{
		{"SetGSIMap", op{upd: "SET g.x = :v", values: only(":v")}},
		{"SetGSIRangeMap", op{upd: "SET gs.x = :v", values: only(":v")}},
		{"SetLSIList", op{upd: "SET l[0] = :v", values: only(":v")}},
		{"RemoveGSIMap", op{upd: "REMOVE g.x"}},
		{"RemoveLSIList", op{upd: "REMOVE l[0]"}},
		{"SetFromGSIMap", op{upd: "SET zz = g.x"}},
		{"SetFromGSIListOperand", op{upd: "SET zz = l[1]"}},
		{"IfNotExistsGSIMap", op{upd: "SET zz = if_not_exists(g.x, :v)", values: only(":v")}},
		{"ListAppendGSIMap", op{upd: "SET zz = list_append(g.x, :l)", values: only(":l")}},
		{"PlusGSIMap", op{upd: "SET zz = g.x + :n", values: only(":n")}},
		{"AddGSIMap", op{upd: "ADD g.x :n", values: only(":n")}},
		{"DeleteGSIMap", op{upd: "DELETE g.x :ss", values: only(":ss")}},
		{"SetGSIMapAlias", op{upd: "SET #k.x = :v", values: only(":v"), names: map[string]string{"#k": "g"}}},
		{"SetTablePKMap", op{upd: "SET pk.x = :v", values: only(":v")}},
		{"SetTableSKMap", op{upd: "SET sk.x = :v", values: only(":v")}},
		{"RemoveTablePKMap", op{upd: "REMOVE pk.x"}},
		{"RemoveTablePKList", op{upd: "REMOVE pk[0]"}},
		{"AddTablePKMap", op{upd: "ADD pk.x :n", values: only(":n")}},
		{"SetFromTablePKMap", op{upd: "SET zz = pk.x"}},
		{"SetWholeTablePK", op{upd: "SET pk = :v", values: only(":v")}},
		{"SetFromTablePKWhole", op{upd: "SET zz = pk"}},
		{"SetGSIWhole", op{upd: "SET g = :v", values: only(":v")}},
		{"SetNonKeyNested", op{upd: "SET a.x = :v", values: only(":v")}},
		{"TablePKAndGSIKey", op{upd: "SET g.x = :v, pk.x = :v", values: only(":v")}},
		{"GSIKeyAndTablePK", op{upd: "SET pk.x = :v, g.x = :v", values: only(":v")}},
		{"GSIKeyAndLSIKey", op{upd: "SET g.x = :v, l.x = :v", values: only(":v")}},
		{"NestedGSIKeyUndefinedValue", op{upd: "SET g.x = :v"}},
		{"NestedGSIKeyUndeclaredName", op{upd: "SET g.x = #u"}},
		{"NestedGSIKeyUnusedValue", op{upd: "SET g.x = :v", values: vals}},
		{"NestedGSIKeySyntaxError", op{upd: "SET g.x = "}},
		{"NestedGSIKeyBadOperandCount", op{upd: "SET g.x = if_not_exists(zz)"}},
		{"NestedGSIKeyBadNumber", op{upd: "SET g.x = :v", values: ekItem{":v": &dynamodbtypes.AttributeValueMemberN{Value: "abc"}}}},
		{"NestedGSIKeyThenNestedConditionKey", op{upd: "SET g.x = :v", cond: "attribute_exists(l.x)", values: only(":v")}},
		{"NestedUpdateThenNestedConditionKey", op{upd: "SET a = :v", cond: "attribute_exists(g.x)", values: only(":v")}},
		{"NestedGSIKeyThenUndefinedConditionValue", op{upd: "SET g.x = :v", cond: "a = :u", values: only(":v")}},
		{"NestedConditionKeyThenUpdateSyntax", op{upd: "SET", cond: "attribute_exists(g.x)"}},
		{"NestedGSIKeyThenConditionSyntax", op{upd: "SET g.x = :v", cond: "attribute_exists(", values: only(":v")}},
		{"NestedPKUpdateThenNestedGSICondition", op{upd: "SET pk.x = :v", cond: "attribute_exists(g.x)", values: only(":v")}},
		{"NestedGSIUpdateThenNestedPKCondition", op{upd: "SET g.x = :v", cond: "attribute_exists(pk.x)", values: only(":v")}},
		// The conditions are checked first, then the targets on the table key, then the index
		// keys of the update, which are named in key order wherever they sit.
		{"ConditionBeforeLocalUpdateKey", op{upd: "SET l.x = :v", cond: "attribute_exists(g.x)", values: only(":v")}},
		{"ConditionBeforeWholeTableKeyTarget", op{upd: "REMOVE pk", cond: "attribute_exists(g.x)"}},
		{"TableKeyTargetBeforeIndexOperand", op{upd: "SET pk = :v, zz = g.x", values: only(":v")}},
		{"NestedTableKeyTargetBeforeIndexOperand", op{upd: "SET pk.x = :v, zz = g.x", values: only(":v")}},
		{"NestedTableKeyTargetBeforeIndexTarget", op{upd: "REMOVE pk.x, g.y"}},
		{"IndexTargetThenLocalOperand", op{upd: "SET g.x = :v, zz = l.y", values: only(":v")}},
		{"IndexOperandThenLocalTarget", op{upd: "SET zz = g.x, l.y = :v", values: only(":v")}},
		{"IfNotExistsTableKeyMap", op{upd: "SET zz = if_not_exists(pk.x, :v)", values: only(":v")}},
		// The operand count of the condition comes before the key paths of both expressions.
		{"NestedGSIKeyThenConditionOperandCount", op{upd: "SET g.x = :v", cond: "begins_with(a)", values: only(":v")}},
		{"NestedGSIKeyThenConditionOperandCountTwo", op{upd: "SET g.x = :v", cond: "attribute_exists(a, :v)", values: only(":v")}},
		{"NestedPKTargetThenConditionOperandCount", op{upd: "SET pk.x = :v", cond: "begins_with(a)", values: only(":v")}},
		{"MissingNonKeyOperandWithNestedCondition", op{upd: "SET zz = a", cond: "attribute_exists(g.x)"}},
	}

	for _, c := range updates {
		add("UpdateExistingItem"+c.name, existing(upd(key, c.op)))
		add("UpdateMissingItem"+c.name, upd(missing, c.op))
		add("TxUpdateExistingItem"+c.name, existing(tx("update", key, c.op)))
		add("TxUpdateMissingItem"+c.name, tx("update", missing, c.op))
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, recordedTexts(voRun(tt.fn))) })
	}
}
