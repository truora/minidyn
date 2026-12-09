package core

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

const operandCountErr = "Invalid ConditionExpression: Incorrect number of operands for operator or function; operator or function: %s, number of operands: %d"

const tableKeyUpdateErr = "One or more parameter values were invalid: Cannot update attribute %s. This attribute is part of the key"

func itemState(withItem bool) string {
	if withItem {
		return "Existing"
	}

	return "Missing"
}

func nkwItem() map[string]*types.Item {
	return map[string]*types.Item{"id": {S: new("p")}, "name": {S: new("n")}}
}

func nkwValues(names ...string) map[string]*types.Item {
	out := map[string]*types.Item{}
	for _, n := range names {
		out[n] = &types.Item{S: new("x")}
	}

	return out
}

// A nested path on a key attribute of the table or of any index is rejected in the
// ConditionExpression of a Put, Update and Delete (#322), naming the first key attribute in the
// order of #316, whether or not the item exists.
func TestWritesRejectNestedKeyPathsInConditions(t *testing.T) { //nolint:gocognit // one table of many cases
	tests := []struct {
		name    string
		cond    string
		aliases map[string]string
		values  []string
		wantErr string
	}{
		{name: "TableHash", cond: "attribute_exists(id.x)", wantErr: nestedKeyErr + "Key: id"},
		{name: "TableRange", cond: "attribute_exists(#n.x)", aliases: map[string]string{"#n": "name"}, wantErr: nestedKeyErr + "Key: name"},
		{name: "GSIHash", cond: "g.x = :v", values: []string{":v"}, wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "LSIRangeList", cond: "attribute_not_exists(l[0])", wantErr: nestedKeyErr + "IndexKey: l"},
		{name: "InSize", cond: "size(g.x) > :v", values: []string{":v"}, wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "ListThenMap", cond: "attribute_exists(id[0].x)", wantErr: nestedKeyErr + "Key: id"},
		{name: "TableKeyBeforeIndexKey", cond: "attribute_exists(g.x) AND attribute_exists(id.x)", wantErr: nestedKeyErr + "Key: id"},
		{name: "LocalBeforeGlobal", cond: "attribute_exists(g.x) AND attribute_exists(l.x)", wantErr: nestedKeyErr + "IndexKey: l"},
		{name: "NonKeyNestedIsFine", cond: "a.x = :v", values: []string{":v"}},
		{name: "WholeKeyIsFine", cond: "attribute_exists(id)"},
		// The operand count of a function comes before the nested key paths.
		{name: "OperandCountAlone", cond: "begins_with(a)", wantErr: fmt.Sprintf(operandCountErr, "begins_with", 1)},
		{name: "NestedIndexKeyOperandCount", cond: "attribute_exists(g.x, :v)", values: []string{":v"}, wantErr: fmt.Sprintf(operandCountErr, "attribute_exists", 2)},
		{name: "NestedTableKeyOperandCount", cond: "attribute_exists(id.x, :v)", values: []string{":v"}, wantErr: fmt.Sprintf(operandCountErr, "attribute_exists", 2)},
		{name: "NestedKeyThenOperandCount", cond: "attribute_exists(g.x) AND begins_with(a)", wantErr: fmt.Sprintf(operandCountErr, "begins_with", 1)},
		{name: "NestedTableKeyThenOperandCount", cond: "attribute_exists(id.x) AND begins_with(a)", wantErr: fmt.Sprintf(operandCountErr, "begins_with", 1)},
		{name: "OperandCountThenNestedKey", cond: "begins_with(a) AND attribute_exists(g.x)", wantErr: fmt.Sprintf(operandCountErr, "begins_with", 1)},
	}

	ops := map[string]func(t *Table, cond string, aliases map[string]string, values map[string]*types.Item) error{
		"Put": func(t *Table, cond string, aliases map[string]string, values map[string]*types.Item) error {
			_, err := t.Put(&types.PutItemInput{
				TableName: &t.Name, Item: nkwItem(), ConditionExpression: &cond,
				ExpressionAttributeNames: aliases, ExpressionAttributeValues: values,
			})

			return err
		},
		"Delete": func(t *Table, cond string, aliases map[string]string, values map[string]*types.Item) error {
			names := map[string]*string{}
			for k, v := range aliases {
				names[k] = new(v)
			}

			_, err := t.Delete(&types.DeleteItemInput{
				TableName: &t.Name, Key: nkwItem(), ConditionExpression: &cond,
				ExpressionAttributeNames: names, ExpressionAttributeValues: values,
			})

			return err
		},
		"Update": func(t *Table, cond string, aliases map[string]string, values map[string]*types.Item) error {
			values[":w"] = &types.Item{S: new("w")}

			_, err := t.Update(&types.UpdateItemInput{
				TableName: &t.Name, Key: nkwItem(), UpdateExpression: "SET b = :w", ConditionExpression: &cond,
				ExpressionAttributeNames: aliases, ExpressionAttributeValues: values,
			})

			return err
		},
	}

	for _, tt := range tests {
		for opName, op := range ops {
			for _, withItem := range []bool{true, false} {
				t.Run(tt.name+"/"+opName+"/"+itemState(withItem), func(t *testing.T) {
					table := createProjectionTable(t, false)
					if withItem {
						_, err := table.Put(&types.PutItemInput{TableName: &table.Name, Item: nkwItem()})
						require.NoError(t, err)
					}

					err := op(table, tt.cond, tt.aliases, nkwValues(tt.values...))
					if tt.wantErr == "" {
						// The ordinary outcome: the condition runs.
						if err != nil {
							require.NotContains(t, err.Error(), "must be scalars")
						}

						return
					}

					requireWriteValidationError(t, err, tt.wantErr)
				})
			}
		}
	}
}

// A nested path on an index key in an UpdateExpression (a target or an operand) is rejected
// (#322); on a table key, a target is the "part of the key" error, and an operand is the nested
// key error. The conditions are checked first, then the table key targets, then the index keys.
func TestUpdateRejectsNestedKeyPaths(t *testing.T) { //nolint:gocognit // one table of many cases
	tests := []struct {
		name    string
		update  string
		cond    string
		aliases map[string]string
		wantErr string
	}{
		{name: "SetGSIMap", update: "SET g.x = :v", wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "SetLSIList", update: "SET l[0] = :v", wantErr: nestedKeyErr + "IndexKey: l"},
		{name: "RemoveGSIMap", update: "REMOVE g.x", wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "OperandGSIMap", update: "SET zz = g.x", wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "IfNotExistsOperand", update: "SET zz = if_not_exists(g.x, :v)", wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "ArithmeticOperand", update: "SET zz = l[1] + :n", wantErr: nestedKeyErr + "IndexKey: l"},
		{name: "AliasedTarget", update: "SET #k.x = :v", aliases: map[string]string{"#k": "g"}, wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "TargetGThenOperandL", update: "SET g.x = :v, zz = l.y", wantErr: nestedKeyErr + "IndexKey: l"},
		{name: "OperandTableKey", update: "SET zz = if_not_exists(id.x, :v)", wantErr: nestedKeyErr + "Key: id"},
		{name: "TableKeyTargetMap", update: "SET id.x = :v", wantErr: fmt.Sprintf(tableKeyUpdateErr, "id")},
		{name: "TableKeyTargetRemoveList", update: "REMOVE #n[0]", aliases: map[string]string{"#n": "name"}, wantErr: fmt.Sprintf(tableKeyUpdateErr, "name")},
		{name: "TableKeyTargetBeforeIndexOperand", update: "SET id.x = :v, zz = g.x", wantErr: fmt.Sprintf(tableKeyUpdateErr, "id")},
		{name: "TableKeyTargetBeforeIndexTarget", update: "SET g.x = :v, id = :v", wantErr: fmt.Sprintf(tableKeyUpdateErr, "id")},
		{name: "ConditionBeforeUpdateKeyTarget", update: "SET id.x = :v", cond: "attribute_exists(g.x)", wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "ConditionBeforeUpdateIndexKey", update: "SET l.x = :v", cond: "attribute_exists(g.x)", wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "ConditionBeforeWholeTableKeyTarget", update: "REMOVE id", cond: "attribute_exists(g.x)", wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "ConditionTableKeyAfterUpdateIndexKey", update: "SET g.x = :v", cond: "attribute_exists(id.x)", wantErr: nestedKeyErr + "Key: id"},
		// The operand count of the condition comes before every key path.
		{name: "OperandCountBeforeIndexKeyTarget", update: "SET g.x = :v", cond: "begins_with(a)", wantErr: fmt.Sprintf(operandCountErr, "begins_with", 1)},
		{name: "OperandCountTwoBeforeIndexKeyTarget", update: "SET g.x = :v", cond: "attribute_exists(a, :v)", wantErr: fmt.Sprintf(operandCountErr, "attribute_exists", 2)},
		{name: "OperandCountBeforeTableKeyTarget", update: "SET id.x = :v", cond: "begins_with(a)", wantErr: fmt.Sprintf(operandCountErr, "begins_with", 1)},
		{name: "OperandCountBeforeWholeTableKeyTarget", update: "REMOVE id", cond: "begins_with(a)", wantErr: fmt.Sprintf(operandCountErr, "begins_with", 1)},
		{name: "UndefinedValueFirst", update: "SET g.x = :nope", wantErr: "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :nope"},
		{name: "NonKeyNestedIsFine", update: "SET a.x = :v, zz = b.y"},
		{name: "WholeIndexKeyIsFine", update: "SET g = :v, zz = l"},
	}

	for _, tt := range tests {
		for _, withItem := range []bool{true, false} {
			t.Run(tt.name+"/"+itemState(withItem), func(t *testing.T) {
				table := createProjectionTable(t, false)
				if withItem {
					_, err := table.Put(&types.PutItemInput{TableName: &table.Name, Item: nkwItem()})
					require.NoError(t, err)
				}

				values := nkwValues(":v")
				values[":n"] = &types.Item{N: new("1")}

				names, used := usedOnly(tt.aliases, values, tt.update, tt.cond)

				in := &types.UpdateItemInput{
					TableName: &table.Name, Key: nkwItem(), UpdateExpression: tt.update,
					ExpressionAttributeNames: names, ExpressionAttributeValues: used,
				}
				if tt.cond != "" {
					in.ConditionExpression = &tt.cond
				}

				_, err := table.Update(in)
				if tt.wantErr == "" {
					if err != nil {
						require.NotContains(t, err.Error(), "must be scalars")
					}

					return
				}

				requireWriteValidationError(t, err, tt.wantErr)
			})
		}
	}
}

// Inside a transaction the "part of the key" rejection is the ValidationError cancellation
// reason of the item, and the nested key one is an error of the whole request.
func TestUpdateTableKeyTargetCancelsAsValidationError(t *testing.T) {
	table := createProjectionTable(t, false)

	for _, update := range []string{"SET id = :v", "SET id.x = :v", "REMOVE #n[0]"} {
		require.Equal(t, CancellationReasonCodeValidationError, CancellationCodeOf(errFor(table, update, nkwValues(":v"))), update)
	}

	err := errFor(table, "SET g.x = :v", nkwValues(":v"))
	require.Empty(t, CancellationCodeOf(err))
}

func errFor(table *Table, update string, values map[string]*types.Item) error {
	names, used := usedOnly(map[string]string{"#n": "name"}, values, update)

	_, err := table.Update(&types.UpdateItemInput{
		TableName: &table.Name, Key: nkwItem(), UpdateExpression: update, ExpressionAttributeValues: used,
		ExpressionAttributeNames: names,
	})

	return err
}

// requireWriteValidationError expects a ValidationException whose DynamoDB text is want, with or
// without minidyn's detail.
func requireWriteValidationError(t *testing.T, err error, want string) {
	t.Helper()

	var tErr types.Error

	require.ErrorAs(t, err, &tErr)
	require.Equal(t, "ValidationException", tErr.Code())
	require.Equal(t, want, CancellationReasonMessage(err))
}

// With the native interpreter, the text of a registered matcher or updater is not DynamoDB
// syntax: a '.' or a '[' in it is no nested key path (#322). The expressions that are not
// registered are still checked.
func TestWritesWithNativeInterpreterSkipNestedKeyPathsOfNativeTexts(t *testing.T) {
	const (
		nativeCond   = "native.cond[0] id.x"
		nativeUpdate = "native.update[0] g.x"
	)

	newTable := func(t *testing.T) *Table {
		t.Helper()

		table := createProjectionTable(t, false)
		table.UseNativeInterpreter = true
		nativeOf(table).AddMatcher(table.Name, interpreter.ExpressionTypeConditional, nativeCond,
			func(_, _ map[string]*types.Item) bool { return true })
		nativeOf(table).AddUpdater(table.Name, nativeUpdate, func(_, _ map[string]*types.Item) {})

		return table
	}

	t.Run("NativeTextsAreNotRejected", func(t *testing.T) {
		table := newTable(t)
		cond := nativeCond

		_, err := table.Put(&types.PutItemInput{TableName: &table.Name, Item: nkwItem(), ConditionExpression: &cond})
		require.NoError(t, err)

		_, err = table.Update(&types.UpdateItemInput{
			TableName: &table.Name, Key: nkwItem(), UpdateExpression: nativeUpdate, ConditionExpression: &cond,
		})
		require.NoError(t, err)

		_, err = table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: nkwItem(), ConditionExpression: &cond})
		require.NoError(t, err)
	})

	t.Run("OtherTextsAreStillRejected", func(t *testing.T) {
		table := newTable(t)
		cond := "attribute_exists(id.x)"

		_, err := table.Put(&types.PutItemInput{TableName: &table.Name, Item: nkwItem(), ConditionExpression: &cond})
		requireWriteValidationError(t, err, nestedKeyErr+"Key: id")

		_, err = table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: nkwItem(), ConditionExpression: &cond})
		requireWriteValidationError(t, err, nestedKeyErr+"Key: id")

		_, err = table.Update(&types.UpdateItemInput{
			TableName: &table.Name, Key: nkwItem(), UpdateExpression: "SET g.x = :v", ExpressionAttributeValues: nkwValues(":v"),
		})
		requireWriteValidationError(t, err, nestedKeyErr+"IndexKey: g")
	})
}
