package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// An attribute name is at least 1 character and at most 64 KB; the names of the attributes of a key
// or an index, and of those an index projects, at most 255 bytes (#344). The texts and the bound of
// 65536 bytes are DynamoDB Local's.
const (
	emptyNameMsg    = "Empty attribute name"
	nameTooLargeMsg = "Attribute name is too large, must be less than 65536 bytes"
	namesPrefix     = "ExpressionAttributeNames contains invalid value: "
	valuesPrefix    = "ExpressionAttributeValues contains invalid value: "
)

func TestValidateExpressionNames(t *testing.T) {
	long := strings.Repeat("a", 65536)
	edge := strings.Repeat("a", 65535)

	tests := []struct {
		name  string
		names map[string]string
		want  string
	}{
		{"none", nil, ""},
		{"at the limit", map[string]string{"#n": edge}, ""},
		{"over the limit", map[string]string{"#n": long}, namesPrefix + nameTooLargeMsg + " for key #n"},
		{"empty", map[string]string{"#n": ""}, namesPrefix + emptyNameMsg + " for key #n"},
		{"bytes, not characters", map[string]string{"#n": strings.Repeat("é", 32768)}, namesPrefix + nameTooLargeMsg + " for key #n"},
		{"bytes at the limit", map[string]string{"#n": strings.Repeat("é", 32767) + "a"}, ""},
		{"the lowest key of a kind", map[string]string{"#b": long, "#a": long, "#c": ""}, namesPrefix + emptyNameMsg + " for key #c"},
		{"an empty value comes before a long one", map[string]string{"#a": long, "#z": ""}, namesPrefix + emptyNameMsg + " for key #z"},
		{"the lowest long key", map[string]string{"#b": long, "#a": long}, namesPrefix + nameTooLargeMsg + " for key #a"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateExpressionNames(tt.names)
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			requireValidationException(t, err, tt.want)
			require.Less(t, len(err.Error()), 300, "the name is not part of the error")
		})
	}
}

func nameItem(extra map[string]*types.Item) map[string]*types.Item { return ikItem(extra) }

func mapValue(name string) *types.Item {
	return &types.Item{M: map[string]*types.Item{name: {S: new("x")}}}
}

// An empty name of an item is rejected where Local reads the request: ahead of the key and the
// condition, and, as minidyn's choice (Local's order is not stable, #341), ahead of the numbers and the
// size. A name 65536 bytes or longer is rejected after the size.
func TestPutAttributeNames(t *testing.T) {
	long := strings.Repeat("a", 65536)

	tests := []struct {
		name string
		item map[string]*types.Item
		want string
	}{
		{"valid", nameItem(map[string]*types.Item{"x": {S: new("x")}}), ""},
		{"empty", nameItem(map[string]*types.Item{"": {S: new("x")}}), emptyNameMsg},
		{"empty in a map", nameItem(map[string]*types.Item{"m": mapValue("")}), emptyNameMsg},
		{"empty in a list of maps", nameItem(map[string]*types.Item{"m": {L: []*types.Item{{S: new("x")}, mapValue("")}}}), emptyNameMsg},
		{"empty deep inside", nameItem(map[string]*types.Item{"m": {M: map[string]*types.Item{"a": mapValue("")}}}), emptyNameMsg},
		{"empty before a number", nameItem(map[string]*types.Item{"": {S: new("x")}, "n": {N: new("abc")}}), emptyNameMsg},
		{"empty before the size", nameItem(map[string]*types.Item{"": {S: new("x")}, "fill": sizedS(maxItemBytes)}), emptyNameMsg},
		{"empty before the key", map[string]*types.Item{"": {S: new("x")}}, emptyNameMsg},
		{"at the limit", nameItem(map[string]*types.Item{strings.Repeat("a", 65535): {S: new("x")}}), ""},
		{"too long", nameItem(map[string]*types.Item{long: {S: new("x")}}), nameTooLargeMsg},
		{"too long in a map", nameItem(map[string]*types.Item{"m": mapValue(long)}), nameTooLargeMsg},
		{"too long in a list of maps", nameItem(map[string]*types.Item{"m": {L: []*types.Item{mapValue(long)}}}), nameTooLargeMsg},
		{"too long after a number", nameItem(map[string]*types.Item{long: {S: new("x")}, "n": {N: new("abc")}}), "The parameter cannot be converted to a numeric value: abc"},
		{"too long and over the size", nameItem(map[string]*types.Item{strings.Repeat("a", 409601): {S: new("")}}), putItemSizeMsg},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := ikTable(t)

			_, err := table.Put(&types.PutItemInput{Item: tt.item})
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			requireValidationException(t, err, tt.want)
			require.Empty(t, table.Data, "a rejected item is not stored")
			require.Empty(t, CancellationCodeOf(err), "it is an error of the whole request")
			require.Less(t, len(err.Error()), 400, "the name is not part of the error")
		})
	}
}

func TestEmptyAttributeNameInKeysAndStartKeys(t *testing.T) {
	table := ikTable(t)
	key := map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("n")}, "": {S: new("x")}}

	_, err := table.GetItem(key, nil, nil)
	requireValidationException(t, err, emptyNameMsg)

	_, err = table.Delete(&types.DeleteItemInput{Key: key})
	requireValidationException(t, err, emptyNameMsg)

	_, err = table.Update(&types.UpdateItemInput{Key: key, UpdateExpression: "SET x = :v", ExpressionAttributeValues: map[string]*types.Item{":v": {S: new("x")}}})
	requireValidationException(t, err, emptyNameMsg)

	_, err = table.SearchData(QueryInput{Scan: true, ExclusiveStartKey: key})
	requireValidationException(t, err, emptyNameMsg)
}

// The value bound to a placeholder holds names too; the placeholder is not one.
func TestExpressionValueAttributeNames(t *testing.T) {
	long := strings.Repeat("a", 65536)

	tests := []struct {
		name   string
		values map[string]*types.Item
		want   string
	}{
		{"the placeholder is no name", map[string]*types.Item{":v": {S: new("x")}}, ""},
		{"a valid map", map[string]*types.Item{":v": mapValue("a")}, ""},
		{"empty in a map", map[string]*types.Item{":v": mapValue("")}, valuesPrefix + emptyNameMsg + " for key :v"},
		{"empty in a list of maps", map[string]*types.Item{":v": {L: []*types.Item{mapValue("")}}}, valuesPrefix + emptyNameMsg + " for key :v"},
		{"too long in a map", map[string]*types.Item{":v": mapValue(long)}, valuesPrefix + nameTooLargeMsg + " for key :v"},
		{"the lowest placeholder", map[string]*types.Item{":b": mapValue(""), ":a": mapValue("")}, valuesPrefix + emptyNameMsg + " for key :a"},
		{"before a number", map[string]*types.Item{":a": {N: new("abc")}, ":b": mapValue("")}, valuesPrefix + emptyNameMsg + " for key :b"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateExpressionValues(tt.values)
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			requireValidationException(t, err, tt.want)
		})
	}
}

// The names of the attribute definitions of a table, and those an index projects, are 1 to 255
// bytes. The key schema is not looked at: a key without a definition is reported as that.
func TestCreateTableAttributeNameLimits(t *testing.T) {
	name := func(n int) string { return strings.Repeat("k", n) }
	define := func(names ...string) []*types.AttributeDefinition {
		out := make([]*types.AttributeDefinition, len(names))
		for i, n := range names {
			out[i] = &types.AttributeDefinition{AttributeName: new(n), AttributeType: new("S")}
		}

		return out
	}

	for _, tt := range []struct {
		name  string
		names []string
		want  string
	}{
		{"at the limit", []string{name(255)}, ""},
		{"over the limit", []string{name(256)}, msgKeyAttributeNameSize},
		{"bytes, not characters", []string{strings.Repeat("é", 128)}, msgKeyAttributeNameSize},
		{"bytes at the limit", []string{strings.Repeat("é", 127) + "a"}, ""},
		{"empty", []string{""}, msgKeyAttributeNameSize},
		{"a later definition", []string{"pk", name(256)}, msgKeyAttributeNameSize},
		{"before its duplicate", []string{name(256), name(256)}, msgKeyAttributeNameSize},
		{"after a duplicate", []string{"pk", "pk", name(256)}, msgDuplicateAttribute},
	} {
		t.Run("definition "+tt.name, func(t *testing.T) {
			table := NewTable("described")

			err := table.SetCreateAttributeDefinitions(define(tt.names...))
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			requireValidationException(t, err, tt.want)
			require.Empty(t, table.AttributesDef)
		})
	}

	projection := func(names ...string) *types.Projection {
		out := make([]*string, len(names))
		for i, n := range names {
			out[i] = new(n)
		}

		return &types.Projection{ProjectionType: new("INCLUDE"), NonKeyAttributes: out}
	}

	for _, tt := range []struct {
		name  string
		names []string
		want  string
	}{
		{"at the limit", []string{name(255)}, ""},
		{"over the limit", []string{name(256)}, msgKeyAttributeNameSize},
		{"bytes, not characters", []string{strings.Repeat("é", 128)}, msgKeyAttributeNameSize},
		{"empty", []string{""}, msgKeyAttributeNameSize},
		{"a later name", []string{"a", name(256)}, msgKeyAttributeNameSize},
	} {
		t.Run("projection "+tt.name, func(t *testing.T) {
			table := newDescribedTable(t, "PAY_PER_REQUEST", nil)

			err := table.AddGlobalIndexes([]*types.GlobalSecondaryIndex{{
				IndexName: new("by-gk"), KeySchema: gsiHashKey(), Projection: projection(tt.names...),
			}})
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			requireValidationException(t, err, tt.want)
		})
	}

	// ahead of the key schema of the index, and of what the key refers to
	table := newDescribedTable(t, "PAY_PER_REQUEST", nil)
	err := table.AddGlobalIndexes([]*types.GlobalSecondaryIndex{{
		IndexName: new("by-gk"), KeySchema: []*types.KeySchemaElement{{AttributeName: "undefined", KeyType: "HASH"}}, Projection: projection(name(256)),
	}})
	requireValidationException(t, err, msgKeyAttributeNameSize)
}

func TestUpdateTableAttributeNameLimits(t *testing.T) {
	name := func(n int) string { return strings.Repeat("k", n) }

	for _, tt := range []struct {
		name string
		defs []*types.AttributeDefinition
		proj *types.Projection
		want string
	}{
		{"definition at the limit", []*types.AttributeDefinition{{AttributeName: new(name(255)), AttributeType: new("S")}}, nil, ""},
		{"definition over the limit", []*types.AttributeDefinition{{AttributeName: new(name(256)), AttributeType: new("S")}}, nil, msgKeyAttributeNameSize},
		{"projection over the limit", []*types.AttributeDefinition{{AttributeName: new("g9"), AttributeType: new("S")}}, &types.Projection{ProjectionType: new("INCLUDE"), NonKeyAttributes: []*string{new(name(256))}}, msgKeyAttributeNameSize},
	} {
		t.Run(tt.name, func(t *testing.T) {
			table := newDescribedTable(t, "PAY_PER_REQUEST", nil)

			key := "g9"
			if len(tt.defs) > 0 && tt.proj == nil {
				key = *tt.defs[0].AttributeName
			}

			proj := tt.proj
			if proj == nil {
				proj = gsiAllProjection()
			}

			_, err := updateIndexes(table, "described", tt.defs, []*types.GlobalSecondaryIndexUpdate{
				gsiCreate(new("fresh"), []*types.KeySchemaElement{{AttributeName: key, KeyType: "HASH"}}, proj),
			})
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			requireValidationException(t, err, tt.want)
			require.NotContains(t, table.Indexes, "fresh")
		})
	}
}

// CheckedKeyOf, which an UpdateItem calls before the rest of the request, reads the names of a key
// as the other operations do: an empty one is reported ahead of the shape of the key, at any
// depth (#344).
func TestCheckedKeyOfAttributeNames(t *testing.T) {
	table := ikTable(t)
	pk := &types.Item{S: new("a")}
	sk := &types.Item{S: new("n")}

	tests := []struct {
		name string
		key  map[string]*types.Item
		want string
	}{
		{"valid", map[string]*types.Item{"id": pk, "name": sk}, ""},
		{"an empty name beside the key", map[string]*types.Item{"id": pk, "name": sk, "": pk}, emptyNameMsg},
		{"an empty name inside a value", map[string]*types.Item{"id": pk, "name": sk, "z": mapValue("")}, emptyNameMsg},
		{"an empty name inside the hash key", map[string]*types.Item{"id": mapValue(""), "name": sk}, emptyNameMsg},
		{"an empty name alone", map[string]*types.Item{"": pk}, emptyNameMsg},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := table.CheckedKeyOf(tt.key)
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			requireValidationException(t, err, tt.want)

			var apiErr types.Error

			require.ErrorAs(t, err, &apiErr)
			require.Equal(t, tt.want, apiErr.Message())
		})
	}
}

// A literal attribute name over 4096 bytes in an update expression is stopped by the size limit of
// the expression (#140), as in Local, before the 65535 byte limit of a stored name (#344) can apply;
// TestValidateUpdatedNameLengths covers that check directly.
func TestUpdateLiteralAttributeNameLength(t *testing.T) {
	values := map[string]*types.Item{":v": {S: new("x")}}
	key := map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("n")}}

	tests := []struct {
		name string
		expr string
		want string
	}{
		{"at the limit", "SET " + strings.Repeat("a", 65535) + " = :v", expressionSizeMsg},
		{"over the limit", "SET " + strings.Repeat("a", 65536) + " = :v", expressionSizeMsg},
		{"nested name from an alias", "SET m.#x = :v", ""},
		{"in a map path", "SET m." + strings.Repeat("a", 65536) + " = :v", expressionSizeMsg},
		{"in a list element path", "SET lst[0]." + strings.Repeat("a", 65536) + " = :v", expressionSizeMsg},
		{"added", "ADD " + strings.Repeat("a", 65536) + " :n", expressionSizeMsg},
		{"removed, absent", "REMOVE " + strings.Repeat("a", 65536), expressionSizeMsg},
		{"deleted from a set", "DELETE " + strings.Repeat("a", 65536) + " :s", expressionSizeMsg},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := ikTable(t)
			vals := map[string]*types.Item{":v": values[":v"], ":n": {N: new("1")}, ":s": {SS: []*string{new("x")}}}
			_, err := table.Put(&types.PutItemInput{Item: ikItem(map[string]*types.Item{
				"m": {M: map[string]*types.Item{}}, "lst": {L: []*types.Item{{M: map[string]*types.Item{}}}},
			})})
			require.NoError(t, err)

			in := &types.UpdateItemInput{Key: key, UpdateExpression: tt.expr, ExpressionAttributeValues: vals}
			if strings.Contains(tt.expr, "#x") {
				in.ExpressionAttributeNames = map[string]string{"#x": "ok"}
			}

			in.ExpressionAttributeNames, in.ExpressionAttributeValues = usedOnly(in.ExpressionAttributeNames, vals, tt.expr)

			before := deepCopyItemMap(table.Data[mustKey(t, table)])
			_, err = table.Update(in)

			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			requireValidationException(t, err, tt.want)
			require.Equal(t, before, table.Data[mustKey(t, table)], "the stored item is left as it was")
		})
	}
}

const expressionSizeMsg = "Invalid UpdateExpression: Expression size has exceeded the maximum allowed size"

// validateUpdatedNameLengths is a guard no request reaches through a literal name now (#140 stops
// it first), so it is called with the stored targets of an expression directly: the SET and ADD
// targets are checked, a REMOVE or DELETE target is not.
func TestValidateUpdatedNameLengths(t *testing.T) {
	paths := func(expr string) error {
		return validateUpdatedNameLengths(interpreter.UpdateStoredTargetPaths(expr, nil))
	}
	long := func(n int) string { return strings.Repeat("a", n) }

	require.NoError(t, paths("SET "+long(65535)+" = :v"))
	require.NoError(t, paths("SET m."+long(65535)+" = :v"))
	requireValidationException(t, paths("SET "+long(65536)+" = :v"), nameTooLargeMsg)
	requireValidationException(t, paths("SET m."+long(65536)+" = :v"), nameTooLargeMsg)
	requireValidationException(t, paths("SET lst[0]."+long(65536)+" = :v"), nameTooLargeMsg)
	requireValidationException(t, paths("ADD "+long(65536)+" :n"), nameTooLargeMsg)
	require.NoError(t, paths("REMOVE "+long(65536)))
	require.NoError(t, paths("DELETE "+long(65536)+" :s"))
}
