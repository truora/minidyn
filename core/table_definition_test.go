package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// The cases of this file check the definition of a table and its indexes (#212) in the texts and
// the order of DynamoDB Local.

func keyEl(name, keyType string) *types.KeySchemaElement {
	return &types.KeySchemaElement{AttributeName: name, KeyType: keyType}
}

func schema(elements ...*types.KeySchemaElement) []*types.KeySchemaElement { return elements }

func TestValidateCreateKeySchemaShape(t *testing.T) {
	tests := []struct {
		name   string
		schema []*types.KeySchemaElement
		want   string
	}{
		{"Valid", schema(keyEl("a", "HASH"), keyEl("b", "RANGE")), ""},
		{"Empty", nil, msgNoKeySchema},
		{"TooBig", schema(keyEl("a", "HASH"), keyEl("b", "RANGE"), keyEl("c", "RANGE")), msgKeySchemaTooBig},
		{"TooBigBeforeSameName", schema(keyEl("a", "HASH"), keyEl("a", "RANGE"), keyEl("a", "RANGE")), msgKeySchemaTooBig},
		{"NoType", schema(keyEl("a", "")), msgKeyNotHashOrRange},
		{"NoTypeBeforeName", schema(keyEl("", "")), msgKeyNotHashOrRange},
		{"NoName", schema(keyEl("", "HASH")), msgNoKeyAttribute},
		{"NilElement", schema(nil), msgKeyNotHashOrRange},
		{"NoNameOfFirstBeforeNoTypeOfSecond", schema(keyEl("", "HASH"), keyEl("b", "")), msgNoKeyAttribute},
		{"SameName", schema(keyEl("a", "HASH"), keyEl("a", "RANGE")), msgTwoKeysSameName},
		{"SameNameBeforeNoHash", schema(keyEl("a", "RANGE"), keyEl("a", "RANGE")), msgTwoKeysSameName},
		{"SameNameBeforeOrder", schema(keyEl("a", "RANGE"), keyEl("a", "HASH")), msgTwoKeysSameName},
		{"NoHash", schema(keyEl("a", "RANGE")), msgNoHashKey},
		{"TwoRange", schema(keyEl("a", "RANGE"), keyEl("b", "RANGE")), msgNoHashKey},
		{"TwoHash", schema(keyEl("a", "HASH"), keyEl("b", "HASH")), msgTooManyHashKeys},
		{"Order", schema(keyEl("b", "RANGE"), keyEl("a", "HASH")), msgKeyOrder},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := NewTable("described").ValidateCreateKeySchema(tt.schema)

			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			requireValidation(t, err, "ValidationException", types.WithDetail(tt.want, "table", "described"))
		})
	}
}

// keysOf builds a key schema from "name:H" and "name:R" elements.
func keysOf(elements ...string) []*types.KeySchemaElement {
	out := make([]*types.KeySchemaElement, 0, len(elements))

	for _, e := range elements {
		name, kind, _ := strings.Cut(e, ":")
		keyType := keyTypeRange

		if kind == "H" {
			keyType = keyTypeHash
		}

		out = append(out, keyEl(name, keyType))
	}

	return out
}

// A global index takes up to 4 HASH and 4 RANGE elements, 8 in all, the HASH ones first (#239).
// DynamoDB Local reads the elements one at a time (its type, its name, whether the name came
// before, whether a HASH follows a RANGE), then counts them.
func TestGlobalIndexKeySchemaShape(t *testing.T) {
	for _, elements := range [][]string{
		{"a:H"},
		{"a:H", "b:R"},
		{"a:H", "b:H"},
		{"a:H", "b:R", "c:R"},
		{"a:H", "b:H", "c:H", "d:H"},
		{"a:H", "b:R", "c:R", "d:R", "e:R"},
		{"a:H", "b:H", "c:H", "d:H", "e:R", "f:R", "g:R", "h:R"},
	} {
		require.NoError(t, validateKeySchemaShape(keysOf(elements...), true, "index", "g"), elements)
	}

	const (
		five = "5 hash attributes, at most 4"
		rng5 = "5 range attributes, at most 4"
		nine = "9 elements, at most 8"
	)

	tests := []struct {
		name     string
		elements []string
		want     string
		reason   string
	}{
		{"FiveHash", []string{"a:H", "b:H", "c:H", "d:H", "e:H"}, msgTooManyPartitionKeys, five},
		{"FiveRange", []string{"a:H", "b:R", "c:R", "d:R", "e:R", "f:R"}, msgTooManySortKeys, rng5},
		{"FiveHashThreeRange", []string{"a:H", "b:H", "c:H", "d:H", "e:H", "f:R", "g:R", "h:R"}, msgTooManyPartitionKeys, five},
		{"NineElements", []string{"a:H", "b:H", "c:H", "d:H", "e:R", "f:R", "g:R", "h:R", "i:R"}, msgKeySchemaTooBig, nine},
		{"NineElementsBeforeOrder", []string{"i:R", "a:H", "b:H", "c:H", "d:H", "e:R", "f:R", "g:R", "h:R"}, msgKeySchemaTooBig, nine},
		{"NineElementsBeforeSameName", []string{"a:H", "b:H", "c:H", "d:H", "e:R", "f:R", "g:R", "h:R", "a:R"}, msgKeySchemaTooBig, nine},
		{"CountAfterOrder", []string{"f:R", "a:H", "b:H", "c:H", "d:H", "e:H"}, msgKeyOrder, ""},
		{"CountAfterSameName", []string{"a:H", "b:H", "c:H", "d:H", "a:H"}, msgTwoKeysSameName, ""},
		{"NoHashBeforeRangeCount", []string{"a:R", "b:R", "c:R", "d:R", "e:R"}, msgNoHashKey, ""},
		{"HashAfterRange", []string{"a:H", "c:R", "b:H"}, msgKeyOrder, ""},
		{"RangeBeforeSingleHash", []string{"b:R", "a:H"}, msgKeyOrder, ""},
		{"OrderBeforeLaterSameName", []string{"c:R", "a:H", "a:H"}, msgKeyOrder, ""},
		{"SameNameBeforeLaterOrder", []string{"a:H", "c:R", "a:H", "c:R"}, msgTwoKeysSameName, ""},
		{"SameNameBeforeOrderOfTheSameElement", []string{"a:R", "a:H"}, msgTwoKeysSameName, ""},
		{"SameNameInRange", []string{"a:H", "b:R", "b:R"}, msgTwoKeysSameName, ""},
		{"SameNameAcrossParts", []string{"a:H", "b:H", "b:R"}, msgTwoKeysSameName, ""},
		{"OnlyRange", []string{"a:R", "b:R"}, msgNoHashKey, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := types.WithDetail(tt.want, "index", "g")
			if tt.reason != "" {
				want = types.WithDetail(tt.want, "index", "g", "reason", tt.reason)
			}

			requireValidation(t, validateKeySchemaShape(keysOf(tt.elements...), true, "index", "g"), "ValidationException", want)
		})
	}

	// a later element with a problem of its own comes after the problems of an earlier one
	nameless := &types.KeySchemaElement{KeyType: keyTypeRange}
	untyped := &types.KeySchemaElement{AttributeName: "c"}

	requireValidation(t, validateKeySchemaShape(append(keysOf("a:H", "a:H"), nameless), true), "ValidationException", msgTwoKeysSameName)
	requireValidation(t, validateKeySchemaShape(append(keysOf("a:R", "b:H"), untyped), true), "ValidationException", msgKeyOrder)
	requireValidation(t, validateKeySchemaShape(append(keysOf("a:H"), untyped), true), "ValidationException", msgKeyNotHashOrRange)
	requireValidation(t, validateKeySchemaShape(append(keysOf("a:H", "b:H", "c:H", "d:H", "e:H"), nameless), true), "ValidationException", msgNoKeyAttribute)
}

// The table and a local index keep one HASH and at most one RANGE element.
func TestTableAndLocalIndexKeySchemaShapeKeepOneOfEach(t *testing.T) {
	for _, elements := range [][]string{{"a:H", "b:H", "c:R"}, {"a:H", "b:R", "c:R"}, {"a:H", "b:H", "c:H"}} {
		requireValidation(t, validateKeySchemaShape(keysOf(elements...), false, "index", "l"), "ValidationException",
			types.WithDetail(msgKeySchemaTooBig, "index", "l"))
	}

	requireValidation(t, validateKeySchemaShape(keysOf("a:H", "b:H"), false, "index", "l"), "ValidationException",
		types.WithDetail(msgTooManyHashKeys, "index", "l"))
}

// A multi-attribute key is rejected once everything DynamoDB Local rejects is (#239): the
// definitions of its attributes come first.
func TestGlobalIndexMultiAttributeKeyIsRejectedLast(t *testing.T) {
	pk := attrDef("pk", "S")
	multi := keysOf("a:H", "b:H", "c:R", "d:R")

	tests := []struct {
		name  string
		attrs []*types.AttributeDefinition
		keys  []*types.KeySchemaElement
		want  string
	}{
		{
			"TwoHashTwoRange",
			[]*types.AttributeDefinition{pk, attrDef("a", "S"), attrDef("b", "S"), attrDef("c", "N"), attrDef("d", "B")},
			multi,
			types.WithDetail(msgMultiAttributeKey, "index", "by-keys"),
		},
		{
			"TwoHash",
			[]*types.AttributeDefinition{pk, attrDef("a", "S"), attrDef("b", "S")},
			keysOf("a:H", "b:H"),
			types.WithDetail(msgMultiAttributeKey, "index", "by-keys"),
		},
		{
			"TwoRange",
			[]*types.AttributeDefinition{pk, attrDef("a", "S"), attrDef("b", "S"), attrDef("c", "S")},
			keysOf("a:H", "b:R", "c:R"),
			types.WithDetail(msgMultiAttributeKey, "index", "by-keys"),
		},
		{
			"FirstUndefinedAttribute",
			[]*types.AttributeDefinition{pk, attrDef("a", "S"), attrDef("c", "S"), attrDef("d", "S")},
			multi,
			"Attribute b is not defined in AttributeDefinitions",
		},
		{
			"UndefinedRangeAttribute",
			[]*types.AttributeDefinition{pk, attrDef("a", "S"), attrDef("b", "S"), attrDef("c", "S")},
			multi,
			"Attribute d is not defined in AttributeDefinitions",
		},
		{
			"CountBeforeUndefinedAttribute",
			[]*types.AttributeDefinition{pk},
			keysOf("a:H", "b:H", "c:H", "d:H", "e:H"),
			types.WithDetail(msgTooManyPartitionKeys, "index", "by-keys", "reason", "5 hash attributes, at most 4"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := onDemandRequest(tt.attrs...)
			r.gsis = []*types.GlobalSecondaryIndex{gsiOn("by-keys", tt.keys...)}

			requireValidation(t, r.run(), "ValidationException", tt.want)
		})
	}

	t.Run("UpdateTable", func(t *testing.T) {
		table := definitionTable(t)
		attrs := []*types.AttributeDefinition{attrDef("a", "S"), attrDef("b", "S"), attrDef("c", "S"), attrDef("d", "S")}

		_, err := updateIndexes(table, "described", attrs, []*types.GlobalSecondaryIndexUpdate{
			gsiCreate(new("fresh"), multi, gsiAllProjection()),
		})
		requireValidation(t, err, "ValidationException", types.WithDetail(msgMultiAttributeKey, "index", "fresh"))
		require.NotContains(t, table.Indexes, "fresh")
	})

	t.Run("OneOfEachIsAccepted", func(t *testing.T) {
		r := onDemandRequest(pk, attrDef("a", "S"), attrDef("c", "N"))
		r.gsis = []*types.GlobalSecondaryIndex{gsiOn("by-keys", keysOf("a:H", "c:R")...)}

		require.NoError(t, r.run())
	})
}

// The capacity of the table is read before the key of a global index that minidyn can't hold yet.
func TestMultiAttributeKeyIsRejectedAfterTheCapacity(t *testing.T) {
	r := createRequest{
		attrs:   []*types.AttributeDefinition{attrDef("pk", "S"), attrDef("a", "S"), attrDef("b", "S")},
		billing: "PROVISIONED",
		input:   types.CreateTableInput{KeySchema: hashKeySchema("pk"), ProvisionedThroughput: throughput(0, 1)},
		gsis:    []*types.GlobalSecondaryIndex{gsiOn("by-keys", keysOf("a:H", "b:H")...)},
	}
	r.gsis[0].ProvisionedThroughput = throughput(1, 1)

	requireValidation(t, r.run(), "ValidationException", msgTableThroughput)

	table := provisionedTable(t)
	create := gsiCreate(new("by-keys"), keysOf("a:H", "b:H"), gsiAllProjection())
	create.Create.ProvisionedThroughput = throughput(1, 1)

	_, err := table.UpdateTable("described", &types.UpdateTableInput{
		AttributeDefinitions:        []*types.AttributeDefinition{attrDef("pk", "S"), attrDef("a", "S"), attrDef("b", "S")},
		ProvisionedThroughput:       throughput(0, 1),
		GlobalSecondaryIndexUpdates: []*types.GlobalSecondaryIndexUpdate{create},
	})
	requireValidation(t, err, "ValidationException", types.WithDetail(msgTableThroughput))
}

// A table built by the pieces of core, with no ValidateCreate, can't store under a cut key: the
// index it holds fails every write instead of keeping the last attribute of each part (#239).
func TestMultiAttributeIndexBuiltWithoutValidateCreateRejectsWrites(t *testing.T) {
	table := NewTable("described")
	table.BillingMode = new("PAY_PER_REQUEST")
	require.NoError(t, table.SetCreateAttributeDefinitions([]*types.AttributeDefinition{attrDef("pk", "S"), attrDef("a", "S"), attrDef("b", "S")}))
	require.NoError(t, table.CreatePrimaryIndex(&types.CreateTableInput{KeySchema: hashKeySchema("pk")}))
	require.NoError(t, table.AddGlobalIndexes([]*types.GlobalSecondaryIndex{gsiOn("by-keys", keysOf("a:H", "b:H")...)}))

	_, err := table.Put(&types.PutItemInput{
		TableName: &table.Name,
		Item:      map[string]*types.Item{"pk": {S: new("1")}, "a": {S: new("x")}, "b": {S: new("y")}},
	})
	requireValidation(t, err, "ValidationException", msgMultiAttributeKey)
	require.Empty(t, table.Data)

	// and the table is not valid: the rejection is the one of ValidateCreate
	requireValidation(t, table.ValidateCreate(&types.CreateTableInput{}), "ValidationException", types.WithDetail(msgMultiAttributeKey, "index", "by-keys"))
}

// A definition whose type is not B, N or S is read with the other checks of its entry: after its
// name and whether the name came before, so before the definitions that follow it (#239).
func TestAttributeDefinitionTypeMustBeAScalarKeyType(t *testing.T) {
	const message = "Member must satisfy enum value set: [B, N, S]"

	for _, typ := range []string{"BOOL", "X", "s", "NS", "M"} {
		err := NewTable("described").SetCreateAttributeDefinitions([]*types.AttributeDefinition{attrDef("pk", "S"), attrDef("a", typ)})
		requireValidation(t, err, "ValidationException", types.WithDetail(message, "attribute", "a", "table", "described"))
	}

	table := NewTable("described")
	err := table.SetCreateAttributeDefinitions([]*types.AttributeDefinition{attrDef("a", "BOOL"), attrDef("pk", "S"), attrDef("pk", "S")})
	requireValidation(t, err, "ValidationException", types.WithDetail(message, "attribute", "a", "table", "described"))

	err = table.SetCreateAttributeDefinitions([]*types.AttributeDefinition{attrDef("pk", "S"), attrDef("pk", "S"), attrDef("a", "BOOL")})
	requireValidation(t, err, "ValidationException", types.WithDetail(msgDuplicateAttribute, "attribute", "pk", "table", "described"))

	// a definition no key uses is checked too, before the unused ones are counted
	r := onDemandRequest(attrDef("pk", "S"), attrDef("unused", "BOOL"))
	requireValidation(t, r.run(), "ValidationException", types.WithDetail(message, "attribute", "unused", "table", "described"))

	// an UpdateTable reads them when it changes an index, before the index
	updated := definitionTable(t)
	_, err = updateIndexes(updated, "described", []*types.AttributeDefinition{attrDef("q", "BOOL")}, []*types.GlobalSecondaryIndexUpdate{
		gsiCreate(new("ab"), schema(keyEl("q", "HASH")), gsiAllProjection()),
	})
	requireValidation(t, err, "ValidationException", types.WithDetail(message, "attribute", "q", "table", "described"))

	// but after a type that changes, whatever the entry's place: it reads the types of all of them first
	for _, attrs := range [][]*types.AttributeDefinition{
		{attrDef("q", "BOOL"), attrDef("gk", "N")}, {attrDef("gk", "N"), attrDef("q", "BOOL")}, {attrDef("gk", "BOOL")},
	} {
		table := definitionTable(t)
		_, err = updateIndexes(table, "described", attrs, []*types.GlobalSecondaryIndexUpdate{
			gsiCreate(new("fresh"), schema(keyEl("q", "HASH")), gsiAllProjection()),
		})
		requireValidation(t, err, "ValidationException", types.WithDetail(msgTypeRedefined, "attribute", "gk", "table", "described"))
	}
}

func TestValidateIndexName(t *testing.T) {
	for _, name := range []string{"abc", "A_b-c.9", strings.Repeat("a", 255)} {
		require.NoError(t, validateIndexName(&name), name)
	}

	for _, name := range []string{"", "a", "ab", "a b", "a/b", "a:b", "nén", strings.Repeat("a", 256)} {
		requireValidation(t, validateIndexName(&name), "ValidationException", msgInvalidIndexName)
	}

	requireValidation(t, validateIndexName(nil), "ValidationException", msgInvalidIndexName)
}

func TestCreateTableReadsDefinitionInDynamoDBLocalOrder(t *testing.T) {
	hash, rangeKey := hashKeySchema("pk"), hashRangeKeySchema("pk", "sk")
	pkSK := []*types.AttributeDefinition{attrDef("pk", "S"), attrDef("sk", "S"), attrDef("lk", "S"), attrDef("gk", "S")}

	tests := []struct {
		name string
		req  createRequest
		want string
	}{
		{"NoAttributes", createRequest{input: types.CreateTableInput{KeySchema: hash}, billing: "PAY_PER_REQUEST"}, types.WithDetail(msgNoAttributeSchema, "table", "described")},
		{
			"NoAttributesBeforeBadIndexName",
			createRequest{input: types.CreateTableInput{KeySchema: hash}, billing: "PAY_PER_REQUEST", gsis: []*types.GlobalSecondaryIndex{gsiOn("ab", keyEl("gk", "HASH"))}},
			types.WithDetail(msgNoAttributeSchema, "table", "described"),
		},
		{
			"KeyNotDefinedBeforeBadIndexName",
			createRequest{attrs: []*types.AttributeDefinition{attrDef("x", "S")}, input: types.CreateTableInput{KeySchema: hash}, billing: "PAY_PER_REQUEST", gsis: []*types.GlobalSecondaryIndex{gsiOn("ab", keyEl("x", "HASH"))}},
			"Hash Key not specified in Attribute Definitions.  Type unknown.",
		},
		{
			"LSIOnHashTableBeforeBadName",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: hash}, billing: "PAY_PER_REQUEST", lsis: []*types.LocalSecondaryIndex{lsiOn("ab", hashRangeKeySchema("pk", "lk"))}},
			types.WithDetail(msgLSIOnHashTable, "table", "described"),
		},
		{
			"DuplicateGSI",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", gsis: []*types.GlobalSecondaryIndex{gsiOn("by-gk", keyEl("gk", "HASH")), gsiOn("by-gk", keyEl("gk", "HASH"))}},
			types.WithDetail(msgDuplicateGSI, "index", "by-gk", "table", "described"),
		},
		{
			"DuplicateLSI",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", lsis: []*types.LocalSecondaryIndex{lsiOn("by-lk", hashRangeKeySchema("pk", "lk")), lsiOn("by-lk", hashRangeKeySchema("pk", "lk"))}},
			types.WithDetail(msgDuplicateLSI, "index", "by-lk", "table", "described"),
		},
		{
			"GSINamedAsLSI",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", gsis: []*types.GlobalSecondaryIndex{gsiOn("by-lk", keyEl("gk", "HASH"))}, lsis: []*types.LocalSecondaryIndex{lsiOn("by-lk", hashRangeKeySchema("pk", "lk"))}},
			types.WithDetail(msgIndexNameClash, "index", "by-lk", "table", "described"),
		},
		{
			"DuplicateBeforeProjection",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", gsis: []*types.GlobalSecondaryIndex{gsiOn("by-gk", keyEl("gk", "HASH")), {IndexName: new("by-gk"), KeySchema: schema(keyEl("gk", "HASH"))}}},
			types.WithDetail(msgDuplicateGSI, "index", "by-gk", "table", "described"),
		},
		{
			"LSIWithoutRange",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", lsis: []*types.LocalSecondaryIndex{lsiOn("by-lk", hashKeySchema("pk"))}},
			types.WithDetail(msgLSINoRange, "index", "by-lk", "table", "described"),
		},
		{
			"LSIWithUnknownKeyTypeIsWithoutRange",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", lsis: []*types.LocalSecondaryIndex{lsiOn("by-lk", schema(keyEl("pk", "HASH"), keyEl("sk", "FOO")))}},
			types.WithDetail(msgLSINoRange, "index", "by-lk", "table", "described"),
		},
		{
			"LSIWithoutRangeBeforeOtherHash",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", lsis: []*types.LocalSecondaryIndex{lsiOn("by-lk", hashKeySchema("gk"))}},
			types.WithDetail(msgLSINoRange, "index", "by-lk", "table", "described"),
		},
		{
			"LSIWithOtherHash",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", lsis: []*types.LocalSecondaryIndex{lsiOn("by-lk", hashRangeKeySchema("gk", "lk"))}},
			types.WithDetail(msgLSIHashMismatch, "index", "by-lk", "table", "described"),
		},
		{
			"LSIWithUndefinedRange",
			createRequest{attrs: pkSK[:2], input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", lsis: []*types.LocalSecondaryIndex{lsiOn("by-lk", hashRangeKeySchema("pk", "w"))}},
			msgLSIRangeUndefined,
		},
		{
			"GSIWithUndefinedHash",
			createRequest{attrs: pkSK[:2], input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", gsis: []*types.GlobalSecondaryIndex{gsiOn("by-w", keyEl("w", "HASH"), keyEl("v", "RANGE"))}},
			"Attribute w is not defined in AttributeDefinitions",
		},
		{
			"GSIWithUndefinedRange",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", gsis: []*types.GlobalSecondaryIndex{gsiOn("by-gk", keyEl("gk", "HASH"), keyEl("v", "RANGE"))}},
			"Attribute v is not defined in AttributeDefinitions",
		},
		{
			"GSIShapeBeforeUndefinedAttribute",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", gsis: []*types.GlobalSecondaryIndex{gsiOn("by-w", keyEl("w", "HASH"), keyEl("w", "RANGE"))}},
			types.WithDetail(msgTwoKeysSameName, "index", "by-w"),
		},
		{
			"EmptyGSIList",
			createRequest{attrs: pkSK[:2], input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", gsis: []*types.GlobalSecondaryIndex{}},
			types.WithDetail(msgEmptyGSIList, "table", "described"),
		},
		{
			"EmptyGSIListAfterLSIProblem",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", gsis: []*types.GlobalSecondaryIndex{}, lsis: []*types.LocalSecondaryIndex{lsiOn("ab", hashRangeKeySchema("pk", "lk"))}},
			msgInvalidIndexName,
		},
		{
			"EmptyGSIListBeforeUnusedAttribute",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: rangeKey}, billing: "PAY_PER_REQUEST", gsis: []*types.GlobalSecondaryIndex{}},
			types.WithDetail(msgEmptyGSIList, "table", "described"),
		},
		{
			"GSICapacityBeforeName",
			createRequest{attrs: pkSK, input: types.CreateTableInput{KeySchema: rangeKey, ProvisionedThroughput: throughput(5, 5)}, billing: "PROVISIONED", gsis: []*types.GlobalSecondaryIndex{gsiOn("ab", keyEl("gk", "HASH"))}},
			msgNoGSIThroughput,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireValidation(t, tt.req.run(), "ValidationException", tt.want)
		})
	}
}

func TestCreateTableAcceptsEmptyLocalIndexList(t *testing.T) {
	r := onDemandRequest(attrDef("pk", "S"))
	r.lsis = []*types.LocalSecondaryIndex{}

	require.NoError(t, r.run())
}

func TestCreateTableDescribesAttributesInRequestOrder(t *testing.T) {
	table := NewTable("described")
	table.BillingMode = new("PAY_PER_REQUEST")

	require.NoError(t, table.SetCreateAttributeDefinitions([]*types.AttributeDefinition{
		attrDef("z", "S"), attrDef("pk", "S"), attrDef("a", "S"),
	}))
	require.NoError(t, table.CreatePrimaryIndex(&types.CreateTableInput{KeySchema: hashKeySchema("pk")}))
	require.NoError(t, table.AddIndexes([]*types.GlobalSecondaryIndex{
		gsiOn("by-a", keyEl("a", "HASH")), gsiOn("by-z", keyEl("z", "HASH")),
	}, nil))

	names := []string{}
	for _, d := range table.Description("described").AttributeDefinitions {
		names = append(names, *d.AttributeName)
	}

	require.Equal(t, []string{"z", "pk", "a"}, names)
}

func definitionTable(t *testing.T) *Table {
	t.Helper()

	table := NewTable("described")
	table.BillingMode = new("PAY_PER_REQUEST")
	require.NoError(t, table.SetCreateAttributeDefinitions([]*types.AttributeDefinition{attrDef("pk", "S"), attrDef("gk", "S")}))
	require.NoError(t, table.CreatePrimaryIndex(&types.CreateTableInput{KeySchema: hashKeySchema("pk")}))
	require.NoError(t, table.AddIndexes([]*types.GlobalSecondaryIndex{gsiOn("existing", keyEl("gk", "HASH"))}, nil))

	return table
}

func TestUpdateTableCreateNeedsAttributeDefinitions(t *testing.T) {
	create := gsiCreate(new("fresh"), schema(keyEl("gk", "HASH")), gsiAllProjection())

	// the table has gk, but the request must define what it uses
	table := definitionTable(t)
	_, err := updateIndexes(table, "described", nil, []*types.GlobalSecondaryIndexUpdate{create})
	requireValidation(t, err, "ValidationException", types.WithDetail(msgNoAttributeSchema, "table", "described"))
	require.NotContains(t, table.Indexes, "fresh")

	// before the name and the projection of the index
	_, err = updateIndexes(table, "described", nil, []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("ab"), nil, nil)})
	requireValidation(t, err, "ValidationException", types.WithDetail(msgNoAttributeSchema, "table", "described"))

	// after the entries of the changes
	_, err = updateIndexes(table, "described", nil, []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("existing"), nil, nil)})
	requireValidation(t, err, "ValidationException", types.WithDetail(msgIndexExists, "index", "existing", "table", "described"))

	// a delete needs none
	_, err = updateIndexes(table, "described", nil, []*types.GlobalSecondaryIndexUpdate{gsiDelete(new("existing"))})
	require.NoError(t, err)

	// and ApplyIndexChanges, which has none to give, uses the ones of the table
	table = definitionTable(t)
	_, err = table.ApplyIndexChanges("described", []*types.GlobalSecondaryIndexUpdate{create})
	require.NoError(t, err)
	require.Contains(t, table.Indexes, "fresh")
}

func TestUpdateTableReadsIndexInDynamoDBLocalOrder(t *testing.T) {
	attrs := []*types.AttributeDefinition{attrDef("q", "S")}
	proj := gsiAllProjection()

	tests := []struct {
		name    string
		changes []*types.GlobalSecondaryIndexUpdate
		want    string
	}{
		{"BadName", []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("ab"), schema(keyEl("q", "HASH")), proj)}, msgInvalidIndexName},
		{"BadNameBeforeProjection", []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("ab"), schema(keyEl("q", "HASH")), nil)}, msgInvalidIndexName},
		{"ExistingBeforeProjection", []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("existing"), schema(keyEl("q", "HASH")), nil)}, types.WithDetail(msgIndexExists, "index", "existing", "table", "described")},
		{"ProjectionBeforeKeySchema", []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("fresh"), nil, nil)}, types.WithDetail(msgNoProjection, "index", "fresh")},
		{"EmptyKeySchema", []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("fresh"), nil, proj)}, types.WithDetail(msgNoKeySchema, "index", "fresh")},
		{"OnlyRange", []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("fresh"), schema(keyEl("q", "RANGE")), proj)}, types.WithDetail(msgNoHashKey, "index", "fresh")},
		{"RangeFirst", []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("fresh"), schema(keyEl("r", "RANGE"), keyEl("q", "HASH")), proj)}, types.WithDetail(msgKeyOrder, "index", "fresh")},
		{"SameName", []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("fresh"), schema(keyEl("q", "HASH"), keyEl("q", "RANGE")), proj)}, types.WithDetail(msgTwoKeysSameName, "index", "fresh")},
		{"UndefinedBeforeRange", []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("fresh"), schema(keyEl("w", "HASH"), keyEl("v", "RANGE")), proj)}, "Attribute w is not defined in AttributeDefinitions"},
		{"UndefinedRange", []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("fresh"), schema(keyEl("q", "HASH"), keyEl("v", "RANGE")), proj)}, "Attribute v is not defined in AttributeDefinitions"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := definitionTable(t)

			_, err := updateIndexes(table, "described", attrs, tt.changes)
			requireValidation(t, err, "ValidationException", tt.want)
			require.NotContains(t, table.AttributesDef, "q", "a rejected request keeps no definition")
			require.NotContains(t, table.Indexes, "fresh")
		})
	}
}

func TestUpdateTableRejectsRedefiningAnAttributeType(t *testing.T) {
	redefined := []*types.AttributeDefinition{attrDef("gk", "N"), attrDef("q", "S")}

	for name, changes := range map[string][]*types.GlobalSecondaryIndexUpdate{
		"Create":             {gsiCreate(new("fresh"), schema(keyEl("q", "HASH")), gsiAllProjection())},
		"Delete":             {gsiDelete(new("existing"))},
		"CreateBadName":      {gsiCreate(new("ab"), schema(keyEl("q", "HASH")), gsiAllProjection())},
		"CreateNoProjection": {gsiCreate(new("fresh"), schema(keyEl("q", "HASH")), nil)},
	} {
		t.Run(name, func(t *testing.T) {
			table := definitionTable(t)

			_, err := updateIndexes(table, "described", redefined, changes)
			requireValidation(t, err, "ValidationException", types.WithDetail(msgTypeRedefined, "attribute", "gk", "table", "described"))
			require.Equal(t, "S", table.AttributesDef["gk"])
			require.Contains(t, table.Indexes, "existing")
		})
	}

	// after the problems with the entries of the changes
	table := definitionTable(t)
	_, err := updateIndexes(table, "described", redefined, []*types.GlobalSecondaryIndexUpdate{gsiDelete(new("missing"))})
	requireValidation(t, err, "ResourceNotFoundException", types.WithDetail("Requested resource not found", "index", "missing", "table", "described"))

	// and the same type again is fine
	_, err = updateIndexes(table, "described", []*types.AttributeDefinition{attrDef("gk", "S"), attrDef("q", "S")},
		[]*types.GlobalSecondaryIndexUpdate{gsiCreate(new("fresh"), schema(keyEl("q", "HASH")), gsiAllProjection())})
	require.NoError(t, err)
}

// Without an index change DynamoDB Local reads no attribute definition of an UpdateTable, so none
// is checked and none is kept.
func TestUpdateTableIgnoresAttributeDefinitionsWithoutIndexChange(t *testing.T) {
	table := definitionTable(t)

	_, err := table.UpdateTable("described", &types.UpdateTableInput{
		DeletionProtectionEnabled: new(true),
		AttributeDefinitions:      []*types.AttributeDefinition{{AttributeType: new("S")}, attrDef("gk", "N"), attrDef("q", "S")},
	})
	require.NoError(t, err)
	require.NotContains(t, table.AttributesDef, "q")
	require.Equal(t, "S", table.AttributesDef["gk"])

	// so a later index on q has to define it again
	_, err = table.UpdateTable("described", &types.UpdateTableInput{
		AttributeDefinitions:        []*types.AttributeDefinition{attrDef("pk", "S")},
		GlobalSecondaryIndexUpdates: []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("fresh"), schema(keyEl("q", "HASH")), gsiAllProjection())},
	})
	requireValidation(t, err, "ValidationException", "Attribute q is not defined in AttributeDefinitions")
}

// DynamoDB Local lists the definitions of an UpdateTable that changed an index, used or not, and
// keeps the order of the CreateTable request until then.
func TestUpdateTableDescribesDeclaredAttributes(t *testing.T) {
	describe := func(table *Table) []string {
		names := []string{}
		for _, d := range table.Description("described").AttributeDefinitions {
			names = append(names, *d.AttributeName)
		}

		return names
	}

	table := definitionTable(t)
	require.Equal(t, []string{"pk", "gk"}, describe(table))

	desc, err := updateIndexes(table, "described", []*types.AttributeDefinition{attrDef("q", "S"), attrDef("extra", "S")},
		[]*types.GlobalSecondaryIndexUpdate{gsiCreate(new("fresh"), schema(keyEl("q", "HASH")), gsiAllProjection())})
	require.NoError(t, err)
	require.Len(t, desc.AttributeDefinitions, 4)
	require.Equal(t, []string{"extra", "gk", "pk", "q"}, describe(table))

	// the next request that changes an index declares its own
	_, err = updateIndexes(table, "described", []*types.AttributeDefinition{attrDef("other", "S")},
		[]*types.GlobalSecondaryIndexUpdate{gsiDelete(new("fresh"))})
	require.NoError(t, err)
	require.Equal(t, []string{"gk", "other", "pk"}, describe(table))
}

// After an UpdateTable that changes an index, DynamoDB Local keeps the definitions of the key of
// the table and of the indexes that remain, and the ones of that request. It forgets the others,
// so a later request can define them again, with another type, and can not rely on them.
func TestUpdateTableForgetsAttributesNoKeyUses(t *testing.T) {
	create := func(name, attr string) []*types.GlobalSecondaryIndexUpdate {
		return []*types.GlobalSecondaryIndexUpdate{gsiCreate(new(name), schema(keyEl(attr, "HASH")), gsiAllProjection())}
	}
	drop := []*types.GlobalSecondaryIndexUpdate{gsiDelete(new("idx_g1"))}
	notDefined := func(name string) string { return "Attribute " + name + " is not defined in AttributeDefinitions" }

	// a table with id only, and an index g1 on q
	withIndexOnQ := func(t *testing.T, attrs ...*types.AttributeDefinition) *Table {
		t.Helper()

		table := NewTable("described")
		table.BillingMode = new("PAY_PER_REQUEST")
		require.NoError(t, table.SetCreateAttributeDefinitions([]*types.AttributeDefinition{attrDef("id", "S")}))
		require.NoError(t, table.CreatePrimaryIndex(&types.CreateTableInput{KeySchema: hashKeySchema("id")}))

		if attrs == nil {
			attrs = []*types.AttributeDefinition{attrDef("q", "S")}
		}

		_, err := updateIndexes(table, "described", attrs, create("idx_g1", "q"))
		require.NoError(t, err)

		return table
	}
	describe := func(table *Table) []string {
		defs := []string{}
		for _, d := range table.Description("described").AttributeDefinitions {
			defs = append(defs, *d.AttributeName+":"+*d.AttributeType)
		}

		return defs
	}

	t.Run("DeleteWithNoDefinitionsFreesTheType", func(t *testing.T) { // S1b
		table := withIndexOnQ(t)

		_, err := updateIndexes(table, "described", nil, drop)
		require.NoError(t, err)
		require.Equal(t, []string{"id:S"}, describe(table))
		require.NotContains(t, table.AttributesDef, "q")

		_, err = updateIndexes(table, "described", []*types.AttributeDefinition{attrDef("q", "N")}, create("idx_g2", "q"))
		require.NoError(t, err)
		require.Equal(t, []string{"id:S", "q:N"}, describe(table))
	})

	t.Run("DeleteResendingTheDefinitionKeepsTheType", func(t *testing.T) { // S1
		table := withIndexOnQ(t)

		_, err := updateIndexes(table, "described", []*types.AttributeDefinition{attrDef("id", "S"), attrDef("q", "S")}, drop)
		require.NoError(t, err)
		require.Equal(t, []string{"id:S", "q:S"}, describe(table))

		_, err = updateIndexes(table, "described", []*types.AttributeDefinition{attrDef("q", "N")}, create("idx_g2", "q"))
		requireValidation(t, err, "ValidationException", types.WithDetail(msgTypeRedefined, "attribute", "q", "table", "described"))
		require.Equal(t, []string{"id:S", "q:S"}, describe(table), "a rejected request changes nothing")
		require.NotContains(t, table.Indexes, "idx_g2")
	})

	t.Run("DeletedIndexAttributeNeedsItsDefinition", func(t *testing.T) { // S2
		table := withIndexOnQ(t)

		_, err := updateIndexes(table, "described", nil, drop)
		require.NoError(t, err)

		for _, attrs := range [][]*types.AttributeDefinition{{attrDef("x", "S")}, {attrDef("id", "S")}} {
			_, err = updateIndexes(table, "described", attrs, create("idx_g2", "q"))
			requireValidation(t, err, "ValidationException", notDefined("q"))
			require.Equal(t, []string{"id:S"}, describe(table))
		}
	})

	t.Run("SupersededDeclaredAttributeNeedsItsDefinition", func(t *testing.T) { // S2b
		table := withIndexOnQ(t, attrDef("q", "S"), attrDef("extra", "S"))
		require.Equal(t, []string{"extra:S", "id:S", "q:S"}, describe(table))

		_, err := updateIndexes(table, "described", []*types.AttributeDefinition{attrDef("q2", "S")}, create("idx_g2", "q2"))
		require.NoError(t, err)
		require.Equal(t, []string{"id:S", "q:S", "q2:S"}, describe(table))
		require.NotContains(t, table.AttributesDef, "extra")

		_, err = updateIndexes(table, "described", []*types.AttributeDefinition{attrDef("q2", "S")}, create("idx_g3", "extra"))
		requireValidation(t, err, "ValidationException", notDefined("extra"))
		require.Equal(t, []string{"id:S", "q:S", "q2:S"}, describe(table))
	})

	t.Run("RequestDeclaresItsOwnAttributes", func(t *testing.T) {
		table := withIndexOnQ(t)

		_, err := updateIndexes(table, "described", []*types.AttributeDefinition{attrDef("other", "S")}, drop)
		require.NoError(t, err)
		require.Equal(t, []string{"id:S", "other:S"}, describe(table))
		require.NotContains(t, table.AttributesDef, "q")
	})
}

func TestUpdateTableIndexCapacityComesBeforeTheNameAndTheTableSettings(t *testing.T) {
	table := newDescribedTable(t, "PROVISIONED", throughput(5, 5))
	attrs := []*types.AttributeDefinition{attrDef("gk", "N")}

	create := gsiCreate(new("ab"), gsiHashKey(), gsiAllProjection())
	create.Create.ProvisionedThroughput = throughput(0, 5)

	_, err := table.UpdateTable("described", &types.UpdateTableInput{
		ProvisionedThroughput: throughput(0, 5), AttributeDefinitions: attrs, GlobalSecondaryIndexUpdates: []*types.GlobalSecondaryIndexUpdate{create},
	})
	requireValidation(t, err, "ValidationException", types.WithDetail(msgGSIThroughput, "index", "ab", "table", "described"))

	// the table settings come after the index
	create.Create.ProvisionedThroughput = throughput(5, 5)
	create.Create.Projection = nil

	_, err = table.UpdateTable("described", &types.UpdateTableInput{
		ProvisionedThroughput: throughput(0, 5), AttributeDefinitions: attrs, GlobalSecondaryIndexUpdates: []*types.GlobalSecondaryIndexUpdate{create},
	})
	requireValidation(t, err, "ValidationException", msgInvalidIndexName)
}

// Filling a created index can only fail on an error no key gives an index, which makes the request
// put back what it applied.
func TestBackfillFailurePutsBackTheSettings(t *testing.T) {
	table := newBackfillTable(t, &types.Item{S: new("a")}, nil)
	table.AttributesDef["gk"] = "S"

	broken, err := table.buildGSI(table.AttributesDef, &types.GlobalSecondaryIndex{
		IndexName: new(backfillIndex), KeySchema: gsiHashKey(), Projection: gsiAllProjection(),
	}, nil, true)
	require.NoError(t, err)

	// a primary schema is not sparse: the missing gk of the second item is an error
	broken.keySchema.Secondary = false

	require.ErrorIs(t, table.backfillCreatedIndexes(map[string]*index{backfillIndex: broken}), errMissingField)

	settings := table.settings()
	table.applySettings(&types.UpdateTableInput{DeletionProtectionEnabled: new(true), BillingMode: new("PROVISIONED"), ProvisionedThroughput: throughput(2, 2)})
	require.True(t, table.deletionProtected)

	table.restoreSettings(settings)
	require.False(t, table.deletionProtected)
	require.Equal(t, "PAY_PER_REQUEST", *table.BillingMode)
	require.Nil(t, table.ProvisionedThroughput)
}
