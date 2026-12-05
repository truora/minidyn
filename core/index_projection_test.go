package core

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// The cases of this file pin the projection rules of an index (#369) in the texts and the order of
// DynamoDB Local: NonKeyAttributes only with INCLUDE, and then at least one; no name repeated, none
// empty or over 255 bytes; and at most 100 of them across all the indexes of a table.

func projection(typ string, names ...string) *types.Projection {
	p := &types.Projection{ProjectionType: new(typ)}

	for _, name := range names {
		p.NonKeyAttributes = append(p.NonKeyAttributes, new(name))
	}

	return p
}

func projectedNames(prefix string, n int) []string {
	names := make([]string, n)

	for i := range names {
		names[i] = fmt.Sprintf("%s%d", prefix, i)
	}

	return names
}

func including(prefix string, n int) *types.Projection {
	return projection("INCLUDE", projectedNames(prefix, n)...)
}

func indexDetail(msg, name string) string {
	return types.WithDetail(msg, "index", name)
}

func tooManyProjected(name string) string {
	return types.WithDetail(msgTooManyProjected, "index", name, "limit", "100")
}

// projectionError is the error of an index for a message: the count of the names has a limit too.
func projectionError(msg, name string) string {
	if msg == msgTooManyProjected {
		return tooManyProjected(name)
	}

	return indexDetail(msg, name)
}

func TestCreateTableChecksTheProjectionOfAnIndex(t *testing.T) {
	tests := []struct {
		name       string
		projection *types.Projection
		want       string
	}{
		{"AllWithNames", projection("ALL", "a"), msgNonKeyNotInclude},
		{"KeysOnlyWithNames", projection("KEYS_ONLY", "a"), msgNonKeyNotInclude},
		{"AllWithRepeatedNames", projection("ALL", "a", "a"), msgNonKeyNotInclude},
		{"AllWithAnEmptyName", projection("ALL", ""), msgNonKeyNotInclude},
		{"IncludeWithoutNames", projection("INCLUDE"), msgIncludeNeedsNames},
		{
			"IncludeWithAnEmptyList",
			&types.Projection{ProjectionType: new("INCLUDE"), NonKeyAttributes: []*string{}},
			msgIncludeNeedsNames,
		},
		{"IncludeWithARepeatedName", projection("INCLUDE", "a", "b", "a"), msgDuplicateAttribute},
		{"UnknownType", projection("BOGUS"), msgProjectionType},
		{"UnknownTypeWithNames", projection("BOGUS", "a"), msgProjectionType},
		{"LowerCaseInclude", projection("include", "a"), msgProjectionType},
		{"TooMany", including("a", 101), msgTooManyProjected},
	}

	for _, tt := range tests {
		t.Run("Global"+tt.name, func(t *testing.T) {
			r := limitRequest(1, 0)
			r.gsis[0].Projection = tt.projection

			requireValidation(t, r.run(), "ValidationException", projectionError(tt.want, "by-g0"))
		})

		t.Run("Local"+tt.name, func(t *testing.T) {
			r := limitRequest(0, 1)
			r.lsis[0].Projection = tt.projection

			requireValidation(t, r.run(), "ValidationException", projectionError(tt.want, "by-l0"))
		})
	}
}

func TestCreateTableAcceptsTheProjectionsDynamoDBAccepts(t *testing.T) {
	tests := []struct {
		name       string
		projection *types.Projection
	}{
		{"IncludeWithNames", projection("INCLUDE", "a", "b")},
		{"AllWithAnEmptyList", &types.Projection{ProjectionType: new("ALL"), NonKeyAttributes: []*string{}}},
		{"KeysOnlyWithAnEmptyList", &types.Projection{ProjectionType: new("KEYS_ONLY"), NonKeyAttributes: []*string{}}},
		{"IncludeOfAKeyAttribute", projection("INCLUDE", "pk", "sk", "g0")},
		{"AName255BytesLong", projection("INCLUDE", fmt.Sprintf("%0255d", 0))},
		{"TheMostAllowed", including("a", 100)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := limitRequest(1, 1)
			r.gsis[0].Projection = tt.projection
			r.lsis[0].Projection = projection("KEYS_ONLY")

			require.NoError(t, r.run())
		})
	}
}

func TestCreateTableProjectedNamesAreReadOneByOne(t *testing.T) {
	long := fmt.Sprintf("%0256d", 0)

	tests := []struct {
		name  string
		names []*string
		want  string
	}{
		{"NullName", []*string{nil}, msgNoKeyAttribute},
		{"EmptyName", []*string{new("")}, msgKeyAttributeNameSize},
		{"TooLongName", []*string{new(long)}, msgKeyAttributeNameSize},
		{"RepeatedBeforeEmpty", []*string{new("a"), new("a"), new("")}, msgDuplicateAttribute},
		{"EmptyBeforeRepeated", []*string{new("a"), new(""), new("a")}, msgKeyAttributeNameSize},
		{"RepeatedBeforeNull", []*string{new("a"), new("a"), nil}, msgDuplicateAttribute},
		{"NullBeforeRepeated", []*string{new("a"), nil, new("a")}, msgNoKeyAttribute},
		{"RepeatedBeforeTooLong", []*string{new("a"), new("a"), new(long)}, msgDuplicateAttribute},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := limitRequest(1, 0)
			r.gsis[0].Projection = &types.Projection{ProjectionType: new("INCLUDE"), NonKeyAttributes: tt.names}

			requireValidation(t, r.run(), "ValidationException", indexDetail(tt.want, "by-g0"))
		})
	}

	t.Run("BeforeTheCount", func(t *testing.T) {
		r := limitRequest(1, 0)
		r.gsis[0].Projection = &types.Projection{
			ProjectionType:   new("INCLUDE"),
			NonKeyAttributes: append([]*string{new("a"), new("a")}, including("b", 100).NonKeyAttributes...),
		}

		requireValidation(t, r.run(), "ValidationException", indexDetail(msgDuplicateAttribute, "by-g0"))
	})
}

// the count is of the names an index lists, wherever they come from: one that repeats in two
// indexes counts twice, a key attribute counts, an index without names counts none
func TestCreateTableCountsTheProjectedNamesOfAllTheIndexes(t *testing.T) {
	two := func(first, second *types.Projection) createRequest {
		r := limitRequest(2, 0)
		r.gsis[0].Projection, r.gsis[1].Projection = first, second

		return r
	}

	tests := []struct {
		name string
		req  createRequest
		want string
	}{
		{"FiftyAndFifty", two(including("a", 50), including("b", 50)), ""},
		{"FiftyAndFiftyOne", two(including("a", 50), including("b", 51)), tooManyProjected("by-g1")},
		{"TheSameNamesInBoth", two(including("a", 60), including("a", 60)), tooManyProjected("by-g1")},
		{"TheSameFiftyInBoth", two(including("a", 50), including("a", 50)), ""},
		{"KeyAttributesCount", two(projection("INCLUDE", append([]string{"pk", "sk", "g0"}, projectedNames("a", 97)...)...), including("b", 1)), tooManyProjected("by-g1")},
		{"AnIndexWithoutNamesCountsNone", two(including("a", 100), gsiAllProjection()), ""},
		{"AllOfThemInOneIndex", two(including("a", 100), projection("KEYS_ONLY")), ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.want == "" {
				require.NoError(t, tt.req.run())

				return
			}

			requireValidation(t, tt.req.run(), "ValidationException", tt.want)
		})
	}

	t.Run("LocalAndGlobal", func(t *testing.T) {
		r := limitRequest(1, 1)
		r.gsis[0].Projection, r.lsis[0].Projection = including("a", 60), including("b", 41)

		requireValidation(t, r.run(), "ValidationException", tooManyProjected("by-g0"))

		r.gsis[0].Projection = including("a", 59)
		require.NoError(t, r.run())
	})

	t.Run("FiveLocal", func(t *testing.T) {
		r := limitRequest(0, 5)
		for i, lsi := range r.lsis {
			lsi.Projection = including(fmt.Sprintf("a%d_", i), 20)
		}

		require.NoError(t, r.run())

		r.lsis[4].Projection = including("e", 21)
		requireValidation(t, r.run(), "ValidationException", tooManyProjected("by-l4"))
	})
}

// each index is read in full, in the order of CreateTable, and the count of the names comes after
// what an index says of itself (its capacity, name, projection) and before its key schema
func TestCreateTableProjectionOrder(t *testing.T) {
	tests := []struct {
		name string
		req  func() createRequest
		want string
	}{
		{
			"RulesBeforeTheKeySchema",
			func() createRequest {
				r := limitRequest(1, 0)
				r.gsis[0].Projection, r.gsis[0].KeySchema = projection("ALL", "a"), nil

				return r
			},
			indexDetail(msgNonKeyNotInclude, "by-g0"),
		},
		{
			"RulesBeforeAnUndefinedKey",
			func() createRequest {
				r := limitRequest(1, 0)
				r.gsis[0].Projection = projection("INCLUDE")
				r.attrs = r.attrs[:2]

				return r
			},
			indexDetail(msgIncludeNeedsNames, "by-g0"),
		},
		{
			"NameBeforeTheRules",
			func() createRequest {
				r := limitRequest(1, 0)
				r.gsis[0].Projection, r.gsis[0].IndexName = projection("ALL", "a"), new("ab")

				return r
			},
			msgInvalidIndexName,
		},
		{
			"RepeatedIndexNameBeforeTheCount",
			func() createRequest {
				r := limitRequest(2, 0)
				r.gsis[0].Projection, r.gsis[1].Projection = including("a", 50), including("b", 51)
				r.gsis[1].IndexName = r.gsis[0].IndexName

				return r
			},
			types.WithDetail(msgDuplicateGSI, "index", "by-g0", "table", "described"),
		},
		{
			"CountBeforeTheKeySchema",
			func() createRequest {
				r := limitRequest(1, 0)
				r.gsis[0].Projection, r.gsis[0].KeySchema = including("a", 101), nil

				return r
			},
			tooManyProjected("by-g0"),
		},
		{
			"CountBeforeAnUndefinedKey",
			func() createRequest {
				r := limitRequest(1, 0)
				r.gsis[0].Projection = including("a", 101)
				r.attrs = r.attrs[:2]

				return r
			},
			tooManyProjected("by-g0"),
		},
		{
			"CountBeforeTheNextIndexIsRead",
			func() createRequest {
				r := limitRequest(2, 0)
				r.gsis[0].Projection, r.gsis[1].IndexName = including("a", 101), new("x")

				return r
			},
			tooManyProjected("by-g0"),
		},
		{
			"NextIndexNameBeforeItsCount",
			func() createRequest {
				r := limitRequest(2, 0)
				r.gsis[1].Projection, r.gsis[1].IndexName = including("a", 101), new("x")

				return r
			},
			msgInvalidIndexName,
		},
		{
			"RulesOfALaterIndexAfterTheCountOfAnEarlierOne",
			func() createRequest {
				r := limitRequest(2, 0)
				r.gsis[0].Projection, r.gsis[1].Projection = including("a", 101), projection("ALL", "a")

				return r
			},
			tooManyProjected("by-g0"),
		},
		{
			"RulesOfAnEarlierIndexBeforeTheCountOfALaterOne",
			func() createRequest {
				r := limitRequest(2, 0)
				r.gsis[0].Projection, r.gsis[1].Projection = projection("ALL", "a"), including("a", 101)

				return r
			},
			indexDetail(msgNonKeyNotInclude, "by-g0"),
		},
		{
			"LocalIndexesBeforeGlobalOnes",
			func() createRequest {
				r := limitRequest(1, 1)
				r.gsis[0].Projection, r.lsis[0].Projection = projection("ALL", "a"), including("a", 101)

				return r
			},
			tooManyProjected("by-l0"),
		},
		{
			"LocalCountOfIndexesBeforeTheRules",
			func() createRequest {
				r := limitRequest(0, 6)
				r.lsis[0].Projection = including("a", 101)

				return r
			},
			types.WithDetail(msgTooManyLSIs, "table", "described"),
		},
		{
			"GlobalCountOfIndexesBeforeTheRules",
			func() createRequest {
				r := limitRequest(21, 0)
				r.gsis[20].Projection = projection("ALL", "a")

				return r
			},
			types.WithDetail(msgTooManyGSIs, "table", "described"),
		},
		{
			"CapacityBeforeTheRules",
			func() createRequest {
				r := limitRequest(1, 0)
				r.gsis[0].Projection = projection("ALL", "a")
				r.billing = "PROVISIONED"
				r.input.ProvisionedThroughput = throughput(1, 1)

				return r
			},
			msgNoGSIThroughput,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireValidation(t, tt.req().run(), "ValidationException", tt.want)
		})
	}
}

func TestCreateTableLocalIndexProjectionOrder(t *testing.T) {
	tests := []struct {
		name string
		req  func() createRequest
		want string
	}{
		{
			"RulesBeforeTheKeySchema",
			func() createRequest {
				r := limitRequest(0, 1)
				r.lsis[0].Projection, r.lsis[0].KeySchema = projection("ALL", "a"), r.lsis[0].KeySchema[:1]

				return r
			},
			indexDetail(msgNonKeyNotInclude, "by-l0"),
		},
		{
			"CountBeforeTheKeySchema",
			func() createRequest {
				r := limitRequest(0, 1)
				r.lsis[0].Projection, r.lsis[0].KeySchema = including("a", 101), r.lsis[0].KeySchema[:1]

				return r
			},
			tooManyProjected("by-l0"),
		},
		{
			"NameBeforeTheRules",
			func() createRequest {
				r := limitRequest(0, 1)
				r.lsis[0].Projection, r.lsis[0].IndexName = projection("ALL", "a"), new("ab")

				return r
			},
			msgInvalidIndexName,
		},
		{
			"RepeatedNameBeforeTheRules",
			func() createRequest {
				r := limitRequest(0, 2)
				r.lsis[1].Projection, r.lsis[1].IndexName = projection("ALL", "a"), r.lsis[0].IndexName

				return r
			},
			types.WithDetail(msgDuplicateLSI, "index", "by-l0", "table", "described"),
		},
		{
			"ClashingNameBeforeTheRules",
			func() createRequest {
				r := limitRequest(1, 1)
				r.gsis[0].Projection, r.gsis[0].IndexName = projection("ALL", "a"), r.lsis[0].IndexName

				return r
			},
			types.WithDetail(msgIndexNameClash, "index", "by-l0", "table", "described"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireValidation(t, tt.req().run(), "ValidationException", tt.want)
		})
	}
}

func TestUpdateTableChecksTheProjectionOfTheIndexItCreates(t *testing.T) {
	create := func(p *types.Projection) *types.GlobalSecondaryIndexUpdate {
		c := gsiUpdateCreate("by-n1", "n1")
		c.Create.Projection = p

		return c
	}

	tests := []struct {
		name       string
		projection *types.Projection
		want       string
	}{
		{"AllWithNames", projection("ALL", "a"), msgNonKeyNotInclude},
		{"KeysOnlyWithNames", projection("KEYS_ONLY", "a"), msgNonKeyNotInclude},
		{"IncludeWithoutNames", projection("INCLUDE"), msgIncludeNeedsNames},
		{"IncludeWithARepeatedName", projection("INCLUDE", "a", "a"), msgDuplicateAttribute},
		{"UnknownType", projection("BOGUS", "a"), msgProjectionType},
		{"TooMany", including("a", 101), msgTooManyProjected},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := limitUpdate(limitTable(t, 1), create(tt.projection))

			requireValidation(t, err, "ValidationException", projectionError(tt.want, "by-n1"))
		})
	}

	t.Run("TheMostAllowed", func(t *testing.T) {
		require.NoError(t, limitUpdate(limitTable(t, 1), create(including("a", 100))))
	})

	t.Run("CountsTheIndexesTheTableHas", func(t *testing.T) {
		table := limitTable(t, 1)
		table.Indexes["by-g0"].projection = including("g", 60)

		requireValidation(t, limitUpdate(table, create(including("a", 41))), "ValidationException", tooManyProjected("by-n1"))
		require.NoError(t, limitUpdate(table, create(including("a", 40))))

		// the indexes the request built count for the next one
		requireValidation(t, limitUpdate(table, &types.GlobalSecondaryIndexUpdate{Create: &types.CreateGlobalSecondaryIndexAction{
			IndexName:  new("by-n2"),
			KeySchema:  hashKeySchema("n1"),
			Projection: including("c", 1),
		}}), "ValidationException", tooManyProjected("by-n2"))
	})
}

func TestUpdateTableProjectionOrder(t *testing.T) {
	create := func(name string, p *types.Projection, ks []*types.KeySchemaElement) *types.GlobalSecondaryIndexUpdate {
		return gsiCreate(new(name), ks, p)
	}

	tests := []struct {
		name   string
		change *types.GlobalSecondaryIndexUpdate
		want   string
	}{
		{"NameBeforeTheRules", create("ab", projection("ALL", "a"), hashKeySchema("n1")), msgInvalidIndexName},
		{"RulesBeforeTheKeySchema", create("by-n1", projection("ALL", "a"), nil), indexDetail(msgNonKeyNotInclude, "by-n1")},
		{"CountBeforeTheKeySchema", create("by-n1", including("a", 101), nil), tooManyProjected("by-n1")},
		{"CountBeforeAnUndefinedKey", create("by-n1", including("a", 101), hashKeySchema("zz")), tooManyProjected("by-n1")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireValidation(t, limitUpdate(limitTable(t, 1), tt.change), "ValidationException", tt.want)
		})
	}

	t.Run("IndexLimitBeforeTheRules", func(t *testing.T) {
		err := limitUpdate(limitTable(t, 20), create("by-n1", projection("ALL", "a"), hashKeySchema("n1")))

		requireValidation(t, err, "LimitExceededException", types.WithDetail(msgGSILimit, "table", "described", "limit", "20"))
	})

	t.Run("ExistingNameBeforeTheRules", func(t *testing.T) {
		err := limitUpdate(limitTable(t, 1), create("by-g0", projection("ALL", "a"), hashKeySchema("n1")))

		requireValidation(t, err, "ValidationException", types.WithDetail(msgIndexExists, "index", "by-g0", "table", "described"))
	})

	t.Run("AttributeDefinitionsBeforeTheRules", func(t *testing.T) {
		_, err := limitTable(t, 1).UpdateTable("described", &types.UpdateTableInput{
			GlobalSecondaryIndexUpdates: []*types.GlobalSecondaryIndexUpdate{create("by-n1", projection("ALL", "a"), hashKeySchema("n1"))},
		})

		requireValidation(t, err, "ValidationException", types.WithDetail(msgNoAttributeSchema, "table", "described"))
	})

	t.Run("AFailureChangesNothing", func(t *testing.T) {
		table := limitTable(t, 1)

		require.Error(t, limitUpdate(table, create("by-n1", projection("ALL", "a"), hashKeySchema("n1"))))
		require.NotContains(t, table.Indexes, "by-n1")
	})
}
