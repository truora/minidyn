package core

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

const (
	nestedKeyErr = "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: "
)

// nestedSearch is a Query or a Scan of createProjectionTable, which has the key id/name, the LSIs
// lko and linc on id/l and the GSIs gko and ginc on g. The key condition of a Query is valid
// for the index it reads.
func nestedSearch(index string, scan bool, mod func(*QueryInput)) QueryInput {
	input := projectionQuery(index)
	if scan {
		input = projectionScan(index)
		input.ExpressionAttributeValues = map[string]*types.Item{}
	}

	input.Aliases = map[string]string{"#n": "name"}
	input.ExpressionAttributeValues[":v"] = &types.Item{S: new("x")}

	if mod != nil {
		mod(&input)
	}

	// A request that declares a name or a value no expression uses is rejected for it, ahead of
	// everything these tests are about (#242), so the defaults stay only where they are used.
	exprs := input.FilterExpression + " " + input.KeyConditionExpression + " " + input.ProjectionExpression
	for key := range input.Aliases {
		if !strings.Contains(exprs, key) {
			delete(input.Aliases, key)
		}
	}

	for key := range input.ExpressionAttributeValues {
		if !strings.Contains(exprs, key+" ") && !strings.Contains(exprs, key+")") && !strings.HasSuffix(exprs, key) &&
			!strings.Contains(exprs, key+",") {
			delete(input.ExpressionAttributeValues, key)
		}
	}

	return input
}

// A nested path (a map lookup or a list index) on a key attribute of the table or of any of its
// indexes, read or not, is rejected in the FilterExpression of a Query and a Scan (#316), naming the
// first key attribute in this order: the table's hash and range key, then the keys of the local
// indexes, then those of the global ones, the hash key of an index before its range key. Where the
// path sits in the filter does not matter.
func TestSearchDataRejectsNestedKeyPathsInFilter(t *testing.T) {
	tests := []struct {
		name    string
		filter  string
		aliases map[string]string
		wantErr string
	}{
		{name: "TableHash", filter: "id.x = :v", wantErr: nestedKeyErr + "Key: id"},
		{name: "TableHashListIndex", filter: "id[0] = :v", wantErr: nestedKeyErr + "Key: id"},
		{name: "TableRange", filter: "#n.x = :v", wantErr: nestedKeyErr + "Key: name"},
		{name: "TableRangeDeepPath", filter: "#n.x.y[1] = :v", wantErr: nestedKeyErr + "Key: name"},
		{name: "LSIRange", filter: "l.x = :v", wantErr: nestedKeyErr + "IndexKey: l"},
		{name: "GSIHash", filter: "g.x = :v", wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "AliasedRoot", filter: "#k.x = :v", aliases: map[string]string{"#k": "g"}, wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "AliasedAndNestedSegment", filter: "#k.#m = :v", aliases: map[string]string{"#k": "l", "#m": "x"}, wantErr: nestedKeyErr + "IndexKey: l"},
		{name: "InAFunction", filter: "attribute_exists(id.x) AND a = :v", wantErr: nestedKeyErr + "Key: id"},
		{name: "InSize", filter: "size(g.x) > :v", wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "InContains", filter: "contains(l[1], :v)", wantErr: nestedKeyErr + "IndexKey: l"},
		{name: "InNot", filter: "NOT (g.x = :v)", wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "AfterPlainAttribute", filter: "a = :v AND g.x = :v", wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "AlsoPlainUseOfTheKey", filter: "l = :v AND l.x = :v", wantErr: nestedKeyErr + "IndexKey: l"},
		{name: "TableHashBeforeRange", filter: "id.x = :v AND #n.x = :v", wantErr: nestedKeyErr + "Key: id"},
		{name: "TableRangeThenHash", filter: "#n.x = :v AND id.x = :v", wantErr: nestedKeyErr + "Key: id"},
		{name: "TableKeyBeforeIndexKey", filter: "g.x = :v AND #n.x = :v", wantErr: nestedKeyErr + "Key: name"},
		{name: "LocalIndexKeyBeforeGlobalOne", filter: "g.x = :v AND l.x = :v", wantErr: nestedKeyErr + "IndexKey: l"},
		{name: "LocalIndexKeyBeforeGlobalOneInOrder", filter: "l.x = :v AND g.x = :v", wantErr: nestedKeyErr + "IndexKey: l"},
		{name: "OnlyTheNestedOneCounts", filter: "id = :v AND g.x = :v", wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "NestedNonKeyIsFine", filter: "a.x = :v AND a[0] = :v"},
		{name: "AliasedSegmentIsNotTheRoot", filter: "a.#k = :v", aliases: map[string]string{"#k": "id"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, target := range nestedSearchTargets(tt.wantErr == "") {
				for _, withItem := range []bool{true, false} {
					table := createProjectionTable(t, withItem)
					input := nestedSearch(target.index, target.scan, func(in *QueryInput) {
						in.FilterExpression = tt.filter
						maps.Copy(in.Aliases, tt.aliases)
					})

					requireSearchError(t, fmt.Sprintf("%+v item=%v", target, withItem), table, input, tt.wantErr)
				}
			}
		})
	}
}

type nestedSearchTarget struct {
	index string
	scan  bool
}

// nestedSearchTargets lists the Query and Scan of the table and of each of its indexes. A Query on
// an index that keeps only its keys (gko, lko) rejects a filter on "a" for another reason, so
// those are left out when the search is expected to succeed.
func nestedSearchTargets(succeeds bool) []nestedSearchTarget {
	var targets []nestedSearchTarget

	for _, scan := range []bool{false, true} {
		for _, index := range []string{"", "lko", "linc", "gko", "ginc"} {
			if succeeds && (index == "gko" || index == "lko") {
				continue
			}

			targets = append(targets, nestedSearchTarget{index: index, scan: scan})
		}
	}

	return targets
}

// requireSearchError runs the search and expects no error when want is empty, a ValidationException
// containing want otherwise.
func requireSearchError(t *testing.T, label string, table *Table, input QueryInput, want string) {
	t.Helper()

	_, err := table.SearchData(input)

	if want == "" {
		require.NoError(t, err, label)

		return
	}

	require.Error(t, err, label)
	require.Contains(t, err.Error(), "ValidationException", label)
	require.Contains(t, err.Error(), want, label)
}

func TestSearchDataNestedKeyPathErrorCarriesDetail(t *testing.T) {
	table := createProjectionTable(t, false)

	_, err := table.SearchData(nestedSearch("", false, func(in *QueryInput) { in.FilterExpression = "id.x = :v" }))
	require.ErrorContains(t, err, nestedKeyErr+"Key: id | attribute: id")

	_, err = table.SearchData(nestedSearch("", false, func(in *QueryInput) { in.FilterExpression = "g.x = :v" }))
	require.ErrorContains(t, err, nestedKeyErr+"IndexKey: g | index: ginc; attribute: g")
}

// A nested path on a key attribute in a ProjectionExpression or in the key condition of a Query is
// the same error. The filter is checked first, then the projection, then the key condition.
func TestSearchDataRejectsNestedKeyPathsInProjectionAndKeyCondition(t *testing.T) {
	tests := []struct {
		name    string
		scan    bool
		mod     func(*QueryInput)
		wantErr string
	}{
		{name: "ProjectionTableHash", mod: func(in *QueryInput) { in.ProjectionExpression = "id.x" }, wantErr: nestedKeyErr + "Key: id"},
		{name: "ProjectionListIndex", mod: func(in *QueryInput) { in.ProjectionExpression = "a, id[0]" }, wantErr: nestedKeyErr + "Key: id"},
		{name: "ProjectionAlias", mod: func(in *QueryInput) { in.ProjectionExpression = "#n.x" }, wantErr: nestedKeyErr + "Key: name"},
		{name: "ProjectionIndexKey", mod: func(in *QueryInput) { in.ProjectionExpression = "g.x" }, wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "ProjectionNonKeyIsFine", mod: func(in *QueryInput) { in.ProjectionExpression = "a.x, a[0], id" }},
		{name: "ProjectionTableKeyFirst", mod: func(in *QueryInput) { in.ProjectionExpression = "g.x, #n.x" }, wantErr: nestedKeyErr + "Key: name"},
		{name: "ProjectionLocalFirst", mod: func(in *QueryInput) { in.ProjectionExpression = "g.x, l.x" }, wantErr: nestedKeyErr + "IndexKey: l"},
		{name: "ScanProjectionTableHash", scan: true, mod: func(in *QueryInput) { in.ProjectionExpression = "id.x" }, wantErr: nestedKeyErr + "Key: id"},
		{name: "ScanProjectionIndexKey", scan: true, mod: func(in *QueryInput) { in.ProjectionExpression = "l[0]" }, wantErr: nestedKeyErr + "IndexKey: l"},
		{name: "KeyConditionHash", mod: func(in *QueryInput) { in.KeyConditionExpression = "id.x = :k" }, wantErr: nestedKeyErr + "Key: id"},
		{name: "KeyConditionListIndex", mod: func(in *QueryInput) { in.KeyConditionExpression = "id[0] = :k" }, wantErr: nestedKeyErr + "Key: id"},
		{name: "KeyConditionRange", mod: func(in *QueryInput) { in.KeyConditionExpression = "id = :k AND #n.x = :k" }, wantErr: nestedKeyErr + "Key: name"},
		{name: "KeyConditionRangeInFunction", mod: func(in *QueryInput) { in.KeyConditionExpression = "id = :k AND begins_with(#n.x, :k)" }, wantErr: nestedKeyErr + "Key: name"},
		{name: "KeyConditionOtherIndexKey", mod: func(in *QueryInput) { in.KeyConditionExpression = "g.x = :k" }, wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "KeyConditionBoth", mod: func(in *QueryInput) { in.KeyConditionExpression = "#n.x = :k AND id.x = :k" }, wantErr: nestedKeyErr + "Key: id"},
		{name: "FilterBeforeProjection", mod: func(in *QueryInput) {
			in.FilterExpression, in.ProjectionExpression = "g.x = :v", "id.x"
		}, wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "FilterBeforeKeyCondition", mod: func(in *QueryInput) {
			in.FilterExpression, in.KeyConditionExpression = "g.x = :v", "id.x = :k"
		}, wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "ProjectionBeforeKeyCondition", mod: func(in *QueryInput) {
			in.ProjectionExpression, in.KeyConditionExpression = "g.x", "id.x = :k"
		}, wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "KeyConditionSyntaxFirst", mod: func(in *QueryInput) {
			in.FilterExpression, in.KeyConditionExpression = "g.x = :v", "id ="
		}, wantErr: "Syntax error"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := createProjectionTable(t, true)
			input := nestedSearch("", tt.scan, tt.mod)

			_, err := table.SearchData(input)

			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// The check comes after the placeholders and the syntax and names of the projection, and before
// the rest of a Query: ConsistentRead, the key condition, the start key, Select, the key attribute
// and "does not project" checks of the filter, and the projection of a GSI. A Scan checks its
// segment, Select and start key first.
func TestSearchDataNestedKeyPathsOrder(t *testing.T) {
	nested := func(in *QueryInput) { in.FilterExpression = "g.x = :v" }
	with := func(mods ...func(*QueryInput)) func(*QueryInput) {
		return func(in *QueryInput) {
			for _, m := range mods {
				m(in)
			}
		}
	}

	tests := []struct {
		name    string
		index   string
		scan    bool
		mod     func(*QueryInput)
		wantErr string
	}{
		{name: "AfterUndeclaredName", mod: with(func(in *QueryInput) { in.FilterExpression = "#q = :v AND g.x = :v" }), wantErr: "An expression attribute name used in the document path is not defined; attribute name: #q"},
		{name: "AfterUndefinedValue", mod: with(func(in *QueryInput) { in.FilterExpression = "g.x = :nope" }), wantErr: "An expression attribute value used in expression is not defined; attribute value: :nope"},
		{name: "AfterProjectionSyntax", mod: with(nested, func(in *QueryInput) { in.ProjectionExpression = "a," }), wantErr: "Invalid ProjectionExpression: Syntax error"},
		{name: "AfterProjectionUndeclaredName", mod: with(nested, func(in *QueryInput) { in.ProjectionExpression = "#x" }), wantErr: "Invalid ProjectionExpression: An expression attribute name used in the document path is not defined"},
		{name: "AfterScanProjectionSyntax", scan: true, mod: with(nested, func(in *QueryInput) { in.ProjectionExpression = "a," }), wantErr: "Invalid ProjectionExpression: Syntax error"},
		{name: "BeforeConsistentReadOfAQuery", index: "gko", mod: with(nested, func(in *QueryInput) { in.ConsistentRead = true }), wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "ConsistentReadAfterProjectionSyntax", index: "gko", mod: with(func(in *QueryInput) { in.ProjectionExpression, in.ConsistentRead = "a,", true }), wantErr: "Invalid ProjectionExpression: Syntax error"},
		{name: "AfterBeginsWithSizeOfTheKeyCondition", mod: with(nested, func(in *QueryInput) {
			in.KeyConditionExpression = "id = :k AND begins_with(:v, size(x))"
		}), wantErr: "Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: begins_with, operand type: N"},
		{name: "BeforeKeyCondition", mod: with(nested, func(in *QueryInput) { in.KeyConditionExpression = "zz = :k" }), wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "BeforeStartKey", mod: with(nested, func(in *QueryInput) {
			in.ExclusiveStartKey = map[string]*types.Item{"id": {S: new("p")}}
		}), wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "BeforeSelect", mod: with(nested, func(in *QueryInput) { in.Select = "BOGUS" }), wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "BeforeCountWithProjection", mod: with(nested, func(in *QueryInput) { in.Select, in.ProjectionExpression = "COUNT", "a" }), wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "BeforeKeyAttributeCheck", mod: with(func(in *QueryInput) { in.FilterExpression = "id = :v AND g.x = :v" }), wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "BeforeNotProjected", index: "gko", mod: with(func(in *QueryInput) { in.FilterExpression = "l = :v AND g.x = :v" }), wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "BeforeGSIProjection", index: "gko", mod: with(nested, func(in *QueryInput) { in.ProjectionExpression = "b" }), wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "ScanBeforeGSIProjection", index: "gko", scan: true, mod: with(nested, func(in *QueryInput) { in.ProjectionExpression = "b" }), wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "ScanAfterConsistentReadOnAGSI", index: "gko", scan: true, mod: with(nested, func(in *QueryInput) { in.ConsistentRead = true }), wantErr: "Consistent reads are not supported on global secondary indexes"},
		{name: "ScanAfterSegment", scan: true, mod: with(nested, func(in *QueryInput) { in.Segment, in.TotalSegments = new(int32(5)), new(int32(2)) }), wantErr: "Member must have value less than or equal to 1"},
		{name: "ScanAfterSegmentOnly", scan: true, mod: with(nested, func(in *QueryInput) { in.Segment = new(int32(1)) }), wantErr: "total segment must also be specified"},
		{name: "ScanAfterSelect", scan: true, mod: with(nested, func(in *QueryInput) { in.Select = "BOGUS" }), wantErr: "Select must be"},
		{name: "ScanAfterCountWithProjection", scan: true, mod: with(nested, func(in *QueryInput) { in.Select, in.ProjectionExpression = "COUNT", "a" }), wantErr: "Cannot specify the ProjectionExpression when choosing to get only the Count"},
		{name: "ScanAfterStartKey", scan: true, mod: with(nested, func(in *QueryInput) {
			in.ExclusiveStartKey = map[string]*types.Item{"id": {S: new("p")}}
		}), wantErr: "Exclusive Start Key must have same size as table's key schema"},
		{name: "ScanBeforeNothingElse", scan: true, mod: with(nested), wantErr: nestedKeyErr + "IndexKey: g"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := createProjectionTable(t, true)

			_, err := table.SearchData(nestedSearch(tt.index, tt.scan, tt.mod))
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// With several indexes the first key named is the first in this order: the table's hash and range
// key, then the keys of the local indexes, then those of the global ones, each kind by index name
// and a hash key before its range key, whatever the order the indexes were declared in. DynamoDB
// Local follows the iteration order of a Java HashMap of the names within a kind, which minidyn does
// not copy (see "Intentional divergences" in e2e/README.md, #224).
func TestSearchDataNestedKeyPathsAcrossIndexes(t *testing.T) {
	gsi := func(name, hash string) *types.GlobalSecondaryIndex {
		return &types.GlobalSecondaryIndex{
			IndexName:             new(name),
			KeySchema:             []*types.KeySchemaElement{{AttributeName: hash, KeyType: "HASH"}},
			Projection:            &types.Projection{ProjectionType: new("ALL")},
			ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: 1, WriteCapacityUnits: 1},
		}
	}
	lsi := func(name, rng string) *types.LocalSecondaryIndex {
		return &types.LocalSecondaryIndex{
			IndexName: new(name),
			KeySchema: []*types.KeySchemaElement{
				{AttributeName: "id", KeyType: "HASH"}, {AttributeName: rng, KeyType: "RANGE"},
			},
			Projection: &types.Projection{ProjectionType: new("ALL")},
		}
	}

	build := func(t *testing.T, gsis []*types.GlobalSecondaryIndex, lsis []*types.LocalSecondaryIndex) *Table {
		t.Helper()

		table := NewTable("many")
		table.AttributesDef = map[string]string{
			"id": "S", "name": "S", "h1": "S", "h2": "S", "h3": "S", "l1": "S", "l2": "S", "l3": "S",
		}
		table.KeySchema = keySchema{"id", "name", false}
		require.NoError(t, table.AddIndexes(gsis, lsis))

		return table
	}

	// order nests every attribute in attrs in one filter and names the one DynamoDB reports,
	// then takes it out and asks again, which gives the whole order.
	order := func(t *testing.T, table *Table, attrs ...string) []string {
		t.Helper()

		named := regexp.MustCompile(`(?:Key|IndexKey): (\w+)`)

		var got []string

		for len(attrs) > 0 {
			// name is a reserved word, which DynamoDB rejects as a bare name: it goes as #n.
			parts := make([]string, len(attrs))
			for i, a := range attrs {
				parts[i] = a + ".x = :v"
				if a == "name" {
					parts[i] = "#n.x = :v"
				}
			}

			input := projectionScan("")
			input.FilterExpression = strings.Join(parts, " AND ")

			if slices.Contains(attrs, "name") {
				input.Aliases = map[string]string{"#n": "name"}
			}

			input.ExpressionAttributeValues = map[string]*types.Item{":v": {S: new("x")}}

			_, err := table.SearchData(input)
			require.Error(t, err)

			m := named.FindStringSubmatch(err.Error())
			require.NotNil(t, m, err.Error())

			got = append(got, m[1])
			attrs = slices.DeleteFunc(slices.Clone(attrs), func(a string) bool { return a == m[1] })
		}

		return got
	}

	t.Run("GlobalIndexesByName", func(t *testing.T) {
		table := build(t, []*types.GlobalSecondaryIndex{gsi("ix1", "h1"), gsi("ix3", "h3"), gsi("ix2", "h2")}, nil)
		require.Equal(t, []string{"h1", "h2", "h3"}, order(t, table, "h1", "h2", "h3"))
	})

	t.Run("NameNotDeclarationOrder", func(t *testing.T) {
		table := build(t, []*types.GlobalSecondaryIndex{gsi("ix3", "h3"), gsi("ix2", "h2"), gsi("ix1", "h1")}, nil)
		require.Equal(t, []string{"h1", "h2", "h3"}, order(t, table, "h3", "h2", "h1"))
	})

	t.Run("LocalIndexesByName", func(t *testing.T) {
		table := build(t, nil, []*types.LocalSecondaryIndex{lsi("ix2", "l2"), lsi("ix1", "l1")})
		require.Equal(t, []string{"l1", "l2"}, order(t, table, "l2", "l1"))
	})

	t.Run("LocalIndexesBeforeGlobalOnes", func(t *testing.T) {
		table := build(t,
			[]*types.GlobalSecondaryIndex{gsi("ix2", "h2"), gsi("ix1", "h1")},
			[]*types.LocalSecondaryIndex{lsi("ix3", "l1")})
		require.Equal(t, []string{"l1", "h1", "h2"}, order(t, table, "h1", "h2", "l1"))
	})

	t.Run("RangeKeyAfterHashKeyOfTheSameIndex", func(t *testing.T) {
		g := gsi("ix2", "h2")
		g.KeySchema = append(g.KeySchema, &types.KeySchemaElement{AttributeName: "h3", KeyType: "RANGE"})
		table := build(t, []*types.GlobalSecondaryIndex{gsi("ix1", "h1"), g}, nil)
		require.Equal(t, []string{"h1", "h2", "h3"}, order(t, table, "h3", "h1", "h2"))
	})

	t.Run("TableKeysFirst", func(t *testing.T) {
		table := build(t, []*types.GlobalSecondaryIndex{gsi("ix1", "h1")}, []*types.LocalSecondaryIndex{lsi("ix3", "l1")})
		require.Equal(t, []string{"id", "name", "l1", "h1"}, order(t, table, "h1", "l1", "name", "id"))
	})
}

// A map lookup or list index on an attribute that is not a key is rejected in a Query's key
// condition with DynamoDB's own text, ahead of ConsistentRead on a GSI, which in turn comes
// before the key schema checks (#316).
func TestSearchDataRejectsNestedNonKeyInKeyCondition(t *testing.T) {
	const (
		nestedAttr = "KeyConditionExpressions cannot have conditions on nested attributes"
		onePerKey  = "KeyConditionExpressions must only contain one condition per key"
		schemaErr  = "Query key condition not supported"
	)

	tests := []struct {
		name    string
		index   string
		mod     func(*QueryInput)
		wantErr string
	}{
		{name: "Alone", mod: func(in *QueryInput) { in.KeyConditionExpression = "a.x = :k" }, wantErr: nestedAttr},
		{name: "ListIndex", mod: func(in *QueryInput) { in.KeyConditionExpression = "a[0] = :k" }, wantErr: nestedAttr},
		{name: "WithKeyFirst", mod: func(in *QueryInput) { in.KeyConditionExpression = "id = :k AND a.x = :k" }, wantErr: nestedAttr},
		{name: "InBeginsWith", mod: func(in *QueryInput) { in.KeyConditionExpression = "id = :k AND begins_with(a.x, :k)" }, wantErr: nestedAttr},
		{name: "OnAnIndex", index: "gko", mod: func(in *QueryInput) { in.KeyConditionExpression = "g = :k AND a.x = :k" }, wantErr: nestedAttr},
		{name: "AfterNestedFilterOfAKey", mod: func(in *QueryInput) {
			in.FilterExpression, in.KeyConditionExpression = "g.x = :v", "a.x = :k"
		}, wantErr: nestedKeyErr + "IndexKey: g"},
		{name: "BeforeConsistentReadOnAGSI", index: "gko", mod: func(in *QueryInput) {
			in.KeyConditionExpression, in.ConsistentRead = "a.x = :k", true
		}, wantErr: nestedAttr},
		{name: "ShapeErrorBeforeConsistentReadOnAGSI", index: "gko", mod: func(in *QueryInput) {
			in.KeyConditionExpression, in.ConsistentRead = "g = :k OR g = :k", true
		}, wantErr: "Invalid operator used in KeyConditionExpression: OR"},
		{name: "ConsistentReadBeforeKeySchema", index: "gko", mod: func(in *QueryInput) {
			in.KeyConditionExpression, in.ConsistentRead = "g > :k", true
		}, wantErr: "Consistent reads are not supported on global secondary indexes"},
		{name: "DuplicateKeyBeforeNested", mod: func(in *QueryInput) {
			in.KeyConditionExpression = "id = :k AND #n > :k AND #n < :k AND a.x = :k"
		}, wantErr: onePerKey},
		{name: "BeforeTheKeySchema", mod: func(in *QueryInput) { in.KeyConditionExpression = "id > :k AND a.x = :k" }, wantErr: nestedAttr},
		{name: "KeySchemaErrorStillReported", mod: func(in *QueryInput) { in.KeyConditionExpression = "id > :k" }, wantErr: schemaErr},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := createProjectionTable(t, true)

			_, err := table.SearchData(nestedSearch(tt.index, false, tt.mod))
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// A key condition a native matcher handles may not parse: its own paths are skipped, but the
// nested key paths of the filter and the projection are still rejected.
func TestSearchDataNestedKeyPathsWithUnparsedNativeKeyCondition(t *testing.T) {
	const keyCondition = "id = "

	table := createProjectionTable(t, true)
	table.UseNativeInterpreter = true
	table.NativeInterpreter.AddMatcher(table.Name, interpreter.ExpressionTypeKey, keyCondition,
		func(_, _ map[string]*types.Item) bool { return true })

	for name, mod := range map[string]func(*QueryInput){
		"Filter":     func(in *QueryInput) { in.FilterExpression = "id.x = :v" },
		"Projection": func(in *QueryInput) { in.ProjectionExpression = "id.x" },
	} {
		t.Run(name, func(t *testing.T) {
			input := nestedSearch("", false, func(in *QueryInput) {
				in.KeyConditionExpression = keyCondition
				mod(in)
			})

			_, err := table.SearchData(input)
			require.ErrorContains(t, err, nestedKeyErr+"Key: id")
		})
	}
}
