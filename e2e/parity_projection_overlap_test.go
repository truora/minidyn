package e2e

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Parity for the paths of a ProjectionExpression that overlap (#435): two paths where one is the
// other or lies inside it ("a, a", "a.b, a", "a[0], a", "#a, a" with #a = a) are rejected with
// `Invalid ProjectionExpression: Two document paths overlap with each other; must remove or
// rewrite one of these paths; path one: [...], path two: [...]`, on GetItem, Query, Scan,
// BatchGetItem and TransactGetItems alike. Local reports it with the projection's own problems:
// after the syntax, the reserved words and the placeholders the projection uses, and before the
// names no expression uses. It walks the paths from the last to the first, an undeclared #name of
// a path before the overlap of that path with those after it.
//
// With more than two paths Local names a pair in an order of its own (#341, "a, b, a" names [a]
// and [b]), so those texts are compared up to "path one", as the other parity cases of an order
// that is not reproducible are.

// overlapTexts are projections that need no #name.
var overlapTexts = []string{
	// the rows of the issue
	"a, a", "a.b, a", "a, a.b", "a[0], a", "a.b, a.b", "a.b, a.c",
	// more of the same shape
	"a, a[0]", "a[0], a[0]", "a[0], a[1]", "a[0][1], a[0]", "a[0], a[0].b", "a.b.c, a.b", "a.b, a.b.c", "a.b[0], a.b",
	"a, A", "a.b, a.B", "a, b", "a , a", "a,a", "a, b, c, d", "a.b, a.c, a.d.e",
	// more than two paths
	"a, b, a", "a, b, c, a", "a.b, c, a", "a, a, a", "a, b, b, a", "a, a.b, a.c", "b, a, a.b", "a.b, a, a.c", "x, a, y, a",
	"a, x, a, y", "a, a, b, b", "b, b, a, a", "z, y, x, a.b, a", "a, b.c, b, a.d",
	// two paths that step into the same parent once as a list and once as a map conflict (#435)
	"a[0], a.b", "a.b, a[0]", "a[0].b, a[0][1]", "a.b[0], a.b.c", "a[0], b, a.b", "a.b.c, a.b[1], a", "a[0].b, a[1].c",
	"a[0].b, a[0].c", "a.b[0], a.c.d", "a[0][1], a[0].b", "a[0], a.b, a", "a.b, a[0], a", "x[0], x.y, z", "a[0], c[0], a.b",
	"a[0], a.b.c", "a[0][0], a[0].b", "a[0].b[1], a[0].b.c", "a[0][1].c, a[0][1][2]",
	// the order against the syntax, the reserved words and the size
	"a, a,", "a, a b", "a, a ,, b", "a, a.", "a, a[x]", "a, a[2147483648]", "name, name", "a, a, name", "name, a, a", "a, name, a",
	"a.name, a",
	// the order against an undeclared name: the paths are walked from the last
	"a, a, #x", "#x, a, a", "a, #x, a", "#x, #x", "a, a.#x", "a.#x, a", "#x, a", "#x, a, a, b", "a, #x, #y, a", "a, a, #x, #y",
	"#y, #x, a", "#x, #y, a, a", "b, #x, a, a", "a, a, b, #x", "#x, a, b, a", "a.#x, a.#y", "#x, b, a, a.b", "a, a.b, #x",
	"#x, a[0], a.b", "a[0], a.b, #x", "a[0], #x, a.b", "a.b, name, a[0]", "a[0], a.b,", "a[0], a.b[2147483648]",
}

// overlapNamedTexts are projections that use #a, declared as a, and #b, declared as a too.
var overlapNamedTexts = []string{
	"#a, a", "#a.b, a", "a, #a.b", "#a, #b", "#a.b, #b.b", "a.#a, a.a", "#a, #a", "#a.#a, #a", "#a[0], a.b", "#a.b, #b[0]",
}

// overlapCase is a projection and the names it is sent with.
type overlapCase struct {
	text  string
	names map[string]string
}

func projectionOverlapCases() []overlapCase {
	var cases []overlapCase

	for _, text := range overlapTexts {
		cases = append(cases, overlapCase{text, nil})
	}

	for _, text := range overlapNamedTexts {
		cases = append(cases, overlapCase{text, map[string]string{"#a": "a", "#b": "a"}})
	}

	unused := map[string]string{"#u": "u"}

	cases = append(cases,
		// an unused name comes after the overlap, and after the problems of the projection
		overlapCase{"a, a", unused}, overlapCase{"a, a, a", unused}, overlapCase{"a, a, #x", unused},
		overlapCase{"#x, a", unused}, overlapCase{"#a, a", map[string]string{"#a": "a", "#u": "u"}},
		// a problem of the projection of any kind comes before an unused name: on BatchGetItem the
		// front end checks the unused names first, so it must leave all of them to the core
		overlapCase{"a, a,", unused}, overlapCase{"a, a b", unused}, overlapCase{"name, a", unused}, overlapCase{"a.name", unused},
		overlapCase{"a[0], a.b", unused}, overlapCase{"a.b, a[0]", unused}, overlapCase{"a[01]", unused},
		overlapCase{"a[2147483648]", unused}, overlapCase{"a.#x", unused}, overlapCase{"#a.b, #a[0]", map[string]string{"#a": "a", "#u": "u"}},
		overlapCase{"a", unused}, overlapCase{"a, b", unused},
		// the size of the projection and the keys of the names come before
		overlapCase{"a, a" + strings.Repeat(" ", 4100), nil}, overlapCase{"a, a", map[string]string{"a": "a"}},
		overlapCase{"a, a", map[string]string{"#u": ""}}, overlapCase{"a, a", map[string]string{"": "a"}},
	)

	return cases
}

func sortedNames(names map[string]string) string {
	keys := make([]string, 0, len(names))
	for k := range names {
		keys = append(keys, k)
	}

	slices.Sort(keys)

	return strings.Join(keys, ",")
}

func TestE2E_ProjectionOverlap(t *testing.T) {
	table, key := aws.String(emptyKeyTable), ekItem{"pk": ekS("a"), "sk": ekS("1")}
	values := ekItem{":p": ekS("a")}

	reads := map[string]func(ctx context.Context, c *dynamodb.Client, proj string, names map[string]string) error{
		"GetItem": func(ctx context.Context, c *dynamodb.Client, proj string, names map[string]string) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key, ProjectionExpression: &proj, ExpressionAttributeNames: names})

			return err
		},
		"Query": func(ctx context.Context, c *dynamodb.Client, proj string, names map[string]string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: table, KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: values,
				ProjectionExpression: &proj, ExpressionAttributeNames: names,
			})

			return err
		},
		"Scan": func(ctx context.Context, c *dynamodb.Client, proj string, names map[string]string) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: table, ProjectionExpression: &proj, ExpressionAttributeNames: names})

			return err
		},
		"BatchGetItem": func(ctx context.Context, c *dynamodb.Client, proj string, names map[string]string) error {
			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				*table: {Keys: []ekItem{key}, ProjectionExpression: &proj, ExpressionAttributeNames: names},
			}})

			return err
		},
		"TransactGetItems": func(ctx context.Context, c *dynamodb.Client, proj string, names map[string]string) error {
			_, err := c.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{{
				Get: &dynamodbtypes.Get{TableName: table, Key: key, ProjectionExpression: &proj, ExpressionAttributeNames: names},
			}}})

			return err
		},
	}

	cases := projectionOverlapCases()

	for name, send := range reads {
		t.Run(name, func(t *testing.T) {
			RunE2E(t, voRun(func(ctx context.Context, c *dynamodb.Client) string {
				var sb strings.Builder

				for _, tc := range cases {
					got := fuzzErrString(send(ctx, c, tc.text, tc.names))

					// the pair Local names for more than two paths is its own
					if i := strings.Index(got, "path one"); i >= 0 && strings.Count(tc.text, ",") > 1 {
						got = got[:i]
					}

					sb.WriteString(strings.ReplaceAll(tc.text, " ", "_")[:min(len(tc.text), 40)] + " " + sortedNames(tc.names) + " => " + got + "\n")
				}

				return sb.String()
			}))
		})
	}
}

// updateConflictTexts are updates whose targets conflict, overlap or neither, with the problems of
// the text that come before them or after: #x is never declared, :w is never defined.
var updateConflictTexts = []string{
	"SET a[0] = :v, a.b = :v", "SET a.b = :v, a[0] = :v", "SET a[0].b = :v, a[0][1] = :v", "SET a.b[0] = :v, a.b.c = :v",
	"SET a[0] = :v, b = :v, a.b = :v", "SET a.b.c = :v, a.b[1] = :v, a = :v", "SET a.b = :v, a.c = :v", "SET a[0] = :v, a[1] = :v",
	"SET a[0].b = :v, a[1].c = :v", "REMOVE a[0], a.b", "REMOVE a.b, a[0]", "REMOVE a[0] SET a.b = :v", "SET a.b = :v REMOVE a[0]",
	"ADD a[0] :v, a.b :v", "SET a[0] = :v SET a.b = :v", "SET a[0] = a.b, c = :v", "SET #x = :v, a[0] = :v, a.b = :v",
	"SET a[0] = :v, a.b = :v, #x = :v", "SET a[0] = :v, #x = :v, a.b = :v", "SET a[0] = :w, a.b = :v",
	"SET a[0] = :v, a.b = if_not_exists(a)", "SET a[0] = :v, a.name = :v", "SET a[0] = :v, a.b = :v,",
	"SET a[0] = :v, a.b[2147483648] = :v", "SET a[0] = :v, a.b = :v, a = :v", "SET a, a.b = :v",
}

// Two targets of an update that step into the same parent once as a list and once as a map
// conflict, with the text of the overlap but "conflict" (#435), in the walk of the overlap: the
// targets from the last to the first, an undeclared #name of a target first, the targets before the
// operands. Not compared: the unused names and values, which UpdateItem still reports before the
// expression's own problems whatever they are (#243).
func TestE2E_UpdateTargetConflict(t *testing.T) {
	key := ekItem{"pk": ekS("a"), "sk": ekS("1")}
	values := func(text string) ekItem {
		if !strings.Contains(text, ":v") {
			return nil
		}

		return ekItem{":v": ekS("x")}
	}

	sends := map[string]func(ctx context.Context, c *dynamodb.Client, text string) error{
		"UpdateItem": func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String(emptyKeyTable), Key: key, UpdateExpression: &text, ExpressionAttributeValues: values(text),
			})

			return err
		},
		"TransactUpdate": func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				Update: &dynamodbtypes.Update{
					TableName: aws.String(emptyKeyTable), Key: key, UpdateExpression: &text, ExpressionAttributeValues: values(text),
				},
			}}})

			return err
		},
	}

	for name, send := range sends {
		t.Run(name, func(t *testing.T) {
			RunE2E(t, voRun(func(ctx context.Context, c *dynamodb.Client) string {
				var sb strings.Builder

				for _, text := range updateConflictTexts {
					got := fuzzErrString(send(ctx, c, text))

					// the pair Local names for more than two targets is its own (#341)
					if i := strings.Index(got, "path one"); i >= 0 && strings.Count(text, "=")+strings.Count(text, ":v") > 4 {
						got = got[:i]
					}

					sb.WriteString(text + " => " + got + "\n")
				}

				return sb.String()
			}))
		})
	}
}

// The order of the overlap, and of a conflict, against the problems of a Query and of a Scan that
// are not in the projection (#435): the expressions' own problems, the key condition, the start key,
// the segment, Select, the index and the table.
func TestE2E_ProjectionOverlapOrderSearch(t *testing.T) {
	tbl := aws.String(emptyKeyTable)
	pv := ekItem{":p": ekS("a")}
	overlap, conflict := aws.String("a, a"), aws.String("a[0], a.b")
	pk := aws.String("pk = :p")

	type step struct {
		name string
		in   dynamodb.QueryInput
	}

	queries := []step{
		{"FilterSyntax", dynamodb.QueryInput{KeyConditionExpression: pk, FilterExpression: aws.String("n = "), ExpressionAttributeValues: pv}},
		{"FilterUndefinedValue", dynamodb.QueryInput{KeyConditionExpression: pk, FilterExpression: aws.String("n = :zz"), ExpressionAttributeValues: pv}},
		{"FilterOperandCount", dynamodb.QueryInput{KeyConditionExpression: pk, FilterExpression: aws.String("attribute_exists(n, n)"), ExpressionAttributeValues: pv}},
		{"KeyConditionSyntax", dynamodb.QueryInput{KeyConditionExpression: aws.String("pk = "), ExpressionAttributeValues: pv}},
		{"KeyConditionUndefinedValue", dynamodb.QueryInput{KeyConditionExpression: aws.String("pk = :zz"), ExpressionAttributeValues: pv}},
		{"KeyConditionWrongKey", dynamodb.QueryInput{KeyConditionExpression: aws.String("n = :p"), ExpressionAttributeValues: pv}},
		{"MissingKeyCondition", dynamodb.QueryInput{}},
		{"UnusedValue", dynamodb.QueryInput{KeyConditionExpression: pk, ExpressionAttributeValues: ekItem{":p": ekS("a"), ":u": ekS("b")}}},
		{"SelectCount", dynamodb.QueryInput{KeyConditionExpression: pk, ExpressionAttributeValues: pv, Select: dynamodbtypes.SelectCount}},
		{"MissingIndex", dynamodb.QueryInput{KeyConditionExpression: pk, ExpressionAttributeValues: pv, IndexName: aws.String("no-such-index")}},
		{"MissingTable", dynamodb.QueryInput{TableName: aws.String("no-such-table"), KeyConditionExpression: pk, ExpressionAttributeValues: pv}},
		{"BadStartKey", dynamodb.QueryInput{KeyConditionExpression: pk, ExpressionAttributeValues: pv, ExclusiveStartKey: ekItem{"x": ekS("y")}}},
	}

	scans := []struct {
		name string
		in   dynamodb.ScanInput
	}{
		{"FilterSyntax", dynamodb.ScanInput{FilterExpression: aws.String("n = ")}},
		{"FilterUndefinedValue", dynamodb.ScanInput{FilterExpression: aws.String("n = :zz")}},
		{"FilterOperandCount", dynamodb.ScanInput{FilterExpression: aws.String("attribute_exists(n, n)")}},
		{"UnusedValue", dynamodb.ScanInput{ExpressionAttributeValues: ekItem{":u": ekS("b")}}},
		{"SelectCount", dynamodb.ScanInput{Select: dynamodbtypes.SelectCount}},
		{"MissingIndex", dynamodb.ScanInput{IndexName: aws.String("no-such-index")}},
		{"MissingTable", dynamodb.ScanInput{TableName: aws.String("no-such-table")}},
		{"BadStartKey", dynamodb.ScanInput{ExclusiveStartKey: ekItem{"x": ekS("y")}}},
		{"BadSegment", dynamodb.ScanInput{Segment: aws.Int32(5), TotalSegments: aws.Int32(2)}},
		{"SegmentWithoutTotal", dynamodb.ScanInput{Segment: aws.Int32(1)}},
	}

	for name, proj := range map[string]*string{"Overlap": overlap, "Conflict": conflict} {
		for _, s := range queries {
			t.Run("Query"+name+s.name, func(t *testing.T) {
				RunE2E(t, voRun(func(ctx context.Context, c *dynamodb.Client) string {
					in := s.in
					in.ProjectionExpression = proj

					if in.TableName == nil {
						in.TableName = tbl
					}

					_, err := c.Query(ctx, &in)

					return fuzzErrString(err)
				}))
			})
		}

		for _, s := range scans {
			t.Run("Scan"+name+s.name, func(t *testing.T) {
				RunE2E(t, voRun(func(ctx context.Context, c *dynamodb.Client) string {
					in := s.in
					in.ProjectionExpression = proj

					if in.TableName == nil {
						in.TableName = tbl
					}

					_, err := c.Scan(ctx, &in)

					return fuzzErrString(err)
				}))
			})
		}
	}
}

// The order of the overlap, and of a conflict, against the table and the key, on GetItem,
// BatchGetItem and TransactGetItems (#435): the table comes before the projection's problems on all
// three. The key comes before them on BatchGetItem, and after them on GetItem and TransactGetItems.
func TestE2E_ProjectionOverlapOrder(t *testing.T) {
	tbl, missing := aws.String(emptyKeyTable), aws.String("no-such-table")
	okKey, noSK := ekItem{"pk": ekS("a"), "sk": ekS("1")}, ekItem{"pk": ekS("a")}

	type step struct {
		name  string
		table *string
		key   ekItem
		proj  string
	}

	steps := []step{
		{"OverlapMissingKey", tbl, noSK, "a, a"},
		{"OverlapMissingTable", missing, okKey, "a, a"},
		{"OverlapMissingTableMissingKey", missing, noSK, "a, a"},
		{"OverlapBadKeyType", tbl, ekItem{"pk": ekS("a"), "sk": voN("1")}, "a, a"},
		{"ConflictMissingKey", tbl, noSK, "a[0], a.b"},
		{"ConflictMissingTable", missing, okKey, "a[0], a.b"},
		{"ConflictBadKeyType", tbl, ekItem{"pk": ekS("a"), "sk": voN("1")}, "a[0], a.b"},
	}

	for _, s := range steps {
		t.Run("GetItem"+s.name, func(t *testing.T) {
			RunE2E(t, voRun(func(ctx context.Context, c *dynamodb.Client) string {
				_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: s.table, Key: s.key, ProjectionExpression: &s.proj})

				return fuzzErrString(err)
			}))
		})

		t.Run("TransactGetItems"+s.name, func(t *testing.T) {
			RunE2E(t, voRun(func(ctx context.Context, c *dynamodb.Client) string {
				_, err := c.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{{
					Get: &dynamodbtypes.Get{TableName: s.table, Key: s.key, ProjectionExpression: &s.proj},
				}}})

				return fuzzErrString(err)
			}))
		})

		t.Run("BatchGetItem"+s.name, func(t *testing.T) {
			RunE2E(t, voRun(func(ctx context.Context, c *dynamodb.Client) string {
				_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
					*s.table: {Keys: []ekItem{s.key}, ProjectionExpression: &s.proj},
				}})

				return fuzzErrString(err)
			}))
		})
	}
}
