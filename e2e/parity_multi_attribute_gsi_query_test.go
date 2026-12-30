package e2e

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The cases of this file read and write a table with global indexes whose keys have several
// attributes (#239): by-abcd (hash a, b; range c, d; c and d are N) and by-abef (hash a, b; range
// e, f; both S). No two items of a partition share an index key, because DynamoDB Local orders
// ties by a rule minidyn can't match.

const (
	maQueryGSI = "by-abcd"
	maStrGSI   = "by-abef"
)

type maAV = map[string]dynamodbtypes.AttributeValue

func maS(v string) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberS{Value: v}
}

func maN(v string) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberN{Value: v}
}

func maB(v string) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberB{Value: []byte(v)}
}

// maVals builds ExpressionAttributeValues from name, value pairs: a string is S, an int is N.
func maVals(kv ...any) maAV {
	out := maAV{}

	for i := 0; i < len(kv); i += 2 {
		switch x := kv[i+1].(type) {
		case string:
			out[kv[i].(string)] = maS(x)
		case int:
			out[kv[i].(string)] = maN(strconv.Itoa(x))
		case dynamodbtypes.AttributeValue:
			out[kv[i].(string)] = x
		}
	}

	return out
}

// maPKs lists the primary keys of items in response order.
func maPKs(items []maAV) []string {
	out := make([]string, 0, len(items))

	for _, it := range items {
		out = append(out, it["pk"].(*dynamodbtypes.AttributeValueMemberS).Value)
	}

	return out
}

// maKeyStrings renders a LastEvaluatedKey as sorted "attr=value" strings.
func maKeyStrings(key maAV) []string {
	out := make([]string, 0, len(key))
	for k, v := range key {
		out = append(out, k+"="+parityAttrValueString(v))
	}

	sort.Strings(out)

	return out
}

type maItem struct{ pk, a, b, c, d string }

// maItems have all the attributes; the ones of by-abef are derived: e is "e"+c and f is "f"+d.
var maItems = []maItem{
	{"p1", "x", "y", "1", "1"},
	{"p2", "x", "y", "0", "2"},
	{"p3", "x", "y", "1", "3"},
	{"p4", "x", "y", "2", "1"},
	{"p5", "x", "y", "1", "2"},
	{"p6", "x", "y", "0", "0"},
	{"p7", "x", "y", "2", "2"},
	{"p8", "x", "z", "5", "5"}, // another partition (b differs)
	{"p9", "w", "y", "5", "5"}, // another partition (a differs)
}

func (it maItem) attrs() maAV {
	return maAV{
		"pk": maS(it.pk), "a": maS(it.a), "b": maS(it.b), "c": maN(it.c), "d": maN(it.d),
		"e": maS("e" + it.c), "f": maS("f" + it.d),
	}
}

// maSparse are items an index leaves out, one missing attribute each.
var maSparse = []maAV{
	{"pk": maS("s1"), "a": maS("x"), "b": maS("y"), "c": maN("1")},                  // no d
	{"pk": maS("s2"), "a": maS("x"), "b": maS("y"), "d": maN("1")},                  // no c
	{"pk": maS("s3"), "a": maS("x"), "c": maN("1"), "d": maN("1")},                  // no b
	{"pk": maS("s4"), "b": maS("y"), "c": maN("1"), "d": maN("1")},                  // no a
	{"pk": maS("s5"), "a": maS("x"), "b": maS("y"), "e": maS("e9"), "f": maS("f9")}, // only by-abef
}

func maGSIs() []dynamodbtypes.GlobalSecondaryIndex {
	return []dynamodbtypes.GlobalSecondaryIndex{maGSI(maQueryGSI, "a:H b:H c:R d:R"), maGSI(maStrGSI, "a:H b:H e:R f:R")}
}

// maCreateOnly creates the table with both indexes and no items.
func maCreateOnly(ctx context.Context, t *testing.T, client *dynamodb.Client) {
	t.Helper()

	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:              aws.String(parityPokemonTable),
		KeySchema:              maKS("pk:H"),
		AttributeDefinitions:   maDefs("pk a b c:N d:N e f"),
		GlobalSecondaryIndexes: maGSIs(),
		BillingMode:            dynamodbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)
}

func maPut(ctx context.Context, t *testing.T, client *dynamodb.Client, item maAV) {
	t.Helper()

	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(parityPokemonTable), Item: item})
	require.NoError(t, err)
}

// maSeed creates the table and writes the items, the sparse ones included.
func maSeed(ctx context.Context, t *testing.T, client *dynamodb.Client) {
	t.Helper()

	maCreateOnly(ctx, t, client)

	for _, it := range maItems {
		maPut(ctx, t, client, it.attrs())
	}

	for _, it := range maSparse {
		maPut(ctx, t, client, it)
	}
}

// maQuery runs one Query on the index and returns the primary keys in response order, or the
// normalized error.
func maQuery(ctx context.Context, t *testing.T, client *dynamodb.Client, index, cond string, values maAV, forward *bool) any {
	t.Helper()

	out, err := client.Query(ctx, &dynamodb.QueryInput{
		TableName: aws.String(parityPokemonTable), IndexName: aws.String(index),
		KeyConditionExpression: aws.String(cond), ExpressionAttributeValues: maOnly(cond, values), ScanIndexForward: forward,
	}, skipClientValidation)
	if err != nil {
		return maErrString(t, err)
	}

	return maPKs(out.Items)
}

var (
	maPlaceholder = regexp.MustCompile(`:[A-Za-z0-9_]+`)
	maNameRef     = regexp.MustCompile(`#[A-Za-z0-9_]+`)
)

// maOnly keeps the values of values whose placeholder expr uses: both engines reject a request
// with an unused value before they look at the key condition, so a case that sends one never
// reaches the check it names.
func maOnly(expr string, values maAV) maAV {
	if values == nil {
		return nil
	}

	used := map[string]bool{}
	for _, p := range maPlaceholder.FindAllString(expr, -1) {
		used[p] = true
	}

	out := maAV{}

	for k, v := range values {
		if used[k] {
			out[k] = v
		}
	}

	if len(out) == 0 {
		return nil
	}

	return out
}

// maErrString normalizes err for the comparison and fails the case when it is the error of an
// unused name or value: such a case is not testing what it is named for.
func maErrString(t *testing.T, err error) string {
	t.Helper()

	msg := normalizeSDKErrorString(err.Error())
	if strings.Contains(msg, "unused in expressions") {
		t.Fatalf("the case sends a name or value its expressions do not use: %s", msg)
	}

	return msg
}

// The key condition rules, the order of the results and the errors of a Query on a 2 hash + 2
// range index.
func TestE2E_MultiAttributeGSI_Query(t *testing.T) {
	both := func(extra ...any) maAV { return maVals(append([]any{":a", "x", ":b", "y"}, extra...)...) }
	desc := aws.Bool(false)

	tests := []struct {
		name    string
		index   string
		cond    string
		values  maAV
		forward *bool
	}{
		// results
		{"AllHash", maQueryGSI, "a = :a AND b = :b", both(), nil},
		{"AllHashDescending", maQueryGSI, "a = :a AND b = :b", both(), desc},
		{"FirstRangeEquality", maQueryGSI, "a = :a AND b = :b AND c = :c", both(":c", 1), nil},
		{"FirstRangeEqualityDescending", maQueryGSI, "a = :a AND b = :b AND c = :c", both(":c", 1), desc},
		{"BothRangeEquality", maQueryGSI, "a = :a AND b = :b AND c = :c AND d = :d", both(":c", 1, ":d", 2), nil},
		{"TrailingGreaterThan", maQueryGSI, "a = :a AND b = :b AND c = :c AND d > :d", both(":c", 1, ":d", 1), nil},
		{"TrailingLessThanDescending", maQueryGSI, "a = :a AND b = :b AND c = :c AND d < :d", both(":c", 1, ":d", 3), desc},
		{"TrailingBetween", maQueryGSI, "a = :a AND b = :b AND c = :c AND d BETWEEN :lo AND :hi", both(":c", 1, ":lo", 1, ":hi", 2), nil},
		{"FirstRangeInequalityOnly", maQueryGSI, "a = :a AND b = :b AND c > :c", both(":c", 0), nil},
		{"FirstRangeBetweenOnly", maQueryGSI, "a = :a AND b = :b AND c BETWEEN :lo AND :hi", both(":lo", 0, ":hi", 1), nil},
		{"ConditionsInAnyTextualOrder", maQueryGSI, "d > :d AND c = :c AND b = :b AND a = :a", both(":c", 1, ":d", 1), nil},
		{"NumberSpelling", maQueryGSI, "a = :a AND b = :b AND c = :c", both(":c", maN("1.0")), nil},
		{"NoMatch", maQueryGSI, "a = :a AND b = :b AND c = :c", both(":c", 9), nil},
		{"BeginsWithFirstRange", maStrGSI, "a = :a AND b = :b AND begins_with(e, :p)", both(":p", "e"), nil},
		{"BeginsWithLastGivenRange", maStrGSI, "a = :a AND b = :b AND e = :e AND begins_with(f, :p)", both(":e", "e1", ":p", "f"), nil},
		{"BeginsWithLastGivenRangeNarrow", maStrGSI, "a = :a AND b = :b AND e = :e AND begins_with(f, :p)", both(":e", "e1", ":p", "f1"), nil},
		{"BetweenLastGivenRange", maStrGSI, "a = :a AND b = :b AND e = :e AND f BETWEEN :lo AND :hi", both(":e", "e1", ":lo", "f1", ":hi", "f2"), nil},
		{"SortAcrossRangeAttributes", maStrGSI, "a = :a AND b = :b", both(), nil},
		{"SortAcrossRangeAttributesDescending", maStrGSI, "a = :a AND b = :b", both(), desc},
		{"AliasedNames", maQueryGSI, "#a = :a AND #b = :b AND #c = :c", both(":c", 1), nil},

		// errors
		{"MissingSecondHash", maQueryGSI, "a = :a", maVals(":a", "x"), nil},
		{"MissingFirstHash", maQueryGSI, "b = :b", maVals(":b", "y"), nil},
		{"OnlyRangeAttributes", maQueryGSI, "c = :c", maVals(":c", 1), nil},
		{"HashInequality", maQueryGSI, "a > :a AND b = :b", both(), nil},
		{"HashBetween", maQueryGSI, "a = :a AND b BETWEEN :lo AND :hi", maVals(":a", "x", ":lo", "a", ":hi", "z"), nil},
		{"HashInequalityAndMissingHash", maQueryGSI, "a > :a", maVals(":a", "x"), nil},
		{"HashBeginsWith", maStrGSI, "a = :a AND begins_with(b, :b)", maVals(":a", "x", ":b", "y"), nil},
		{"RangeGap", maQueryGSI, "a = :a AND b = :b AND d = :d", both(":d", 1), nil},
		{"RangeConditionsInReverseOrder", maQueryGSI, "a = :a AND b = :b AND d = :d AND c > :c", both(":d", 1, ":c", 0), nil},
		{"InequalityOnNonLastRange", maQueryGSI, "a = :a AND b = :b AND c > :c AND d = :d", both(":c", 0, ":d", 1), nil},
		{"BetweenOnNonLastRange", maQueryGSI, "a = :a AND b = :b AND c BETWEEN :lo AND :hi AND d = :d", both(":lo", 0, ":hi", 1, ":d", 1), nil},
		{"BeginsWithOnNonLastRange", maStrGSI, "a = :a AND b = :b AND begins_with(e, :p) AND f = :f", both(":p", "e", ":f", "f1"), nil},
		{"TwoInequalities", maQueryGSI, "a = :a AND b = :b AND c > :c AND d > :d", both(":c", 0, ":d", 1), nil},
		{"UnknownAttribute", maQueryGSI, "a = :a AND b = :b AND pk = :p", both(":p", "p1"), nil},
		{"UnknownAttributeAndRange", maQueryGSI, "a = :a AND b = :b AND c = :c AND pk = :p", both(":c", 1, ":p", "p1"), nil},
		{"TooManyConditions", maQueryGSI, "a = :a AND b = :b AND c = :c AND d = :d AND pk = :p", both(":c", 1, ":d", 1, ":p", "p1"), nil},
		{"SameAttributeTwice", maQueryGSI, "a = :a AND b = :b AND c > :lo AND c < :hi", both(":lo", 0, ":hi", 2), nil},
		{"SameHashAttributeTwice", maQueryGSI, "a = :a AND a = :b AND b = :b", both(), nil},
		{"WrongHashType", maQueryGSI, "a = :a AND b = :b", maVals(":a", "x", ":b", 5), nil},
		{"WrongRangeType", maQueryGSI, "a = :a AND b = :b AND c = :c", both(":c", "1"), nil},
		{"WrongLaterRangeType", maQueryGSI, "a = :a AND b = :b AND c = :c AND d = :d", both(":c", 1, ":d", "1"), nil},
		{"BetweenBoundsReversed", maQueryGSI, "a = :a AND b = :b AND c = :c AND d BETWEEN :lo AND :hi", both(":c", 1, ":lo", 3, ":hi", 1), nil},
		{"BetweenBoundsReversedBeforeMissingHash", maQueryGSI, "a = :a AND d BETWEEN :lo AND :hi", maVals(":a", "x", ":lo", 3, ":hi", 1), nil},
		{"MissingHashBeforeWrongType", maQueryGSI, "a = :a", maVals(":a", 1), nil},
		{"GapBeforeWrongType", maQueryGSI, "a = :a AND b = :b AND d = :d", both(":d", "1"), nil},
		{"EmptyHashValue", maQueryGSI, "a = :a AND b = :b", maVals(":a", "x", ":b", ""), nil},
		{"EmptyRangeValue", maStrGSI, "a = :a AND b = :b AND e = :e", both(":e", ""), nil},
		{"HashOnlyTableKeyCondition", maQueryGSI, "pk = :p", maVals(":p", "p1"), nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				maSeed(ctx, t, client)

				out, err := client.Query(ctx, &dynamodb.QueryInput{
					TableName: aws.String(parityPokemonTable), IndexName: aws.String(tt.index),
					KeyConditionExpression: aws.String(tt.cond), ExpressionAttributeValues: maOnly(tt.cond, tt.values),
					ExpressionAttributeNames: maNames(tt.cond), ScanIndexForward: tt.forward,
				}, skipClientValidation)
				if err != nil {
					return maErrString(t, err)
				}

				return maPKs(out.Items)
			})
		})
	}
}

// maNames defines the #a, #b, #c, #d that cond uses, and nothing else (an unused name is an error).
func maNames(cond string) map[string]string {
	var out map[string]string

	for _, ref := range maNameRef.FindAllString(cond, -1) {
		if out == nil {
			out = map[string]string{}
		}

		out[ref] = ref[1:]
	}

	return out
}

// A schema with a different number of attributes words some errors differently.
func TestE2E_MultiAttributeGSI_QueryShapes(t *testing.T) {
	shapes := map[string]struct{ defs, keys string }{
		"r4":  {"pk a b c d e f", "a:H b:H c:R d:R e:R f:R"},
		"r2":  {"pk a c d", "a:H c:R d:R"},
		"h2":  {"pk a b", "a:H b:H"},
		"one": {"pk a c", "a:H c:R"},
	}

	tests := []struct {
		shape, name, cond string
	}{
		{"r4", "SixEqualities", "a = :a AND b = :b AND c = :c AND d = :d AND e = :e AND f = :f"},
		{"r4", "FiveEqualitiesAndGreater", "a = :a AND b = :b AND c = :c AND d = :d AND e = :e AND f > :f"},
		{"r4", "OnlyLast", "a = :a AND b = :b AND f = :f"},
		{"r4", "SkipsOne", "a = :a AND b = :b AND d = :d AND f = :f"},
		{"r4", "SkipsTwo", "a = :a AND b = :b AND c = :c AND f = :f"},
		{"r4", "OnlyThird", "a = :a AND b = :b AND e = :e"},
		{"r4", "GapBeforeInequalities", "a = :a AND b = :b AND c > :c AND d > :d AND f = :f"},
		{"r4", "InequalitiesBeforeLast", "a = :a AND b = :b AND c > :c AND d > :d AND e = :e"},
		{"r4", "FirstInequalityThenEqualities", "a = :a AND b = :b AND c > :c AND d = :d AND e = :e"},
		{"r4", "SecondInequalityThenEquality", "a = :a AND b = :b AND c = :c AND d > :d AND e = :e"},
		{"r4", "FirstInequalityThenLastInequality", "a = :a AND b = :b AND c > :c AND d = :d AND e >= :e"},
		{"r4", "SevenConditionsWithUnknown", "a = :a AND b = :b AND c = :c AND d = :d AND e = :e AND f = :f AND pk = :a"},
		{"r4", "FiveConditionsWithUnknown", "a = :a AND b = :b AND c = :c AND d = :d AND pk = :a"},
		{"r2", "MissingHash", "c = :c"},
		{"r2", "HashInequality", "a > :a"},
		{"r2", "Gap", "a = :a AND d = :d"},
		{"r2", "ThreeEqualities", "a = :a AND c = :c AND d = :d"},
		{"r2", "FourConditions", "a = :a AND c = :c AND d = :d AND pk = :a"},
		{"r2", "HashAndUnknown", "a = :a AND pk = :a"},
		{"h2", "OneHash", "a = :a"},
		{"h2", "BeginsWithSecond", "a = :a AND begins_with(b, :b)"},
		{"h2", "BothHash", "a = :a AND b = :b"},
		{"h2", "ThreeConditions", "a = :a AND b = :b AND pk = :a"},
		{"one", "HashInequality", "a > :a AND c = :c"},
		{"one", "HashBetween", "a BETWEEN :a AND :b"},
		{"one", "ThreeConditions", "a = :a AND c = :c AND pk = :a"},
		{"one", "MissingHash", "c = :c"},
		{"one", "HashOnly", "a = :a"},
	}

	for _, tt := range tests {
		t.Run(tt.shape+tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()
				shape := shapes[tt.shape]

				_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
					TableName: aws.String(parityPokemonTable), KeySchema: maKS("pk:H"), AttributeDefinitions: maDefs(shape.defs),
					GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{maGSI("by-shape", shape.keys)},
					BillingMode:            dynamodbtypes.BillingModePayPerRequest,
				})
				require.NoError(t, err)

				maPut(ctx, t, client, maAV{"pk": maS("p1"), "a": maS("x"), "b": maS("y"), "c": maS("1"), "d": maS("1"), "e": maS("1"), "f": maS("1")})

				return maQuery(ctx, t, client, "by-shape", tt.cond, maVals(":a", "x", ":b", "y", ":c", "1", ":d", "1", ":e", "1", ":f", "1"), nil)
			})
		})
	}
}

type maPage struct {
	Items []string
	Key   []string // the sorted "attr=value" of the LastEvaluatedKey
}

// maPages follows LastEvaluatedKey with a Query, as a client does, up to ten pages.
func maPages(ctx context.Context, t *testing.T, client *dynamodb.Client, in dynamodb.QueryInput) []maPage {
	t.Helper()

	var pages []maPage

	for range 10 {
		out, err := client.Query(ctx, &in)
		require.NoError(t, err)

		pages = append(pages, maPage{Items: maPKs(out.Items), Key: maKeyStrings(out.LastEvaluatedKey)})

		if len(out.LastEvaluatedKey) == 0 {
			break
		}

		in.ExclusiveStartKey = out.LastEvaluatedKey
	}

	return pages
}

// Each LastEvaluatedKey holds a, b, c, d and pk and nothing else, and resuming from it returns
// the next page, in both directions, with the whole partition or with an equality on the first
// range attribute (the run of keys the seek reads is then shorter than the partition).
func TestE2E_MultiAttributeGSI_Paging(t *testing.T) {
	conds := map[string]struct {
		cond   string
		values maAV
	}{
		"Partition":      {"a = :a AND b = :b", maVals(":a", "x", ":b", "y")},
		"EqualityPrefix": {"a = :a AND b = :b AND c = :c", maVals(":a", "x", ":b", "y", ":c", 1)},
	}

	for name, c := range conds {
		for _, limit := range []int32{1, 2, 3, 7} {
			for _, forward := range []bool{true, false} {
				t.Run(fmt.Sprintf("%sLimit%dForward%v", name, limit, forward), func(t *testing.T) {
					RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
						t.Helper()

						ctx := context.Background()

						maSeed(ctx, t, client)

						return maPages(ctx, t, client, dynamodb.QueryInput{
							TableName: aws.String(parityPokemonTable), IndexName: aws.String(maQueryGSI),
							KeyConditionExpression: aws.String(c.cond), ExpressionAttributeValues: c.values,
							Limit: aws.Int32(limit), ScanIndexForward: aws.Bool(forward),
						})
					})
				})
			}
		}
	}
}

// The index of a table with a sort key: the LastEvaluatedKey also holds pk and sk.
func TestE2E_MultiAttributeGSI_PagingTableWithSortKey(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()

		ctx := context.Background()

		_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
			TableName: aws.String(parityPokemonTable), KeySchema: maKS("pk:H sk:R"), AttributeDefinitions: maDefs("pk sk a b c:N d:N"),
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{maGSI(maQueryGSI, "a:H b:H c:R d:R")},
			BillingMode:            dynamodbtypes.BillingModePayPerRequest,
		})
		require.NoError(t, err)

		for _, it := range maItems {
			item := it.attrs()
			item["sk"] = maS("s" + it.pk)

			maPut(ctx, t, client, item)
		}

		return maPages(ctx, t, client, dynamodb.QueryInput{
			TableName: aws.String(parityPokemonTable), IndexName: aws.String(maQueryGSI),
			KeyConditionExpression: aws.String("a = :a AND b = :b"), ExpressionAttributeValues: maVals(":a", "x", ":b", "y"),
			Limit: aws.Int32(2),
		})
	})
}

// A start key that is not inside the key condition, or not a key of the index, is rejected.
func TestE2E_MultiAttributeGSI_StartKey(t *testing.T) {
	full := func(it maItem) maAV {
		return maAV{"pk": maS(it.pk), "a": maS(it.a), "b": maS(it.b), "c": maN(it.c), "d": maN(it.d)}
	}
	without := func(it maItem, attr string) maAV {
		k := full(it)
		delete(k, attr)

		return k
	}
	with := func(it maItem, attr string, v dynamodbtypes.AttributeValue) maAV {
		k := full(it)
		k[attr] = v

		return k
	}

	p1, p4, p6, p8, p9 := maItems[0], maItems[3], maItems[5], maItems[7], maItems[8]

	tests := []struct {
		name  string
		cond  string
		start maAV
	}{
		{"Valid", "a = :a AND b = :b", full(p1)},
		{"MissingRangeAttribute", "a = :a AND b = :b", without(p1, "d")},
		{"MissingHashAttribute", "a = :a AND b = :b", without(p1, "b")},
		{"MissingTableKey", "a = :a AND b = :b", without(p1, "pk")},
		{"ExtraAttribute", "a = :a AND b = :b", with(p1, "e", maS("ab"))},
		{"OtherPartitionByB", "a = :a AND b = :b", full(p8)},
		{"OtherPartitionByA", "a = :a AND b = :b", full(p9)},
		{"WrongRangeType", "a = :a AND b = :b", with(p1, "d", maS("1"))},
		{"WrongHashType", "a = :a AND b = :b", with(p1, "b", maN("1"))},
		{"EmptyHashAttribute", "a = :a AND b = :b", with(p1, "b", maS(""))},
		{"OutsideEqualityPrefixAfter", "a = :a AND b = :b AND c = :c", full(p4)},
		{"OutsideEqualityPrefixBefore", "a = :a AND b = :b AND c = :c", full(p6)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				maSeed(ctx, t, client)

				out, err := client.Query(ctx, &dynamodb.QueryInput{
					TableName: aws.String(parityPokemonTable), IndexName: aws.String(maQueryGSI),
					KeyConditionExpression: aws.String(tt.cond), ExclusiveStartKey: tt.start,
					ExpressionAttributeValues: maOnly(tt.cond, maVals(":a", "x", ":b", "y", ":c", 1)),
				}, skipClientValidation)
				if err != nil {
					return maErrString(t, err)
				}

				return maPKs(out.Items)
			})
		})
	}
}

// A Scan of the index lists the entries by the key in schema order, in pages, and none of the
// items that lack a key attribute.
func TestE2E_MultiAttributeGSI_Scan(t *testing.T) {
	for _, index := range []string{maQueryGSI, maStrGSI} {
		t.Run(index, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				maSeed(ctx, t, client)

				var all []string

				var start maAV

				for range 20 {
					out, err := client.Scan(ctx, &dynamodb.ScanInput{
						TableName: aws.String(parityPokemonTable), IndexName: aws.String(index),
						Limit: aws.Int32(3), ExclusiveStartKey: start,
					})
					require.NoError(t, err)

					all = append(all, maPKs(out.Items)...)

					if len(out.LastEvaluatedKey) == 0 {
						break
					}

					start = out.LastEvaluatedKey
				}

				return all
			})
		})
	}
}

// An index of two hash attributes only, and one whose range part is binary.
func TestE2E_MultiAttributeGSI_HashOnlyAndBinary(t *testing.T) {
	t.Run("HashOnly", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			ctx := context.Background()

			_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
				TableName: aws.String(parityPokemonTable), KeySchema: maKS("pk:H"), AttributeDefinitions: maDefs("pk a b"),
				GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{maGSI("by-ab", "a:H b:H")},
				BillingMode:            dynamodbtypes.BillingModePayPerRequest,
			})
			require.NoError(t, err)

			for _, it := range maItems {
				maPut(ctx, t, client, maAV{"pk": maS(it.pk), "a": maS(it.a), "b": maS(it.b)})
			}

			out, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName: aws.String(parityPokemonTable), IndexName: aws.String("by-ab"),
				KeyConditionExpression: aws.String("a = :a AND b = :b"), ExpressionAttributeValues: maVals(":a", "x", ":b", "y"),
			})
			require.NoError(t, err)

			// the items of one entry come in an order Local keeps to itself: compared as a set
			queried := maPKs(out.Items)
			sort.Strings(queried)

			scan, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable), IndexName: aws.String("by-ab")})
			require.NoError(t, err)

			scanned := maPKs(scan.Items)
			sort.Strings(scanned)

			return [][]string{queried, scanned}
		})
	})

	for _, forward := range []bool{true, false} {
		t.Run(fmt.Sprintf("BinaryRangeForward%v", forward), func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
					TableName: aws.String(parityPokemonTable), KeySchema: maKS("pk:H"), AttributeDefinitions: maDefs("pk a b c:B"),
					GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{maGSI("by-abc", "a:H b:H c:R")},
					BillingMode:            dynamodbtypes.BillingModePayPerRequest,
				})
				require.NoError(t, err)

				for i, c := range []string{"\x00", "\x00\x02", "\x01", "\x01\x00", "\xff"} {
					maPut(ctx, t, client, maAV{"pk": maS("p" + strconv.Itoa(i)), "a": maS("x"), "b": maS("y"), "c": maB(c)})
				}

				return maPages(ctx, t, client, dynamodb.QueryInput{
					TableName: aws.String(parityPokemonTable), IndexName: aws.String("by-abc"),
					KeyConditionExpression: aws.String("a = :a AND b = :b"), ExpressionAttributeValues: maVals(":a", "x", ":b", "y"),
					Limit: aws.Int32(2), ScanIndexForward: aws.Bool(forward),
				})
			})
		})
	}
}

// A KEYS_ONLY and an INCLUDE index with several attributes in a key hold the keys, the table's
// key and the included attributes.
func TestE2E_MultiAttributeGSI_Projection(t *testing.T) {
	projections := map[string]*dynamodbtypes.Projection{
		"KeysOnly": {ProjectionType: dynamodbtypes.ProjectionTypeKeysOnly},
		"Include":  {ProjectionType: dynamodbtypes.ProjectionTypeInclude, NonKeyAttributes: []string{"x"}},
	}

	for name, projection := range projections {
		t.Run(name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				g := maGSI("by-abcd", "a:H b:H c:R d:R")
				g.Projection = projection

				_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
					TableName: aws.String(parityPokemonTable), KeySchema: maKS("pk:H"), AttributeDefinitions: maDefs("pk a b c:N d:N"),
					GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{g}, BillingMode: dynamodbtypes.BillingModePayPerRequest,
				})
				require.NoError(t, err)

				item := maItems[0].attrs()
				item["x"], item["y"] = maS("kept"), maS("dropped")
				maPut(ctx, t, client, item)

				query, err := client.Query(ctx, &dynamodb.QueryInput{
					TableName: aws.String(parityPokemonTable), IndexName: aws.String("by-abcd"),
					KeyConditionExpression: aws.String("a = :a AND b = :b"), ExpressionAttributeValues: maVals(":a", "x", ":b", "y"),
				})
				require.NoError(t, err)

				scan, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable), IndexName: aws.String("by-abcd")})
				require.NoError(t, err)

				_, notProjected := client.Query(ctx, &dynamodb.QueryInput{
					TableName: aws.String(parityPokemonTable), IndexName: aws.String("by-abcd"),
					KeyConditionExpression: aws.String("a = :a AND b = :b"), ExpressionAttributeValues: maVals(":a", "x", ":b", "y"),
					ProjectionExpression: aws.String("y"),
				})

				return []any{backfillSignatures(query.Items), backfillSignatures(scan.Items), fuzzErrString(notProjected)}
			})
		})
	}
}

func maSetValue(item maAV, attr string, v dynamodbtypes.AttributeValue) maAV {
	out := maAV{}
	for k, x := range item {
		out[k] = x
	}

	out[attr] = v

	return out
}

func maWithout(item maAV, attr string) maAV {
	out := maAV{}
	for k, x := range item {
		if k != attr {
			out[k] = x
		}
	}

	return out
}

// A write whose key attribute has the wrong type or an empty value is rejected with nothing
// stored, and the error names the same problem. The first attribute with a problem decides, and a
// wrong type is an error although the item is sparse in the index.
func TestE2E_MultiAttributeGSI_Writes(t *testing.T) {
	base := maAV{"pk": maS("w"), "a": maS("x"), "b": maS("y"), "c": maN("1"), "d": maN("1")}

	tests := []struct {
		name string
		item maAV
	}{
		{"Valid", base},
		{"FirstHashWrongType", maSetValue(base, "a", maN("1"))},
		{"SecondHashWrongType", maSetValue(base, "b", maN("1"))},
		{"FirstRangeWrongType", maSetValue(base, "c", maS("1"))},
		{"SecondRangeWrongType", maSetValue(base, "d", maS("1"))},
		{"BinaryWhereStringIsDeclared", maSetValue(base, "a", maB("x"))},
		{"FirstProblemWins", maSetValue(maSetValue(base, "a", maN("1")), "d", maS("1"))},
		{"WrongTypeBeforeEmpty", maSetValue(maSetValue(base, "a", maN("1")), "b", maS(""))},
		{"EmptyBeforeWrongType", maSetValue(maSetValue(base, "b", maS("")), "d", maS("1"))},
		{"EmptyFirstHash", maSetValue(base, "a", maS(""))},
		{"EmptySecondHash", maSetValue(base, "b", maS(""))},
		{"EmptyBinaryInString", maSetValue(base, "a", maB(""))},
		{"BoolRange", maSetValue(base, "c", &dynamodbtypes.AttributeValueMemberBOOL{Value: true})},
		{"NullHash", maSetValue(base, "b", &dynamodbtypes.AttributeValueMemberNULL{Value: true})},
		{"ListHash", maSetValue(base, "a", &dynamodbtypes.AttributeValueMemberL{Value: nil})},
		{"WrongTypeButSparse", maSetValue(maWithout(base, "b"), "c", maS("1"))},
		{"WrongTypeOfLaterButFirstMissing", maSetValue(maWithout(base, "a"), "d", maS("1"))},
		{"MissingFirstHash", maWithout(base, "a")},
		{"MissingSecondHash", maWithout(base, "b")},
		{"MissingFirstRange", maWithout(base, "c")},
		{"MissingLastRange", maWithout(base, "d")},
		{"MissingEveryRange", maWithout(maWithout(base, "c"), "d")},
		{"PrimaryKeyWrongTypeBeforeIndexEmpty", maSetValue(maSetValue(base, "pk", maN("1")), "a", maS(""))},
		{"PrimaryKeyMissingBeforeIndexWrongType", maSetValue(maWithout(base, "pk"), "a", maN("1"))},
		{"NumberSpellingIsOneKey", maSetValue(base, "c", maN("1.00"))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				maCreateOnly(ctx, t, client)

				_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(parityPokemonTable), Item: tt.item}, skipClientValidation)

				stored, getErr := client.GetItem(ctx, &dynamodb.GetItemInput{
					TableName: aws.String(parityPokemonTable), Key: maAV{"pk": maS("w")},
				})
				require.NoError(t, getErr)

				queried, qerr := client.Query(ctx, &dynamodb.QueryInput{
					TableName: aws.String(parityPokemonTable), IndexName: aws.String(maQueryGSI),
					KeyConditionExpression: aws.String("a = :a AND b = :b"), ExpressionAttributeValues: maVals(":a", "x", ":b", "y"),
				})
				require.NoError(t, qerr)

				return []any{fuzzErrString(err), len(stored.Item) > 0, maPKs(queried.Items)}
			}))
		})
	}
}

// BatchWriteItem and TransactWriteItems reject a write with a wrong type or an empty value in
// the key of an index with several attributes, as PutItem does; in a transaction a type problem
// cancels it and an empty value is a plain validation error.
func TestE2E_MultiAttributeGSI_BatchAndTransactWrites(t *testing.T) {
	good := maAV{"pk": maS("g"), "a": maS("x"), "b": maS("y"), "c": maN("1"), "d": maN("1")}

	items := map[string]maAV{
		"WrongRangeType": maSetValue(good, "d", maS("1")),
		"WrongHashType":  maSetValue(good, "b", maN("1")),
		"EmptyHash":      maSetValue(good, "a", maS("")),
		"SparseIsFine":   maWithout(good, "d"),
	}

	for name, bad := range items {
		bad = maSetValue(bad, "pk", maS("bad"))

		t.Run("Batch"+name, func(t *testing.T) {
			RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				maCreateOnly(ctx, t, client)

				_, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
					RequestItems: map[string][]dynamodbtypes.WriteRequest{parityPokemonTable: {
						{PutRequest: &dynamodbtypes.PutRequest{Item: good}},
						{PutRequest: &dynamodbtypes.PutRequest{Item: bad}},
					}},
				}, skipClientValidation)

				scan, scanErr := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable)})
				require.NoError(t, scanErr)

				stored := maPKs(scan.Items)
				sort.Strings(stored)

				return []any{fuzzErrString(err), stored}
			}))
		})

		t.Run("Transact"+name, func(t *testing.T) {
			RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				maCreateOnly(ctx, t, client)

				_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
					{Put: &dynamodbtypes.Put{TableName: aws.String(parityPokemonTable), Item: good}},
					{Put: &dynamodbtypes.Put{TableName: aws.String(parityPokemonTable), Item: bad}},
				}}, skipClientValidation)

				scan, scanErr := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable)})
				require.NoError(t, scanErr)

				stored := maPKs(scan.Items)
				sort.Strings(stored)

				return []any{nkwTxErr(err), stored}
			}))
		})
	}

	t.Run("TransactMovesAnItemInTheIndex", func(t *testing.T) {
		RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			ctx := context.Background()

			maSeed(ctx, t, client)

			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
				{Update: &dynamodbtypes.Update{
					TableName: aws.String(parityPokemonTable), Key: maAV{"pk": maS("p1")},
					UpdateExpression: aws.String("SET d = :d"), ExpressionAttributeValues: maVals(":d", 9),
				}},
				{Delete: &dynamodbtypes.Delete{TableName: aws.String(parityPokemonTable), Key: maAV{"pk": maS("p2")}}},
				{Put: &dynamodbtypes.Put{TableName: aws.String(parityPokemonTable), Item: maAV{
					"pk": maS("p10"), "a": maS("x"), "b": maS("y"), "c": maN("1"), "d": maN("4"),
				}}},
			}})
			require.NoError(t, err)

			return []any{
				maQuery(ctx, t, client, maQueryGSI, "a = :a AND b = :b AND c = :c", maVals(":a", "x", ":b", "y", ":c", 1), nil),
				maQuery(ctx, t, client, maQueryGSI, "a = :a AND b = :b", maVals(":a", "x", ":b", "y"), nil),
			}
		}))
	})
}

// UpdateItem moves an item inside the index, or out of it, when one attribute of a composite key
// changes or goes.
func TestE2E_MultiAttributeGSI_UpdateKeyAttributes(t *testing.T) {
	updates := []struct {
		name, expr string
		values     maAV
	}{
		{"SetSecondRange", "SET d = :n", maVals(":n", 9)},
		{"SetFirstRange", "SET c = :n", maVals(":n", 3)},
		{"SetSecondHash", "SET b = :s", maVals(":s", "z")},
		{"SetFirstHash", "SET a = :s", maVals(":s", "w")},
		{"RemoveSecondHash", "REMOVE b", nil},
		{"RemoveFirstRange", "REMOVE c", nil},
		{"RemoveLastRange", "REMOVE d", nil},
		{"AddBackAMissingAttribute", "SET d = :n", maVals(":n", 4)},
		{"SetNonKey", "SET extra = :s", maVals(":s", "v")},
		{"WrongTypeRange", "SET d = :s", maVals(":s", "1")},
		{"WrongTypeHash", "SET b = :n", maVals(":n", 1)},
		{"EmptyHash", "SET b = :s", maVals(":s", "")},
		{"AddToRange", "ADD d :n", maVals(":n", 5)},
	}

	for _, tt := range updates {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				maSeed(ctx, t, client)

				key := maAV{"pk": maS("p1")}
				if tt.name == "AddBackAMissingAttribute" {
					key = maAV{"pk": maS("s1")} // has a, b and c but no d
				}

				_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName: aws.String(parityPokemonTable), Key: key, UpdateExpression: aws.String(tt.expr),
					ExpressionAttributeValues: tt.values,
				})

				scan, scanErr := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable), IndexName: aws.String(maQueryGSI)})
				require.NoError(t, scanErr)

				return []any{
					fuzzErrString(err),
					maPKs(scan.Items),
					maQuery(ctx, t, client, maQueryGSI, "a = :a AND b = :b", maVals(":a", "x", ":b", "y"), nil),
					maQuery(ctx, t, client, maQueryGSI, "a = :a AND b = :b", maVals(":a", "x", ":b", "z"), nil),
				}
			}))
		})
	}

	t.Run("DeleteItemLeavesTheIndex", func(t *testing.T) {
		RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			ctx := context.Background()

			maSeed(ctx, t, client)

			_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(parityPokemonTable), Key: maAV{"pk": maS("p1")}})
			require.NoError(t, err)

			return maQuery(ctx, t, client, maQueryGSI, "a = :a AND b = :b", maVals(":a", "x", ":b", "y"), nil)
		}))
	})
}

// The key values of a Query and the key attributes of a write have size limits that the
// attributes of a part share.
func TestE2E_MultiAttributeGSI_KeySizes(t *testing.T) {
	big := func(n int) string { return strings.Repeat("v", n) }

	tests := []struct {
		name string
		item maAV
	}{
		{"EachHashUnderTheLimit", maAV{"pk": maS("k"), "a": maS(big(1500)), "b": maS(big(1500)), "e": maS("e"), "f": maS("f")}},
		{"FirstHashOverTheLimit", maAV{"pk": maS("k"), "a": maS(big(2049)), "b": maS("b"), "e": maS("e"), "f": maS("f")}},
		{"SecondHashOverTheLimit", maAV{"pk": maS("k"), "a": maS("a"), "b": maS(big(2049)), "e": maS("e"), "f": maS("f")}},
		{"HashesTogetherOverTheLimit", maAV{"pk": maS("k"), "a": maS(big(1100)), "b": maS(big(1100)), "e": maS("e"), "f": maS("f")}},
		{"FirstHashOverAndTogetherOver", maAV{"pk": maS("k"), "a": maS(big(2049)), "b": maS(big(1500)), "e": maS("e"), "f": maS("f")}},
		{"HashesTogetherOverAndRangeWrongType", maAV{"pk": maS("k"), "a": maS(big(1100)), "b": maS(big(1100)), "c": maS("1"), "e": maS("e"), "f": maS("f")}},
		{"HashesTogetherOverAndRangeOfAnotherIndexEmpty", maAV{"pk": maS("k"), "a": maS(big(1100)), "b": maS(big(1100)), "e": maS(""), "f": maS("f")}},
		{"HashesTogetherAtTheLimit", maAV{"pk": maS("k"), "a": maS(big(1024)), "b": maS(big(1024)), "e": maS("e"), "f": maS("f")}},
		{"RangesTogetherAtTheLimit", maAV{"pk": maS("k"), "a": maS("a"), "b": maS("b"), "e": maS(big(512)), "f": maS(big(512))}},
		{"EachRangeUnderTheLimit", maAV{"pk": maS("k"), "a": maS("a"), "b": maS("b"), "e": maS(big(600)), "f": maS(big(600))}},
		{"FirstRangeOverTheLimit", maAV{"pk": maS("k"), "a": maS("a"), "b": maS("b"), "e": maS(big(1025)), "f": maS("f")}},
		{"SecondRangeOverTheLimit", maAV{"pk": maS("k"), "a": maS("a"), "b": maS("b"), "e": maS("e"), "f": maS(big(1025))}},
		{"RangesTogetherOverTheLimit", maAV{"pk": maS("k"), "a": maS("a"), "b": maS("b"), "e": maS(big(520)), "f": maS(big(520))}},
	}

	for _, tt := range tests {
		t.Run("Put"+tt.name, func(t *testing.T) {
			RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				maCreateOnly(ctx, t, client)

				_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(parityPokemonTable), Item: tt.item})

				return fuzzErrString(err)
			}))
		})
	}

	queries := []struct {
		name, cond string
		values     maAV
	}{
		{"EachRangeOperandUnderTheLimit", "a = :a AND b = :b AND e = :e AND f = :f", maVals(":a", "x", ":b", "y", ":e", big(600), ":f", big(600))},
		{"RangeOperandOverTheLimit", "a = :a AND b = :b AND e = :e", maVals(":a", "x", ":b", "y", ":e", big(1025))},
		{"LaterRangeOperandOverTheLimit", "a = :a AND b = :b AND e = :e AND f = :f", maVals(":a", "x", ":b", "y", ":e", "e", ":f", big(1025))},
		{"RangeOperandsTogetherOverTheLimit", "a = :a AND b = :b AND e = :e AND f = :f", maVals(":a", "x", ":b", "y", ":e", big(520), ":f", big(520))},
		{"HashOperandsTogetherOverTheLimit", "a = :a AND b = :b", maVals(":a", big(1100), ":b", big(1100))},
		{"WrongHashTypeAndBigRange", "a = :a AND b = :b AND e = :e", maVals(":a", 1, ":b", "y", ":e", big(1025))},
	}

	for _, tt := range queries {
		t.Run("Query"+tt.name, func(t *testing.T) {
			RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				maCreateOnly(ctx, t, client)

				return maQuery(ctx, t, client, maStrGSI, tt.cond, tt.values, nil)
			}))
		})
	}
}

// What a write costs the indexes: a change to any key attribute rewrites the entry, and leaving
// the index costs one write.
func TestE2E_MultiAttributeGSI_ConsumedCapacity(t *testing.T) {
	updates := []struct {
		name, expr string
		values     maAV
	}{
		{"SetNonKey", "SET extra = :n", maVals(":n", 7)},
		{"SetSecondRange", "SET d = :n", maVals(":n", 7)},
		{"SetSecondHash", "SET b = :s", maVals(":s", "z")},
		{"RemoveSecondRange", "REMOVE d", nil},
	}

	for _, tt := range updates {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				maSeed(ctx, t, client)

				out, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName: aws.String(parityPokemonTable), Key: maAV{"pk": maS("p1")}, UpdateExpression: aws.String(tt.expr),
					ExpressionAttributeValues: tt.values, ReturnConsumedCapacity: dynamodbtypes.ReturnConsumedCapacityIndexes,
				}, skipClientValidation)
				require.NoError(t, err)

				units := map[string]float64{}
				for name, c := range out.ConsumedCapacity.GlobalSecondaryIndexes {
					units[name] = aws.ToFloat64(c.CapacityUnits)
				}

				return units
			})
		})
	}
}

// An index created by UpdateTable with several attributes in its key indexes the items the table
// holds: the ones with every key attribute, with the wrong type or empty values left out.
func TestE2E_MultiAttributeGSI_UpdateTableBackfill(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()

		ctx := context.Background()

		_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
			TableName: aws.String(parityPokemonTable), KeySchema: maKS("pk:H"), AttributeDefinitions: maDefs("pk"),
			BillingMode: dynamodbtypes.BillingModePayPerRequest,
		})
		require.NoError(t, err)

		for _, it := range maItems {
			maPut(ctx, t, client, it.attrs())
		}

		for _, it := range maSparse {
			maPut(ctx, t, client, it)
		}

		maPut(ctx, t, client, maAV{"pk": maS("e1"), "a": maS("x"), "b": maS(""), "c": maN("1"), "d": maN("1")})

		_, err = client.UpdateTable(ctx, &dynamodb.UpdateTableInput{
			TableName:            aws.String(parityPokemonTable),
			AttributeDefinitions: maDefs("pk a b c:N d:N"),
			GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{
				defCreateIndex(maQueryGSI, maKS("a:H b:H c:R d:R")...),
			},
		}, skipClientValidation)
		require.NoError(t, err)

		parityWaitUntilGSIActive(ctx, t, client, parityPokemonTable, maQueryGSI)

		scan, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable), IndexName: aws.String(maQueryGSI)})
		require.NoError(t, err)

		return []any{
			maPKs(scan.Items),
			maQuery(ctx, t, client, maQueryGSI, "a = :a AND b = :b AND c = :c", maVals(":a", "x", ":b", "y", ":c", 1), nil),
		}
	})
}

// An empty value in the second hash attribute of a start key is an invalid key, worded without
// the "can return at most one row" prefix an empty first hash attribute gets.
func TestE2E_MultiAttributeGSI_StartKeyEmptyHashOnScan(t *testing.T) {
	for _, attr := range []string{"a", "b"} {
		t.Run("Empty"+attr, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				maSeed(ctx, t, client)

				start := maAV{"pk": maS("p1"), "a": maS("x"), "b": maS("y"), "c": maN("1"), "d": maN("1")}
				start[attr] = maS("")

				_, err := client.Scan(ctx, &dynamodb.ScanInput{
					TableName: aws.String(parityPokemonTable), IndexName: aws.String(maQueryGSI), ExclusiveStartKey: start,
				}, skipClientValidation)

				return fuzzErrString(err)
			})
		})
	}
}

// The attributes of a part count together toward its limit: a number by its DynamoDB size, a
// binary by its bytes, and only the attributes the item has. Only a put checks the sum.
func TestE2E_MultiAttributeGSI_AggregateSizeTypes(t *testing.T) {
	big := func(n int) string { return strings.Repeat("v", n) }
	digits := strings.Repeat("9", 37)

	tests := []struct {
		name string
		defs string
		keys string
		item maAV
	}{
		{"NumberInHashFits", "pk a:N b", "a:H b:H", maAV{"pk": maS("k"), "a": maN("123"), "b": maS(big(2045))}},
		{"NumberInHashOver", "pk a:N b", "a:H b:H", maAV{"pk": maS("k"), "a": maN("123"), "b": maS(big(2046))}},
		{"NumberZeroInHashOver", "pk a:N b", "a:H b:H", maAV{"pk": maS("k"), "a": maN("0"), "b": maS(big(2048))}},
		{"NegativeNumberInHashOver", "pk a:N b", "a:H b:H", maAV{"pk": maS("k"), "a": maN("-1"), "b": maS(big(2046))}},
		{"DecimalInHashOver", "pk a:N b", "a:H b:H", maAV{"pk": maS("k"), "a": maN("1.5"), "b": maS(big(2046))}},
		{"LongNumberInHashOver", "pk a:N b", "a:H b:H", maAV{"pk": maS("k"), "a": maN(digits), "b": maS(big(2029))}},
		{"NumberInRangeFits", "pk a c:N d", "a:H c:R d:R", maAV{"pk": maS("k"), "a": maS("a"), "c": maN("123"), "d": maS(big(1021))}},
		{"NumberInRangeOver", "pk a c:N d", "a:H c:R d:R", maAV{"pk": maS("k"), "a": maS("a"), "c": maN("123"), "d": maS(big(1022))}},
		{"BinaryInHashFits", "pk a:B b", "a:H b:H", maAV{"pk": maS("k"), "a": maB(big(1000)), "b": maS(big(1048))}},
		{"BinaryInHashOver", "pk a:B b", "a:H b:H", maAV{"pk": maS("k"), "a": maB(big(1000)), "b": maS(big(1049))}},
		{"BinaryInRangeOver", "pk a c:B d", "a:H c:R d:R", maAV{"pk": maS("k"), "a": maS("a"), "c": maB(big(500)), "d": maS(big(525))}},
		{"SparseHashListsTheAttributesItHas", "pk a b c", "a:H b:H c:H", maAV{"pk": maS("k"), "a": maS(big(1024)), "c": maS(big(1025))}},
		{"SparseRangeListsTheAttributesItHas", "pk a c d e", "a:H c:R d:R e:R", maAV{"pk": maS("k"), "a": maS("a"), "c": maS(big(512)), "e": maS(big(513))}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
					TableName: aws.String(parityPokemonTable), KeySchema: maKS("pk:H"), AttributeDefinitions: maDefs(tt.defs),
					GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{maGSI("by-size", tt.keys)},
					BillingMode:            dynamodbtypes.BillingModePayPerRequest,
				})
				require.NoError(t, err)

				_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(parityPokemonTable), Item: tt.item}, skipClientValidation)

				return fuzzErrString(err)
			})
		})
	}
}

// Only a put checks the attributes of a part together: an UpdateItem or a transaction Update that
// pushes a part over the limit succeeds and the item is in the index, and so is an item over the
// limit when UpdateTable creates the index.
func TestE2E_MultiAttributeGSI_AggregateSizeOnlyChecksPuts(t *testing.T) {
	big := func(n int) string { return strings.Repeat("v", n) }

	create := func(ctx context.Context, t *testing.T, client *dynamodb.Client, withIndex bool) {
		t.Helper()

		in := &dynamodb.CreateTableInput{
			TableName: aws.String(parityPokemonTable), KeySchema: maKS("pk:H"), AttributeDefinitions: maDefs("pk a b"),
			BillingMode: dynamodbtypes.BillingModePayPerRequest,
		}
		if withIndex {
			in.GlobalSecondaryIndexes = []dynamodbtypes.GlobalSecondaryIndex{maGSI("by-ab", "a:H b:H")}
		} else {
			in.AttributeDefinitions = maDefs("pk")
		}

		_, err := client.CreateTable(ctx, in)
		require.NoError(t, err)
	}

	indexed := func(ctx context.Context, t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		scan, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable), IndexName: aws.String("by-ab")})
		require.NoError(t, err)

		return maPKs(scan.Items)
	}

	t.Run("UpdateItem", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			ctx := context.Background()

			create(ctx, t, client, true)
			maPut(ctx, t, client, maAV{"pk": maS("k"), "a": maS(big(1100)), "b": maS("b")})

			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String(parityPokemonTable), Key: maAV{"pk": maS("k")}, UpdateExpression: aws.String("SET b = :b"),
				ExpressionAttributeValues: maVals(":b", big(1100)),
			})

			return []any{fuzzErrString(err), indexed(ctx, t, client)}
		})
	})

	t.Run("TransactUpdate", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			ctx := context.Background()

			create(ctx, t, client, true)
			maPut(ctx, t, client, maAV{"pk": maS("k"), "a": maS(big(1100)), "b": maS("b")})

			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
				{Update: &dynamodbtypes.Update{
					TableName: aws.String(parityPokemonTable), Key: maAV{"pk": maS("k")}, UpdateExpression: aws.String("SET b = :b"),
					ExpressionAttributeValues: maVals(":b", big(1100)),
				}},
			}})

			return []any{nkwTxErr(err), indexed(ctx, t, client)}
		})
	})

	t.Run("Backfill", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			ctx := context.Background()

			create(ctx, t, client, false)
			maPut(ctx, t, client, maAV{"pk": maS("over"), "a": maS(big(1100)), "b": maS(big(1100))})
			maPut(ctx, t, client, maAV{"pk": maS("fits"), "a": maS("a"), "b": maS("b")})

			_, err := client.UpdateTable(ctx, &dynamodb.UpdateTableInput{
				TableName:            aws.String(parityPokemonTable),
				AttributeDefinitions: maDefs("pk a b"),
				GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{
					defCreateIndex("by-ab", maKS("a:H b:H")...),
				},
			}, skipClientValidation)
			require.NoError(t, err)

			parityWaitUntilGSIActive(ctx, t, client, parityPokemonTable, "by-ab")

			got := indexed(ctx, t, client)
			sort.Strings(got)

			return got
		})
	})

	// the puts of a batch and of a transaction are checked as PutItem is
	over := maAV{"pk": maS("over"), "a": maS(big(1100)), "b": maS(big(1100))}
	fits := maAV{"pk": maS("fits"), "a": maS("a"), "b": maS("b")}

	t.Run("BatchWriteItemPut", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			ctx := context.Background()

			create(ctx, t, client, true)

			_, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
				RequestItems: map[string][]dynamodbtypes.WriteRequest{parityPokemonTable: {
					{PutRequest: &dynamodbtypes.PutRequest{Item: fits}},
					{PutRequest: &dynamodbtypes.PutRequest{Item: over}},
				}},
			}, skipClientValidation)

			got := indexed(ctx, t, client)
			sort.Strings(got)

			return []any{fuzzErrString(err), got}
		})
	})

	t.Run("TransactWriteItemsPut", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			ctx := context.Background()

			create(ctx, t, client, true)

			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
				{Put: &dynamodbtypes.Put{TableName: aws.String(parityPokemonTable), Item: fits}},
				{Put: &dynamodbtypes.Put{TableName: aws.String(parityPokemonTable), Item: over}},
			}}, skipClientValidation)

			got := indexed(ctx, t, client)
			sort.Strings(got)

			return []any{nkwTxErr(err), got}
		})
	})
}
