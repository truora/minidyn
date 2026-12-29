package core

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// fakeClock is a clock the test moves by hand.
type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time          { return c.now }
func (c *fakeClock) advance(d time.Duration) { c.now = c.now.Add(d) }

func newTokensWithClock() (*TransactTokens, *fakeClock) {
	clock := &fakeClock{now: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)}
	tokens := &TransactTokens{}
	tokens.SetClock(clock.Now)

	return tokens, clock
}

func str(s string) *string { return &s }

func sItem(s string) *types.Item { return &types.Item{S: &s} }

func putOp(id, v string) TransactWriteOp {
	return TransactWriteOp{
		Kind:  TransactItemPut,
		Table: "tbl",
		Item:  map[string]*types.Item{"id": sItem(id), "v": sItem(v)},
	}
}

// A clock that went forward and came back must not keep a future entry at the head of the queue
// from evicting newer ones, and a live-looking entry past its expiry is not a replay (#384 review).
func TestTransactTokensNonMonotonicClock(t *testing.T) {
	tokens, clock := newTokensWithClock()
	base := clock.now
	fp := FingerprintTransactWrite([]TransactWriteOp{putOp("a", "1")})

	clock.now = base.Add(time.Hour)
	tokens.Remember(str("future"), fp)

	clock.now = base
	tokens.Remember(str("soon"), fp)

	// "soon" expires at base+10m, "future" at base+70m. Past base+10m only "future" is live.
	clock.now = base.Add(ClientRequestTokenWindow + time.Second)

	replay, err := tokens.Check(str("soon"), fp)
	require.NoError(t, err)
	require.False(t, replay, "an expired token is not a replay even behind a future head")

	replay, err = tokens.Check(str("future"), fp)
	require.NoError(t, err)
	require.True(t, replay)
	require.Equal(t, 1, tokens.Len(), "the expired entry was deleted")
}

func TestTransactTokensReleasesTheQueueWhenEverythingExpired(t *testing.T) {
	tokens, clock := newTokensWithClock()
	fp := FingerprintTransactWrite([]TransactWriteOp{putOp("a", "1")})

	for i := 0; i < 10; i++ {
		tokens.Remember(str(fmt.Sprint("tok", i)), fp)
	}

	clock.advance(ClientRequestTokenWindow + time.Second)
	tokens.dropExpired(clock.now)

	require.Equal(t, 0, tokens.Len())
	require.Nil(t, tokens.queue)
	require.Equal(t, 0, tokens.head)
}

func TestTransactTokensReplayAndMismatch(t *testing.T) {
	tokens, _ := newTokensWithClock()
	fp := FingerprintTransactWrite([]TransactWriteOp{putOp("a", "1")})

	replay, err := tokens.Check(str("tok"), fp)
	require.NoError(t, err)
	require.False(t, replay, "an unknown token is a first call")

	tokens.Remember(str("tok"), fp)

	replay, err = tokens.Check(str("tok"), fp)
	require.NoError(t, err)
	require.True(t, replay, "the same parameters replay the first call")

	other := FingerprintTransactWrite([]TransactWriteOp{putOp("a", "2")})
	_, err = tokens.Check(str("tok"), other)
	requireIdempotentMismatch(t, err)

	_, err = tokens.Check(str("tok2"), other)
	require.NoError(t, err, "tokens are case and value sensitive")
}

func requireIdempotentMismatch(t *testing.T, err error) {
	t.Helper()

	require.Error(t, err)

	verr, ok := errors.AsType[types.Error](err)
	require.True(t, ok)
	require.Equal(t, "IdempotentParameterMismatchException", verr.Code())
	// real DynamoDB's text (#470); only minidyn's detail follows the separator
	require.Equal(t, "Specified idempotent token was used with different request parameters within the idempotency window",
		CancellationReasonMessage(err))
}

// ReturnConsumedCapacity is a parameter the token is bound to (#470). "" is not compared: it is
// what a call with a value outside the enum passes, which fails for that instead.
func TestTransactTokensCompareReturnConsumedCapacity(t *testing.T) {
	tokens, _ := newTokensWithClock()
	fp := FingerprintTransactWrite([]TransactWriteOp{putOp("a", "1")})

	tokens.RememberCall(str("tok"), fp, "NONE")

	replay, err := tokens.CheckCall(str("tok"), fp, "NONE")
	require.NoError(t, err)
	require.True(t, replay)

	_, err = tokens.CheckCall(str("tok"), fp, "TOTAL")
	requireIdempotentMismatch(t, err)

	replay, err = tokens.CheckCall(str("tok"), fp, "")
	require.NoError(t, err)
	require.True(t, replay)

	tokens.Remember(str("no mode"), fp)

	replay, err = tokens.CheckCall(str("no mode"), fp, "TOTAL")
	require.NoError(t, err)
	require.True(t, replay, "a call remembered without its mode replays under any")
}

func TestTransactTokensNilTokenIsNoToken(t *testing.T) {
	tokens, _ := newTokensWithClock()
	fp := FingerprintTransactWrite([]TransactWriteOp{putOp("a", "1")})

	replay, err := tokens.Check(nil, fp)
	require.NoError(t, err)
	require.False(t, replay)

	tokens.Remember(nil, fp)
	require.Zero(t, tokens.Len())

	replay, err = tokens.Check(nil, fp)
	require.NoError(t, err)
	require.False(t, replay)
}

func TestTransactTokensWindowIsTenMinutes(t *testing.T) {
	tokens, clock := newTokensWithClock()
	fp := FingerprintTransactWrite([]TransactWriteOp{putOp("a", "1")})
	other := FingerprintTransactWrite([]TransactWriteOp{putOp("a", "2")})

	tokens.Remember(str("tok"), fp)

	clock.advance(ClientRequestTokenWindow - time.Nanosecond)

	replay, err := tokens.Check(str("tok"), fp)
	require.NoError(t, err)
	require.True(t, replay, "still valid just before ten minutes")

	clock.advance(time.Nanosecond)

	replay, err = tokens.Check(str("tok"), other)
	require.NoError(t, err, "an expired token accepts different parameters")
	require.False(t, replay)

	replay, err = tokens.Check(str("tok"), fp)
	require.NoError(t, err)
	require.False(t, replay, "an expired token is a first call again")
}

func TestTransactTokensRememberAfterExpiryStartsANewWindow(t *testing.T) {
	tokens, clock := newTokensWithClock()
	fp := FingerprintTransactWrite([]TransactWriteOp{putOp("a", "1")})
	other := FingerprintTransactWrite([]TransactWriteOp{putOp("a", "2")})

	tokens.Remember(str("tok"), fp)
	clock.advance(ClientRequestTokenWindow)
	tokens.Remember(str("tok"), other)

	clock.advance(ClientRequestTokenWindow - time.Second)

	replay, err := tokens.Check(str("tok"), other)
	require.NoError(t, err)
	require.True(t, replay, "the new call's window is measured from the new call")
}

func TestTransactTokensDropExpiredEntries(t *testing.T) {
	tokens, clock := newTokensWithClock()
	fp := FingerprintTransactWrite([]TransactWriteOp{putOp("a", "1")})

	for i := 0; i < 1000; i++ {
		tokens.Remember(str(fmt.Sprintf("tok-%d", i)), fp)
		clock.advance(time.Second)
	}

	// Only the tokens of the last ten minutes can still be live, whatever the number of calls.
	require.LessOrEqual(t, tokens.Len(), int(ClientRequestTokenWindow/time.Second)+1)

	clock.advance(ClientRequestTokenWindow)
	tokens.Remember(str("last"), fp)
	require.Equal(t, 1, tokens.Len(), "a call drops every expired token")
}

func TestTransactTokensReset(t *testing.T) {
	tokens, _ := newTokensWithClock()
	fp := FingerprintTransactWrite([]TransactWriteOp{putOp("a", "1")})
	tokens.Remember(str("tok"), fp)

	tokens.Reset()

	require.Zero(t, tokens.Len())

	replay, err := tokens.Check(str("tok"), FingerprintTransactWrite([]TransactWriteOp{putOp("a", "2")}))
	require.NoError(t, err)
	require.False(t, replay)
}

func TestTransactTokensZeroValueUsesTheWallClock(t *testing.T) {
	var tokens TransactTokens

	fp := FingerprintTransactWrite([]TransactWriteOp{putOp("a", "1")})
	tokens.Remember(str("tok"), fp)

	replay, err := tokens.Check(str("tok"), fp)
	require.NoError(t, err)
	require.True(t, replay)

	tokens.SetClock(nil)
	require.Equal(t, 1, tokens.Len())
}

func TestFingerprintTransactWrite(t *testing.T) {
	base := []TransactWriteOp{{
		Kind:                TransactItemUpdate,
		Table:               "tbl",
		Item:                map[string]*types.Item{"id": sItem("a")},
		UpdateExpression:    str("SET v = :v"),
		ConditionExpression: str("attribute_exists(id)"),
		Names:               map[string]string{"#a": "id"},
		Values:              map[string]*types.Item{":v": {N: str("1")}},
	}}

	same := []TransactWriteOp{{
		Kind:                TransactItemUpdate,
		Table:               "tbl",
		Item:                map[string]*types.Item{"id": sItem("a")},
		UpdateExpression:    str("SET v = :v"),
		ConditionExpression: str("attribute_exists(id)"),
		Names:               map[string]string{"#a": "id"},
		Values:              map[string]*types.Item{":v": {N: str("1")}},
	}}

	require.Equal(t, FingerprintTransactWrite(base), FingerprintTransactWrite(same))

	mutate := func(f func(op *TransactWriteOp)) []TransactWriteOp {
		ops := []TransactWriteOp{base[0]}
		ops[0].Item = map[string]*types.Item{"id": sItem("a")}
		ops[0].Names = map[string]string{"#a": "id"}
		ops[0].Values = map[string]*types.Item{":v": {N: str("1")}}
		f(&ops[0])

		return ops
	}

	different := map[string][]TransactWriteOp{
		"kind":                          mutate(func(op *TransactWriteOp) { op.Kind = TransactItemDelete }),
		"table":                         mutate(func(op *TransactWriteOp) { op.Table = "other" }),
		"key value":                     mutate(func(op *TransactWriteOp) { op.Item["id"] = sItem("b") }),
		"key type":                      mutate(func(op *TransactWriteOp) { op.Item["id"] = &types.Item{N: str("1")} }),
		"extra attribute":               mutate(func(op *TransactWriteOp) { op.Item["x"] = sItem("1") }),
		"update text":                   mutate(func(op *TransactWriteOp) { op.UpdateExpression = str("SET  v = :v") }),
		"update absent":                 mutate(func(op *TransactWriteOp) { op.UpdateExpression = nil }),
		"update empty":                  mutate(func(op *TransactWriteOp) { op.UpdateExpression = str("") }),
		"condition":                     mutate(func(op *TransactWriteOp) { op.ConditionExpression = str("attribute_not_exists(id)") }),
		"condition absent":              mutate(func(op *TransactWriteOp) { op.ConditionExpression = nil }),
		"name target":                   mutate(func(op *TransactWriteOp) { op.Names["#a"] = "other" }),
		"name added":                    mutate(func(op *TransactWriteOp) { op.Names["#b"] = "id" }),
		"value":                         mutate(func(op *TransactWriteOp) { op.Values[":v"] = &types.Item{N: str("2")} }),
		"number text, as Local":         mutate(func(op *TransactWriteOp) { op.Values[":v"] = &types.Item{N: str("1.0")} }),
		"return values on failure":      mutate(func(op *TransactWriteOp) { op.ReturnValuesOnConditionCheckFailure = "ALL_OLD" }),
		"return values NONE vs omitted": mutate(func(op *TransactWriteOp) { op.ReturnValuesOnConditionCheckFailure = "NONE" }),
	}

	want := FingerprintTransactWrite(base)

	for name, ops := range different {
		t.Run(name, func(t *testing.T) {
			require.NotEqual(t, want, FingerprintTransactWrite(ops))
		})
	}
}

func TestFingerprintTransactWriteOrderAndShape(t *testing.T) {
	a, b := putOp("a", "1"), putOp("b", "1")

	require.NotEqual(t,
		FingerprintTransactWrite([]TransactWriteOp{a, b}),
		FingerprintTransactWrite([]TransactWriteOp{b, a}),
		"the order of the items is part of the request (Local: IdempotentParameterMismatchException)")
	require.NotEqual(t,
		FingerprintTransactWrite([]TransactWriteOp{a}),
		FingerprintTransactWrite([]TransactWriteOp{a, a}))
	require.NotEqual(t,
		FingerprintTransactWrite(nil),
		FingerprintTransactWrite([]TransactWriteOp{{}}))
}

func TestFingerprintTransactWriteItemMapOrderDoesNotMatter(t *testing.T) {
	first := TransactWriteOp{Table: "tbl", Item: map[string]*types.Item{"id": sItem("a"), "a": {N: str("1")}, "b": sItem("x")}}

	for i := 0; i < 20; i++ {
		again := TransactWriteOp{Table: "tbl", Item: map[string]*types.Item{"b": sItem("x"), "a": {N: str("1")}, "id": sItem("a")}}

		require.Equal(t, FingerprintTransactWrite([]TransactWriteOp{first}), FingerprintTransactWrite([]TransactWriteOp{again}))
	}
}

func TestFingerprintItemValues(t *testing.T) {
	tru, fals := true, false

	items := map[string]*types.Item{
		"s":        sItem("1"),
		"n":        {N: str("1")},
		"b":        {B: []byte("1")},
		"bool":     {BOOL: &tru},
		"bool f":   {BOOL: &fals},
		"null":     {NULL: &tru},
		"ss":       {SS: []*string{str("a"), str("b")}},
		"ss swap":  {SS: []*string{str("b"), str("a")}},
		"ns":       {NS: []*string{str("1"), str("2")}},
		"bs":       {BS: [][]byte{[]byte("a"), []byte("b")}},
		"l":        {L: []*types.Item{sItem("a"), sItem("b")}},
		"l swap":   {L: []*types.Item{sItem("b"), sItem("a")}},
		"m":        {M: map[string]*types.Item{"k": sItem("a")}},
		"m key":    {M: map[string]*types.Item{"j": sItem("a")}},
		"empty s":  sItem(""),
		"empty ss": {SS: []*string{str("")}},
		"nested":   {L: []*types.Item{{L: []*types.Item{sItem("a")}}}},
		"flat":     {L: []*types.Item{sItem("a")}},
		"nil":      nil,
		"empty":    {},

		"empty l":       {L: []*types.Item{}},
		"empty m":       {M: map[string]*types.Item{}},
		"empty b":       {B: []byte{}},
		"empty set ss":  {SS: []*string{}},
		"empty set ns":  {NS: []*string{}},
		"empty set bs":  {BS: [][]byte{}},
		"bs nil elem":   {BS: [][]byte{nil}},
		"bs empty elem": {BS: [][]byte{{}}},
	}

	seen := map[Fingerprint]string{}

	for name, item := range items {
		fp := FingerprintTransactWrite([]TransactWriteOp{{Item: map[string]*types.Item{"x": item}}})

		if prev, dup := seen[fp]; dup {
			t.Errorf("%q and %q have the same fingerprint", name, prev)
		}

		seen[fp] = name
	}
}

// The items of a transaction are part of the request: an empty item, or several operations in one
// item, are not the same request as the operations alone (#384 review).
func TestFingerprintTransactWriteItemsKeepsItemBoundaries(t *testing.T) {
	put1, del2 := putOp("1", "x"), TransactWriteOp{Kind: TransactItemDelete, Table: "tbl", Item: map[string]*types.Item{"id": sItem("2")}}

	require.NotEqual(t,
		FingerprintTransactWriteItems([][]TransactWriteOp{{put1}}),
		FingerprintTransactWriteItems([][]TransactWriteOp{{put1}, {}}),
		"an empty item is an item")
	require.NotEqual(t,
		FingerprintTransactWriteItems([][]TransactWriteOp{{put1}, {del2}}),
		FingerprintTransactWriteItems([][]TransactWriteOp{{put1, del2}}),
		"two items are not one item with two operations")
	require.Equal(t,
		FingerprintTransactWriteItems([][]TransactWriteOp{{put1}, {del2}}),
		FingerprintTransactWrite([]TransactWriteOp{put1, del2}))
}

func TestFingerprintTransactWriteDelimitsFields(t *testing.T) {
	// "ab"+"c" and "a"+"bc" must not collide.
	require.NotEqual(t,
		FingerprintTransactWrite([]TransactWriteOp{{Table: "ab", ConditionExpression: str("c")}}),
		FingerprintTransactWrite([]TransactWriteOp{{Table: "a", ConditionExpression: str("bc")}}))
}

// The Index of an operation says which item of the request set it, which the grouping of the items
// records already: it is not hashed.
func TestFingerprintTransactWriteIgnoresTheIndex(t *testing.T) {
	op := func(index int) TransactWriteOp {
		return TransactWriteOp{Index: index, Kind: TransactItemPut, Table: "t", Item: map[string]*types.Item{"id": sItem("1")}}
	}

	require.Equal(t,
		FingerprintTransactWriteItems([][]TransactWriteOp{{op(0)}}),
		FingerprintTransactWriteItems([][]TransactWriteOp{{op(3)}}))
}

// An empty values map and a nil one hash the same: the front ends may map one for the other.
func TestFingerprintTransactWriteTreatsEmptyAndNilMapsAlike(t *testing.T) {
	op := func(item, values map[string]*types.Item) TransactWriteOp {
		return TransactWriteOp{Kind: TransactItemPut, Table: "t", Item: item, Values: values}
	}
	one := "1"
	key := map[string]*types.Item{"id": {S: &one}}

	require.Equal(t,
		FingerprintTransactWriteItems([][]TransactWriteOp{{op(key, nil)}}),
		FingerprintTransactWriteItems([][]TransactWriteOp{{op(key, map[string]*types.Item{})}}))
	require.Equal(t,
		FingerprintTransactWriteItems([][]TransactWriteOp{{op(nil, nil)}}),
		FingerprintTransactWriteItems([][]TransactWriteOp{{op(map[string]*types.Item{}, nil)}}))
}
