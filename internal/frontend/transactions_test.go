package frontend

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/capacity"
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// These tests are the ones the transactions of server and aws-v2/client had, moved to the engine they
// now run in: what each asserts of a message, of the order of the checks, of the cancellation reasons
// and their items, of the token and its window, of the capacity, of the rollback and of the order of
// #450 is asserted here, over the ops a front end maps once.

const (
	nullMessage      = "Value null at 'transactItems' failed to satisfy constraint: Member must not be null"
	emptyMessage     = "Value [] at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
	tooManyMessage   = "Member must have length less than or equal to 100"
	noOpMessage      = "Invalid Request: TransactWriteRequest should contain Delete or Put or Update request"
	twoOpsMessage    = "TransactItems can only contain one of Check, Put, Update or Delete"
	badNumberMessage = "The parameter cannot be converted to a numeric value: abc"
	missingTableText = "Cannot do operations on a non-existent table"
	requiredMember   = "conditionCheck.conditionExpression' failed to satisfy constraint: Member must not be null"
	lengthLimitText  = "1 validation error detected: Value at 'ClientRequestToken' failed to satisfy constraint: Member must have length less than or equal to 36"
	duplicateText    = "Transaction request cannot include multiple operations on one item"
	arnOfNoSuch      = "arn:aws:dynamodb:us-east-1:000000000000:table/nosuch"
	arnOfPokemons    = "arn:aws:dynamodb:us-east-1:000000000000:table/pokemons"
	notThere         = "attribute_not_exists(id)"
	there            = "attribute_exists(id)"
)

func errorsAs[T error](err error) (T, bool) { return errors.AsType[T](err) }

func tput(index int, table, id string) core.TransactWriteOp {
	return core.TransactWriteOp{Index: index, Kind: core.TransactItemPut, Table: table, Item: idKey(id)}
}

func tdelete(index int, table, id string) core.TransactWriteOp {
	return core.TransactWriteOp{Index: index, Kind: core.TransactItemDelete, Table: table, Item: idKey(id)}
}

func tcheck(index int, table, id, condition string) core.TransactWriteOp {
	return core.TransactWriteOp{Index: index, Kind: core.TransactItemConditionCheck, Table: table, Item: idKey(id), ConditionExpression: &condition}
}

func tupdate(index int, id, condition string) core.TransactWriteOp {
	op := core.TransactWriteOp{
		Index: index, Kind: core.TransactItemUpdate, Table: "pokemons", Item: idKey(id),
		UpdateExpression: new("SET x = :v"), Values: map[string]*types.Item{":v": str("v")},
	}

	if condition != "" {
		op.ConditionExpression = &condition
	}

	return op
}

// written is what a TransactWriteItems answered, and how many times it called load.
type written struct {
	consumed []*capacity.Consumed
	loads    int
	err      error
}

// write runs ops as a request of len(ops) items, on a copy of them: the engine names the tables of the
// operations in place. mut changes the request.
func write(e *Engine, ops []core.TransactWriteOp, mut func(*TransactWrite)) written {
	var out written

	req := &TransactWrite{Items: len(ops)}
	if mut != nil {
		mut(req)
	}

	out.consumed, out.err = e.TransactWriteItems(req, func() []core.TransactWriteOp {
		out.loads++

		return slices.Clone(ops)
	})

	return out
}

func withToken(token string) func(*TransactWrite) {
	return func(req *TransactWrite) { req.Token = &token }
}

func withMode(mode string) func(*TransactWrite) {
	return func(req *TransactWrite) { req.ReturnConsumedCapacity = mode }
}

// stored says whether the item is there. It clears the emulated failures of the global scope and of the
// pokemons table first, which a GetItem would fail with.
func stored(t *testing.T, e *Engine, table, id string) bool {
	t.Helper()

	e.SetFailure(nil)
	e.SetTableFailure("pokemons", "", nil)

	out, err := get(e, table, idKey(id), nil)
	require.NoError(t, err)

	return len(out.Item) > 0
}

func requireCanceled(t *testing.T, err error, codes []string, messages []string) *ddbtypes.TransactionCanceledException {
	t.Helper()

	canceled, ok := errorsAs[*ddbtypes.TransactionCanceledException](err)
	require.True(t, ok, "%T is a TransactionCanceledException: %v", err, err)
	require.Len(t, canceled.CancellationReasons, len(codes))

	for i, code := range codes {
		require.Equal(t, code, aws.ToString(canceled.CancellationReasons[i].Code), i)
		require.Equal(t, messages[i], aws.ToString(canceled.CancellationReasons[i].Message), i)
	}

	return canceled
}

func requireIdempotentMismatch(t *testing.T, err error) {
	t.Helper()

	mismatch, ok := errorsAs[*ddbtypes.IdempotentParameterMismatchException](err)
	require.True(t, ok, "%T is an IdempotentParameterMismatchException: %v", err, err)
	// real DynamoDB's text (#470); DynamoDB Local's is empty (e2e/README.md)
	require.Equal(t, "Specified idempotent token was used with different request parameters within the idempotency window", core.CancellationReasonMessage(&types.ConditionalCheckFailedException{MessageText: aws.ToString(mismatch.Message)}))
}

// tokenEngine is an engine with the table pokemons and a clock the test moves.
func tokenEngine(t *testing.T) (*Engine, *fixedClock) {
	t.Helper()

	e := pokemonsEngine(t)
	clock := &fixedClock{now: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)}
	e.SetClientRequestTokenClock(clock.Now)

	return e, clock
}

// failureScopes arm an emulated failure for every call or for the pokemons table only.
var failureScopes = map[string]struct {
	arm   func(e *Engine)
	clear func(e *Engine)
}{
	"Global": {func(e *Engine) { e.SetFailure(errEmulated) }, func(e *Engine) { e.SetFailure(nil) }},
	"Table":  {func(e *Engine) { e.SetTableFailure("pokemons", "", errEmulated) }, func(e *Engine) { e.SetTableFailure("pokemons", "", nil) }},
}

// The item count and the token come first, in Local's words, before the emulated failure, the mode and
// the items, and none of them needs the request mapped.
func TestTransactWriteChecksTheCountAndTheTokenBeforeMappingAnything(t *testing.T) {
	many := func(n int) []core.TransactWriteOp {
		ops := make([]core.TransactWriteOp, n)
		for i := range ops {
			ops[i] = tput(i, "pokemons", strconv.Itoa(i))
		}

		return ops
	}
	long := strings.Repeat("x", 37)
	emoji := strings.Repeat("\U0001F600", 19)

	tests := []struct {
		name string
		req  TransactWrite
		want string
	}{
		{"Null", TransactWrite{ItemsNull: true}, nullMessage},
		{"Empty", TransactWrite{}, emptyMessage},
		{"HundredAndOne", TransactWrite{Items: 101}, tooManyMessage},
		{"TooManyBeatsInvalidMode", TransactWrite{Items: 101, ReturnConsumedCapacity: "FOO"}, tooManyMessage},
		{"EmptyBeatsToken", TransactWrite{Token: &long}, emptyMessage},
		{"TooManyBeatsToken", TransactWrite{Items: 101, Token: &long}, tooManyMessage},
		{"TokenOverLimit", TransactWrite{Items: 1, Token: &long}, lengthLimitText + " | value: " + long},
		{"TokenEmoji", TransactWrite{Items: 1, Token: &emoji}, lengthLimitText + " | value: " + emoji},
		{"TokenEmpty", TransactWrite{Items: 1, Token: new("")}, "1 validation error detected: Value at 'ClientRequestToken' failed to satisfy constraint: Member must have length greater than or equal to 1"},
		{"TokenBeforeMode", TransactWrite{Items: 1, Token: new(""), ReturnConsumedCapacity: "FOO"}, "1 validation error detected: Value at 'ClientRequestToken'"},
	}

	for _, tt := range tests {
		for scope, armed := range failureScopes {
			t.Run(tt.name+" "+scope, func(t *testing.T) {
				e := pokemonsEngine(t)
				armed.arm(e)

				loads := 0
				_, err := e.TransactWriteItems(&tt.req, func() []core.TransactWriteOp {
					loads++

					return many(1)
				})

				requireError(t, err, "ValidationException", tt.want)
				require.Zero(t, loads, "the request is not mapped for a check that needs none")
			})
		}
	}

	for name, token := range map[string]string{"AtLimit": strings.Repeat("x", 36), "AccentsAtLimit": strings.Repeat("é", 36), "OneCharacter": "x"} {
		t.Run(name+" is accepted", func(t *testing.T) {
			e := pokemonsEngine(t)

			require.NoError(t, write(e, many(1), withToken(token)).err)
		})
	}

	t.Run("HundredItemsAreAccepted", func(t *testing.T) {
		e := pokemonsEngine(t)

		require.NoError(t, write(e, many(100), nil).err)
	})
}

// An emulated failure comes right after the count and the token: a global one needs no mapping, one armed
// for a table needs the tables of the operations, any of them, an ARN included, and not the ones with no name.
func TestTransactWriteEmulatedFailure(t *testing.T) {
	// Two operations on item 0 are invalid in shape, whatever they hold.
	shape := []core.TransactWriteOp{tput(0, "pokemons", "1"), tdelete(0, "pokemons", "1")}

	t.Run("the shape is rejected when no failure is armed", func(t *testing.T) {
		e := pokemonsEngine(t)

		requireError(t, write(e, shape, nil).err, "ValidationException", twoOpsMessage)
	})

	for scope, armed := range failureScopes {
		t.Run(scope+" beats the shape, the mode and the numbers", func(t *testing.T) {
			e := pokemonsEngine(t)

			bad := tput(0, "pokemons", "1")
			bad.Item["n"] = &types.Item{N: new("abc")}

			for _, ops := range [][]core.TransactWriteOp{shape, {bad}} {
				armed.arm(e)

				require.ErrorIs(t, write(e, ops, withMode("FOO")).err, errEmulated)
				require.False(t, stored(t, e, "pokemons", "1"))
			}
		})
	}

	t.Run("a global failure maps nothing", func(t *testing.T) {
		e := pokemonsEngine(t)
		e.SetFailure(errEmulated)

		out := write(e, shape, nil)

		require.ErrorIs(t, out.err, errEmulated)
		require.Zero(t, out.loads)
	})

	t.Run("a table failure is the one of any operation of any item", func(t *testing.T) {
		// Both tables exist, so the failure, not a missing table, is what the later item decides.
		tests := map[string][]core.TransactWriteOp{
			"the first item":     {tput(0, "pokemons", "1"), tput(1, "others", "1")},
			"a later item":       {tput(0, "others", "1"), tput(1, "pokemons", "1")},
			"an ARN":             {tput(0, arnOfPokemons, "1")},
			"a second operation": {tput(0, "others", "1"), tdelete(0, "pokemons", "1")},
			"a check":            {tcheck(0, "pokemons", "1", there)},
			"a missing table":    {tput(0, "nosuch", "1"), tput(1, "pokemons", "1")},
		}

		for name, ops := range tests {
			t.Run(name, func(t *testing.T) {
				e := pokemonsEngine(t)
				_, err := e.CreateTable(createRequest("others"))
				require.NoError(t, err)

				e.SetTableFailure("pokemons", "", errEmulated)

				require.ErrorIs(t, write(e, ops, nil).err, errEmulated)
				require.False(t, stored(t, e, "pokemons", "1"))
			})
		}
	})

	t.Run("a table failure of another table is not the answer", func(t *testing.T) {
		e := pokemonsEngine(t)
		e.SetTableFailure("others", "", errEmulated)

		out := write(e, []core.TransactWriteOp{tput(0, "pokemons", "1")}, nil)

		require.NoError(t, out.err)
		require.Equal(t, 1, out.loads, "the request is mapped once")
	})

	t.Run("an operation with no table name is skipped", func(t *testing.T) {
		e := pokemonsEngine(t)
		e.SetTableFailure("", "", errEmulated)

		require.ErrorContains(t, write(e, []core.TransactWriteOp{tput(0, "", "1")}, nil).err, "Invalid table/index name")
	})

	t.Run("a failure of the table of a later item beats the missing table before it", func(t *testing.T) {
		e := pokemonsEngine(t)
		ops := []core.TransactWriteOp{tput(0, "missing", "1"), tput(1, "later", "2")}

		require.ErrorContains(t, write(e, ops, nil).err, missingTableText, "without the failure, the missing table answers")

		e.SetTableFailure("later", "", errEmulated)
		require.ErrorIs(t, write(e, ops, nil).err, errEmulated)
	})

	t.Run("load runs once", func(t *testing.T) {
		e := pokemonsEngine(t)
		e.SetTableFailure("others", "", errEmulated)

		out := write(e, []core.TransactWriteOp{tput(0, "others", "1")}, nil)

		require.ErrorIs(t, out.err, errEmulated)
		require.Equal(t, 1, out.loads)
	})
}

// The request is checked item by item, in request order (#291): that each sets exactly one operation,
// and its numbers, before any table is read. The texts are DynamoDB Local's.
func TestTransactWriteShape(t *testing.T) {
	both := []core.TransactWriteOp{tput(0, "pokemons", "1"), tdelete(0, "pokemons", "1")}
	badNumber := tput(0, "pokemons", "2")
	badNumber.Item["n"] = &types.Item{N: new("abc")}

	type request struct {
		items int
		ops   []core.TransactWriteOp
	}

	tests := []struct {
		name string
		req  request
		want string
	}{
		{"NoOperation", request{1, nil}, noOpMessage},
		{"TwoOperations", request{1, both}, twoOpsMessage},
		{"PutAndConditionCheck", request{1, []core.TransactWriteOp{tput(0, "pokemons", "1"), tcheck(0, "pokemons", "1", there)}}, twoOpsMessage},
		{"ValidThenNoOperation", request{2, []core.TransactWriteOp{tput(0, "pokemons", "1")}}, noOpMessage},
		{"NoOperationBeatsMissingTable", request{2, []core.TransactWriteOp{tput(0, "missing", "1")}}, noOpMessage},
		{"TwoOperationsBeatsMissingTable", request{1, []core.TransactWriteOp{tput(0, "missing", "1"), tdelete(0, "pokemons", "1")}}, twoOpsMessage},
		{"NoOperationBeatsDuplicate", request{3, []core.TransactWriteOp{tput(0, "pokemons", "1"), tput(1, "pokemons", "1")}}, noOpMessage},
		{"NoOperationBeatsInvalidKey", request{2, []core.TransactWriteOp{{Index: 0, Kind: core.TransactItemPut, Table: "pokemons", Item: map[string]*types.Item{}}}}, noOpMessage},
		// Items are checked in order: an invalid number in an item comes before the shape of a later
		// one, and the shape of an item before the numbers of a later one.
		{"NumberBeforeNoOperation", request{2, []core.TransactWriteOp{badNumber}}, badNumberMessage},
		{"NoOperationBeforeNumber", request{2, []core.TransactWriteOp{{Index: 1, Kind: core.TransactItemPut, Table: "pokemons", Item: badNumber.Item}}}, noOpMessage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := pokemonsEngine(t)

			req := &TransactWrite{Items: tt.req.items}
			_, err := e.TransactWriteItems(req, func() []core.TransactWriteOp { return tt.req.ops })

			requireError(t, err, "ValidationException", tt.want)
			// A rejected request applies nothing.
			require.False(t, stored(t, e, "pokemons", "1"))
		})
	}
}

// ReturnConsumedCapacity outside INDEXES, TOTAL and NONE is reported ahead of the items (#463), and
// nothing is written; a replay is rejected by it too.
func TestTransactWriteInvalidModeComesFirst(t *testing.T) {
	t.Run("a transaction that would apply writes nothing", func(t *testing.T) {
		e := pokemonsEngine(t)

		requireError(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "1")}, withMode("FOO")).err, "ValidationException", "returnConsumedCapacity")
		require.False(t, stored(t, e, "pokemons", "1"))
	})

	t.Run("before a later missing table", func(t *testing.T) {
		e := pokemonsEngine(t)

		requireError(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "1"), tput(1, "later", "2")}, withMode("FOO")).err,
			"ValidationException", "returnConsumedCapacity")
	})

	t.Run("before a condition that fails", func(t *testing.T) {
		e := pokemonsEngine(t)

		requireError(t, write(e, []core.TransactWriteOp{tcheck(0, "pokemons", "9", there)}, withMode("FOO")).err,
			"ValidationException", "returnConsumedCapacity")
	})

	t.Run("after a table name that is not valid", func(t *testing.T) {
		e := pokemonsEngine(t)

		requireError(t, write(e, []core.TransactWriteOp{tput(0, "ab", "1")}, withMode("FOO")).err, "ValidationException", "Invalid table/index name")
	})

	t.Run("after a table ARN that is refused, at the path of its item", func(t *testing.T) {
		ops := func() []core.TransactWriteOp {
			return []core.TransactWriteOp{tput(0, "pokemons", "1"), tput(1, "arn:aws:dynamodb:us-east-1::table/pokemons", "2")}
		}

		for _, mode := range []string{"", "FOO"} {
			requireError(t, write(pokemonsEngine(t), ops(), withMode(mode)).err, "ValidationException", "'transactItems.2.member.put.tableName'")
		}
	})

	t.Run("a replay is rejected by it", func(t *testing.T) {
		e, _ := tokenEngine(t)
		ops := []core.TransactWriteOp{tput(0, "pokemons", "1")}

		require.NoError(t, write(e, ops, withToken("tok")).err)
		requireError(t, write(e, ops, func(req *TransactWrite) { withToken("tok")(req); withMode("FOO")(req) }).err, "ValidationException", "returnConsumedCapacity")
	})

	t.Run("its token is not kept", func(t *testing.T) {
		e, _ := tokenEngine(t)
		ops := []core.TransactWriteOp{tput(0, "pokemons", "1")}

		bad := func(req *TransactWrite) { withToken("tok")(req); withMode("FOO")(req) }
		good := func(req *TransactWrite) { withToken("tok")(req); withMode("TOTAL")(req) }

		requireError(t, write(e, ops, bad).err, "ValidationException", "returnConsumedCapacity")
		require.False(t, stored(t, e, "pokemons", "1"))

		out := write(e, ops, good)
		require.NoError(t, out.err)
		require.Len(t, out.consumed, 1)
		require.True(t, stored(t, e, "pokemons", "1"))
	})

	t.Run("with a mode that bills, a missing table later is the answer and nothing panics", func(t *testing.T) {
		e := pokemonsEngine(t)

		require.NotPanics(t, func() {
			require.ErrorContains(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "1"), tput(1, "later", "2")}, withMode("TOTAL")).err, missingTableText)
		})
		require.False(t, stored(t, e, "pokemons", "1"))
	})
}

// A token that is repeated with the same parameters returns success and does not apply the writes again
// (#345). With other parameters it is rejected, before the items are looked at.
func TestTransactWriteTokenReplaysAndRejectsOtherParameters(t *testing.T) {
	e, _ := tokenEngine(t)
	first := []core.TransactWriteOp{tput(0, "pokemons", "1")}

	require.NoError(t, write(e, first, withToken("tok")).err)

	_, err := del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("1")})
	require.NoError(t, err)

	require.NoError(t, write(e, first, withToken("tok")).err)
	require.False(t, stored(t, e, "pokemons", "1"), "the repeat must not write the item again")

	badItem := core.TransactWriteOp{Index: 0, Kind: core.TransactItemPut, Table: "pokemons", Item: map[string]*types.Item{}}
	rvNone := tput(0, "pokemons", "1")
	rvNone.ReturnValuesOnConditionCheckFailure = "NONE"

	for name, ops := range map[string][]core.TransactWriteOp{
		"OtherItem":              {tput(0, "pokemons", "2")},
		"MoreItems":              {tput(0, "pokemons", "1"), tput(1, "pokemons", "3")},
		"BeforeTheChecksOfItems": {badItem},
		"BeforeTheMissingTable":  {tput(0, "missing", "1")},
		"ReturnValuesIsCompared": {rvNone},
		"TheValuesAreCompared":   {func() core.TransactWriteOp { op := tput(0, "pokemons", "1"); op.Item["n"] = str("1"); return op }()},
		"TheConditionIsCompared": {func() core.TransactWriteOp {
			op := tput(0, "pokemons", "1")
			op.ConditionExpression = new(notThere)
			return op
		}()},
		"TheNamesAreCompared": {func() core.TransactWriteOp {
			op := tput(0, "pokemons", "1")
			op.Names = map[string]string{"#a": "a"}
			return op
		}()},
		"TheKindIsCompared":         {tdelete(0, "pokemons", "1")},
		"TheUpdateExpressionIsSeen": {tupdate(0, "1", "")},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := e.TransactWriteItems(&TransactWrite{Items: len(ops), Token: new("tok")}, func() []core.TransactWriteOp { return slices.Clone(ops) })

			requireIdempotentMismatch(t, err)
			require.False(t, stored(t, e, "pokemons", "2") || stored(t, e, "pokemons", "3"))
		})
	}

	// An item with no operation (two items, only item 0 loaded) is rejected in the walk of the items,
	// before the token is looked up, so it is not a mismatch of the used token.
	t.Run("an item with no operation is rejected before the token lookup", func(t *testing.T) {
		_, err := e.TransactWriteItems(&TransactWrite{Items: 2, Token: new("tok")}, func() []core.TransactWriteOp { return slices.Clone(first) })

		requireError(t, err, "ValidationException", noOpMessage)
	})

	t.Run("OtherTokenIsFree", func(t *testing.T) {
		require.NoError(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "2")}, withToken("tok-2")).err)
	})

	t.Run("ReturnConsumedCapacity is a parameter, absent and NONE the same one", func(t *testing.T) {
		e, _ := tokenEngine(t)
		with := func(mode string) func(req *TransactWrite) {
			return func(req *TransactWrite) { withToken("tok")(req); withMode(mode)(req) }
		}

		require.NoError(t, write(e, first, withToken("tok")).err)
		require.NoError(t, write(e, first, with("NONE")).err)
		requireIdempotentMismatch(t, write(e, first, with("TOTAL")).err)
		requireIdempotentMismatch(t, write(e, first, with("INDEXES")).err)
	})
}

// The name and the ARN of one table are the same parameter of a token, as in real DynamoDB (#470),
// and everything goes by the name (#348).
func TestTransactWriteTokenTakesTheNameAndTheARNOfATableAsOne(t *testing.T) {
	e, _ := tokenEngine(t)

	require.NoError(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "1")}, withToken("tok")).err)
	require.NoError(t, write(e, []core.TransactWriteOp{tput(0, arnOfPokemons, "1")}, withToken("tok")).err)

	require.NoError(t, write(e, []core.TransactWriteOp{tput(0, arnOfPokemons, "2")}, withToken("tok-arn")).err)
	require.True(t, stored(t, e, "pokemons", "2"), "the ARN names the table")
	require.NoError(t, write(e, []core.TransactWriteOp{tput(0, arnOfPokemons, "2")}, withToken("tok-arn")).err, "the same ARN replays")
	require.NoError(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "2")}, withToken("tok-arn")).err, "the name replays")

	t.Run("the engine names the tables in place", func(t *testing.T) {
		e := pokemonsEngine(t)
		ops := []core.TransactWriteOp{tput(0, arnOfPokemons, "1")}

		_, err := e.TransactWriteItems(&TransactWrite{Items: 1}, func() []core.TransactWriteOp { return ops })

		require.NoError(t, err)
		require.Equal(t, "pokemons", ops[0].Table)
	})

	t.Run("an ARN of a missing table is a missing table", func(t *testing.T) {
		e := pokemonsEngine(t)

		require.ErrorContains(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "1"), tput(1, arnOfNoSuch, "2")}, nil).err, missingTableText)
		require.False(t, stored(t, e, "pokemons", "1"))
	})

	t.Run("the capacity names the table by its name", func(t *testing.T) {
		e := pokemonsEngine(t)

		out := write(e, []core.TransactWriteOp{tput(0, arnOfPokemons, "1")}, withMode("TOTAL"))

		require.NoError(t, out.err)
		require.Len(t, out.consumed, 1)
		require.Equal(t, "pokemons", out.consumed[0].TableName)
	})
}

// Only a call that applied its writes is remembered: a cancelled transaction, a rejected request and an
// emulated failure leave the token free (DynamoDB Local does the same).
func TestTransactWriteTokenIsKeptOnlyOnSuccess(t *testing.T) {
	t.Run("Cancelled", func(t *testing.T) {
		e, _ := tokenEngine(t)

		require.Error(t, write(e, []core.TransactWriteOp{tcheck(0, "pokemons", "zzz", there)}, withToken("tok")).err)
		require.NoError(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "1")}, withToken("tok")).err)
		require.True(t, stored(t, e, "pokemons", "1"))
	})

	t.Run("Rejected", func(t *testing.T) {
		e, _ := tokenEngine(t)

		require.Error(t, write(e, []core.TransactWriteOp{tput(0, "missing", "1")}, withToken("tok")).err)
		require.NoError(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "1")}, withToken("tok")).err)
	})

	t.Run("a later missing table, once it exists", func(t *testing.T) {
		e, _ := tokenEngine(t)
		ops := []core.TransactWriteOp{tput(0, "pokemons", "1"), tput(1, "later", "2")}

		require.ErrorContains(t, write(e, ops, withToken("tok-450")).err, missingTableText)
		require.False(t, stored(t, e, "pokemons", "1"))

		_, err := e.CreateTable(createRequest("later"))
		require.NoError(t, err)

		require.NoError(t, write(e, ops, withToken("tok-450")).err)
		require.True(t, stored(t, e, "pokemons", "1"))
	})

	for scope, armed := range failureScopes {
		t.Run("Emulated"+scope, func(t *testing.T) {
			e, _ := tokenEngine(t)
			ops := []core.TransactWriteOp{tput(0, "pokemons", "1")}

			armed.arm(e)
			require.ErrorIs(t, write(e, ops, withToken("tok")).err, errEmulated)

			armed.clear(e)

			// The retry of the failed call applies it.
			require.NoError(t, write(e, ops, withToken("tok")).err)
			require.True(t, stored(t, e, "pokemons", "1"))

			// An emulated failure still comes first when the call is a repeat.
			armed.arm(e)
			require.ErrorIs(t, write(e, ops, withToken("tok")).err, errEmulated)
		})
	}

	t.Run("NoToken", func(t *testing.T) {
		e, _ := tokenEngine(t)

		for _, id := range []string{"1", "2"} {
			require.NoError(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", id)}, nil).err)
			require.True(t, stored(t, e, "pokemons", id))
		}

		require.Zero(t, e.tokens.Len())
	})
}

// A token is valid for 10 minutes (#345), and Reset forgets them.
func TestTransactWriteTokenExpires(t *testing.T) {
	e, clock := tokenEngine(t)
	ops := []core.TransactWriteOp{tput(0, "pokemons", "1")}

	require.NoError(t, write(e, ops, withToken("tok")).err)

	_, err := del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("1")})
	require.NoError(t, err)

	clock.now = clock.now.Add(core.ClientRequestTokenWindow - time.Second)

	require.NoError(t, write(e, ops, withToken("tok")).err)
	require.False(t, stored(t, e, "pokemons", "1"), "still a replay just before ten minutes")

	clock.now = clock.now.Add(time.Second)

	require.NoError(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "2")}, withToken("tok")).err, "the token is free once the window has passed")
	require.True(t, stored(t, e, "pokemons", "2"))

	// The window of the call that applied the writes starts again.
	requireIdempotentMismatch(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "3")}, withToken("tok")).err)

	e.Reset()
	require.Zero(t, e.tokens.Len())
}

// A repeat bills read capacity (the API reference), DynamoDB Local does too: two reads of the item the
// request targets, as stored now. Local bills a repeat of several items of one table flat, minidyn sums
// them (e2e/README.md).
func TestTransactWriteReplayBillsReads(t *testing.T) {
	big := func(id string) map[string]*types.Item {
		return map[string]*types.Item{"id": str(id), "name": str(strings.Repeat("x", 20000))}
	}

	t.Run("the item as stored now, in the mode of the call", func(t *testing.T) {
		e, _ := tokenEngine(t)
		put := core.TransactWriteOp{Index: 0, Kind: core.TransactItemPut, Table: "pokemons", Item: big("big")}

		first := write(e, []core.TransactWriteOp{put}, func(req *TransactWrite) { withToken("tok")(req); withMode("TOTAL")(req) })
		require.NoError(t, first.err)
		require.Len(t, first.consumed, 1)
		require.Equal(t, 40.0, first.consumed[0].CapacityUnits, "the first call bills the write")

		// each mode has its own token, as a repeat in another mode is a mismatch (#470)
		for _, mode := range []string{"INDEXES", "NONE"} {
			with := func(req *TransactWrite) { withToken("tok-" + mode)(req); withMode(mode)(req) }
			require.NoError(t, write(e, []core.TransactWriteOp{put}, with).err)
		}

		repeat := func(token, mode string) written {
			return write(e, []core.TransactWriteOp{put}, func(req *TransactWrite) { withToken(token)(req); withMode(mode)(req) })
		}

		out := repeat("tok", "TOTAL")
		require.NoError(t, out.err)
		require.Len(t, out.consumed, 1)
		require.Equal(t, "pokemons", out.consumed[0].TableName)
		require.Equal(t, 10.0, out.consumed[0].CapacityUnits, "two reads of a 5 block item")
		require.False(t, out.consumed[0].Breakdown)

		_, err := del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("big")})
		require.NoError(t, err)

		out = repeat("tok", "TOTAL")
		require.NoError(t, out.err)
		require.Equal(t, 2.0, out.consumed[0].CapacityUnits, "two reads of the minimum size")

		out = repeat("tok-INDEXES", "INDEXES")
		require.NoError(t, out.err)
		require.True(t, out.consumed[0].Breakdown)
		require.Equal(t, 2.0, out.consumed[0].CapacityUnits)

		out = repeat("tok-NONE", "NONE")
		require.NoError(t, out.err)
		require.Empty(t, out.consumed)
	})

	t.Run("every item", func(t *testing.T) {
		e, _ := tokenEngine(t)
		ops := []core.TransactWriteOp{tput(0, "pokemons", "1"), tdelete(1, "pokemons", "2"), tcheck(2, "pokemons", "3", notThere)}

		total := func(req *TransactWrite) { withToken("tok")(req); withMode("TOTAL")(req) }
		require.NoError(t, write(e, ops, total).err)

		out := write(e, ops, total)
		require.NoError(t, out.err)
		require.Len(t, out.consumed, 1)
		// Three keys, two reads each of the minimum size.
		require.Equal(t, 6.0, out.consumed[0].CapacityUnits)
	})
}

// The capacity of a transaction that applies: each write by the larger of the item before and after, a
// delete by the item it removes, a ConditionCheck by its key.
func TestTransactWriteBillsTheCapacityAsked(t *testing.T) {
	e := pokemonsEngine(t)
	put := core.TransactWriteOp{Index: 0, Kind: core.TransactItemPut, Table: "pokemons", Item: map[string]*types.Item{"id": str("big"), "name": str(strings.Repeat("x", 20000))}}

	out := write(e, []core.TransactWriteOp{put}, withMode("TOTAL"))
	require.NoError(t, out.err)
	require.Len(t, out.consumed, 1)
	require.Equal(t, 40.0, out.consumed[0].CapacityUnits)

	// the delete bills the item it removes
	out = write(e, []core.TransactWriteOp{tdelete(0, "pokemons", "big"), tcheck(1, "pokemons", "other", notThere)}, withMode("INDEXES"))
	require.NoError(t, out.err)
	require.Len(t, out.consumed, 1)
	require.True(t, out.consumed[0].Breakdown)
	require.Equal(t, 42.0, out.consumed[0].CapacityUnits, "40 for the item removed and 2 for the check, by its key")

	out = write(e, []core.TransactWriteOp{tput(0, "pokemons", "1")}, nil)
	require.NoError(t, out.err)
	require.Empty(t, out.consumed, "no mode, no capacity")

	out = write(e, []core.TransactWriteOp{tput(0, "pokemons", "2")}, withMode("NONE"))
	require.NoError(t, out.err)
	require.Empty(t, out.consumed)

	// a transaction that is cancelled bills nothing
	out = write(e, []core.TransactWriteOp{tput(0, "pokemons", "3"), tcheck(1, "pokemons", "9", there)}, withMode("TOTAL"))
	require.Error(t, out.err)
	require.Empty(t, out.consumed)
}

// A write bills the larger of the item before and after, whichever kind of operation it is: an Update
// that grows a small item, an Update that shrinks a big one and a Put over a big one all bill the big
// size. Billing an Update as a Put or as a Delete would bill the wrong side of each.
func TestTransactWriteBillsEachKindOfWriteByTheLargerItem(t *testing.T) {
	big := strings.Repeat("x", 20000)
	setName := func(index int, id, value string) core.TransactWriteOp {
		op := tupdate(index, id, "")
		op.UpdateExpression, op.Values = new("SET #n = :v"), map[string]*types.Item{":v": str(value)}
		op.Names = map[string]string{"#n": "name"}

		return op
	}
	putWith := func(id, name string) core.TransactWriteOp {
		return core.TransactWriteOp{Index: 0, Kind: core.TransactItemPut, Table: "pokemons", Item: map[string]*types.Item{"id": str(id), "name": str(name)}}
	}

	tests := map[string]struct {
		seed string
		op   core.TransactWriteOp
	}{
		"Update that grows a small item": {"a", setName(0, "a", big)},
		"Update that shrinks a big item": {big, setName(0, "a", "s")},
		"Put over a big item":            {big, putWith("a", "s")},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			e := pokemonsEngine(t)

			require.NoError(t, write(e, []core.TransactWriteOp{putWith("a", tt.seed)}, nil).err)

			out := write(e, []core.TransactWriteOp{tt.op}, withMode("TOTAL"))
			require.NoError(t, out.err)
			require.Len(t, out.consumed, 1)
			require.Equal(t, 40.0, out.consumed[0].CapacityUnits)
		})
	}
}

// Inside a TransactWriteItems an Update whose target name and values add up to over 409600 bytes by
// themselves fails the whole request with Local's text, ahead of its own failing condition (#343). At
// 409600 bytes the condition decides and cancels the transaction.
func TestTransactWriteUpdateOperandsSizeLimit(t *testing.T) {
	const updateSize = "Item size to update has exceeded the maximum allowed size"

	e := pokemonsEngine(t)
	update := func(n int) core.TransactWriteOp {
		op := tupdate(0, "1", "attribute_exists(zzz)")
		op.UpdateExpression, op.Values = new("SET n = :v"), map[string]*types.Item{":v": str(strings.Repeat("x", n))}

		return op
	}

	out := write(e, []core.TransactWriteOp{update(409599)}, nil)
	requireCanceled(t, out.err, []string{"ConditionalCheckFailed"}, []string{"The conditional request failed"})

	out = write(e, []core.TransactWriteOp{update(409600)}, nil)
	requireError(t, out.err, "ValidationException", updateSize)

	// it is an error of the request, found in the order of the items: ahead of a check that fails
	// before it and of a bad number after it, and after a bad number before it
	bad := tput(1, "pokemons", "2")
	bad.Item["x"] = &types.Item{N: new("abc")}

	badFirst, updateSecond := bad, update(409600)
	badFirst.Index, updateSecond.Index = 0, 1

	out = write(e, []core.TransactWriteOp{tcheck(0, "pokemons", "zzz", there), updateSecond}, nil)
	requireError(t, out.err, "ValidationException", updateSize)

	out = write(e, []core.TransactWriteOp{update(409600), bad}, nil)
	requireError(t, out.err, "ValidationException", updateSize)

	out = write(e, []core.TransactWriteOp{badFirst, updateSecond}, nil)
	requireError(t, out.err, "ValidationException", badNumberMessage)
}

// A TransactWriteItems judges every item and answers the reason of each one that fails, as DynamoDB
// Local does (#181). An error of the request wins over the reasons, and an item that fails is not a
// second operation on its target.
func TestTransactWriteReportsEveryFailingItem(t *testing.T) {
	const (
		ccf      = "ConditionalCheckFailed"
		invalid  = "ValidationError"
		mismatch = "One or more parameter values were invalid: Type mismatch for key"
		failed   = "The conditional request failed"
	)

	wrong := func(index int) core.TransactWriteOp {
		return core.TransactWriteOp{Index: index, Kind: core.TransactItemDelete, Table: "pokemons", Item: map[string]*types.Item{"id": {N: new("1")}}}
	}

	tests := []struct {
		name     string
		ops      []core.TransactWriteOp
		codes    []string
		messages []string
		message  string // of a ValidationException
	}{
		{
			name:     "a failed condition and a key of the wrong type",
			ops:      []core.TransactWriteOp{tcheck(0, "pokemons", "a", notThere), wrong(1), tcheck(2, "pokemons", "b", notThere)},
			codes:    []string{ccf, invalid, ccf},
			messages: []string{failed + ".", mismatch, failed + "."},
		},
		{
			name:     "the same key of the wrong type in two items",
			ops:      []core.TransactWriteOp{wrong(0), wrong(1)},
			codes:    []string{invalid, invalid},
			messages: []string{mismatch, mismatch},
		},
		{
			name:     "an item that does not fail between two that do",
			ops:      []core.TransactWriteOp{wrong(0), tcheck(1, "pokemons", "a", there), wrong(2)},
			codes:    []string{invalid, "None", invalid},
			messages: []string{mismatch, "", mismatch},
		},
		{
			name:     "a failed item is not a second operation on its item",
			ops:      []core.TransactWriteOp{tupdate(0, "a", notThere), tupdate(1, "a", "")},
			codes:    []string{ccf, "None"},
			messages: []string{failed, ""},
		},
		{
			name:     "the second operation is judged by the item before the first",
			ops:      []core.TransactWriteOp{tupdate(0, "a", ""), tcheck(1, "pokemons", "a", notThere)},
			codes:    []string{"None", ccf},
			messages: []string{"", failed + "."},
		},
		{
			name:    "a second operation on an item wins over the reasons",
			ops:     []core.TransactWriteOp{tcheck(0, "pokemons", "a", notThere), tupdate(1, "b", ""), tupdate(2, "b", "")},
			message: duplicateText,
		},
		{
			name:    "an error of the request wins over the reasons before it",
			ops:     []core.TransactWriteOp{tcheck(0, "pokemons", "a", notThere), tupdate(1, "b", "attribute_exists(")},
			message: `Invalid ConditionExpression: Syntax error; token: "<EOF>", near: "("`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := pokemonsEngine(t)

			for _, id := range []string{"a", "b"} {
				_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: idKey(id)})
				require.NoError(t, err)
			}

			err := write(e, tt.ops, nil).err
			if tt.message != "" {
				requireError(t, err, "ValidationException", tt.message)

				return
			}

			canceled := requireCanceled(t, err, tt.codes, tt.messages)
			require.Equal(t, "Transaction cancelled, please refer cancellation reasons for specific reasons ["+strings.Join(tt.codes, ", ")+"]", aws.ToString(canceled.Message))
		})
	}
}

// The reason of a failed condition says what failed by the kind of the item, and carries the item
// stored only for ALL_OLD, on the failed index only.
func TestTransactWriteCancellationReasons(t *testing.T) {
	e := pokemonsEngine(t)

	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("existing", "old")})
	require.NoError(t, err)

	failing := new(notThere)
	update := tupdate(0, "existing", notThere)

	kinds := map[string]struct {
		op      core.TransactWriteOp
		message string
	}{
		"Put":            {core.TransactWriteOp{Index: 0, Kind: core.TransactItemPut, Table: "pokemons", Item: idKey("existing"), ConditionExpression: failing}, "The conditional request failed"},
		"Update":         {update, "The conditional request failed"},
		"Delete":         {core.TransactWriteOp{Index: 0, Kind: core.TransactItemDelete, Table: "pokemons", Item: idKey("existing"), ConditionExpression: failing}, "The conditional request failed"},
		"ConditionCheck": {tcheck(0, "pokemons", "existing", notThere), "The conditional request failed."},
	}

	for name, tt := range kinds {
		t.Run(name, func(t *testing.T) {
			requireCanceled(t, write(e, []core.TransactWriteOp{tt.op}, nil).err, []string{"ConditionalCheckFailed"}, []string{tt.message})
		})
	}

	t.Run("the item only on the failed index, with ALL_OLD", func(t *testing.T) {
		failingCheck := tcheck(1, "pokemons", "existing", notThere)
		failingCheck.ReturnValuesOnConditionCheckFailure = "ALL_OLD"

		err := write(e, []core.TransactWriteOp{tput(0, "pokemons", "001"), failingCheck, tput(2, "pokemons", "002")}, nil).err
		canceled := requireCanceled(t, err, []string{"None", "ConditionalCheckFailed", "None"}, []string{"", "The conditional request failed.", ""})

		require.Nil(t, canceled.CancellationReasons[0].Item)
		require.Nil(t, canceled.CancellationReasons[2].Item)
		require.Equal(t, map[string]ddbtypes.AttributeValue{
			"id":   &ddbtypes.AttributeValueMemberS{Value: "existing"},
			"name": &ddbtypes.AttributeValueMemberS{Value: "old"},
		}, canceled.CancellationReasons[1].Item, "the stored item, mapped as it is")
		require.False(t, stored(t, e, "pokemons", "001"))
	})

	t.Run("no item without ALL_OLD, and none for a missing one", func(t *testing.T) {
		canceled := requireCanceled(t, write(e, []core.TransactWriteOp{tcheck(0, "pokemons", "existing", notThere)}, nil).err,
			[]string{"ConditionalCheckFailed"}, []string{"The conditional request failed."})
		require.Nil(t, canceled.CancellationReasons[0].Item)

		missing := tcheck(0, "pokemons", "404", there)
		missing.ReturnValuesOnConditionCheckFailure = "ALL_OLD"

		canceled = requireCanceled(t, write(e, []core.TransactWriteOp{missing}, nil).err, []string{"ConditionalCheckFailed"}, []string{"The conditional request failed."})
		require.Nil(t, canceled.CancellationReasons[0].Item, "a missing item is nil, not an empty map")
	})

	t.Run("a ConditionCheck on a missing item passes attribute_not_exists", func(t *testing.T) {
		require.NoError(t, write(e, []core.TransactWriteOp{tcheck(0, "pokemons", "404", notThere)}, nil).err)
	})
}

// A repeated item is judged against the state the earlier items of the transaction left, and its
// condition before the second operation is reported (#425, DynamoDB Local).
func TestTransactWriteJudgesARepeatedItemInsideTheTransaction(t *testing.T) {
	const failed = "Transaction cancelled, please refer cancellation reasons for specific reasons [None, ConditionalCheckFailed]"

	putA := func(i int) core.TransactWriteOp {
		op := tput(i, "pokemons", "a")
		op.Item["type"] = str("grass")

		return op
	}
	update := func(i int) core.TransactWriteOp {
		return core.TransactWriteOp{
			Index: i, Kind: core.TransactItemUpdate, Table: "pokemons", Item: idKey("a"),
			UpdateExpression: new("SET #t = :t"), Names: map[string]string{"#t": "type"}, Values: map[string]*types.Item{":t": str("fire")},
		}
	}

	tests := []struct {
		name     string
		existing bool
		ops      []core.TransactWriteOp
		want     string
	}{
		{"put, check exists", false, []core.TransactWriteOp{putA(0), tcheck(1, "pokemons", "a", there)}, duplicateText},
		{"put, check not exists", false, []core.TransactWriteOp{putA(0), tcheck(1, "pokemons", "a", notThere)}, failed},
		{"update, check exists", false, []core.TransactWriteOp{update(0), tcheck(1, "pokemons", "a", there)}, duplicateText},
		{"update, check not exists", false, []core.TransactWriteOp{update(0), tcheck(1, "pokemons", "a", notThere)}, failed},
		{"delete, check exists", true, []core.TransactWriteOp{tdelete(0, "pokemons", "a"), tcheck(1, "pokemons", "a", there)}, failed},
		{"delete, check not exists", true, []core.TransactWriteOp{tdelete(0, "pokemons", "a"), tcheck(1, "pokemons", "a", notThere)}, duplicateText},
		{"check exists, delete", true, []core.TransactWriteOp{tcheck(0, "pokemons", "a", there), tdelete(1, "pokemons", "a")}, duplicateText},
		{"update, delete", true, []core.TransactWriteOp{update(0), tdelete(1, "pokemons", "a")}, duplicateText},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := pokemonsEngine(t)

			if tt.existing {
				_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: map[string]*types.Item{"id": str("a"), "type": str("grass")}})
				require.NoError(t, err)
			}

			require.ErrorContains(t, write(e, tt.ops, nil).err, tt.want)
			require.Equal(t, tt.existing, stored(t, e, "pokemons", "a"), "the transaction was rewound")
		})
	}
}

// A cancelled TransactWriteItems leaves the table as it was before, even when it wrote the same item twice
// before it was rejected (#181, #425), and the table takes writes as any other afterwards. The tables a
// transaction reached are watched for rollback, and only those, and the undo log is released.
func TestTransactWriteRewindsWhatItReached(t *testing.T) {
	tests := map[string][]core.TransactWriteOp{
		"a delete, then a failed check of the item":    {tdelete(0, "pokemons", "before"), tcheck(1, "pokemons", "before", there), tput(2, "pokemons", "c")},
		"a delete, then a second operation":            {tdelete(0, "pokemons", "before"), tcheck(1, "pokemons", "before", notThere), tput(2, "pokemons", "c")},
		"a write, then a delete of the item":           {tput(0, "pokemons", "a"), tdelete(1, "pokemons", "a"), tput(2, "pokemons", "c")},
		"a failed item on an item written before":      {tput(0, "pokemons", "a"), tcheck(1, "pokemons", "a", notThere), tput(2, "pokemons", "c")},
		"the same item twice":                          {tput(0, "pokemons", "d"), tput(1, "pokemons", "d")},
		"an item that was there, twice":                {tput(0, "pokemons", "before"), tput(1, "pokemons", "before")},
		"a second operation after a write":             {tput(0, "pokemons", "a"), tcheck(1, "pokemons", "a", there), tput(2, "pokemons", "c")},
		"a write to two tables, then a missing table":  {tput(0, "pokemons", "a"), tput(1, "others", "a"), tput(2, "nosuch", "a")},
		"a write, then a check that is not an item":    {tput(0, "pokemons", "a"), tcheck(1, "pokemons", "zzz", there)},
		"a write, then an item whose key is not valid": {tput(0, "pokemons", "a"), {Index: 1, Kind: core.TransactItemPut, Table: "pokemons", Item: map[string]*types.Item{"x": str("a")}}},
	}

	for name, ops := range tests {
		t.Run(name, func(t *testing.T) {
			e := pokemonsEngine(t)
			_, err := e.CreateTable(createRequest("others"))
			require.NoError(t, err)

			_, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: idKey("before")})
			require.NoError(t, err)

			for range 2 {
				require.Error(t, write(e, ops, nil).err)

				for _, id := range []string{"a", "c", "d"} {
					require.False(t, stored(t, e, "pokemons", id), id)
					require.False(t, stored(t, e, "others", id), id)
				}

				require.True(t, stored(t, e, "pokemons", "before"))
			}

			_, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: idKey("later")})
			require.NoError(t, err)
			require.NoError(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "1"), tput(1, "others", "2")}, nil).err)
			require.True(t, stored(t, e, "others", "2"))
		})
	}
}

// DynamoDB Local looks each item's table up in the item's turn: after the earlier items were judged and
// before the later ones are looked at. So the first error of the request wins, and a later item's
// missing table or invalid name does not come before it (#450).
func TestTransactWriteLooksTablesUpInTheItemsTurn(t *testing.T) {
	missing := tput(1, "nosuch", "9")
	nullCheck := core.TransactWriteOp{Index: 0, Kind: core.TransactItemConditionCheck, Table: "pokemons", Item: idKey("1")}
	runtimeUpdate := core.TransactWriteOp{
		Index: 0, Kind: core.TransactItemUpdate, Table: "pokemons", Item: idKey("1"), UpdateExpression: new("SET a = b + :n"),
		Values: map[string]*types.Item{":n": {N: new("1")}},
	}
	noKey := core.TransactWriteOp{Index: 0, Kind: core.TransactItemPut, Table: "pokemons", Item: map[string]*types.Item{"x": str("a")}}

	tests := []struct {
		name string
		ops  []core.TransactWriteOp
		want string
	}{
		{"NullCheckThenMissingTable", []core.TransactWriteOp{nullCheck, missing}, requiredMember},
		{"NullCheckThenMissingTableOfACheck", []core.TransactWriteOp{nullCheck, {Index: 1, Kind: core.TransactItemConditionCheck, Table: "nosuch", Item: idKey("1")}}, requiredMember},
		{"NullCheckThenInvalidTableName", []core.TransactWriteOp{nullCheck, tput(1, "a", "9")}, requiredMember},
		{"NullCheckThenEmptyTableName", []core.TransactWriteOp{nullCheck, tput(1, "", "9")}, requiredMember},
		{"MissingTableThenNullCheck", []core.TransactWriteOp{tput(0, "nosuch", "9"), {Index: 1, Kind: core.TransactItemConditionCheck, Table: "pokemons", Item: idKey("1")}}, missingTableText},
		{"InvalidTableNameThenNullCheck", []core.TransactWriteOp{tput(0, "a", "9"), {Index: 1, Kind: core.TransactItemConditionCheck, Table: "pokemons", Item: idKey("1")}}, "Invalid table/index name"},
		{"BadKeyThenMissingTable", []core.TransactWriteOp{noKey, missing}, "One of the required keys was not given a value"},
		{"DuplicateThenMissingTable", []core.TransactWriteOp{tput(0, "pokemons", "1"), tput(1, "pokemons", "1"), tput(2, "nosuch", "9")}, "multiple operations on one item"},
		{"RuntimeErrorThenMissingTable", []core.TransactWriteOp{runtimeUpdate, missing}, "refers to an attribute that does not exist in the item"},
		{"ARNOfAMissingTableInALaterItem", []core.TransactWriteOp{tput(0, "pokemons", "1"), tput(1, arnOfNoSuch, "2")}, missingTableText},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := pokemonsEngine(t)

			require.ErrorContains(t, write(e, tt.ops, nil).err, tt.want)
			require.False(t, stored(t, e, "pokemons", "1"))
		})
	}
}

// A ConditionCheck with no ConditionExpression, which a raw request can send, is the error of a required
// member, with or without names and values, as in DynamoDB Local (#449): it comes once the item's table
// and key are fine, and the item's number is the 1-based one in the message.
func TestTransactWriteConditionCheckWithoutExpression(t *testing.T) {
	text := func(n string) string {
		return "Value null at 'transactItems." + n + "." + "member." + requiredMember
	}
	check := func(index int, mod func(*core.TransactWriteOp)) core.TransactWriteOp {
		op := core.TransactWriteOp{Index: index, Kind: core.TransactItemConditionCheck, Table: "pokemons", Item: idKey("1")}
		mod(&op)

		return op
	}
	alone := check(0, func(*core.TransactWriteOp) {})
	withNames := check(0, func(op *core.TransactWriteOp) { op.Names = map[string]string{"#a": "a"} })
	withValues := check(0, func(op *core.TransactWriteOp) { op.Values = map[string]*types.Item{":v": str("x")} })

	run := func(ops ...core.TransactWriteOp) error {
		return write(pokemonsEngine(t), ops, nil).err
	}

	require.ErrorContains(t, run(alone), text("1"))
	require.ErrorContains(t, run(withNames), text("1"))
	require.ErrorContains(t, run(withValues), text("1"))

	second := alone
	second.Index = 1

	require.ErrorContains(t, run(tput(0, "pokemons", "2"), second), text("2"))

	// the Put of item 1 was rewound: the item is not there afterwards
	e := pokemonsEngine(t)

	require.ErrorContains(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "2"), second}, nil).err, text("2"))
	require.False(t, stored(t, e, "pokemons", "2"))

	// the table and the key of the item come first
	missing := check(0, func(op *core.TransactWriteOp) { op.Table = "no-such-table" })

	require.ErrorContains(t, run(missing), missingTableText)
	require.ErrorContains(t, run(check(0, func(op *core.TransactWriteOp) { op.Item = nil })), "The number of conditions on the keys is invalid")

	// an expression sent as "" is still its own error
	require.ErrorContains(t, run(check(0, func(op *core.TransactWriteOp) { op.ConditionExpression = new("") })), "The expression can not be empty")
}

// The names an item does not use are reported in the item's turn, ahead of the shape of the items after
// it, as in DynamoDB Local (#243): an unused name in the first item and an empty second item is the
// unused name. An item before it still comes first. The token lookup comes between the numbers and these.
func TestTransactWriteUnusedNamesInTheItemsTurn(t *testing.T) {
	const unusedText = "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"

	check := tcheck(0, "pokemons", "1", there)
	check.Names = map[string]string{"#u": "u"}

	run := func(ops []core.TransactWriteOp, mut func(*TransactWrite)) error {
		req := &TransactWrite{Items: 2}
		if mut != nil {
			mut(req)
		}

		_, err := pokemonsEngine(t).TransactWriteItems(req, func() []core.TransactWriteOp { return ops })

		return err
	}

	require.ErrorContains(t, run([]core.TransactWriteOp{check}, nil), unusedText)
	require.ErrorContains(t, run([]core.TransactWriteOp{tput(1, "pokemons", "1")}, nil), "TransactWriteRequest should contain Delete or Put or Update request")

	late := check
	late.Index = 1

	require.ErrorContains(t, run([]core.TransactWriteOp{late}, nil), "TransactWriteRequest should contain Delete or Put or Update request")

	// an unused name comes before the token lookup, as in real DynamoDB (#470); the lookup comes before
	// any other error of an item's expressions, as the API reference says (D1), which Local does not do
	e, _ := tokenEngine(t)

	require.NoError(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "1")}, withToken("tok")).err)

	repeat := func(op core.TransactWriteOp) error {
		_, err := e.TransactWriteItems(&TransactWrite{Items: 1, Token: new("tok")}, func() []core.TransactWriteOp { return []core.TransactWriteOp{op} })

		return err
	}

	require.ErrorContains(t, repeat(check), unusedText)

	unfinished := tput(0, "pokemons", "1")
	unfinished.ConditionExpression = new("attribute_exists(")

	requireIdempotentMismatch(t, repeat(unfinished))
}

// ReturnValuesOnConditionCheckFailure outside ALL_OLD and NONE rejects the whole transaction before any
// write, per item, after the token lookup: an intentional divergence from Local.
func TestTransactWriteInvalidReturnValuesOnConditionCheckFailure(t *testing.T) {
	e, _ := tokenEngine(t)

	bogus := func(index int, kind core.TransactItemKind) core.TransactWriteOp {
		op := tput(index, "pokemons", "9")
		op.Kind = kind

		if kind == core.TransactItemUpdate {
			op.UpdateExpression, op.Values = new("SET a = :v"), map[string]*types.Item{":v": str("x")}
		}

		if kind == core.TransactItemConditionCheck {
			op.ConditionExpression = new(there)
		}

		op.ReturnValuesOnConditionCheckFailure = "BOGUS"

		return op
	}

	for kind, shape := range map[core.TransactItemKind]string{
		core.TransactItemPut: "put", core.TransactItemUpdate: "update", core.TransactItemDelete: "delete", core.TransactItemConditionCheck: "conditionCheck",
	} {
		t.Run(shape, func(t *testing.T) {
			out := write(e, []core.TransactWriteOp{tput(0, "pokemons", "1"), bogus(1, kind)}, nil)

			requireError(t, out.err, "ValidationException", "Value 'BOGUS' at 'transactItems.2.member."+shape+".returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]")
			require.False(t, stored(t, e, "pokemons", "1"), "nothing was written")
		})
	}

	t.Run("ALL_OLD and NONE are valid", func(t *testing.T) {
		for _, rv := range []string{"ALL_OLD", "NONE", ""} {
			op := tput(0, "pokemons", "ok")
			op.ReturnValuesOnConditionCheckFailure = rv

			require.NoError(t, write(e, []core.TransactWriteOp{op}, nil).err, rv)
		}
	})

	t.Run("it comes before the token lookup", func(t *testing.T) {
		require.NoError(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "t")}, withToken("tok")).err)
		requireError(t, write(e, []core.TransactWriteOp{bogus(0, core.TransactItemPut)}, withToken("tok")).err,
			"ValidationException", "returnValuesOnConditionCheckFailure")
	})
}

// A transactional ConditionCheck with an invalid key fails as a ValidationException with the message of the
// same key in a GetItem, but a type mismatch cancels the item with a ValidationError reason (#274, #181).
func TestTransactWriteInvalidKeys(t *testing.T) {
	number := func(v string) *types.Item { return &types.Item{N: new(v)} }

	tests := []struct {
		name string
		key  map[string]*types.Item
		want string
	}{
		{"NoAttributes", map[string]*types.Item{}, "The number of conditions on the keys is invalid"},
		{"ExtraAttribute", map[string]*types.Item{"id": str("1"), "x": str("2")}, "The number of conditions on the keys is invalid"},
		{"NotTheKeyAttribute", map[string]*types.Item{"zzz": str("1")}, "One of the required keys was not given a value"},
		{"InvalidNumber", map[string]*types.Item{"id": number("abc")}, badNumberMessage},
		{"EmptyString", map[string]*types.Item{"id": str("")}, "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: id"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := pokemonsEngine(t)
			check := tcheck(0, "pokemons", "1", there)
			check.Item = tt.key

			requireError(t, write(e, []core.TransactWriteOp{check}, nil).err, "ValidationException", tt.want)
		})
	}

	t.Run("WrongType is a cancelled item", func(t *testing.T) {
		e := pokemonsEngine(t)
		check := tcheck(0, "pokemons", "1", there)
		check.Item = map[string]*types.Item{"id": number("1")}

		requireCanceled(t, write(e, []core.TransactWriteOp{check}, nil).err, []string{"ValidationError"}, []string{"One or more parameter values were invalid: Type mismatch for key"})
	})
}

// The text of a registered native matcher or updater is a Go function's, with no 4096-byte limit: a
// transaction that uses one over it succeeds (#449).
func TestTransactWriteNativeExpressionsOverTheSizeLimit(t *testing.T) {
	e := pokemonsEngine(t)
	e.ActivateNativeInterpreter()

	matcher := strings.Repeat("x", interpreter.ExpressionSizeLimit+1)
	e.Native().AddMatcher("pokemons", interpreter.ExpressionTypeConditional, matcher, func(_, _ map[string]*types.Item) bool { return true })

	updater := "SET a = :v" + strings.Repeat(" ", interpreter.ExpressionSizeLimit)
	e.Native().AddUpdater("pokemons", updater, func(_, _ map[string]*types.Item) {})

	put := tput(0, "pokemons", "1")
	put.ConditionExpression = &matcher

	update := core.TransactWriteOp{
		Index: 0, Kind: core.TransactItemUpdate, Table: "pokemons", Item: idKey("1"), UpdateExpression: &updater,
		Values: map[string]*types.Item{":v": str(strings.Repeat("x", 401*1024))},
	}

	require.NoError(t, write(e, []core.TransactWriteOp{put}, nil).err)
	require.NoError(t, write(e, []core.TransactWriteOp{update}, nil).err)
}

// The transaction takes the client lock (D7), and load, which the engine calls under it, is front-end
// code that does not take it.
func TestTransactWriteTakesTheClientLockAndLoadsUnderIt(t *testing.T) {
	e := pokemonsEngine(t)

	e.mu.Lock()

	done := make(chan struct{})

	go func() {
		_ = write(e, []core.TransactWriteOp{tput(0, "pokemons", "1")}, nil)

		close(done)
	}()

	select {
	case <-done:
		e.mu.Unlock()
		t.Fatal("the transaction returned while the client lock was held")
	case <-time.After(50 * time.Millisecond):
	}

	e.mu.Unlock()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the transaction did not return after the client lock was released")
	}

	require.True(t, e.mu.TryLock(), "the transaction released the lock")
	e.mu.Unlock()

	held := false

	_, err := e.TransactWriteItems(&TransactWrite{Items: 1}, func() []core.TransactWriteOp {
		held = !e.mu.TryLock()
		if !held {
			e.mu.Unlock()
		}

		return []core.TransactWriteOp{tput(0, "pokemons", "2")}
	})

	require.NoError(t, err)
	require.True(t, held, "load ran under the client lock")
}

// A transaction that cancels on a failed condition judges each item against the same table the others
// write, so concurrent transactions must not interleave: run with -race.
func TestConcurrentTransactionsDoNotRace(t *testing.T) {
	e := pokemonsEngine(t)

	var wg sync.WaitGroup

	for worker := range 4 {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for round := range 50 {
				id := strconv.Itoa(worker*1000 + round)

				_ = write(e, []core.TransactWriteOp{tput(0, "pokemons", id), tcheck(1, "pokemons", id, notThere)}, nil)
				_ = write(e, []core.TransactWriteOp{tput(0, "pokemons", id)}, nil)
			}
		}()
	}

	wg.Wait()
}

// --- TransactGetItems ---

func tget(table, id string) TransactGetEntry {
	return TransactGetEntry{Table: table, Key: idKey(id)}
}

// read is what a TransactGetItems answered, how many times it called load and done, and the entries
// whose key it asked for, in order.
type read struct {
	entries  []TransactGetEntry
	consumed []*capacity.Consumed
	loads    int
	dones    int
	keyed    []int
	err      error
}

// readAll runs a TransactGetItems over the entries, which carry their key as a test writes them: load
// hands the engine the entries without it, as a front end does, and the key hook gives it back.
func readAll(e *Engine, entries []TransactGetEntry, mut func(*TransactGet)) read {
	var out read

	req := &TransactGet{Items: len(entries)}
	if mut != nil {
		mut(req)
	}

	out.err = e.TransactGetItems(req, func() []TransactGetEntry {
		out.loads++

		loaded := slices.Clone(entries)
		for i := range loaded {
			loaded[i].Key = nil
		}

		return loaded
	}, func(i int) map[string]*types.Item {
		out.keyed = append(out.keyed, i)

		return entries[i].Key
	}, func(got []TransactGetEntry, consumed []*capacity.Consumed) {
		out.dones++
		out.entries, out.consumed = got, consumed
	})

	return out
}

func seeded(t *testing.T) *Engine {
	t.Helper()

	e := pokemonsEngine(t)

	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("001", "Bulbasaur")})
	require.NoError(t, err)

	return e
}

// An empty list is worded as a null one and one over 100 items is too many, in Local's words, before any
// item and without mapping the request (#319).
func TestTransactGetChecksTheCountBeforeMapping(t *testing.T) {
	tests := []struct {
		name  string
		items int
		want  string
	}{
		{"Empty", 0, nullMessage},
		{"HundredAndOne", 101, tooManyMessage},
	}

	for _, tt := range tests {
		for scope, armed := range failureScopes {
			t.Run(tt.name+" "+scope, func(t *testing.T) {
				e := seeded(t)
				armed.arm(e)

				out := readAll(e, nil, func(req *TransactGet) { req.Items = tt.items })

				requireError(t, out.err, "ValidationException", tt.want)
				require.Zero(t, out.loads)
				require.Zero(t, out.dones)
			})
		}
	}

	t.Run("HundredItemsAreAccepted", func(t *testing.T) {
		e := seeded(t)
		entries := make([]TransactGetEntry, 100)

		for i := range entries {
			entries[i] = tget("pokemons", strconv.Itoa(i))
		}

		require.NoError(t, readAll(e, entries, nil).err)
	})
}

// An entry with no Get answers before the emulated failure and the mode, in the text of a null list, with
// its index (#319). An item's own problems answer after them (D13), and the walk stops at the first.
func TestTransactGetEntryWithoutAGetAnswersFirst(t *testing.T) {
	noGet := TransactGetEntry{NoGet: true}
	wrongKey := TransactGetEntry{Table: "pokemons", Key: map[string]*types.Item{"id": {N: new("1")}}}

	tests := []struct {
		name    string
		entries []TransactGetEntry
		want    string
	}{
		{"NoGet", []TransactGetEntry{noGet}, nullMessage + " | index: 0; field: Get"},
		{"NoGetAfterValid", []TransactGetEntry{tget("pokemons", "001"), noGet}, nullMessage + " | index: 1; field: Get"},
		{"NoGetAfterAMissingTable", []TransactGetEntry{tget("nope", "001"), noGet}, missingTableText},
		{"NoGetAfterAWrongKey", []TransactGetEntry{wrongKey, noGet}, "Type mismatch for key"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := readAll(seeded(t), tt.entries, nil)

			require.ErrorContains(t, out.err, tt.want)
			require.Zero(t, out.dones)
		})
	}

	for scope, armed := range failureScopes {
		t.Run("an entry without a Get answers even with an emulated failure armed "+scope, func(t *testing.T) {
			e := seeded(t)
			armed.arm(e)

			out := readAll(e, []TransactGetEntry{tget("pokemons", "001"), noGet}, withReadMode("FOO"))

			requireError(t, out.err, "ValidationException", nullMessage+" | index: 1; field: Get")
		})

		t.Run("the failure beats the problems of the items "+scope, func(t *testing.T) {
			e := seeded(t)
			armed.arm(e)

			for _, entries := range [][]TransactGetEntry{{tget("pokemons", "1"), tget("nope", "1")}, {wrongKey}, {tget("pokemons", "1"), tget("pokemons", "1")}} {
				require.ErrorIs(t, readAll(e, entries, withReadMode("FOO")).err, errEmulated)
			}
		})
	}
}

func withReadMode(mode string) func(*TransactGet) {
	return func(req *TransactGet) { req.ReturnConsumedCapacity = mode }
}

// A table failure is the one of any entry that has a Get, an ARN included.
func TestTransactGetTableFailureOfAnyEntry(t *testing.T) {
	for name, entries := range map[string][]TransactGetEntry{
		"the first": {tget("pokemons", "001"), tget("others", "1")},
		"a later":   {tget("others", "1"), tget("pokemons", "001")},
		"an ARN":    {tget(arnOfPokemons, "001")},
		"the only":  {tget("pokemons", "001")},
	} {
		t.Run(name, func(t *testing.T) {
			e := seeded(t)
			e.SetTableFailure("pokemons", "", errEmulated)

			require.ErrorIs(t, readAll(e, entries, nil).err, errEmulated)
		})
	}

	t.Run("the table of an entry that is not reached", func(t *testing.T) {
		e := seeded(t)
		e.SetTableFailure("later", "", errEmulated)

		// the walk stops at the missing table, and the failure of a later table still comes first
		require.ErrorIs(t, readAll(e, []TransactGetEntry{tget("nope", "1"), tget("later", "1")}, nil).err, errEmulated)
	})
}

// An entry's problems, in order: the table, the expression (an empty names map, the names it does not use
// after the syntax of its projection) and then the key, as in DynamoDB Local (#181).
func TestTransactGetChecksAnEntryInOrder(t *testing.T) {
	const unusedMessage = "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"

	unused := map[string]string{"#u": "x"}
	wrong := map[string]*types.Item{"id": {N: new("1")}}

	entry := func(key map[string]*types.Item, projection string, names map[string]string) TransactGetEntry {
		e := TransactGetEntry{Table: "pokemons", Key: key, Names: names}
		if projection != "" {
			e.Projection = &projection
		}

		return e
	}

	tests := []struct {
		name     string
		entries  []TransactGetEntry
		message  string // of a ValidationException
		canceled string // the message of a cancelled transaction
	}{
		{"unused names alone", []TransactGetEntry{entry(idKey("001"), "id", unused)}, unusedMessage, ""},
		{"before the key of its item", []TransactGetEntry{entry(wrong, "id", unused)}, unusedMessage, ""},
		{"before the key of a later item", []TransactGetEntry{entry(idKey("001"), "id", unused), entry(wrong, "", nil)}, unusedMessage, ""},
		{"after the key of an earlier item", []TransactGetEntry{entry(wrong, "", nil), entry(idKey("001"), "id", unused)}, "", "Type mismatch for key"},
		{"a name that starts another", []TransactGetEntry{entry(idKey("001"), "#ab", map[string]string{"#a": "x", "#ab": "y"})}, "Value provided in ExpressionAttributeNames unused in expressions: keys: {#a}", ""},
		{"after the syntax of its projection", []TransactGetEntry{entry(idKey("001"), "a b", unused)}, `Invalid ProjectionExpression: Syntax error; token: "b", near: "a b"`, ""},
		{"an empty names map next to a projection", []TransactGetEntry{entry(idKey("001"), "id", map[string]string{})}, "ExpressionAttributeNames must not be empty", ""},
		{"a missing table", []TransactGetEntry{tget("ghost", "001")}, missingTableText, ""},
		{"an empty table name", []TransactGetEntry{tget("", "001")}, missingTableText, ""},
		{"a duplicate", []TransactGetEntry{tget("pokemons", "001"), tget("pokemons", "001")}, duplicateText + " | table: pokemons; key: id=001", ""},
		{"a duplicate by ARN", []TransactGetEntry{tget("pokemons", "001"), tget(arnOfPokemons, "001")}, duplicateText, ""},
		{"a key of the wrong type after a duplicate", []TransactGetEntry{tget("pokemons", "001"), tget("pokemons", "001"), {Table: "pokemons", Key: wrong}}, duplicateText, ""},
		{"a wrong key before a bad number", []TransactGetEntry{{Table: "pokemons", Key: wrong}, {Table: "pokemons", Key: map[string]*types.Item{"id": {N: new("abc")}}}}, "", "Type mismatch for key"},
		{"a bad number before a wrong key", []TransactGetEntry{{Table: "pokemons", Key: map[string]*types.Item{"id": {N: new("abc")}}}, {Table: "pokemons", Key: wrong}}, badNumberMessage, ""},
		{"a set is not a mismatch", []TransactGetEntry{{Table: "pokemons", Key: map[string]*types.Item{"id": {SS: []*string{new("a")}}}}}, "Invalid attribute value type", ""},
		{"a wrong key before a missing table", []TransactGetEntry{{Table: "pokemons", Key: wrong}, tget("nope", "1")}, "", "Type mismatch for key"},
		{"a missing table before a wrong key", []TransactGetEntry{tget("nope", "1"), {Table: "pokemons", Key: wrong}}, missingTableText, ""},
		{"no key attributes", []TransactGetEntry{{Table: "pokemons", Key: map[string]*types.Item{}}}, "", "The number of conditions on the keys is invalid"},
		{"an extra key attribute", []TransactGetEntry{{Table: "pokemons", Key: map[string]*types.Item{"id": str("1"), "x": str("2")}}}, "", "The number of conditions on the keys is invalid"},
		{"another key attribute", []TransactGetEntry{{Table: "pokemons", Key: map[string]*types.Item{"zzz": str("1")}}}, "", "One of the required keys was not given a value"},
		{"an empty string", []TransactGetEntry{{Table: "pokemons", Key: map[string]*types.Item{"id": str("")}}}, "The AttributeValue for a key attribute cannot contain an empty string value", ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := readAll(seeded(t), tt.entries, nil)

			require.Zero(t, out.dones)

			if tt.canceled != "" {
				// a cancelled transaction that has the text of the key problem and no reasons
				canceled, ok := errorsAs[*ddbtypes.TransactionCanceledException](out.err)
				require.True(t, ok, "%T: %v", out.err, out.err)
				require.Contains(t, aws.ToString(canceled.Message), tt.canceled)
				require.Nil(t, canceled.CancellationReasons)

				return
			}

			require.ErrorContains(t, out.err, tt.message)
		})
	}
}

// The key of an entry is mapped once, in the walk, where the old code mapped it: not for an entry
// without a Get, and never for an entry after the first one that fails.
func TestTransactGetMapsKeysLazily(t *testing.T) {
	wrong := map[string]*types.Item{"id": {N: new("1")}}
	noGet := TransactGetEntry{NoGet: true}

	tests := []struct {
		name    string
		entries []TransactGetEntry
		keyed   []int
	}{
		{"all valid", []TransactGetEntry{tget("pokemons", "001"), tget("pokemons", "002")}, []int{0, 1}},
		{"a missing table first", []TransactGetEntry{tget("nope", "1"), tget("pokemons", "001"), tget("pokemons", "002")}, nil},
		{"a wrong key first", []TransactGetEntry{{Table: "pokemons", Key: wrong}, tget("pokemons", "001")}, []int{0}},
		{"a duplicate", []TransactGetEntry{tget("pokemons", "001"), tget("pokemons", "001"), tget("pokemons", "002")}, []int{0, 1}},
		{"a projection error", []TransactGetEntry{{Table: "pokemons", Key: idKey("1"), Projection: new("a b")}, tget("pokemons", "001")}, nil},
		{"an entry without a Get", []TransactGetEntry{tget("pokemons", "001"), noGet, tget("pokemons", "002")}, []int{0}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := readAll(seeded(t), tt.entries, nil)

			require.Equal(t, tt.keyed, out.keyed)
		})
	}

	t.Run("not for an emulated failure", func(t *testing.T) {
		e := seeded(t)
		e.SetFailure(errEmulated)

		out := readAll(e, []TransactGetEntry{tget("pokemons", "001")}, nil)

		require.ErrorIs(t, out.err, errEmulated)
		require.Equal(t, 1, out.loads)
		require.Equal(t, []int{0}, out.keyed, "the walk comes before the failure, as it did")
	})
}

// The entries are read in request order, projected, and the answer is what done gets, under the lock: the
// capacity bills each read by the item stored, whatever the projection (#282), and a missing item by its key.
func TestTransactGetReadsAndBills(t *testing.T) {
	e := seeded(t)

	big := map[string]*types.Item{"id": str("big"), "name": str(strings.Repeat("x", 20000))}
	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: big})
	require.NoError(t, err)

	projected := tget("pokemons", "big")
	projected.Projection, projected.Names = new("#i"), map[string]string{"#i": "id"}

	t.Run("items in order, projected, ARN named in place", func(t *testing.T) {
		entries := []TransactGetEntry{tget(arnOfPokemons, "001"), tget("pokemons", "404"), projected}

		out := readAll(e, entries, nil)

		require.NoError(t, out.err)
		require.Equal(t, 1, out.dones)
		require.Equal(t, 1, out.loads)
		require.Equal(t, pokemon("001", "Bulbasaur"), out.entries[0].Item)
		require.Empty(t, out.entries[1].Item, "a missing item has no item")
		require.Equal(t, idKey("big"), out.entries[2].Item)
		require.Equal(t, "pokemons", out.entries[0].Table)
		require.Empty(t, out.consumed)
	})

	t.Run("capacity", func(t *testing.T) {
		out := readAll(e, []TransactGetEntry{projected, tget("pokemons", "001"), tget("pokemons", "404")}, withReadMode("TOTAL"))

		require.NoError(t, out.err)
		require.Len(t, out.consumed, 1)
		require.Equal(t, "pokemons", out.consumed[0].TableName)
		// 5 blocks of 4 KB for the big item, projected or not, 1 for the small one and for the key of
		// the missing one: two reads each
		require.Equal(t, 2*(5.0+1+1), out.consumed[0].CapacityUnits)

		out = readAll(e, []TransactGetEntry{tget("pokemons", "001")}, withReadMode("INDEXES"))
		require.NoError(t, out.err)
		require.True(t, out.consumed[0].Breakdown)

		out = readAll(e, []TransactGetEntry{tget("pokemons", "001")}, withReadMode("NONE"))
		require.NoError(t, out.err)
		require.Empty(t, out.consumed)
	})

	t.Run("an invalid mode is rejected, and done does not run", func(t *testing.T) {
		out := readAll(e, []TransactGetEntry{tget("pokemons", "001")}, withReadMode("FOO"))

		requireError(t, out.err, "ValidationException", "returnConsumedCapacity")
		require.Zero(t, out.dones)

		// ahead of a missing table (#463)
		requireError(t, readAll(e, []TransactGetEntry{tget("nope", "1")}, withReadMode("FOO")).err, "ValidationException", "returnConsumedCapacity")
	})

	t.Run("load, key and done run under the lock, load and done once", func(t *testing.T) {
		held := func() bool {
			locked := !e.mu.TryLock()
			if !locked {
				e.mu.Unlock()
			}

			return locked
		}

		var inLoad, inKey, inDone bool

		err := e.TransactGetItems(&TransactGet{Items: 1}, func() []TransactGetEntry {
			inLoad = held()

			return []TransactGetEntry{{Table: "pokemons"}}
		}, func(int) map[string]*types.Item {
			inKey = held()

			return idKey("001")
		}, func([]TransactGetEntry, []*capacity.Consumed) { inDone = held() })

		require.NoError(t, err)
		require.True(t, inLoad)
		require.True(t, inKey)
		require.True(t, inDone)
	})

	t.Run("the engine takes the client lock", func(t *testing.T) {
		e := seeded(t)

		e.mu.Lock()

		done := make(chan struct{})

		go func() {
			_ = readAll(e, []TransactGetEntry{tget("pokemons", "001")}, nil)

			close(done)
		}()

		select {
		case <-done:
			e.mu.Unlock()
			t.Fatal("the transaction returned while the client lock was held")
		case <-time.After(50 * time.Millisecond):
		}

		e.mu.Unlock()

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the transaction did not return after the client lock was released")
		}
	})
}

// The items done reads can be the stored ones, so it reads them under the lock: a writer that updates the
// item meanwhile must not race with it. Run with -race.
func TestTransactGetAnswerMappedInDoneDoesNotRaceAWriter(t *testing.T) {
	e := pokemonsEngine(t)

	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: map[string]*types.Item{"id": str("1"), "hp": str("0")}})
	require.NoError(t, err)

	var wg sync.WaitGroup

	wg.Add(2)

	go func() {
		defer wg.Done()

		for range 300 {
			up := types.UpdateItemInput{
				TableName: new("pokemons"), Key: idKey("1"), UpdateExpression: "SET hp = :v, extra = :v",
				ExpressionAttributeValues: map[string]*types.Item{":v": str("x")}, ReturnValues: new("ALL_NEW"),
			}

			_ = e.UpdateItem(&Request{Table: up.TableName}, func() types.UpdateItemInput { return up }, ignore)
		}
	}()

	go func() {
		defer wg.Done()

		for range 300 {
			_ = e.TransactGetItems(&TransactGet{Items: 1}, func() []TransactGetEntry { return []TransactGetEntry{{Table: "pokemons"}} },
				func(int) map[string]*types.Item { return idKey("1") },
				func(entries []TransactGetEntry, _ []*capacity.Consumed) {
					for _, value := range entries[0].Item {
						_ = *value.S
					}
				})
		}
	}()

	wg.Wait()
}

// A Delete's condition reads its attribute names and values like any other write's.
func TestTransactWriteDeleteConditionUsesNamesAndValues(t *testing.T) {
	e := pokemonsEngine(t)

	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("1", "Bulbasaur")})
	require.NoError(t, err)

	del := func(want string) core.TransactWriteOp {
		op := tdelete(0, "pokemons", "1")
		op.ConditionExpression = new("#n = :n")
		op.Names = map[string]string{"#n": "name"}
		op.Values = map[string]*types.Item{":n": str(want)}

		return op
	}

	requireCanceled(t, write(e, []core.TransactWriteOp{del("Charmander")}, nil).err, []string{"ConditionalCheckFailed"}, []string{"The conditional request failed"})
	require.True(t, stored(t, e, "pokemons", "1"))

	require.NoError(t, write(e, []core.TransactWriteOp{del("Bulbasaur")}, nil).err)
	require.False(t, stored(t, e, "pokemons", "1"))
}
