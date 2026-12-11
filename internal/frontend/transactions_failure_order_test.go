package frontend

import (
	"testing"

	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

// These rows add to the tests of transactions_test.go what the front-end tests of the order of the
// checks of a transaction asserted and the engine tests did not: an emulated failure, global or of
// the table, is the answer before each problem a request can have, and the problem is not found
// first. The expected values are written out, not read from another call.

func TestTransactWriteFailureComesBeforeEachProblemOfTheItems(t *testing.T) {
	invalidMode := tput(0, "pokemons", "1")
	invalidMode.ReturnValuesOnConditionCheckFailure = "BOGUS"

	tests := map[string][]core.TransactWriteOp{
		"an invalid return mode on a put":   {invalidMode},
		"a duplicated item":                 {tput(0, "pokemons", "1"), tdelete(1, "pokemons", "1")},
		"a duplicated item by its ARN":      {tput(0, "pokemons", "1"), tput(1, arnOfPokemons, "1")},
		"an empty item":                     {{Index: 0, Kind: core.TransactItemPut, Table: "pokemons", Item: map[string]*types.Item{}}},
		"an item without its key":           {{Index: 0, Kind: core.TransactItemPut, Table: "pokemons", Item: map[string]*types.Item{"name": str("x")}}},
		"a condition check without a check": {{Index: 0, Kind: core.TransactItemConditionCheck, Table: "pokemons", Item: idKey("1")}},
	}

	for name, ops := range tests {
		for scope, armed := range failureScopes {
			t.Run(name+" "+scope, func(t *testing.T) {
				e := pokemonsEngine(t, sdkmap.EmptyAsNil)
				armed.arm(e)

				out := write(e, ops, nil)

				require.Equal(t, errEmulated, out.err)

				armed.clear(e)

				require.False(t, stored(t, e, "pokemons", "1"), "nothing was written")
			})
		}
	}
}

func TestTransactGetFailureComesBeforeEachProblemOfTheEntries(t *testing.T) {
	wrong := map[string]*types.Item{"id": {N: new("1")}}

	tests := map[string]struct {
		entries []TransactGetEntry
		mode    string
	}{
		"an invalid mode":             {[]TransactGetEntry{tget("pokemons", "1")}, "SOME"},
		"a duplicated key":            {[]TransactGetEntry{tget("pokemons", "1"), tget("pokemons", "1")}, ""},
		"a key without its attribute": {[]TransactGetEntry{{Table: "pokemons", Key: map[string]*types.Item{}}}, ""},
		"a key of the wrong type":     {[]TransactGetEntry{tget("pokemons", "1"), {Table: "pokemons", Key: wrong}}, ""},
		"an empty table name":         {[]TransactGetEntry{tget("pokemons", "1"), tget("", "1")}, ""},
		"a missing table":             {[]TransactGetEntry{tget("pokemons", "1"), tget("ghost", "1")}, ""},
	}

	for name, tt := range tests {
		for scope, armed := range failureScopes {
			t.Run(name+" "+scope, func(t *testing.T) {
				e := seeded(t)
				armed.arm(e)

				out := readAll(e, tt.entries, withReadMode(tt.mode))

				require.Equal(t, errEmulated, out.err)
				require.Zero(t, out.dones, "no answer was built")
			})
		}
	}
}

// A failed condition on a Put, an Update or a Delete of a transaction answers with the stored item
// when the item asked for ALL_OLD, and with none when it asked for NONE or did not say.
func TestTransactWriteReturnsTheItemOfAFailedConditionOnlyOnAllOld(t *testing.T) {
	failing := notThere

	putOp := tput(0, "pokemons", "existing")
	putOp.ConditionExpression = &failing

	update := tupdate(0, "existing", failing)

	del := tdelete(0, "pokemons", "existing")
	del.ConditionExpression = &failing

	for name, op := range map[string]core.TransactWriteOp{"Put": putOp, "Update": update, "Delete": del} {
		t.Run(name, func(t *testing.T) {
			e := pokemonsEngine(t, sdkmap.EmptyAsNil)

			_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("existing", "old")})
			require.NoError(t, err)

			for mode, wantItem := range map[string]bool{"ALL_OLD": true, "NONE": false, "": false} {
				op.ReturnValuesOnConditionCheckFailure = mode

				canceled := requireCanceled(t, write(e, []core.TransactWriteOp{op}, nil).err,
					[]string{"ConditionalCheckFailed"}, []string{"The conditional request failed"})

				if wantItem {
					require.Len(t, canceled.CancellationReasons[0].Item, 2, mode)
					require.Equal(t, &ddbtypes.AttributeValueMemberS{Value: "old"}, canceled.CancellationReasons[0].Item["name"], mode)
				} else {
					require.Empty(t, canceled.CancellationReasons[0].Item, mode)
				}
			}
		})
	}
}
