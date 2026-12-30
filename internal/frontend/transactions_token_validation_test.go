package frontend

import (
	"slices"
	"testing"

	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/types"
)

// DynamoDB Local reports the wrong operation count of an item, an invalid number and an invalid
// name entry anywhere in the request before it looks the ClientRequestToken up (#345). So the answer
// is the validation text whatever the state of the token: never an IdempotentParameterMismatch for a
// token that was used with other parameters, and never the replay of the call that used it.
func TestTransactWriteValidatesTheItemsBeforeLookingUpTheToken(t *testing.T) {
	badNumber := tput(0, "pokemons", "2")
	badNumber.Item["n"] = &types.Item{N: new("abc")}

	emptyName := tput(0, "pokemons", "2")
	emptyName.ConditionExpression = new("attribute_not_exists(#a)")
	emptyName.Names = map[string]string{"#a": ""}

	requests := map[string]struct {
		items int
		ops   []core.TransactWriteOp
		want  string
	}{
		"a put and an empty item": {
			2,
			[]core.TransactWriteOp{tput(0, "pokemons", "2")},
			"Invalid Request: TransactWriteRequest should contain Delete or Put or Update request | index: 1",
		},
		"one item with two operations": {
			1,
			[]core.TransactWriteOp{tput(0, "pokemons", "2"), tdelete(0, "pokemons", "2")},
			"TransactItems can only contain one of Check, Put, Update or Delete | index: 0",
		},
		"a number abc": {
			1,
			[]core.TransactWriteOp{badNumber},
			"The parameter cannot be converted to a numeric value: abc | path: n; number: abc",
		},
		"a name with an empty value": {
			1,
			[]core.TransactWriteOp{emptyName},
			"ExpressionAttributeNames contains invalid value: Empty attribute name for key #a | bytes: 0",
		},
	}

	tokens := map[string]*string{"a used token": new("tok"), "a new token": new("fresh"), "no token": nil}

	for tokenName, token := range tokens {
		for name, tt := range requests {
			t.Run(tokenName+" with "+name, func(t *testing.T) {
				e, _ := tokenEngine(t)

				// "tok" is remembered for another request: the one of these that repeats it differs.
				require.NoError(t, write(e, []core.TransactWriteOp{tput(0, "pokemons", "1")}, withToken("tok")).err)

				_, err := e.TransactWriteItems(&TransactWrite{Items: tt.items, Token: token}, func() []core.TransactWriteOp {
					return slices.Clone(tt.ops)
				})

				apiErr, ok := errorsAs[smithy.APIError](err)
				require.True(t, ok, "%T is an SDK error: %v", err, err)
				require.Equal(t, "ValidationException", apiErr.ErrorCode())
				require.Equal(t, tt.want, apiErr.ErrorMessage())
				require.False(t, stored(t, e, "pokemons", "2"), "nothing was written")
			})
		}
	}
}
