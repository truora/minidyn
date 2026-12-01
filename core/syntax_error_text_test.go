package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A syntax error reads the same for every operation: DynamoDB's label, the token it rejects and
// its context (#188).
func TestSyntaxErrorTextOfEveryOperation(t *testing.T) {
	s := func(v string) *types.Item { return &types.Item{S: &v} }
	id := map[string]*types.Item{":id": s("001")}

	searches := map[string]struct {
		in   QueryInput
		want string
	}{
		"scan filter":      {QueryInput{Scan: true, FilterExpression: "a = :v AND"}, `Invalid FilterExpression: Syntax error; token: "<EOF>", near: "AND"`},
		"scan bare filter": {QueryInput{Scan: true, FilterExpression: "a"}, `Invalid FilterExpression: Syntax error; token: "<EOF>", near: "a"`},
		"scan blank filter": {
			QueryInput{Scan: true, FilterExpression: "  "}, `Invalid FilterExpression: Syntax error; token: "<EOF>", near: "  "`,
		},
		"scan projection": {QueryInput{Scan: true, ProjectionExpression: "a,"}, `Invalid ProjectionExpression: Syntax error; token: "<EOF>", near: ","`},
		"scan blank projection": {
			QueryInput{Scan: true, ProjectionExpression: "   "}, `Invalid ProjectionExpression: Syntax error; token: "<EOF>", near: "   "`,
		},
		"query key condition": {
			QueryInput{KeyConditionExpression: "id = :id sk", ExpressionAttributeValues: id},
			`Invalid KeyConditionExpression: Syntax error; token: "sk", near: ":id sk"`,
		},
		"query filter": {
			QueryInput{KeyConditionExpression: "id = :id", FilterExpression: "x = = :id", ExpressionAttributeValues: id},
			`Invalid FilterExpression: Syntax error; token: "=", near: "= = :id"`,
		},
		"query projection": {
			QueryInput{KeyConditionExpression: "id = :id", ProjectionExpression: "(a)", ExpressionAttributeValues: id},
			`Invalid ProjectionExpression: Syntax error; token: "(", near: "(a"`,
		},
	}

	for name, tt := range searches {
		t.Run(name, func(t *testing.T) {
			table, err := createPokemonTable()
			require.NoError(t, err)

			tt.in.ScanIndexForward = true

			_, err = table.SearchData(tt.in)
			require.ErrorContains(t, err, tt.want)
		})
	}
}
