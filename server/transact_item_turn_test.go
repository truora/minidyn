package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const (
	requiredMemberText = "conditionCheck.conditionExpression' failed to satisfy constraint: Member must not be null"
	missingTableText   = "Cannot do operations on a non-existent table"
)

func nullConditionCheck() TransactWriteItem {
	return TransactWriteItem{ConditionCheck: &ConditionCheck{TableName: aws.String("pokemons"), Key: idKey("1")}}
}

func createOthersTable(t *testing.T, c *Client, name string) {
	t.Helper()

	_, err := c.CreateTable(context.Background(), &CreateTableInput{
		TableName:            aws.String(name),
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		BillingMode:          ddbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)
}

// DynamoDB Local looks each item's table up in the item's turn: after the earlier items were
// judged and before the later ones are looked at. So the first error of the request wins, and a
// later item's missing table or invalid name does not come before it (#450).
func TestServerTransactWriteItemsLooksTablesUpInTheItemsTurn(t *testing.T) {
	missing := putTransactItem("nosuch", "9")
	update := TransactWriteItem{Update: &Update{
		TableName: aws.String("pokemons"), Key: idKey("1"), UpdateExpression: aws.String("SET a = b + :n"),
		ExpressionAttributeValues: map[string]*AttributeValue{":n": {N: aws.String("1")}},
	}}
	noKey := TransactWriteItem{Put: &Put{TableName: aws.String("pokemons"), Item: map[string]*AttributeValue{"x": {S: aws.String("a")}}}}

	tests := []struct {
		name  string
		items []TransactWriteItem
		want  string
	}{
		{"NullCheckThenMissingTable", []TransactWriteItem{nullConditionCheck(), missing}, requiredMemberText},
		{
			"NullCheckThenMissingTableOfACheck",
			[]TransactWriteItem{nullConditionCheck(), {ConditionCheck: &ConditionCheck{TableName: aws.String("nosuch"), Key: idKey("1")}}},
			requiredMemberText,
		},
		{"NullCheckThenInvalidTableName", []TransactWriteItem{nullConditionCheck(), putTransactItem("a", "9")}, requiredMemberText},
		{"NullCheckThenEmptyTableName", []TransactWriteItem{nullConditionCheck(), putTransactItem("", "9")}, requiredMemberText},
		{"MissingTableThenNullCheck", []TransactWriteItem{missing, nullConditionCheck()}, missingTableText},
		{"InvalidTableNameThenNullCheck", []TransactWriteItem{putTransactItem("a", "9"), nullConditionCheck()}, "Invalid table/index name"},
		{"BadKeyThenMissingTable", []TransactWriteItem{noKey, missing}, "One of the required keys was not given a value"},
		{
			"DuplicateThenMissingTable",
			[]TransactWriteItem{putTransactItem("pokemons", "1"), putTransactItem("pokemons", "1"), missing},
			"multiple operations on one item",
		},
		{"RuntimeErrorThenMissingTable", []TransactWriteItem{update, missing}, "refers to an attribute that does not exist in the item"},
		{
			"ARNOfAMissingTableInALaterItem",
			[]TransactWriteItem{putTransactItem("pokemons", "1"), putTransactItem("arn:aws:dynamodb:us-east-1:000000000000:table/nosuch", "2")},
			missingTableText,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newServerWithPokemonTable(t)

			_, err := c.TransactWriteItems(context.Background(), &TransactWriteItemsInput{TransactItems: tt.items})

			require.ErrorContains(t, err, tt.want)
			requireStored(t, c, "1", false)
		})
	}
}

// The tables a transaction reached are watched for rollback, and only those: the writes of the
// items before a missing table are put back, and the undo log is released so the next transaction
// can watch the tables again.
func TestServerTransactWriteItemsRewindsTheTablesItReached(t *testing.T) {
	c := newServerWithPokemonTable(t)
	createOthersTable(t, c, "others")

	items := []TransactWriteItem{putTransactItem("pokemons", "1"), putTransactItem("others", "2"), putTransactItem("nosuch", "3")}

	for range 2 {
		_, err := c.TransactWriteItems(context.Background(), &TransactWriteItemsInput{TransactItems: items})

		require.ErrorContains(t, err, missingTableText)
		requireStored(t, c, "1", false)

		out, getErr := c.GetItem(context.Background(), &GetItemInput{TableName: aws.String("others"), Key: idKey("2")})
		require.NoError(t, getErr)
		require.Empty(t, out.Item)
	}

	_, err := c.TransactWriteItems(context.Background(), &TransactWriteItemsInput{TransactItems: items[:2]})
	require.NoError(t, err)
	requireStored(t, c, "1", true)
}

// A transaction that failed on a later missing table was not applied, so it is not remembered: once
// the table exists the same token applies it, and it is not a replay.
func TestServerTransactWriteItemsTokenRetryAfterAMissingTable(t *testing.T) {
	c := newServerWithPokemonTable(t)
	items := []TransactWriteItem{putTransactItem("pokemons", "1"), putTransactItem("later", "2")}
	input := &TransactWriteItemsInput{ClientRequestToken: aws.String("tok-450"), TransactItems: items}

	_, err := c.TransactWriteItems(context.Background(), input)
	require.ErrorContains(t, err, missingTableText)
	requireStored(t, c, "1", false)

	createOthersTable(t, c, "later")

	_, err = c.TransactWriteItems(context.Background(), input)
	require.NoError(t, err)
	requireStored(t, c, "1", true)
}

// An invalid ReturnConsumedCapacity is reported only when nothing else fails, so a later missing
// table is the answer; an emulated failure armed for that table still comes first of all.
func TestServerTransactWriteItemsLaterMissingTableAndTheModeOrFailure(t *testing.T) {
	items := []TransactWriteItem{putTransactItem("pokemons", "1"), putTransactItem("later", "2")}

	t.Run("InvalidModeIsNotTheAnswer", func(t *testing.T) {
		c := newServerWithPokemonTable(t)

		_, err := c.TransactWriteItems(context.Background(), &TransactWriteItemsInput{TransactItems: items, ReturnConsumedCapacity: "FOO"})

		require.ErrorContains(t, err, missingTableText)
		requireStored(t, c, "1", false)
	})

	// with a mode that bills, the capacity of the writes is measured before the later table is
	// known: the missing table is the answer, nothing is stored and nothing panics
	t.Run("TotalModeWithAMissingTableLater", func(t *testing.T) {
		c := newServerWithPokemonTable(t)

		require.NotPanics(t, func() {
			_, err := c.TransactWriteItems(context.Background(), &TransactWriteItemsInput{TransactItems: items, ReturnConsumedCapacity: "TOTAL"})

			require.ErrorContains(t, err, missingTableText)
		})
		requireStored(t, c, "1", false)
	})

	t.Run("EmulatedFailureOfTheLaterTable", func(t *testing.T) {
		c := newServerWithPokemonTable(t)
		c.setTableFailureCondition("later", "", emulatedInternalServerError)

		_, err := c.TransactWriteItems(context.Background(), &TransactWriteItemsInput{TransactItems: items})

		require.ErrorContains(t, err, "emulated error")
		requireStored(t, c, "1", false)
	})
}
