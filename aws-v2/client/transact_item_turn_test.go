package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const (
	requiredMemberText = "conditionCheck.conditionExpression' failed to satisfy constraint: Member must not be null"
	missingTableText   = "Cannot do operations on a non-existent table"
)

func nullConditionCheck() dynamodbtypes.TransactWriteItem {
	return dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
		TableName: aws.String(tableName), Key: keyID("1"),
	}}
}

// DynamoDB Local looks each item's table up in the item's turn: after the earlier items were
// judged and before the later ones are looked at. So the first error of the request wins, and a
// later item's missing table or invalid name does not come before it (#450).
func TestTransactWriteItemsLooksTablesUpInTheItemsTurn(t *testing.T) {
	missing := putTransactItem("nosuch", "9")
	update := dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
		TableName: aws.String(tableName), Key: keyID("1"), UpdateExpression: aws.String("SET a = b + :n"),
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":n": &dynamodbtypes.AttributeValueMemberN{Value: "1"}},
	}}
	noKey := dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
		TableName: aws.String(tableName), Item: map[string]dynamodbtypes.AttributeValue{"x": &dynamodbtypes.AttributeValueMemberS{Value: "a"}},
	}}

	tests := []struct {
		name  string
		items []dynamodbtypes.TransactWriteItem
		want  string
	}{
		{"NullCheckThenMissingTable", []dynamodbtypes.TransactWriteItem{nullConditionCheck(), missing}, requiredMemberText},
		{
			"NullCheckThenMissingTableOfACheck",
			[]dynamodbtypes.TransactWriteItem{nullConditionCheck(), {ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName: aws.String("nosuch"), Key: keyID("1"),
			}}},
			requiredMemberText,
		},
		{"NullCheckThenInvalidTableName", []dynamodbtypes.TransactWriteItem{nullConditionCheck(), putTransactItem("a", "9")}, requiredMemberText},
		{"NullCheckThenEmptyTableName", []dynamodbtypes.TransactWriteItem{nullConditionCheck(), putTransactItem("", "9")}, requiredMemberText},
		{"MissingTableThenNullCheck", []dynamodbtypes.TransactWriteItem{missing, nullConditionCheck()}, missingTableText},
		{"InvalidTableNameThenNullCheck", []dynamodbtypes.TransactWriteItem{putTransactItem("a", "9"), nullConditionCheck()}, "Invalid table/index name"},
		{"BadKeyThenMissingTable", []dynamodbtypes.TransactWriteItem{noKey, missing}, "One of the required keys was not given a value"},
		{
			"DuplicateThenMissingTable",
			[]dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "1"), putTransactItem(tableName, "1"), missing},
			"multiple operations on one item",
		},
		{"RuntimeErrorThenMissingTable", []dynamodbtypes.TransactWriteItem{update, missing}, "refers to an attribute that does not exist in the item"},
		{
			"ARNOfAMissingTableInALaterItem",
			[]dynamodbtypes.TransactWriteItem{
				putTransactItem(tableName, "1"),
				putTransactItem("arn:aws:dynamodb:us-east-1:000000000000:table/nosuch", "2"),
			},
			missingTableText,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := pokemonsClient(t)

			_, err := c.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{TransactItems: tt.items})

			require.ErrorContains(t, err, tt.want)
			requireStored(t, c, "1", false)
		})
	}
}

// The tables a transaction reached are watched for rollback, and only those: the writes of the
// items before a missing table are put back, and the undo log is released so the next transaction
// can watch the tables again.
func TestTransactWriteItemsRewindsTheTablesItReached(t *testing.T) {
	c := pokemonsClient(t)
	require.NoError(t, AddTable(context.Background(), c, "others", "id", ""))

	items := []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "1"), putTransactItem("others", "2"), putTransactItem("nosuch", "3")}

	for range 2 {
		_, err := c.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{TransactItems: items})

		require.ErrorContains(t, err, missingTableText)
		requireStored(t, c, "1", false)

		out, getErr := c.GetItem(context.Background(), &dynamodb.GetItemInput{TableName: aws.String("others"), Key: keyID("2")})
		require.NoError(t, getErr)
		require.Empty(t, out.Item)
	}

	_, err := c.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{TransactItems: items[:2]})
	require.NoError(t, err)
	requireStored(t, c, "1", true)
}

// A transaction that failed on a later missing table was not applied, so it is not remembered: once
// the table exists the same token applies it, and it is not a replay.
func TestTransactWriteItemsTokenRetryAfterAMissingTable(t *testing.T) {
	c := pokemonsClient(t)
	input := &dynamodb.TransactWriteItemsInput{
		ClientRequestToken: aws.String("tok-450"),
		TransactItems:      []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "1"), putTransactItem("later", "2")},
	}

	_, err := c.TransactWriteItems(context.Background(), input)
	require.ErrorContains(t, err, missingTableText)
	requireStored(t, c, "1", false)

	require.NoError(t, AddTable(context.Background(), c, "later", "id", ""))

	_, err = c.TransactWriteItems(context.Background(), input)
	require.NoError(t, err)
	requireStored(t, c, "1", true)
}

// An invalid ReturnConsumedCapacity is reported only when nothing else fails, so a later missing
// table is the answer; an emulated failure armed for that table still comes first of all.
func TestTransactWriteItemsLaterMissingTableAndTheModeOrFailure(t *testing.T) {
	items := []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "1"), putTransactItem("later", "2")}

	t.Run("InvalidModeIsNotTheAnswer", func(t *testing.T) {
		c := pokemonsClient(t)

		_, err := c.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{TransactItems: items, ReturnConsumedCapacity: "FOO"})

		require.ErrorContains(t, err, missingTableText)
		requireStored(t, c, "1", false)
	})

	// with a mode that bills, the capacity of the writes is measured before the later table is
	// known: the missing table is the answer, nothing is stored and nothing panics
	t.Run("TotalModeWithAMissingTableLater", func(t *testing.T) {
		c := pokemonsClient(t)

		require.NotPanics(t, func() {
			_, err := c.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{TransactItems: items, ReturnConsumedCapacity: "TOTAL"})

			require.ErrorContains(t, err, missingTableText)
		})
		requireStored(t, c, "1", false)
	})

	t.Run("EmulatedFailureOfTheLaterTable", func(t *testing.T) {
		c := pokemonsClient(t)
		c.setTableFailureCondition("later", "", FailureConditionInternalServerError)

		_, err := c.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{TransactItems: items})

		require.ErrorContains(t, err, "emulated error")
		requireStored(t, c, "1", false)
	})
}
