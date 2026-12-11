package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// A TransactWriteItems with no list and one with an empty list are two different requests, and
// each has its own text. The server front end tells them apart too (ItemsNull is its list being nil),
// and the differential test and the raw JSON test of the server cover that. This test is the one that
// asserts the absolute texts of aws-v2, with the words as the tests of the transaction shape had them.
func TestTransactWriteItemsEmptyListIsNotANullList(t *testing.T) {
	c := NewClient()

	_, err := c.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{})
	requireAPIError(t, err, "ValidationException", "Value null at 'transactItems' failed to satisfy constraint: Member must not be null")

	_, err = c.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{}})
	requireAPIError(t, err, "ValidationException", "Value [] at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1")
}

// TransactGetItems words an empty list as a null one, as DynamoDB Local does (#319), so a missing
// list and an empty list get the same text.
func TestTransactGetItemsEmptyListIsWordedAsANullList(t *testing.T) {
	c := NewClient()
	want := "Value null at 'transactItems' failed to satisfy constraint: Member must not be null"

	_, err := c.TransactGetItems(context.Background(), &dynamodb.TransactGetItemsInput{})
	requireAPIError(t, err, "ValidationException", want)

	_, err = c.TransactGetItems(context.Background(), &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{}})
	requireAPIError(t, err, "ValidationException", want)

	_, err = c.TransactGetItems(context.Background(), &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{{}}})
	requireAPIError(t, err, "ValidationException", want+" | index: 0; field: Get")
}
