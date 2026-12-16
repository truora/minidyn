package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// Binary values do not share their bytes with the stored item, in either direction (#498).
func binaryCopiesItem() map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{
		"pk": &dynamodbtypes.AttributeValueMemberS{Value: "a"},
		"sk": &dynamodbtypes.AttributeValueMemberN{Value: "1"},
		"b":  &dynamodbtypes.AttributeValueMemberB{Value: []byte("one")},
		"bs": &dynamodbtypes.AttributeValueMemberBS{Value: [][]byte{[]byte("two"), []byte("three")}},
		"m": &dynamodbtypes.AttributeValueMemberM{Value: map[string]dynamodbtypes.AttributeValue{
			"b":  &dynamodbtypes.AttributeValueMemberB{Value: []byte("four")},
			"bs": &dynamodbtypes.AttributeValueMemberBS{Value: [][]byte{[]byte("five")}},
		}},
		"l": &dynamodbtypes.AttributeValueMemberL{Value: []dynamodbtypes.AttributeValue{
			&dynamodbtypes.AttributeValueMemberB{Value: []byte("six")},
			&dynamodbtypes.AttributeValueMemberBS{Value: [][]byte{[]byte("seven")}},
		}},
	}
}

func scribbleBinaries(item map[string]dynamodbtypes.AttributeValue) {
	scribble := func(b []byte) {
		for i := range b {
			b[i] = 'X'
		}
	}

	scribble(item["b"].(*dynamodbtypes.AttributeValueMemberB).Value)

	for _, m := range item["bs"].(*dynamodbtypes.AttributeValueMemberBS).Value {
		scribble(m)
	}

	m := item["m"].(*dynamodbtypes.AttributeValueMemberM).Value
	scribble(m["b"].(*dynamodbtypes.AttributeValueMemberB).Value)
	scribble(m["bs"].(*dynamodbtypes.AttributeValueMemberBS).Value[0])

	l := item["l"].(*dynamodbtypes.AttributeValueMemberL).Value
	scribble(l[0].(*dynamodbtypes.AttributeValueMemberB).Value)
	scribble(l[1].(*dynamodbtypes.AttributeValueMemberBS).Value[0])
}

func TestPutItemDoesNotShareBinaryInputBytes(t *testing.T) {
	client := numberPrecisionClient(t)
	key := map[string]dynamodbtypes.AttributeValue{"pk": &dynamodbtypes.AttributeValueMemberS{Value: "a"}, "sk": &dynamodbtypes.AttributeValueMemberN{Value: "1"}}

	item := binaryCopiesItem()
	_, err := client.PutItem(context.Background(), &dynamodb.PutItemInput{TableName: aws.String("numbers"), Item: item})
	require.NoError(t, err)

	scribbleBinaries(item)

	got, err := client.GetItem(context.Background(), &dynamodb.GetItemInput{TableName: aws.String("numbers"), Key: key})
	require.NoError(t, err)
	require.Equal(t, binaryCopiesItem(), got.Item)
}

func TestGetItemDoesNotShareBinaryOutputBytes(t *testing.T) {
	client := numberPrecisionClient(t)
	key := map[string]dynamodbtypes.AttributeValue{"pk": &dynamodbtypes.AttributeValueMemberS{Value: "a"}, "sk": &dynamodbtypes.AttributeValueMemberN{Value: "1"}}

	_, err := client.PutItem(context.Background(), &dynamodb.PutItemInput{TableName: aws.String("numbers"), Item: binaryCopiesItem()})
	require.NoError(t, err)

	got, err := client.GetItem(context.Background(), &dynamodb.GetItemInput{TableName: aws.String("numbers"), Key: key})
	require.NoError(t, err)

	scribbleBinaries(got.Item)

	again, err := client.GetItem(context.Background(), &dynamodb.GetItemInput{TableName: aws.String("numbers"), Key: key})
	require.NoError(t, err)
	require.Equal(t, binaryCopiesItem(), again.Item)
}

func TestUpdateItemDoesNotShareBinaryValueBytes(t *testing.T) {
	client := numberPrecisionClient(t)
	key := map[string]dynamodbtypes.AttributeValue{"pk": &dynamodbtypes.AttributeValueMemberS{Value: "a"}, "sk": &dynamodbtypes.AttributeValueMemberN{Value: "1"}}

	values := map[string]dynamodbtypes.AttributeValue{
		":b":  &dynamodbtypes.AttributeValueMemberB{Value: []byte("one")},
		":bs": &dynamodbtypes.AttributeValueMemberBS{Value: [][]byte{[]byte("two")}},
	}
	_, err := client.UpdateItem(context.Background(), &dynamodb.UpdateItemInput{
		TableName: aws.String("numbers"), Key: key,
		UpdateExpression: aws.String("SET b = :b, bs = :bs"), ExpressionAttributeValues: values,
	})
	require.NoError(t, err)

	values[":b"].(*dynamodbtypes.AttributeValueMemberB).Value[0] = 'X'
	values[":bs"].(*dynamodbtypes.AttributeValueMemberBS).Value[0][0] = 'X'

	got, err := client.GetItem(context.Background(), &dynamodb.GetItemInput{TableName: aws.String("numbers"), Key: key})
	require.NoError(t, err)
	require.Equal(t, []byte("one"), got.Item["b"].(*dynamodbtypes.AttributeValueMemberB).Value)
	require.Equal(t, [][]byte{[]byte("two")}, got.Item["bs"].(*dynamodbtypes.AttributeValueMemberBS).Value)
}
