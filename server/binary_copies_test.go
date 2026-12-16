package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
)

// Binary values do not share their bytes with the stored item, in either direction (#498).
func binaryCopiesItem() map[string]*AttributeValue {
	return map[string]*AttributeValue{
		"id": {S: aws.String("a")},
		"b":  {B: []byte("one")},
		"bs": {BS: [][]byte{[]byte("two"), []byte("three")}},
		"m":  {M: map[string]*AttributeValue{"b": {B: []byte("four")}, "bs": {BS: [][]byte{[]byte("five")}}}},
		"l":  {L: []*AttributeValue{{B: []byte("six")}, {BS: [][]byte{[]byte("seven")}}}},
	}
}

func scribble(b []byte) {
	for i := range b {
		b[i] = 'X'
	}
}

func TestPutItemDoesNotShareBinaryInputBytes(t *testing.T) {
	t.Parallel()

	c := NewClient()
	idTable(t, c, "bincopies")

	item := binaryCopiesItem()
	_, err := c.PutItem(context.Background(), &PutItemInput{TableName: aws.String("bincopies"), Item: item})
	require.NoError(t, err)

	scribble(item["b"].B)
	scribble(item["bs"].BS[0])
	scribble(item["bs"].BS[1])
	scribble(item["m"].M["b"].B)
	scribble(item["m"].M["bs"].BS[0])
	scribble(item["l"].L[0].B)
	scribble(item["l"].L[1].BS[0])

	got, err := c.GetItem(context.Background(), &GetItemInput{TableName: aws.String("bincopies"), Key: idKey("a")})
	require.NoError(t, err)
	require.Equal(t, binaryCopiesItem(), got.Item)
}

func TestGetItemDoesNotShareBinaryOutputBytes(t *testing.T) {
	t.Parallel()

	c := NewClient()
	idTable(t, c, "bincopies")

	_, err := c.PutItem(context.Background(), &PutItemInput{TableName: aws.String("bincopies"), Item: binaryCopiesItem()})
	require.NoError(t, err)

	got, err := c.GetItem(context.Background(), &GetItemInput{TableName: aws.String("bincopies"), Key: idKey("a")})
	require.NoError(t, err)

	scribble(got.Item["b"].B)
	scribble(got.Item["bs"].BS[0])
	scribble(got.Item["bs"].BS[1])
	scribble(got.Item["m"].M["b"].B)
	scribble(got.Item["m"].M["bs"].BS[0])
	scribble(got.Item["l"].L[0].B)
	scribble(got.Item["l"].L[1].BS[0])

	again, err := c.GetItem(context.Background(), &GetItemInput{TableName: aws.String("bincopies"), Key: idKey("a")})
	require.NoError(t, err)
	require.Equal(t, binaryCopiesItem(), again.Item)
}
