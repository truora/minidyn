package client

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// A set with a duplicate member is rejected with Local's text, by the type of the set (#284): a
// String Set lists its members, a Number Set (compared by value, #283) and a Binary Set do not.

// setMessage is the text of a ValidationException without minidyn's detail after " | ".
func setMessage(t *testing.T, err error) string {
	t.Helper()

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, "ValidationException", apiErr.ErrorCode(), err.Error())

	msg, _, _ := strings.Cut(apiErr.ErrorMessage(), " | ")

	return msg
}

var duplicateSetCases = []struct {
	name string
	av   dynamodbtypes.AttributeValue
	msg  string
}{
	{"SS", &dynamodbtypes.AttributeValueMemberSS{Value: []string{"a", "b", "a"}}, "One or more parameter values were invalid: Input collection [a, b, a] contains duplicates"},
	{"NS same spelling", &dynamodbtypes.AttributeValueMemberNS{Value: []string{"1", "1"}}, "Input collection contains duplicates"},
	{"NS 1 and 1.0", &dynamodbtypes.AttributeValueMemberNS{Value: []string{"1", "1.0"}}, "Input collection contains duplicates"},
	{"NS 100 and 1E+2", &dynamodbtypes.AttributeValueMemberNS{Value: []string{"100", "1E+2"}}, "Input collection contains duplicates"},
	{"NS 0 and -0", &dynamodbtypes.AttributeValueMemberNS{Value: []string{"0", "-0"}}, "Input collection contains duplicates"},
	{"BS", &dynamodbtypes.AttributeValueMemberBS{Value: [][]byte{{1}, {1}}}, "One or more parameter values were invalid: Input collection of type BS contains duplicates."},
}

func TestDuplicateSetsUseLocalText(t *testing.T) {
	ctx := context.Background()
	table := aws.String("numbers")

	for _, tc := range duplicateSetCases {
		t.Run(tc.name, func(t *testing.T) {
			client := numberPrecisionClient(t)
			vals := map[string]dynamodbtypes.AttributeValue{":v": tc.av}
			eav := "ExpressionAttributeValues contains invalid value: " + tc.msg + " for key :v"

			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: numberItemWith(tc.av)})
			require.Equal(t, tc.msg, setMessage(t, err))

			_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: numberItemWith(
				&dynamodbtypes.AttributeValueMemberL{Value: []dynamodbtypes.AttributeValue{tc.av}})})
			require.Equal(t, tc.msg, setMessage(t, err))

			_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: numberPrecisionKey(), UpdateExpression: aws.String("ADD x :v"), ExpressionAttributeValues: vals,
			})
			require.Equal(t, eav, setMessage(t, err))

			_, err = client.Scan(ctx, &dynamodb.ScanInput{
				TableName: table, FilterExpression: aws.String("x = :v"), ExpressionAttributeValues: vals,
			})
			require.Equal(t, eav, setMessage(t, err))
		})
	}
}

// Numbers of the same value in another spelling are one member; different values are not.
func TestNumberSetMembersAreComparedByValue(t *testing.T) {
	ctx := context.Background()
	client := numberPrecisionClient(t)

	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("numbers"), Item: numberItemWith(
		&dynamodbtypes.AttributeValueMemberNS{Value: []string{"1", "1.5", "-1", "10"}})})
	require.NoError(t, err)
}
