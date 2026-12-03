package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// DynamoDB Local answers an InternalFailure (500) for an item with an attribute name of over 50000
// bytes, at any depth, whatever the size of the item. It is a limit of its JSON parser (Jackson's
// default maximum field name length, a StreamConstraintsException: "Name length (50001) exceeds the
// maximum allowed (50000, ...)"), not DynamoDB's: the developer guide allows 64 KB (#344). minidyn
// follows the guide, and Local's own rule for the value of an ExpressionAttributeNames entry, which
// is not a field name and answers: a name of 65535 bytes is stored and one of 65536 bytes or more is
// "Attribute name is too large, must be less than 65536 bytes". See "Intentional divergences" in
// e2e/README.md.
func TestE2E_AttributeName_LongItemNameDivergence(t *testing.T) {
	const (
		minidyn = "minidyn"
		local   = "dynamodb-local"
	)

	nested := func(name string) ekItem {
		return ksItemOf(ekItem{"m": &dynamodbtypes.AttributeValueMemberM{Value: ekItem{name: ekS("x")}}})
	}
	cases := []struct {
		name          string
		item          ekItem
		localFails    bool
		minidynAnswer string // "" when minidyn stores the item
	}{
		{"At50000Bytes", ksItemOf(ekItem{anName(50000): ekS("x")}), false, ""},
		{"Nested50000Bytes", nested(anName(50000)), false, ""},
		{"At50001Bytes", ksItemOf(ekItem{anName(50001): ekS("x")}), true, ""},
		{"NestedAt50001Bytes", nested(anName(50001)), true, ""},
		{"At65535Bytes", ksItemOf(ekItem{anName(anNameLimit - 1): ekS("x")}), true, ""},
		{"At65536Bytes", ksItemOf(ekItem{anName(anNameLimit): ekS("x")}), true, "Attribute name is too large, must be less than 65536 bytes"},
		{"NestedAt65536Bytes", nested(anName(anNameLimit)), true, "Attribute name is too large, must be less than 65536 bytes"},
		{"At100000Bytes", ksItemOf(ekItem{anName(100000): ekS("x")}), true, "Attribute name is too large, must be less than 65536 bytes"},
	}

	for _, tt := range cases {
		for engine, endpoint := range map[string]func(*testing.T) string{
			minidyn: setupMinidynEndpoint,
			local:   setupDynamoDBLocalEndpoint,
		} {
			t.Run(tt.name+"/"+engine, func(t *testing.T) {
				client := newSDKClient(t, endpoint(t))
				ctx := context.Background()

				ekCreateTables(ctx, t, client)

				err := isPut(tt.item, nil)(ctx, client)

				switch {
				case engine == local && tt.localFails:
					require.ErrorContains(t, err, "InternalFailure")
				case engine == minidyn && tt.minidynAnswer != "":
					require.ErrorContains(t, err, "ValidationException")
					require.ErrorContains(t, err, tt.minidynAnswer)
				default:
					require.NoError(t, err)
				}

				if err == nil {
					out, getErr := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(emptyKeyTable), Key: ekItem{"pk": ekS("a"), "sk": ekS("2")}})
					require.NoError(t, getErr)
					require.NotEmpty(t, out.Item, "the item is stored")
				}
			})
		}
	}
}
