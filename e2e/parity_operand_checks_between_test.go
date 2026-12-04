package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// The bounds of a BETWEEN of different types in a KeyConditionExpression are reported by Local in the
// walk of the text (#368), like those of any condition: ahead of a later operand error, an undefined
// or unused value, a nested key path, ConsistentRead on a GSI and every error of the key schema (two
// conditions on a key, an OR, a missing hash key, a key of another type), and after an earlier error
// of the text. Each text is sent on an empty table, with the bounds :v (S) and :w (N).
type betweenKeyCase struct {
	text       string
	index      string
	consistent bool
	extra      map[string]dynamodbtypes.AttributeValue
	filter     string
}

var betweenKeyCases = []betweenKeyCase{
	{text: "pk = :v AND sk BETWEEN :v AND :w"},
	{text: "pk = :v AND sk BETWEEN :v AND :w AND size(size(sk)) = :w"},
	{text: "pk = :v AND sk BETWEEN :v AND :w AND size(sk, sk) = :w"},
	{text: "pk = :v AND sk BETWEEN :v AND :w AND attribute_exists(size(sk))"},
	{text: "size(size(sk)) = :w AND pk = :v AND sk BETWEEN :v AND :w"},
	{text: "pk = :v AND sk BETWEEN :v AND :w", extra: map[string]dynamodbtypes.AttributeValue{":unused": fzS("u")}},
	{text: "pk = :v AND sk BETWEEN :v AND :w AND sk = :undeclared"},
	{text: "pk.x = :v AND sk BETWEEN :v AND :w"},
	{text: "pk = :v AND sk BETWEEN :v AND :w AND pk.x = :v"},
	{text: "pk = :v AND sk.x BETWEEN :v AND :w"},
	{text: "g = :v AND sk BETWEEN :v AND :w", index: fuzzGSI, consistent: true},
	{text: "g = :v AND sk BETWEEN :v AND :w", index: fuzzGSI},
	{text: "pk = :v AND sk BETWEEN :v AND :w", consistent: true},
	{text: "pk = :v AND sk BETWEEN :v AND :w AND sk = :v"},
	{text: "pk = :v AND sk BETWEEN :v AND :w OR pk = :v"},
	{text: "sk BETWEEN :v AND :w"},
	{text: "pk = :v AND foo BETWEEN :v AND :w"},
	{text: "pk = :v AND foo BETWEEN :v AND :w AND sk = :v"},
	{text: "pk = :v AND foo BETWEEN :v AND :w AND size(size(foo)) = :w"},
	{text: "pk = :v AND sk = :v AND foo BETWEEN :v AND :w"},
	{text: "pk = :w AND sk BETWEEN :v AND :w"},
	{text: "pk = :v AND sk BETWEEN :v AND :w", filter: "size(size(a)) = :v"},
	{text: "pk = :v AND sk BETWEEN :w AND :v"},
	{text: "pk = :v AND sk BETWEEN :v AND :w AND begins_with(sk, :w)"},
	{text: "pk = :v AND sk BETWEEN :v AND :b"},
	{text: "pk = :v AND sk BETWEEN :v AND :w AND sk BETWEEN :v AND :w"},
	{text: "pk = :v AND sk BETWEEN :v AND :w AND sk BETWEEN :w AND :v"},
}

func TestE2E_OperandChecksKeyConditionBetween(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
		ctx := context.Background()
		fuzzSetup(ctx, t, client)

		var out strings.Builder

		for _, p := range betweenKeyCases {
			values := operandValues(p.text + p.filter)
			if values == nil {
				values = map[string]dynamodbtypes.AttributeValue{}
			}

			for k, v := range p.extra {
				values[k] = v
			}

			in := &dynamodb.QueryInput{
				TableName: aws.String(fuzzTable), KeyConditionExpression: aws.String(p.text),
				ExpressionAttributeValues: values, ExpressionAttributeNames: syntaxNames(p.text),
			}
			if p.index != "" {
				in.IndexName = aws.String(p.index)
			}

			if p.consistent {
				in.ConsistentRead = aws.Bool(true)
			}

			if p.filter != "" {
				in.FilterExpression = aws.String(p.filter)
			}

			_, err := client.Query(ctx, in)
			fmt.Fprintf(&out, "%q idx=%q cr=%v extra=%d filter=%q: %s\n", p.text, p.index, p.consistent, len(p.extra), p.filter, fuzzErrString(err))
		}

		return out.String()
	})
}
