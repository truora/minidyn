package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A key condition operand of a type its operator does not take (a set, a List, a Map, a Boolean or
// a null after a comparison, a BETWEEN or a begins_with) is an operand type error, as in DynamoDB
// Local, ahead of the other checks of the key condition (#367).
func TestQueryKeyConditionOperandType(t *testing.T) {
	c := require.New(t)
	cli := setupClient(tableName)
	c.NoError(ensurePokemonTable(cli))

	set := &dynamodbtypes.AttributeValueMemberSS{Value: []string{"a"}}
	operand := func(op, typ string) string {
		return "Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: " + op + ", operand type: " + typ
	}

	tests := []struct {
		name   string
		expr   string
		values map[string]dynamodbtypes.AttributeValue
		want   string
	}{
		{"GreaterThan", "id > :v", map[string]dynamodbtypes.AttributeValue{":v": set}, operand(">", "SS")},
		{"LessThanList", "id < :v", map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberL{}}, operand("<", "L")},
		{"AtLeastMap", "id >= :v", map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberM{}}, operand(">=", "M")},
		{"AtMostBool", "id <= :v", map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberBOOL{Value: true}}, operand("<=", "BOOL")},
		{"Between", "id BETWEEN :v AND :v", map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberNULL{Value: true}}, operand("BETWEEN", "NULL")},
		{"BeginsWith", "begins_with(id, :v)", map[string]dynamodbtypes.AttributeValue{":v": set}, operand("begins_with", "SS")},
		{"BeginsWithNumber", "begins_with(id, :v)", map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberN{Value: "1"}}, operand("begins_with", "N")},
		{"BeforeUnusedValue", "id > :v", map[string]dynamodbtypes.AttributeValue{":v": set, ":unused": set}, operand(">", "SS")},
		{"EqualityIsATypeMismatch", "id = :v", map[string]dynamodbtypes.AttributeValue{":v": set}, "Condition parameter type does not match schema type"},
		{"NumberOnTheHashKeyIsNotSupported", "id > :v", map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberN{Value: "1"}}, "Query key condition not supported"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := cli.Query(context.Background(), &dynamodb.QueryInput{
				TableName:                 aws.String(tableName),
				KeyConditionExpression:    aws.String(tt.expr),
				ExpressionAttributeValues: tt.values,
			})

			require.ErrorContains(t, err, "ValidationException")
			require.ErrorContains(t, err, tt.want)
		})
	}
}
