package server

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A key condition operand of a type its operator does not take (a set, a List, a Map, a Boolean or
// a null after a comparison, a BETWEEN or a begins_with) is an operand type error, as in DynamoDB
// Local, ahead of the other checks of the key condition (#367).
func TestServerQueryKeyConditionOperandType(t *testing.T) {
	cli := newPokemonsClient(t)

	set := &ddbtypes.AttributeValueMemberSS{Value: []string{"a"}}
	operand := func(op, typ string) string {
		return "Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: " + op + ", operand type: " + typ
	}

	tests := []struct {
		name   string
		expr   string
		values map[string]ddbtypes.AttributeValue
		want   string
	}{
		{"GreaterThan", "id > :v", map[string]ddbtypes.AttributeValue{":v": set}, operand(">", "SS")},
		{"LessThanList", "id < :v", map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberL{}}, operand("<", "L")},
		{"AtLeastMap", "id >= :v", map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberM{}}, operand(">=", "M")},
		{"AtMostBool", "id <= :v", map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberBOOL{Value: true}}, operand("<=", "BOOL")},
		{"Between", "id BETWEEN :v AND :v", map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberNULL{Value: true}}, operand("BETWEEN", "NULL")},
		{"BeginsWith", "begins_with(id, :v)", map[string]ddbtypes.AttributeValue{":v": set}, operand("begins_with", "SS")},
		{"BeginsWithNumber", "begins_with(id, :v)", map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberN{Value: "1"}}, operand("begins_with", "N")},
		{"BeforeUnusedValue", "id > :v", map[string]ddbtypes.AttributeValue{":v": set, ":unused": set}, operand(">", "SS")},
		{"EqualityIsATypeMismatch", "id = :v", map[string]ddbtypes.AttributeValue{":v": set}, "Condition parameter type does not match schema type"},
		{"NumberOnTheHashKeyIsNotSupported", "id > :v", map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberN{Value: "1"}}, "Query key condition not supported"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := cli.Query(context.Background(), &dynamodb.QueryInput{
				TableName:                 aws.String("pokemons"),
				KeyConditionExpression:    aws.String(tt.expr),
				ExpressionAttributeValues: tt.values,
			})

			require.ErrorContains(t, err, "ValidationException")
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func newPokemonsClient(t *testing.T) *dynamodb.Client {
	t.Helper()

	ts := httptest.NewServer(NewServer())
	t.Cleanup(ts.Close)

	cli := newTestDynamoClient(t, ts.URL)
	makeBasicTable(t, cli, "pokemons", "id")

	return cli
}
