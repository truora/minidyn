package e2e

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The Message of the cancellation reason of a failed condition depends on the kind of
// TransactWriteItems member: ConditionCheck ends with a period, Put, Update and Delete do not
// (#209). The existing cases compare only the code and the item.

func TestE2E_TransactWriteConditionFailedReasonMessage(t *testing.T) {
	failing := "attribute_not_exists(id)"

	members := map[string]func() dynamodbtypes.TransactWriteItem{
		"Put": func() dynamodbtypes.TransactWriteItem {
			return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
				TableName:           aws.String(parityPokemonTable),
				Item:                parityPokemonKey("001"),
				ConditionExpression: aws.String(failing),
			}}
		},
		"Update": func() dynamodbtypes.TransactWriteItem {
			return dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
				TableName:                 aws.String(parityPokemonTable),
				Key:                       parityPokemonKey("001"),
				UpdateExpression:          aws.String("SET #n = :n"),
				ConditionExpression:       aws.String(failing),
				ExpressionAttributeNames:  map[string]string{"#n": "name"},
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":n": &dynamodbtypes.AttributeValueMemberS{Value: "x"}},
			}}
		},
		"Delete": func() dynamodbtypes.TransactWriteItem {
			return dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{
				TableName:           aws.String(parityPokemonTable),
				Key:                 parityPokemonKey("001"),
				ConditionExpression: aws.String(failing),
			}}
		},
		"ConditionCheck": func() dynamodbtypes.TransactWriteItem {
			return dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName:           aws.String(parityPokemonTable),
				Key:                 parityPokemonKey("001"),
				ConditionExpression: aws.String(failing),
			}}
		},
	}

	for _, kind := range []string{"Put", "Update", "Delete", "ConditionCheck"} {
		t.Run(kind, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				ctx := context.Background()

				parityCreatePokemonTable(ctx, t, client)
				parityCreatePokemon(ctx, t, client, parityPokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})

				_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
					TransactItems: []dynamodbtypes.TransactWriteItem{members[kind]()},
				})
				require.Error(t, err)

				var tce *dynamodbtypes.TransactionCanceledException
				require.True(t, errors.As(err, &tce))

				out := []any{aws.ToString(tce.Message)}
				for _, reason := range tce.CancellationReasons {
					out = append(out, aws.ToString(reason.Code), aws.ToString(reason.Message))
				}

				return out
			})
		})
	}
}
