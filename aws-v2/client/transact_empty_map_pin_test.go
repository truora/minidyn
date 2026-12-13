package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

type attrs = map[string]dynamodbtypes.AttributeValue

// Moving the transactions into the engine must not be observable: a map sent as {} and one sent as nil
// are answered the same by every field of a transaction, or, where they differ, as each of them was
// answered before. Every case asserts the exact answer ("" is a success), so a change of the answer
// of both is caught too.
func TestTransactEmptyMapIsNotObservableInAnyField(t *testing.T) {
	ctx := context.Background()
	empty := attrs{}

	answer := func(t *testing.T, build func(m attrs) any, m attrs) string {
		t.Helper()

		client := NewClient()
		require.NoError(t, ensurePokemonTable(client))

		var err error

		switch in := build(m).(type) {
		case *dynamodb.TransactWriteItemsInput:
			_, err = client.TransactWriteItems(ctx, in)
		case *dynamodb.TransactGetItemsInput:
			_, err = client.TransactGetItems(ctx, in)
		default:
			// A value instead of a pointer would match no case and pass as a success.
			t.Fatalf("build returned %T, not a pointer to a transaction input", in)
		}

		if err != nil {
			return err.Error()
		}

		return ""
	}

	// same pins that {} and nil get the one answer, which is want.
	same := func(t *testing.T, want string, build func(m attrs) any) {
		t.Helper()

		require.Equal(t, want, answer(t, build, nil), "nil")
		require.Equal(t, want, answer(t, build, empty), "{}")
	}

	// differ pins what the keep-empty mapping is for: the answer to a map sent as {} (wantEmpty) is not
	// the answer to one sent as nil (wantNil).
	differ := func(t *testing.T, wantEmpty, wantNil string, build func(m attrs) any) {
		t.Helper()

		require.NotEqual(t, wantEmpty, wantNil, "the case must tell {} from nil")
		require.Equal(t, wantEmpty, answer(t, build, empty), "{}")
		require.Equal(t, wantNil, answer(t, build, nil), "nil")
	}

	const (
		valuesEmpty     = "api error ValidationException: ExpressionAttributeValues must not be empty"
		keysInvalidText = "The number of conditions on the keys is invalid | expected keys: 1; got keys: 0"
		keysInvalid     = "api error ValidationException: " + keysInvalidText
		cancelled       = "TransactionCanceledException: Transaction cancelled, please refer cancellation reasons for specific reasons [ConditionalCheckFailed]"
	)

	write := func(item dynamodbtypes.TransactWriteItem) *dynamodb.TransactWriteItemsInput {
		return &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{item}}
	}

	t.Run("Put.Item", func(t *testing.T) {
		same(t, "api error ValidationException: One of the required keys was not given a value | field: id", func(m attrs) any {
			return write(dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: aws.String(tableName), Item: m}})
		})
	})

	t.Run("Put.ExpressionAttributeValues", func(t *testing.T) {
		differ(t, valuesEmpty, "", func(m attrs) any {
			return write(dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
				TableName: aws.String(tableName), Item: keyID("001"), ConditionExpression: aws.String("attribute_not_exists(id)"), ExpressionAttributeValues: m,
			}})
		})
	})

	// A names map sent as {} with no expression to use it is accepted, as nil is: the check of an empty
	// map is of the expression that reads it.
	t.Run("Put.ExpressionAttributeNames", func(t *testing.T) {
		same(t, "", func(m attrs) any {
			return write(dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
				TableName: aws.String(tableName), Item: keyID("001"), ExpressionAttributeNames: emptyNames(m),
			}})
		})
	})

	t.Run("Update.ExpressionAttributeValues", func(t *testing.T) {
		differ(t, valuesEmpty, "api error ValidationException: Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :v", func(m attrs) any {
			return write(dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
				TableName: aws.String(tableName), Key: keyID("001"), UpdateExpression: aws.String("SET a = :v"), ExpressionAttributeValues: m,
			}})
		})
	})

	t.Run("Update.ExpressionAttributeValues without an expression", func(t *testing.T) {
		same(t, "", func(m attrs) any {
			return write(dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
				TableName: aws.String(tableName), Key: keyID("001"), ExpressionAttributeValues: m,
			}})
		})
	})

	t.Run("Update.Key", func(t *testing.T) {
		same(t, keysInvalid, func(m attrs) any {
			return write(dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
				TableName: aws.String(tableName), Key: m, UpdateExpression: aws.String("SET a = :v"),
				ExpressionAttributeValues: attrs{":v": &dynamodbtypes.AttributeValueMemberS{Value: "x"}},
			}})
		})
	})

	t.Run("Delete.ExpressionAttributeValues", func(t *testing.T) {
		differ(t, valuesEmpty, cancelled, func(m attrs) any {
			return write(dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{
				TableName: aws.String(tableName), Key: keyID("001"), ConditionExpression: aws.String("attribute_exists(id)"), ExpressionAttributeValues: m,
			}})
		})
	})

	t.Run("Delete.ExpressionAttributeValues without an expression", func(t *testing.T) {
		same(t, "", func(m attrs) any {
			return write(dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{
				TableName: aws.String(tableName), Key: keyID("001"), ExpressionAttributeValues: m,
			}})
		})
	})

	t.Run("Delete.ExpressionAttributeNames", func(t *testing.T) {
		same(t, "", func(m attrs) any {
			return write(dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{
				TableName: aws.String(tableName), Key: keyID("001"), ExpressionAttributeNames: emptyNames(m),
			}})
		})
	})

	t.Run("Delete.Key", func(t *testing.T) {
		same(t, keysInvalid, func(m attrs) any {
			return write(dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: aws.String(tableName), Key: m}})
		})
	})

	t.Run("ConditionCheck.ExpressionAttributeValues", func(t *testing.T) {
		differ(t, valuesEmpty, cancelled, func(m attrs) any {
			return write(dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName: aws.String(tableName), Key: keyID("001"), ConditionExpression: aws.String("attribute_exists(id)"), ExpressionAttributeValues: m,
			}})
		})
	})

	t.Run("ConditionCheck.Key", func(t *testing.T) {
		same(t, keysInvalid, func(m attrs) any {
			return write(dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName: aws.String(tableName), Key: m, ConditionExpression: aws.String("attribute_exists(id)"),
			}})
		})
	})

	t.Run("Get.Key", func(t *testing.T) {
		same(t, "TransactionCanceledException: "+keysInvalidText, func(m attrs) any {
			return &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{{Get: &dynamodbtypes.Get{TableName: aws.String(tableName), Key: m}}}}
		})
	})
}

// emptyNames is a names map as {} when m is {}, and nil when m is nil: the same switch the cases make
// for the values.
func emptyNames(m attrs) map[string]string {
	if m == nil {
		return nil
	}

	return map[string]string{}
}

// The token does not tell a values map sent as {} from one sent as nil, when nothing uses the values.
func TestTransactTokenTreatsEmptyAndNilValuesAlike(t *testing.T) {
	ctx := context.Background()
	client, _ := newTokenClient(t)

	build := func(m attrs) *dynamodb.TransactWriteItemsInput {
		return tokenInput("tok", dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
			TableName: aws.String(tableName), Item: keyID("001"), ExpressionAttributeValues: m,
		}})
	}

	_, err := client.TransactWriteItems(ctx, build(nil))
	require.NoError(t, err)

	_, err = client.TransactWriteItems(ctx, build(attrs{}))
	require.NoError(t, err, "a replay, not a mismatch")

	_, err = client.TransactWriteItems(ctx, build(nil))
	require.NoError(t, err)
}
