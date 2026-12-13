package sdkmap_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

func TestMapKnownError(t *testing.T) {
	t.Parallel()

	require.Nil(t, sdkmap.MapKnownError(nil, sdkmap.EmptyAsNil))

	plain := errors.New("plain")
	require.Equal(t, plain, sdkmap.MapKnownError(plain, sdkmap.EmptyAsNil))

	var api *smithy.GenericAPIError

	got := sdkmap.MapKnownError(types.NewError("SomeCode", "generic message", nil), sdkmap.EmptyAsNil)
	require.True(t, errors.As(got, &api))
	require.Equal(t, "SomeCode", api.ErrorCode())
	require.Equal(t, "generic message", api.ErrorMessage())

	var rnf *ddbtypes.ResourceNotFoundException

	got = sdkmap.MapKnownError(types.NewError("ResourceNotFoundException", "missing", nil), sdkmap.EmptyAsNil)
	require.True(t, errors.As(got, &rnf))
	require.Equal(t, "missing", aws.ToString(rnf.Message))

	var idem *ddbtypes.IdempotentParameterMismatchException

	got = sdkmap.MapKnownError(types.NewError("IdempotentParameterMismatchException", "mismatch", nil), sdkmap.EmptyAsNil)
	require.True(t, errors.As(got, &idem))
	require.Equal(t, "mismatch", aws.ToString(idem.Message))
}

func TestMapKnownErrorConditionalCheckFailed(t *testing.T) {
	t.Parallel()

	var ccf *ddbtypes.ConditionalCheckFailedException

	// without an item
	got := sdkmap.MapKnownError(types.NewError("ConditionalCheckFailedException", "cond failed", nil), sdkmap.EmptyAsNil)
	require.True(t, errors.As(got, &ccf))
	require.Nil(t, ccf.Item)

	// with one
	withItem := &types.ConditionalCheckFailedException{
		MessageText: "failed",
		Item:        map[string]*types.Item{"id": {S: aws.String("42")}},
	}
	got = sdkmap.MapKnownError(withItem, sdkmap.EmptyAsNil)
	require.True(t, errors.As(got, &ccf))
	require.Equal(t, "42", ccf.Item["id"].(*ddbtypes.AttributeValueMemberS).Value)

	// an empty item is nil for server and an empty map for aws-v2/client
	empty := &types.ConditionalCheckFailedException{MessageText: "failed", Item: map[string]*types.Item{}}

	require.True(t, errors.As(sdkmap.MapKnownError(empty, sdkmap.EmptyAsNil), &ccf))
	require.Nil(t, ccf.Item)

	require.True(t, errors.As(sdkmap.MapKnownError(empty, sdkmap.EmptyAsMap), &ccf))
	require.NotNil(t, ccf.Item)
	require.Empty(t, ccf.Item)

	// no item at all is nil for both: only an empty one is told apart
	absent := &types.ConditionalCheckFailedException{MessageText: "failed", Item: nil}

	require.True(t, errors.As(sdkmap.MapKnownError(absent, sdkmap.EmptyAsMap), &ccf))
	require.Nil(t, ccf.Item)
}

// An error of core that something wrapped maps as the error itself.
func TestMapKnownErrorWrapped(t *testing.T) {
	t.Parallel()

	inner := types.NewError("ResourceNotFoundException", "no table", nil)

	want := sdkmap.MapKnownError(inner, sdkmap.EmptyAsNil)

	var notFound *ddbtypes.ResourceNotFoundException

	require.True(t, errors.As(want, &notFound))

	got := sdkmap.MapKnownError(fmt.Errorf("while reading: %w", inner), sdkmap.EmptyAsNil)
	require.Equal(t, want, got)
}

func TestMapConditionCheckError(t *testing.T) {
	t.Parallel()

	// no error is no error, as for MapKnownError
	require.NoError(t, sdkmap.MapConditionCheckError(nil, sdkmap.EmptyAsNil))

	// an error with a type is mapped as any other, so its text has the code once
	typed := sdkmap.MapConditionCheckError(types.NewError("ValidationException", "too big", nil), sdkmap.EmptyAsNil)

	var api *smithy.GenericAPIError

	require.True(t, errors.As(typed, &api))
	require.Equal(t, "ValidationException", api.ErrorCode())
	require.Equal(t, "too big", api.ErrorMessage())

	// one without (an interpreter error) is a ValidationException with its text
	untyped := sdkmap.MapConditionCheckError(errors.New("Syntax error: bad"), sdkmap.EmptyAsMap)
	require.True(t, errors.As(untyped, &api))
	require.Equal(t, "ValidationException", api.ErrorCode())
	require.Equal(t, "Syntax error: bad", api.ErrorMessage())

	// the item of a failed condition goes through the same choice of empty
	var ccf *ddbtypes.ConditionalCheckFailedException

	failed := &types.ConditionalCheckFailedException{MessageText: "failed", Item: map[string]*types.Item{}}
	require.True(t, errors.As(sdkmap.MapConditionCheckError(failed, sdkmap.EmptyAsMap), &ccf))
	require.NotNil(t, ccf.Item)
}

func TestTransactionCanceled(t *testing.T) {
	t.Parallel()

	cancel := core.NewTransactCancellation(3)
	cancel.Set(1, core.CancellationReason{Code: "ConditionalCheckFailed", Message: "The conditional request failed", Item: map[string]*types.Item{"id": {S: aws.String("a")}}})
	cancel.Set(2, core.CancellationReason{Code: "ConditionalCheckFailed", Item: map[string]*types.Item{}})

	for _, empty := range []sdkmap.Empty{sdkmap.EmptyAsNil, sdkmap.EmptyAsMap} {
		var canceled *ddbtypes.TransactionCanceledException

		err := sdkmap.TransactionCanceled(&cancel, empty)
		require.True(t, errors.As(err, &canceled))
		require.Equal(t, cancel.Message(), aws.ToString(canceled.Message))
		require.Len(t, canceled.CancellationReasons, 3)

		none, failed, emptyItem := canceled.CancellationReasons[0], canceled.CancellationReasons[1], canceled.CancellationReasons[2]
		require.Equal(t, "None", aws.ToString(none.Code))
		require.Nil(t, none.Message)
		require.Nil(t, none.Item)

		require.Equal(t, "ConditionalCheckFailed", aws.ToString(failed.Code))
		require.Equal(t, "The conditional request failed", aws.ToString(failed.Message))
		require.Equal(t, "a", failed.Item["id"].(*ddbtypes.AttributeValueMemberS).Value)

		require.Nil(t, emptyItem.Message)

		if empty == sdkmap.EmptyAsMap {
			require.NotNil(t, emptyItem.Item)
		} else {
			require.Nil(t, emptyItem.Item)
		}
	}
}

func TestTransactionCanceledMessage(t *testing.T) {
	t.Parallel()

	err := sdkmap.TransactionCanceledMessage("Type mismatch for key")

	var canceled *ddbtypes.TransactionCanceledException

	require.ErrorAs(t, err, &canceled)
	require.Equal(t, "Type mismatch for key", aws.ToString(canceled.Message))
	require.Nil(t, canceled.CancellationReasons)
}
