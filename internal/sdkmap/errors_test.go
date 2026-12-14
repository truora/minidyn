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

	require.Nil(t, sdkmap.MapKnownError(nil))

	plain := errors.New("plain")
	require.Equal(t, plain, sdkmap.MapKnownError(plain))

	var api *smithy.GenericAPIError

	got := sdkmap.MapKnownError(types.NewError("SomeCode", "generic message", nil))
	require.True(t, errors.As(got, &api))
	require.Equal(t, "SomeCode", api.ErrorCode())
	require.Equal(t, "generic message", api.ErrorMessage())

	var rnf *ddbtypes.ResourceNotFoundException

	got = sdkmap.MapKnownError(types.NewError("ResourceNotFoundException", "missing", nil))
	require.True(t, errors.As(got, &rnf))
	require.Equal(t, "missing", aws.ToString(rnf.Message))

	var idem *ddbtypes.IdempotentParameterMismatchException

	got = sdkmap.MapKnownError(types.NewError("IdempotentParameterMismatchException", "mismatch", nil))
	require.True(t, errors.As(got, &idem))
	require.Equal(t, "mismatch", aws.ToString(idem.Message))
}

func TestMapKnownErrorConditionalCheckFailed(t *testing.T) {
	t.Parallel()

	var ccf *ddbtypes.ConditionalCheckFailedException

	// without an item
	got := sdkmap.MapKnownError(types.NewError("ConditionalCheckFailedException", "cond failed", nil))
	require.True(t, errors.As(got, &ccf))
	require.Nil(t, ccf.Item)

	// with one
	withItem := &types.ConditionalCheckFailedException{
		MessageText: "failed",
		Item:        map[string]*types.Item{"id": {S: aws.String("42")}},
	}
	got = sdkmap.MapKnownError(withItem)
	require.True(t, errors.As(got, &ccf))
	require.Equal(t, "42", ccf.Item["id"].(*ddbtypes.AttributeValueMemberS).Value)

	// an empty item and no item at all are both nil
	empty := &types.ConditionalCheckFailedException{MessageText: "failed", Item: map[string]*types.Item{}}

	require.True(t, errors.As(sdkmap.MapKnownError(empty), &ccf))
	require.Nil(t, ccf.Item)

	absent := &types.ConditionalCheckFailedException{MessageText: "failed", Item: nil}

	require.True(t, errors.As(sdkmap.MapKnownError(absent), &ccf))
	require.Nil(t, ccf.Item)
}

// An error of core that something wrapped maps as the error itself.
func TestMapKnownErrorWrapped(t *testing.T) {
	t.Parallel()

	inner := types.NewError("ResourceNotFoundException", "no table", nil)

	want := sdkmap.MapKnownError(inner)

	var notFound *ddbtypes.ResourceNotFoundException

	require.True(t, errors.As(want, &notFound))

	got := sdkmap.MapKnownError(fmt.Errorf("while reading: %w", inner))
	require.Equal(t, want, got)
}

func TestMapConditionCheckError(t *testing.T) {
	t.Parallel()

	// no error is no error, as for MapKnownError
	require.NoError(t, sdkmap.MapConditionCheckError(nil))

	// an error with a type is mapped as any other, so its text has the code once
	typed := sdkmap.MapConditionCheckError(types.NewError("ValidationException", "too big", nil))

	var api *smithy.GenericAPIError

	require.True(t, errors.As(typed, &api))
	require.Equal(t, "ValidationException", api.ErrorCode())
	require.Equal(t, "too big", api.ErrorMessage())

	// one without (an interpreter error) is a ValidationException with its text
	untyped := sdkmap.MapConditionCheckError(errors.New("Syntax error: bad"))
	require.True(t, errors.As(untyped, &api))
	require.Equal(t, "ValidationException", api.ErrorCode())
	require.Equal(t, "Syntax error: bad", api.ErrorMessage())

	// the item of a failed condition is mapped as in MapKnownError: as it is, and nil when empty
	var ccf *ddbtypes.ConditionalCheckFailedException

	failed := &types.ConditionalCheckFailedException{MessageText: "failed", Item: map[string]*types.Item{"id": {S: aws.String("42")}}}
	require.True(t, errors.As(sdkmap.MapConditionCheckError(failed), &ccf))
	require.Equal(t, "42", ccf.Item["id"].(*ddbtypes.AttributeValueMemberS).Value)

	failed = &types.ConditionalCheckFailedException{MessageText: "failed", Item: map[string]*types.Item{}}
	require.True(t, errors.As(sdkmap.MapConditionCheckError(failed), &ccf))
	require.Nil(t, ccf.Item)
}

func TestTransactionCanceled(t *testing.T) {
	t.Parallel()

	cancel := core.NewTransactCancellation(3)
	cancel.Set(1, core.CancellationReason{Code: "ConditionalCheckFailed", Message: "The conditional request failed", Item: map[string]*types.Item{"id": {S: aws.String("a")}}})
	cancel.Set(2, core.CancellationReason{Code: "ConditionalCheckFailed", Item: map[string]*types.Item{}})

	var canceled *ddbtypes.TransactionCanceledException

	err := sdkmap.TransactionCanceled(&cancel)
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

	require.Nil(t, emptyItem.Item, "an empty item is nil")
}

func TestTransactionCanceledMessage(t *testing.T) {
	t.Parallel()

	err := sdkmap.TransactionCanceledMessage("Type mismatch for key")

	var canceled *ddbtypes.TransactionCanceledException

	require.ErrorAs(t, err, &canceled)
	require.Equal(t, "Type mismatch for key", aws.ToString(canceled.Message))
	require.Nil(t, canceled.CancellationReasons)
}
