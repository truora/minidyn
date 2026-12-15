package sdkmap

import (
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"

	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/types"
)

// MapKnownError maps an error of core to the error the SDK returns for it. An error that is not a
// types.Error is returned as it is; nil is nil. The item a ConditionalCheckFailedException carries is
// nil when it is empty; core never puts an empty map in one, so neither front end can see it.
func MapKnownError(err error) error {
	intErr, ok := errors.AsType[types.Error](err)
	if !ok {
		return err
	}

	switch intErr.Code() {
	case "ConditionalCheckFailedException":
		checkErr := &ddbtypes.ConditionalCheckFailedException{
			Message: aws.String(intErr.Message()),
		}

		if conditionalErr, ok := errors.AsType[*types.ConditionalCheckFailedException](err); ok {
			checkErr.Item = ToSDKItemMap(conditionalErr.Item, EmptyAsNil)
		}

		return checkErr
	case "ResourceNotFoundException":
		return &ddbtypes.ResourceNotFoundException{Message: aws.String(intErr.Message())}
	case "IdempotentParameterMismatchException":
		return &ddbtypes.IdempotentParameterMismatchException{Message: aws.String(intErr.Message())}
	default:
		return &smithy.GenericAPIError{Code: intErr.Code(), Message: intErr.Message()}
	}
}

// MapConditionCheckError is the error of evaluating a ConditionCheck's condition. One that has a
// type already (a validation error of core) is mapped as the rest of the front end maps them, so its
// text has the code once; an interpreter error has none and is a ValidationException.
func MapConditionCheckError(err error) error {
	if err == nil {
		return nil
	}

	if _, ok := errors.AsType[types.Error](err); ok {
		return MapKnownError(err)
	}

	return &smithy.GenericAPIError{Code: "ValidationException", Message: err.Error()}
}

// TransactionCanceledMessage is a TransactionCanceledException with a message and no cancellation
// reasons, which is how DynamoDB Local answers a TransactGetItems whose key has the wrong type.
func TransactionCanceledMessage(message string) error {
	return &ddbtypes.TransactionCanceledException{Message: aws.String(message)}
}

// TransactionCanceled is the TransactionCanceledException for the items that failed. The item of a
// reason is nil when it is empty, as in MapKnownError. cancel must not be nil.
func TransactionCanceled(cancel *core.TransactCancellation) error {
	reasons := cancel.Reasons()
	out := make([]ddbtypes.CancellationReason, len(reasons))

	for i, r := range reasons {
		out[i] = ddbtypes.CancellationReason{Code: aws.String(r.Code)}

		if r.Message != "" {
			out[i].Message = aws.String(r.Message)
		}

		out[i].Item = ToSDKItemMap(r.Item, EmptyAsNil)
	}

	return &ddbtypes.TransactionCanceledException{
		Message:             aws.String(cancel.Message()),
		CancellationReasons: out,
	}
}
