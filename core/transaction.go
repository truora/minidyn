package core

import (
	"errors"
	"strings"

	"github.com/truora/minidyn/types"
)

const (
	// CancellationReasonCodeNone is the per-item code of a transaction item that did not cause the cancellation.
	CancellationReasonCodeNone = "None"
	// CancellationReasonCodeConditionalCheckFailed is the per-item code of an item whose condition failed.
	CancellationReasonCodeConditionalCheckFailed = "ConditionalCheckFailed"
	// CancellationReasonCodeValidationError is the per-item code of an item DynamoDB rejects as
	// invalid inside a transaction.
	CancellationReasonCodeValidationError = "ValidationError"
	// conditionCheckFailedReasonMessage is the per-item message of a failed ConditionCheck.
	conditionCheckFailedReasonMessage = "The conditional request failed."
	// conditionalWriteFailedReasonMessage is the per-item message of a failed Put, Update or Delete.
	conditionalWriteFailedReasonMessage = "The conditional request failed"
)

// TransactItemKind is the kind of a TransactWriteItems member.
type TransactItemKind int

const (
	// TransactItemPut is a Put member.
	TransactItemPut TransactItemKind = iota
	// TransactItemUpdate is an Update member.
	TransactItemUpdate
	// TransactItemDelete is a Delete member.
	TransactItemDelete
	// TransactItemConditionCheck is a ConditionCheck member.
	TransactItemConditionCheck
)

// ConditionalCheckFailedReasonMessage is the per-item message DynamoDB gives to a failed condition.
// It depends on the kind of item: a ConditionCheck ends with a period, a Put, Update or Delete does not.
func ConditionalCheckFailedReasonMessage(kind TransactItemKind) string {
	if kind == TransactItemConditionCheck {
		return conditionCheckFailedReasonMessage
	}

	return conditionalWriteFailedReasonMessage
}

// TransactionCanceledMessage builds the TransactionCanceledException message
// listing one cancellation code per transaction item, in request order.
func TransactionCanceledMessage(codes []string) string {
	return "Transaction cancelled, please refer cancellation reasons for specific reasons [" +
		strings.Join(codes, ", ") + "]"
}

// ConditionalCheckFailedCancellationCodes returns the cancellation code of each
// of the n items of a transaction in which only item i failed its condition.
// When i is outside [0, n) no item is blamed and every code is None.
func ConditionalCheckFailedCancellationCodes(i, n int) []string {
	return ItemCancellationCodes(i, n, CancellationReasonCodeConditionalCheckFailed)
}

// ItemCancellationCodes returns the cancellation code of each of the n items of a transaction
// in which only item i failed, with code. When i is outside [0, n) no item is blamed and every
// code is None.
func ItemCancellationCodes(i, n int, code string) []string {
	codes := make([]string, n)
	for j := range codes {
		codes[j] = CancellationReasonCodeNone
	}

	if i >= 0 && i < n {
		codes[i] = code
	}

	return codes
}

// CancellationReasonMessage is the per-item message of a transaction item that failed with err:
// DynamoDB's text, without minidyn's detail.
func CancellationReasonMessage(err error) string {
	msg := err.Error()
	if verr, ok := errors.AsType[types.Error](err); ok {
		msg = verr.Message()
	}

	if i := strings.LastIndex(msg, types.DetailSeparator); i >= 0 {
		msg = msg[:i]
	}

	return msg
}

// cancellationCoder is implemented by the validation errors DynamoDB reports, inside a
// transaction, as the cancellation reason of the item instead of a ValidationException.
type cancellationCoder interface {
	error
	CancellationCode() string
}

// cancellingError is a validation error with the cancellation code of its transaction item.
type cancellingError struct {
	inner types.Error
	code  string
	// cause is the error the validation error was made of, for errors.Is.
	cause error
}

func (e cancellingError) Error() string   { return e.inner.Error() }
func (e cancellingError) Code() string    { return e.inner.Code() }
func (e cancellingError) Message() string { return e.inner.Message() }
func (e cancellingError) OrigErr() error  { return e.inner.OrigErr() }
func (e cancellingError) Unwrap() error   { return e.cause }

func (e cancellingError) CancellationCode() string { return e.code }

// CancellationCodeOf returns the cancellation reason code DynamoDB gives the transaction item
// that failed with err, or "" when err is reported as the error of the whole request.
func CancellationCodeOf(err error) string {
	if c, ok := errors.AsType[cancellationCoder](err); ok {
		return c.CancellationCode()
	}

	return ""
}

// TransactGetKeyCancellation reports whether err, the error of the key of a TransactGetItems Get, is
// one DynamoDB answers with a TransactionCanceledException that has no cancellation reasons instead
// of a ValidationException, and returns its message. DynamoDB Local does so for a key attribute
// that holds a String, a Number or a Binary of another type than the one declared (#367). The other
// problems of a key, among them a set where a scalar goes, stay a ValidationException.
func TransactGetKeyCancellation(err error) (message string, ok bool) {
	if !errors.Is(err, ErrKeyTypeMismatch) {
		return "", false
	}

	if verr, ok := errors.AsType[types.Error](err); ok {
		return verr.Message(), true
	}

	return err.Error(), true
}

// validationFailure is err as a ValidationException. A type mismatch of a key or of an index key,
// and a primary key over the size limit, carry the ValidationError code of a transaction item.
// An update whose item is over the size limit carries it too (#320). An index key over the limit
// is an error of the whole request.
func validationFailure(err error) error {
	verr := types.NewError("ValidationException", err.Error(), nil)

	if errors.Is(err, ErrIndexKeyTypeMismatch) || errors.Is(err, ErrKeyTypeMismatch) || errors.Is(err, ErrPrimaryKeySize) || errors.Is(err, ErrUpdateItemSize) {
		return cancellingError{inner: verr, code: CancellationReasonCodeValidationError, cause: err}
	}

	return verr
}
