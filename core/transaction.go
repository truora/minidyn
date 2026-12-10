package core

import (
	"errors"
	"strconv"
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

// CancellationReason is the reason one item of a TransactWriteItems gives for the cancellation of
// the transaction. An item that did not cause it has the code None and nothing else.
type CancellationReason struct {
	Code    string
	Message string
	// Item is the stored item of a failed condition, when the request asked for it.
	Item map[string]*types.Item
}

// TransactItemReason is the cancellation reason of the write item of the given kind that failed
// with err, or false when DynamoDB answers err as an error of the whole request instead: a failed
// condition, and the validation errors that carry a cancellation code (see CancellationCodeOf), are
// reasons.
func TransactItemReason(kind TransactItemKind, err error) (CancellationReason, bool) {
	if code := CancellationCodeOf(err); code != "" {
		return CancellationReason{Code: code, Message: CancellationReasonMessage(err)}, true
	}

	if ccf, ok := errors.AsType[*types.ConditionalCheckFailedException](err); ok {
		return CancellationReason{
			Code:    CancellationReasonCodeConditionalCheckFailed,
			Message: ConditionalCheckFailedReasonMessage(kind),
			Item:    ccf.Item,
		}, true
	}

	return CancellationReason{}, false
}

// TransactCancellation collects the reasons of the items of a TransactWriteItems of n items that
// failed. It allocates nothing until an item fails.
type TransactCancellation struct {
	n       int
	reasons []CancellationReason
}

// NewTransactCancellation returns the reasons of a transaction of n items, none of which failed.
func NewTransactCancellation(n int) TransactCancellation { return TransactCancellation{n: n} }

// Set records the reason item i failed.
func (c *TransactCancellation) Set(i int, reason CancellationReason) {
	if c.reasons == nil {
		c.reasons = make([]CancellationReason, c.n)
	}

	c.reasons[i] = reason
}

// Failed reports whether an item failed.
func (c *TransactCancellation) Failed() bool { return c.reasons != nil }

// Reasons returns one reason per item, in request order; an item that did not fail has the code
// None.
func (c *TransactCancellation) Reasons() []CancellationReason {
	reasons := make([]CancellationReason, c.n)

	for i := range reasons {
		reasons[i] = CancellationReason{Code: CancellationReasonCodeNone}

		if len(c.reasons) > i && c.reasons[i].Code != "" {
			reasons[i] = c.reasons[i]
		}
	}

	return reasons
}

// Message is the message of the TransactionCanceledException: the code of each item.
func (c *TransactCancellation) Message() string {
	reasons := c.Reasons()
	codes := make([]string, len(reasons))

	for i, r := range reasons {
		codes[i] = r.Code
	}

	return TransactionCanceledMessage(codes)
}

// RequireConditionCheckExpression is the error of a ConditionCheck, the item with the 0-based
// index, that has no ConditionExpression, a required member that a raw request, or a struct built
// by hand, can leave out. DynamoDB Local reports it, with names and values or without, once the
// item's table and key are fine and before its condition is evaluated (#449), so a front end calls
// it then. A condition sent as "" is not missing: it is the error of an empty expression.
func RequireConditionCheckExpression(index int, expression *string) error {
	if expression != nil {
		return nil
	}

	return validationError("Value null at 'transactItems." + strconv.Itoa(index+1) +
		".member.conditionCheck.conditionExpression' failed to satisfy constraint: Member must not be null")
}

// TransactTarget identifies the item a TransactWriteItems member with the given key, or item for a
// Put, operates on, by table and primary key, for TransactWrite.Target. It reports false when the
// key cannot be read: such a member is never a second operation on another one.
func (t *Table) TransactTarget(key map[string]*types.Item) (string, bool) {
	encoded, err := t.KeySchema.GetKey(t.AttributesDef, key)
	if err != nil {
		return "", false
	}

	return t.Name + "|" + encoded, true
}

// TransactWrite is the work of a TransactWriteItems that a front end does for ApplyTransactWrite.
type TransactWrite interface {
	// Table looks up the table of item i: the check of its name, the lookup and the mapping of
	// the error are the front end's. It is called in the item's turn (#450). A nil error means a
	// non-nil table.
	Table(i int) (*Table, error)
	// Target identifies the item that item i, whose table is t, operates on, as table and primary
	// key. It reports false for an item whose key cannot be read, which no other item can repeat.
	Target(i int, t *Table) (id string, ok bool)
	// Apply runs item i, whose table is t. It reports the reason the item failed, or an error of
	// the whole request.
	Apply(i int, t *Table) (reason CancellationReason, failed bool, err error)
	// Duplicate is the error of a transaction in which item i, whose table is t, is a second
	// operation on an item (see Table.DuplicateTransactItemError).
	Duplicate(i int, t *Table) error
}

// ApplyTransactWrite applies the n items of a transaction in request order, as DynamoDB Local
// does: it judges every item, so a transaction reports the reason of each item that fails, not of
// the first one. An error of the whole request, wherever it is, wins over the reasons, and so does
// a second operation on an item (#181).
//
// An item that failed does not take its target, and an item is judged before its target is looked
// up: a failed condition on an item an earlier one already took is its reason, not a second
// operation. An item is judged against the state the earlier items left, also when it repeats
// their target (#425): a Put or an Update has created the item, a Delete has removed it. The
// transaction cannot succeed once a target repeats, so the caller rolls back whatever the answer
// is.
//
// Each item is handled in its turn, table first (#450): the table is looked up, which fails the
// request when it cannot be, and watched by undo so the caller can rewind it; then come the key, the
// condition and the write, and the duplicate target. An item after the one that stopped the request
// is not looked at, so an earlier item's error wins over a later item's missing table. The caller
// rewinds and releases undo, which must not be nil.
func ApplyTransactWrite(n int, w TransactWrite, undo *Undo) (TransactCancellation, error) {
	cancel := NewTransactCancellation(n)
	taken := make(map[string]struct{}, n)

	for i := range n {
		table, tErr := w.Table(i)
		if tErr != nil {
			return cancel, tErr
		}

		undo.Watch(table)

		id, hasTarget := w.Target(i, table)

		_, repeated := taken[id]
		repeated = repeated && hasTarget

		reason, failed, err := w.Apply(i, table)
		if err != nil {
			return cancel, err
		}

		if failed {
			cancel.Set(i, reason)

			continue
		}

		if repeated {
			return cancel, w.Duplicate(i, table)
		}

		if hasTarget {
			taken[id] = struct{}{}
		}
	}

	return cancel, nil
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
// that holds a String, a Number or a Binary of another type than the one declared (#367), and for a
// key with more or fewer attributes than the table's or without one of them (#181). The other
// problems of a key, among them a set where a scalar goes, an empty value and a number that does
// not parse, stay a ValidationException.
func TransactGetKeyCancellation(err error) (message string, ok bool) {
	if !errors.Is(err, ErrKeyTypeMismatch) && !errors.Is(err, errInvalidKeyConditionCount) && !errors.Is(err, errMissingField) {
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

	// The shape of a key is an error of the whole request in a TransactWriteItems, but a
	// TransactGetItems cancels with it (TransactGetKeyCancellation), so the cause stays known. With
	// no cancellation code, the error is not the reason of an item.
	if errors.Is(err, errInvalidKeyConditionCount) || errors.Is(err, errMissingField) {
		return cancellingError{inner: verr, cause: err}
	}

	return verr
}
