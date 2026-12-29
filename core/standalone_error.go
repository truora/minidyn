package core

import (
	"errors"

	"github.com/truora/minidyn/types"
)

// detectedPrefix starts the text a standalone write gives some request errors (#472).
const detectedPrefix = "1 validation error detected: "

// typesError lets a struct embed types.Error, whose name is also that of a method of it.
type typesError = types.Error

// standaloneError is a validation error that real DynamoDB words differently in a standalone
// PutItem or UpdateItem than in a batch, a transaction or a read: the error it embeds is the latter,
// and put and update are the whole messages of the former, "" when they are not recorded to differ.
type standaloneError struct {
	typesError

	put    string
	update string
	// value is the problem with the value of an item, for errors.As.
	value *types.ValueError
}

func (e *standaloneError) Unwrap() error {
	if e.value == nil {
		return nil
	}

	return e.value
}

// PutItemError is err, the error of a PutItem request, worded as DynamoDB words it there.
func PutItemError(err error) error {
	if e, ok := errors.AsType[*standaloneError](err); ok && e.put != "" {
		return types.NewError("ValidationException", e.put, nil)
	}

	return err
}

// UpdateItemError is PutItemError for an UpdateItem request.
func UpdateItemError(err error) error {
	if e, ok := errors.AsType[*standaloneError](err); ok && e.update != "" {
		return types.NewError("ValidationException", e.update, nil)
	}

	return err
}

// numberProblem is the number error of the value problem err, and the problem itself; both are
// nil when err is no problem of a number.
func numberProblem(err error) (*types.ValueError, error) {
	value, ok := errors.AsType[*types.ValueError](err)
	if !ok {
		return nil, nil
	}

	number := value.NumberError()

	return value, number
}

// itemValueError is err, a problem with a value of an item, as a ValidationException.
func itemValueError(err error) error {
	verr := types.NewError("ValidationException", err.Error(), nil)

	value, number := numberProblem(err)
	if value == nil {
		return verr
	}

	e := &standaloneError{typesError: verr, value: value}
	if value.BesideNullSetMember() {
		return e
	}

	if value.NotANumber() || errors.Is(number, ErrNumberOverflow) {
		e.put = detectedPrefix + verr.Message()
	}

	return e
}

// expressionValueError is err, a problem with an expression attribute value, as a
// ValidationException.
func expressionValueError(err error) error {
	verr := types.NewError("ValidationException", err.Error(), nil)

	value, number := numberProblem(err)

	switch {
	case value != nil && value.BesideNullSetMember():
		return verr
	case value != nil && value.NotANumber():
		return &standaloneError{typesError: verr, put: detectedPrefix + verr.Message(), update: detectedPrefix + verr.Message()}
	case errors.Is(number, ErrNumberOverflow):
		return &standaloneError{typesError: verr, update: detectedPrefix + value.Error()}
	}

	return verr
}
