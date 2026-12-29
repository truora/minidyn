package core

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/truora/minidyn/types"
)

// DynamoDB validates the enums of a request, and the length of its table name, ahead of everything
// else it says about it: the table, the items, the keys, the expressions and the legacy parameters
// (#463, records R2OrderConsumedCapacityFOO, CapInvalidModeOrder, R2OrderRVOCCF and
// R4RequestEnumOrder of docs/verification). DynamoDB Local checks them late or not at all.

// SentEmptyEnum is what a front end passes for an enum that a request sent as "", where "" means the
// request did not send it. Only raw JSON can tell the two apart; DynamoDB rejects the first.
const SentEmptyEnum = "\x00"

// Operation is an operation whose checks of the request enums differ from the others'.
type Operation uint8

// The operations DynamoDB words or orders the enums of in a way of their own.
const (
	OtherOperation Operation = iota
	GetItemOperation
	PutItemOperation
	UpdateItemOperation
	DeleteItemOperation
)

// RequestEnums are the enums of a request that are checked together, "" for one it did not send.
type RequestEnums struct {
	ReturnValues                        string
	ReturnValuesOnConditionCheckFailure string
	ReturnConsumedCapacity              string
}

// DynamoDB's texts for the parts of a message with several validation errors.
const (
	msgReturnValuesEnum = "Failed to satisfy constraint: Member must satisfy enum value set: " +
		"[ALL_OLD, UPDATED_OLD, ALL_NEW, UPDATED_NEW, NONE]"
	// ReturnValues has another wording in a message that also says the table name is null
	msgReturnValuesEnumNamed = "Value '%s' at 'returnValues' failed to satisfy constraint: " +
		"Member must satisfy enum value set: [ALL_NEW, UPDATED_OLD, ALL_OLD, NONE, UPDATED_NEW]"
	msgShortTableName  = "Value '%s' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"
	minTableNameLength = 3
)

// ValidateRequestEnums checks the enums of a request. UpdateItem checks ReturnValues and
// ReturnValuesOnConditionCheckFailure first and reports each alone, and the text of its enums has no
// "1 validation error detected: " prefix. The other operations report every invalid one in one
// message: ReturnConsumedCapacity, ReturnValues, then ReturnValuesOnConditionCheckFailure.
func ValidateRequestEnums(op Operation, enums RequestEnums) error {
	badFailure := !isNoneOrAllOld(enums.ReturnValuesOnConditionCheckFailure)
	capacity := enums.ReturnConsumedCapacity

	if op == UpdateItemOperation {
		if !isUpdateReturnValue(enums.ReturnValues) {
			return types.NewError("ValidationException", invalidReturnValuesMessage(enums.ReturnValues), nil)
		}

		if badFailure {
			return validationError(returnValuesOnConditionCheckFailureConstraint(
				enums.ReturnValuesOnConditionCheckFailure, "returnValuesOnConditionCheckFailure"))
		}

		if !validCapacityMode(capacity) {
			return validationError(returnConsumedCapacityConstraint(capacity))
		}

		return nil
	}

	badValues, badCapacity := !isNoneOrAllOld(enums.ReturnValues), !validCapacityMode(capacity)

	switch {
	case badValues && (badFailure || badCapacity):
		return validationError(enumErrors("", capacityPart(capacity), msgReturnValuesEnum, failurePart(enums)),
			"value", enums.ReturnValues, "field", "ReturnValues")
	case badValues:
		// alone it keeps minidyn's text, which is DynamoDB Local's
		return types.NewError("ValidationException", invalidReturnValuesMessage(enums.ReturnValues), nil)
	case badFailure && badCapacity:
		return validationError(enumErrors("", capacityPart(capacity), failurePart(enums)))
	case badFailure:
		return ValidateReturnValuesOnConditionCheckFailure(&enums.ReturnValuesOnConditionCheckFailure)
	}

	return ValidateReturnConsumedCapacity(&capacity)
}

// TableNameAndEnumsError is the one message of a request whose TableName is missing or too short and
// which has an invalid enum, and nil when the table name error stands alone: with no invalid enum,
// with a name sent as "", and in an UpdateItem with a short one. The parts come in the order
// DynamoDB answered each operation with.
func TableNameAndEnumsError(op Operation, name *string, enums RequestEnums) error {
	validValues := isNoneOrAllOld
	if op == UpdateItemOperation {
		validValues = isUpdateReturnValue
	}

	capacity, failure := capacityPart(enums.ReturnConsumedCapacity), failurePart(enums)
	badValues := !validValues(enums.ReturnValues)

	if capacity == "" && failure == "" && !badValues {
		return nil
	}

	var values string

	if badValues {
		values = msgReturnValuesEnum
		if name == nil {
			values = fmt.Sprintf(msgReturnValuesEnumNamed, shownEnum(enums.ReturnValues))
		}
	}

	if name != nil {
		if op == UpdateItemOperation || !shortTableName(*name) {
			return nil
		}

		return validationError(enumErrors(fmt.Sprintf(msgShortTableName, *name), capacity, values, failure))
	}

	switch op {
	case GetItemOperation:
		return validationError(enumErrors(msgNullTableName, capacity))
	case UpdateItemOperation:
		// of its two other enums an UpdateItem reports one, ReturnValues first
		if values != "" {
			failure = ""
		}

		return validationError(enumErrors(capacity, msgNullTableName, values, failure))
	default:
		return validationError(enumErrors(capacity, values, failure, msgNullTableName))
	}
}

// shortTableName reports whether name is one DynamoDB answers as too short: 1 or 2 characters a
// name may have.
func shortTableName(name string) bool {
	return name != "" && len(name) < minTableNameLength &&
		!strings.ContainsFunc(name, func(r rune) bool { return !validNameRune(r) })
}

// capacityPart and failurePart are the failed constraint of an enum, "" for a valid one.
func capacityPart(value string) string {
	if validCapacityMode(value) {
		return ""
	}

	return returnConsumedCapacityConstraint(value)
}

func failurePart(enums RequestEnums) string {
	value := enums.ReturnValuesOnConditionCheckFailure
	if isNoneOrAllOld(value) {
		return ""
	}

	return returnValuesOnConditionCheckFailureConstraint(value, "returnValuesOnConditionCheckFailure")
}

// enumErrors is the message of the failed constraints, two or more, leaving out the "" ones.
func enumErrors(parts ...string) string {
	parts = slices.DeleteFunc(parts, func(part string) bool { return part == "" })

	return strconv.Itoa(len(parts)) + " validation errors detected: " + strings.Join(parts, "; ")
}

// shownEnum is the value of an enum as a message shows it.
func shownEnum(value string) string {
	if value == SentEmptyEnum {
		return ""
	}

	return value
}
