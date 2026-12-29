package core

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	docsize "github.com/truora/minidyn/calculate-size"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// DynamoDB limits an item to 400 KB: the UTF-8 bytes of its attribute names plus the size of its
// values, counted as the developer guide's "Item sizes and formats" describes (#320). The limit
// is 409600 bytes and an item of exactly that size is stored.
const (
	itemSizeLimit = 409600

	// itemSizeText is Local's text for a PutItem, a BatchWriteItem request or the Put of a
	// TransactWriteItems whose item is over the limit. It is an error of the whole request in all
	// three.
	itemSizeText = "Item size has exceeded the maximum allowed size"
	// updateItemSizeText is Local's text for an UpdateItem, or the Update of a
	// TransactWriteItems, whose resulting item is over the limit. Inside a transaction it is the
	// ValidationError cancellation reason of the item.
	updateItemSizeText = "Item size to update has exceeded the maximum allowed size"
)

// ErrUpdateItemSize when the item an update would store is over the size limit.
var ErrUpdateItemSize = errors.New(updateItemSizeText) //nolint:stylecheck,staticcheck,ST1005 // consistent with AWS SDK errors

// validateItemSize rejects an item over the size limit, the Item of a put (#320). DynamoDB reports
// it right after the numbers and sets of the item, before its key, its index keys and every
// placeholder or condition of the request.
func validateItemSize(item map[string]*types.Item) error {
	if size := docsize.ItemSize(item); size > itemSizeLimit {
		return validationError(itemSizeText, "size", strconv.Itoa(size), "limit", strconv.Itoa(itemSizeLimit))
	}

	return validateItemNameLengths(item)
}

// isItemSizeError reports whether err says an item, or the operands of an update, are over the size
// limit.
func isItemSizeError(err error) bool {
	typed, ok := errors.AsType[types.Error](err)

	return ok && (strings.HasPrefix(typed.Message(), itemSizeText) || strings.HasPrefix(typed.Message(), updateItemSizeText))
}

// validateUpdatedItemSize rejects the item an update has produced when it is over the size limit.
// DynamoDB reports it after the condition has passed and the update has run, and before the index
// keys of the result.
func validateUpdatedItemSize(item map[string]*types.Item) error {
	if size := docsize.ItemSize(item); size > itemSizeLimit {
		return fmt.Errorf("%w%s", ErrUpdateItemSize,
			types.Detail("size", strconv.Itoa(size), "limit", strconv.Itoa(itemSizeLimit)))
	}

	return nil
}

// validateExpressionValuesSize rejects a list or a map bound to an expression placeholder whose
// size is over the limit (#320). DynamoDB Local sizes only those two, as an item: a list counts
// its elements and a map its names and values, with no overhead of its own, and a string, a binary
// or a set is not sized. Local has no stable order between this check and the numbers and
// empty sets (#341); minidyn checks the numbers and the sets first and the size second. When
// several values are over, the lowest name is reported; which one Local reports is not stable
// (#341).
func validateExpressionValuesSize(m map[string]*types.Item) error {
	var (
		failed string
		size   int
		found  bool
	)

	for name, v := range m {
		if v == nil || (found && name > failed) {
			continue
		}

		if n := placeholderValueSize(v); n > itemSizeLimit {
			failed, size, found = name, n, true
		}
	}

	if !found {
		return nil
	}

	return validationError("ExpressionAttributeValues contains invalid value: "+itemSizeText+" for key "+failed,
		"size", strconv.Itoa(size), "limit", strconv.Itoa(itemSizeLimit))
}

// placeholderValueSize is the size Local gives a placeholder value, 0 for the types it does not
// size.
func placeholderValueSize(v *types.Item) int {
	switch {
	case v.L != nil:
		return docsize.ListContentSize(v.L)
	case v.M != nil:
		return docsize.ItemSize(v.M)
	default:
		return 0
	}
}

// validateUpdateOperandsSize rejects an update whose SET and ADD actions are over the size limit by
// themselves (#343): DynamoDB Local adds up the bytes of their target names and the size of their
// values, before it looks at the item, and says "Item size to update has exceeded the maximum
// allowed size" whatever the item, the condition or the unused names and values. It is an error of
// the whole request, in a TransactWriteItems too. A value is counted each time an action uses it,
// the operand of a function (if_not_exists, list_append) or of + and - included; a path operand, REMOVE
// and DELETE count nothing. An update that does not parse, or names an undeclared placeholder, is
// reported for that error, so it is not sized.
func validateUpdateOperandsSize(update string, names map[string]string, values map[string]*types.Item) error {
	size, ok := interpreter.UpdateOperandBytes(update, names, values, docsize.ValueSize)
	if !ok || size <= itemSizeLimit {
		return nil
	}

	return validationError(updateItemSizeText, "size", strconv.FormatInt(size, 10), "limit", strconv.Itoa(itemSizeLimit), "scope", "update operands")
}

// validateUpdateLimits runs the checks of an UpdateItem that DynamoDB makes after the keys of the
// placeholders and before the expressions' own problems, the unused names and values and
// ReturnValuesOnConditionCheckFailure: the numbers, sets and sizes of the values, the entries of
// ExpressionAttributeNames (#344), the 2 MiB of the names and the values, the size of the update
// expression (#140), and the size of the operands of the SET and ADD actions (#343). Update runs
// it; a transaction's item has its own order (ValidateWriteValues).
func (t *Table) validateUpdateLimits(input *types.UpdateItemInput) error {
	if err := validateExpressionValues(input.ExpressionAttributeValues, input.UpdateExpression, derefString(input.ConditionExpression)); err != nil {
		return err
	}

	if err := ValidateExpressionNames(input.ExpressionAttributeNames); err != nil {
		return err
	}

	if err := validateExpressionAttributesSize(input.ExpressionAttributeNames, input.ExpressionAttributeValues); err != nil {
		return err
	}

	// The text of a native updater is not DynamoDB syntax.
	if t.UseNativeInterpreter && t.nativeHasUpdater(input.UpdateExpression) {
		return nil
	}

	// The size of the update expression comes before the size of its operands (#140, #343).
	if err := interpreter.CheckExpressionSize("UpdateExpression", input.UpdateExpression); err != nil {
		return validationException(err)
	}

	return validateUpdateOperandsSize(input.UpdateExpression, input.ExpressionAttributeNames, input.ExpressionAttributeValues)
}
