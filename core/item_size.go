package core

import (
	"errors"
	"fmt"
	"strconv"

	docsize "github.com/truora/minidyn/calculate-size"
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

	return nil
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
