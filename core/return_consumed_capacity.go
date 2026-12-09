package core

import "fmt"

// ValidateReturnConsumedCapacity rejects a ReturnConsumedCapacity outside "", NONE, TOTAL and
// INDEXES, case sensitively and with DynamoDB's enum text. DynamoDB Local never checks it, so
// minidyn rejects it, as the docs say, only when nothing else in the request would fail (#243):
// PutItem, UpdateItem and DeleteItem run it right before the write, after the condition and the
// evaluation of the update, a front end reads the others with the mode (capacity.ParseMode) and
// reports it once they have answered, and a BatchWriteItem or TransactWriteItems reports it after
// every other check, right before the writes of a batch and before a transaction commits (#448).
// The mode itself is the front end's (D12).
func ValidateReturnConsumedCapacity(value *string) error {
	if value == nil {
		return nil
	}

	switch *value {
	case "", "NONE", "TOTAL", "INDEXES":
		return nil
	default:
		return validationError(fmt.Sprintf(
			"1 validation error detected: Value '%s' at 'returnConsumedCapacity' failed to satisfy constraint: "+
				"Member must satisfy enum value set: [INDEXES, TOTAL, NONE]", *value))
	}
}
