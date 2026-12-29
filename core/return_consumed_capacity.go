package core

import "fmt"

// ValidateReturnConsumedCapacity rejects a ReturnConsumedCapacity outside "", NONE, TOTAL and
// INDEXES, case sensitively and with DynamoDB's enum text. DynamoDB reports it ahead of the rest of
// the request (#463): a single-item operation checks it with the other enums
// (ValidateRequestEnums), and the others through capacity.ParseMode, after the lengths of their
// lists. DynamoDB Local never checks it. The mode itself is the front end's (D12).
func ValidateReturnConsumedCapacity(value *string) error {
	if value == nil || validCapacityMode(*value) {
		return nil
	}

	return validationError("1 validation error detected: " + returnConsumedCapacityConstraint(*value))
}

func validCapacityMode(value string) bool {
	switch value {
	case "", "NONE", "TOTAL", "INDEXES":
		return true
	default:
		return false
	}
}

func returnConsumedCapacityConstraint(value string) string {
	return fmt.Sprintf("Value '%s' at 'returnConsumedCapacity' failed to satisfy constraint: "+
		"Member must satisfy enum value set: [INDEXES, TOTAL, NONE]", shownEnum(value))
}
