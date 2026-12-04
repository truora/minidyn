package core

import (
	"strings"
)

// Limits of the indexes of a table, as DynamoDB documents and DynamoDB Local enforces them.
const (
	maxLocalIndexes  = 5
	maxGlobalIndexes = 20
)

const (
	msgTooManyLSIs = "Cannot have more than 5 local secondary indexes per table"
	msgTooManyGSIs = "GlobalSecondaryIndex count exceeds the per-table limit"
	// msgGSILimit is what UpdateTable answers when it would create a twenty-first global index.
	// DynamoDB Local words it differently from CreateTable and as a LimitExceededException.
	msgGSILimit = "Number of global secondary indexes exceeds per-table limit"
)

// tableARNPrefix starts a table ARN, which DynamoDB Local accepts as the name of a table in every
// operation but CreateTable and ListTables (#348).
const tableARNPrefix = "arn:"

// ValidateTableName checks a table name as CreateTable and ListTables do: 3 to 255 characters
// among letters, digits, '_', '-' and '.'. The rules are the ones of an index name.
func ValidateTableName(name string) error {
	if invalidName(name) {
		return validationError(msgInvalidIndexName)
	}

	return nil
}

// ValidateTableReference checks the name of the table an operation works on. It is the same rule
// as ValidateTableName, but a name that starts with "arn:" is not checked: DynamoDB Local reads
// it as the ARN of a table, and what an ARN names is up to the lookup of the table (#348).
func ValidateTableReference(name string) error {
	if strings.HasPrefix(name, tableARNPrefix) {
		return nil
	}

	return ValidateTableName(name)
}

// invalidName reports whether a name breaks the rules of table and index names.
func invalidName(name string) bool {
	return len(name) < 3 || len(name) > 255 || strings.ContainsFunc(name, func(r rune) bool { return !validNameRune(r) })
}
