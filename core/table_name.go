package core

import (
	"fmt"
	"strconv"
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

// msgInvalidTableARN is what DynamoDB Local answers to a table name that starts with "arn:" and is
// not the ARN of a table. The missing space in "satisfyregular" is Local's. minidyn keeps it where
// what real DynamoDB answers is not recorded (refusedTableARN).
const msgInvalidTableARN = arnFormatStart + "satisfyregular" + arnFormatEnd

const (
	arnFormatStart = "Valid ARN format is 'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', " +
		"where Resource name must have length less than or equal to 255, Resource name must have length greater than or equal to 3, " +
		"Resource name must "
	arnFormatEnd = " expression pattern: [a-zA-Z0-9_.-]+"
)

// What real DynamoDB says a table ARN fails to satisfy (#470).
const (
	arnConstraintFormat     = arnFormatStart + "satisfy regular" + arnFormatEnd
	arnConstraintPartition  = "Invalid AWS partition"
	arnConstraintSubscriber = "Invalid subscriber ID"

	msgRefusedTableARN = "1 validation error detected: Value '%s' at '%s' failed to satisfy constraint: %s"
)

// Table ARNs are accepted wherever DynamoDB takes a table name but CreateTable and ListTables (#348).
// minidyn reads "arn:aws:dynamodb:<region>:<account>:table/<name>". It has no region or account of
// its own, so it accepts any region and any non-empty account, where real DynamoDB refuses all but
// the caller's (#470). What real DynamoDB refuses whoever calls is refused.
const (
	tableARNPrefix   = "arn:"
	tableARNService  = "arn:aws:dynamodb:"
	tableARNResource = "table/"
)

// ValidateTableName checks a table name as CreateTable and ListTables do: 3 to 255 characters
// among letters, digits, '_', '-' and '.'. The rules are the ones of an index name. An ARN is no
// name here.
func ValidateTableName(name string) error {
	if invalidName(name) {
		return validationError(msgInvalidIndexName)
	}

	return nil
}

// tableARNName returns the table a table ARN names, and false when s is not one: the partition is
// "aws", the service "dynamodb", the resource "table/" and a name with no ':' that is not the path of
// an index or of a stream; the region and the account are anything but a ':', and not empty. The name
// itself is not checked.
func tableARNName(s string) (string, bool) {
	rest, ok := strings.CutPrefix(s, tableARNService)
	if !ok {
		return "", false
	}

	region, rest, ok := strings.Cut(rest, ":")
	if !ok || region == "" {
		return "", false
	}

	account, rest, ok := strings.Cut(rest, ":")
	if !ok || account == "" {
		return "", false
	}

	name, ok := strings.CutPrefix(rest, tableARNResource)
	if !ok || strings.Contains(name, ":") || isIndexOrStreamPath(name) {
		return "", false
	}

	return name, true
}

// isIndexOrStreamPath reports whether what follows "table/" in an ARN names an index or a stream of a
// table.
func isIndexOrStreamPath(path string) bool {
	_, sub, ok := strings.Cut(path, "/")

	return ok && (strings.HasPrefix(sub, "index/") || strings.HasPrefix(sub, "stream/"))
}

// refusedTableARN is the constraint real DynamoDB says a reference fails, "" when what it answers is
// not recorded or the reference is not refused without knowing the caller. The records (#470) are of
// an ARN of a table that exists with one thing changed: the partition, an empty region, an empty
// account, or the ARN of an index or a stream of it. An empty region comes before an empty account.
func refusedTableARN(ref string) string {
	if !strings.HasPrefix(ref, tableARNPrefix) {
		return ""
	}

	partition, rest, _ := strings.Cut(ref[len(tableARNPrefix):], ":")
	service, rest, _ := strings.Cut(rest, ":")
	region, rest, _ := strings.Cut(rest, ":")
	account, rest, _ := strings.Cut(rest, ":")

	path, ok := strings.CutPrefix(rest, tableARNResource)
	if !ok || service != "dynamodb" {
		return ""
	}

	plain := !strings.ContainsAny(path, ":/")

	switch partition {
	case "aws-cn", "aws-us-gov":
		if plain && region != "" && account != "" {
			return arnConstraintPartition
		}
	case "aws":
		switch {
		case plain && region == "":
			return arnConstraintFormat
		case plain && account == "":
			return arnConstraintSubscriber
		case region != "" && account != "" && isIndexOrStreamPath(path):
			return arnConstraintFormat
		}
	}

	return ""
}

func refusedTableARNError(ref, path, constraint string) error {
	return validationError(fmt.Sprintf(msgRefusedTableARN, ref, path, constraint))
}

// ValidateTransactTableARN reports a table ARN that real DynamoDB refuses in the operation of the
// member at index of TransactItems (put, update, delete, conditionCheck or get), and nil for
// anything else, a malformed reference of another kind included. It allocates only for an error.
func ValidateTransactTableARN(ref string, index int, member string) error {
	constraint := refusedTableARN(ref)
	if constraint == "" {
		return nil
	}

	path := "transactItems." + strconv.Itoa(index+1) + ".member." + member + ".tableName"

	return refusedTableARNError(ref, path, constraint)
}

// TableNameOf returns the name of the table a table reference stands for: the name of the table
// when it is the ARN of one, the reference itself otherwise. It checks nothing, so a front end can
// use it on a request before any other check, to look up a failure armed for the table, and leave
// ValidateTableReference to report what is wrong with the reference. A malformed ARN, and a name
// that is not valid inside an ARN, come back as they are, or as the invalid name, and fail there.
func TableNameOf(name string) string {
	if !strings.HasPrefix(name, tableARNPrefix) {
		return name
	}

	if table, ok := tableARNName(name); ok {
		return table
	}

	return name
}

// ResolveTableReference checks the table an operation works on and returns its name, or "" and
// the error. A table reference is a table name or, in every operation but CreateTable and ListTables, the ARN of a
// table, which DynamoDB documents for every TableName. It is ValidateTableName for a name. For
// something that starts with "arn:" it is real DynamoDB's answer where it is recorded
// (refusedTableARN, at 'tableName'), and Local's otherwise: the ARN format error when it is not the
// ARN of a table, and the table name error when the name inside is not valid. What the ARN names
// is up to the lookup of the table.
func ResolveTableReference(name string) (string, error) {
	table := name

	if strings.HasPrefix(name, tableARNPrefix) {
		var ok bool

		if table, ok = tableARNName(name); !ok {
			if constraint := refusedTableARN(name); constraint != "" {
				return "", refusedTableARNError(name, "tableName", constraint)
			}

			return "", validationError(msgInvalidTableARN)
		}
	}

	if err := ValidateTableName(table); err != nil {
		return "", err
	}

	return table, nil
}

// ValidateTableReference checks the table an operation works on, as ResolveTableReference does.
func ValidateTableReference(name string) error {
	_, err := ResolveTableReference(name)

	return err
}

// msgNullTableName is what DynamoDB Local answers to a null TableName in every operation but
// CreateTable (#417), which reads it as an invalid name. Only raw JSON sends a null.
const msgNullTableName = "Value null at 'tableName' failed to satisfy constraint: Member must not be null"

// ValidateTableReferenceOf is ValidateTableReference for a name a request may have left null: nil is
// answered as Local does, and anything else as the name it points to.
func ValidateTableReferenceOf(name *string) error {
	if name == nil {
		return validationError(msgNullTableName)
	}

	return ValidateTableReference(*name)
}

// invalidName reports whether a name breaks the rules of table and index names.
func invalidName(name string) bool {
	return len(name) < 3 || len(name) > 255 || strings.ContainsFunc(name, func(r rune) bool { return !validNameRune(r) })
}
