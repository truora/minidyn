package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

const (
	enumCapacityFOO = "Value 'FOO' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"
	enumFailureBad  = "Value 'BOGUS' at 'returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]"
	enumValuesBad   = "Failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, UPDATED_OLD, ALL_NEW, UPDATED_NEW, NONE]"
	enumValuesNamed = "Value 'BOGUS' at 'returnValues' failed to satisfy constraint: Member must satisfy enum value set: [ALL_NEW, UPDATED_OLD, ALL_OLD, NONE, UPDATED_NEW]"
	enumNullName    = "Value null at 'tableName' failed to satisfy constraint: Member must not be null"
	enumShortName   = "Value 'ab' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"
)

// The messages with several errors are the ones real DynamoDB answered (records
// R2OrderConsumedCapacityFOO and R4RequestEnumOrder).
func TestTableNameAndEnumsError(t *testing.T) {
	capacity := RequestEnums{ReturnConsumedCapacity: "FOO"}
	values := RequestEnums{ReturnValues: "BOGUS"}
	failure := RequestEnums{ReturnValuesOnConditionCheckFailure: "BOGUS"}

	tests := map[string]struct {
		op    Operation
		name  *string
		enums RequestEnums
		parts []string
	}{
		"GetItem null name":            {GetItemOperation, nil, capacity, []string{enumNullName, enumCapacityFOO}},
		"GetItem short name":           {GetItemOperation, new("ab"), capacity, []string{enumShortName, enumCapacityFOO}},
		"Scan or Query null name":      {OtherOperation, nil, capacity, []string{enumCapacityFOO, enumNullName}},
		"PutItem null name, capacity":  {PutItemOperation, nil, capacity, []string{enumCapacityFOO, enumNullName}},
		"PutItem null name, values":    {PutItemOperation, nil, values, []string{enumValuesNamed, enumNullName}},
		"PutItem null name, failure":   {PutItemOperation, nil, failure, []string{enumFailureBad, enumNullName}},
		"DeleteItem short name":        {DeleteItemOperation, new("ab"), values, []string{enumShortName, enumValuesBad}},
		"DeleteItem short, failure":    {DeleteItemOperation, new("ab"), failure, []string{enumShortName, enumFailureBad}},
		"UpdateItem null name, mode":   {UpdateItemOperation, nil, capacity, []string{enumCapacityFOO, enumNullName}},
		"UpdateItem null name, values": {UpdateItemOperation, nil, values, []string{enumNullName, enumValuesNamed}},
		"UpdateItem null, failure":     {UpdateItemOperation, nil, failure, []string{enumNullName, enumFailureBad}},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			require.EqualError(t, TableNameAndEnumsError(tt.op, tt.name, tt.enums),
				"ValidationException: 2 validation errors detected: "+strings.Join(tt.parts, "; "))
		})
	}

	// the table name error stands alone
	require.NoError(t, TableNameAndEnumsError(UpdateItemOperation, new("ab"), capacity))
	require.NoError(t, TableNameAndEnumsError(PutItemOperation, new(""), capacity))
	require.NoError(t, TableNameAndEnumsError(PutItemOperation, new("a "), capacity))
	require.NoError(t, TableNameAndEnumsError(PutItemOperation, nil, RequestEnums{}))
	require.NoError(t, TableNameAndEnumsError(UpdateItemOperation, nil, RequestEnums{ReturnValues: "ALL_NEW"}))
}

func TestValidateRequestEnums(t *testing.T) {
	all := RequestEnums{ReturnValues: "BOGUS", ReturnValuesOnConditionCheckFailure: "BOGUS", ReturnConsumedCapacity: "FOO"}

	for _, op := range []Operation{PutItemOperation, DeleteItemOperation} {
		require.NoError(t, ValidateRequestEnums(op, RequestEnums{ReturnValues: "ALL_OLD", ReturnConsumedCapacity: "TOTAL"}))
		require.ErrorContains(t, ValidateRequestEnums(op, all),
			"3 validation errors detected: "+enumCapacityFOO+"; "+enumValuesBad+"; "+enumFailureBad)
	}

	// an UpdateItem reports one, and its text has no prefix
	all.ReturnValues = ""
	require.EqualError(t, ValidateRequestEnums(UpdateItemOperation, all), "ValidationException: "+enumFailureBad)

	all.ReturnValuesOnConditionCheckFailure = ""
	require.EqualError(t, ValidateRequestEnums(UpdateItemOperation, all), "ValidationException: "+enumCapacityFOO)

	// an enum sent as "" is shown as the request wrote it
	require.ErrorContains(t, ValidateRequestEnums(GetItemOperation, RequestEnums{ReturnConsumedCapacity: SentEmptyEnum}),
		"Value '' at 'returnConsumedCapacity'")
}

// Real DynamoDB reads the numbers and names of an item, then its ReturnValuesOnConditionCheckFailure,
// and the size of an item after that enum in every item (record R4RequestEnumOrder).
func TestValidateWriteValuesEnumOfTheItem(t *testing.T) {
	put := func(item map[string]*types.Item, mode string) WriteValues {
		return WriteValues{Operations: 1, Shape: "put", Put: true, Item: item, ReturnValuesOnConditionCheckFailure: mode}
	}
	good := map[string]*types.Item{"pk": {S: new("a")}}
	number := map[string]*types.Item{"pk": {S: new("a")}, "n": {N: new("abc")}}
	noName := map[string]*types.Item{"pk": {S: new("a")}, "": {S: new("x")}}
	big := map[string]*types.Item{"pk": {S: new("a")}, "d": {S: new(strings.Repeat("x", 410<<10))}}

	enumOf := func(position string) string {
		return "'BOGUS' at 'transactItems." + position + ".member.put.returnValuesOnConditionCheckFailure'"
	}

	require.ErrorContains(t, ValidateWriteValues([]WriteValues{put(good, "BOGUS")}), enumOf("1"))
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{put(big, "BOGUS")}), enumOf("1"))
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{put(big, ""), put(good, "NONE"), put(good, "BOGUS")}), enumOf("3"))
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{put(good, "BOGUS"), put(number, "")}), enumOf("1"))

	for _, first := range []map[string]*types.Item{number, noName} {
		require.NotContains(t, ValidateWriteValues([]WriteValues{put(first, "BOGUS")}).Error(), "returnValuesOnConditionCheckFailure")
		require.NotContains(t, ValidateWriteValues([]WriteValues{put(first, ""), put(good, "BOGUS")}).Error(), "returnValuesOnConditionCheckFailure")
	}

	require.ErrorContains(t, ValidateWriteValues([]WriteValues{put(big, ""), put(good, "")}), "size")

	// the values of an expression are read before the enum too
	value := put(good, "BOGUS")
	value.Sized = LabeledWriteExpressions(nil, new("n = :v"))
	value.Expressions = []string{"n = :v"}
	value.Expression = map[string]*types.Item{":v": {N: new("abc")}}
	require.NotContains(t, ValidateWriteValues([]WriteValues{value}).Error(), "returnValuesOnConditionCheckFailure")

	value.Expression = map[string]*types.Item{":v": {M: map[string]*types.Item{"": {S: new("x")}}}}
	require.NotContains(t, ValidateWriteValues([]WriteValues{value}).Error(), "returnValuesOnConditionCheckFailure")
}

// What comes ahead of an invalid ReturnConsumedCapacity (record R4RequestEnumOrder).
func TestChecksAheadOfTheCapacityMode(t *testing.T) {
	require.NoError(t, QueryInput{Limit: 1}.ValidateBounds())
	require.Error(t, QueryInput{LimitSet: true}.ValidateBounds())
	require.NoError(t, QueryInput{Scan: true}.ValidateBounds())
	require.NoError(t, QueryInput{Scan: true, Segment: new(int32(2)), TotalSegments: new(int32(2))}.ValidateBounds(), "reported after it")
	require.NoError(t, QueryInput{Scan: true, Segment: new(int32(0))}.ValidateBounds(), "reported after it")
	require.NoError(t, QueryInput{Scan: true, Segment: new(int32(-1))}.ValidateBounds(), "reported after it")
	require.NoError(t, QueryInput{Scan: true, TotalSegments: new(int32(2))}.ValidateBounds(), "reported after it")
	require.Error(t, QueryInput{Scan: true, Segment: new(int32(0)), TotalSegments: new(int32(0))}.ValidateBounds())
	require.Error(t, QueryInput{Scan: true, Segment: new(int32(-1)), TotalSegments: new(int32(2))}.ValidateBounds())

	for _, segment := range []*int32{nil, new(int32(0)), new(int32(maxTotalSegments * 2))} {
		in := QueryInput{Scan: true, Segment: segment, TotalSegments: new(int32(maxTotalSegments * 2))}
		require.ErrorContains(t, in.ValidateBounds(), "at 'totalSegments' failed to satisfy constraint")
	}

	require.ErrorContains(t, ValidateBatchWriteEntries(nil), msgBatchWriteNoRequests)
	require.Error(t, ValidateBatchWriteEntries(map[string]int{"orders": 0}))
	require.ErrorContains(t, ValidateBatchWriteEntries(map[string]int{"orders": 1, "a b": 1}), msgInvalidIndexName)
	require.NoError(t, ValidateBatchWriteEntries(map[string]int{"orders": 1}))

	require.ErrorContains(t, ValidateBatchGetLists(nil), msgBatchGetNoRequests)
	require.ErrorContains(t, ValidateBatchGetLists(map[string]int{"orders": 100, "zeta": 0}), "zeta")
	require.Error(t, ValidateBatchGetLists(map[string]int{"orders": 100, "zeta": 1}))
	require.NoError(t, ValidateBatchGetLists(map[string]int{"orders": 99, "zeta": 1}))
}
