package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

func TestValidateTransactWriteCount(t *testing.T) {
	tests := []struct {
		name  string
		count int
		null  bool
		want  string
	}{
		{"Null", 0, true, "Value null at 'transactItems' failed to satisfy constraint: Member must not be null"},
		{"Empty", 0, false, "Value [] at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1"},
		{"One", 1, false, ""},
		{"Hundred", 100, false, ""},
		{"HundredAndOne", 101, false, "Member must have length less than or equal to 100 | items: 101"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateTransactWriteCount(tt.count, tt.null)
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			var tErr types.Error

			require.ErrorAs(t, err, &tErr)
			require.Equal(t, "ValidationException", tErr.Code())
			require.Equal(t, tt.want, tErr.Message())
		})
	}
}

func TestValidateWriteValuesOperations(t *testing.T) {
	const (
		none = "Invalid Request: TransactWriteRequest should contain Delete or Put or Update request"
		two  = "TransactItems can only contain one of Check, Put, Update or Delete"
	)

	bad := map[string]*types.Item{"n": {N: new("abc")}}
	op := func(n int) WriteValues { return WriteValues{Operations: n} }
	badOp := WriteValues{Operations: 1, Item: bad}

	tests := []struct {
		name string
		ops  []WriteValues
		want string
	}{
		{"Valid", []WriteValues{op(1), op(1)}, ""},
		{"NoOperation", []WriteValues{op(1), op(0)}, none + " | index: 1"},
		{"TwoOperations", []WriteValues{op(2)}, two + " | index: 0"},
		{"FirstProblemWins", []WriteValues{op(1), op(2), op(0)}, two + " | index: 1"},
		// DynamoDB Local checks the items in order, so an invalid number in an earlier item
		// comes before the shape of a later one, and the shape of an item before its numbers.
		{"NumberThenShape", []WriteValues{badOp, op(0)}, "The parameter cannot be converted to a numeric value: abc"},
		{"ShapeThenNumber", []WriteValues{op(2), badOp}, two + " | index: 0"},
		{"ShapeBeforeOwnNumber", []WriteValues{{Operations: 2, Item: bad}}, two + " | index: 0"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateWriteValues(tt.ops)
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			require.Contains(t, err.Error(), tt.want)
		})
	}
}
