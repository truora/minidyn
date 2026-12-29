package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// The text of an update of an item a new index left out changes, and its cancellation code does
// not: a transaction still cancels with a wrong type and not with a value over its limit (#472).
func TestLeftOutKeyErrorKeepsItsCancellationCode(t *testing.T) {
	const leftOut = "The update expression attempted to update the secondary index key"

	for name, tt := range map[string]struct {
		value *types.Item
		code  string
		text  string
	}{
		"over its limit": {sizedS(2049), "", leftOut},
		"another type":   {&types.Item{N: new("1")}, CancellationReasonCodeValidationError, leftOut},
		// not a scalar: no recorded text of its own
		"not a key type": {&types.Item{BOOL: new(true)}, "", "Invalid attribute value type"},
	} {
		t.Run(name, func(t *testing.T) {
			table := newBackfillTable(t, tt.value)
			require.NoError(t, createBackfillIndex(table, gsiAllProjection()))

			_, err := table.Update(&types.UpdateItemInput{
				Key: map[string]*types.Item{"pk": {S: new("i0")}}, UpdateExpression: "SET extra = :v",
				ExpressionAttributeValues: map[string]*types.Item{":v": {S: new("y")}},
			})
			require.Equal(t, tt.code, CancellationCodeOf(err))
			require.Contains(t, err.Error(), tt.text)
		})
	}
}
