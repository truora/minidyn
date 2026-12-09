package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// The text of a native matcher or updater is a Go function's, with no 4096-byte limit, in a
// transaction's walk as in the single-item operations (#449). A DynamoDB expression over it is
// still rejected, in the item's turn.
func TestValidateWriteValuesNativeExpressionHasNoSizeLimit(t *testing.T) {
	big := strings.Repeat("x", interpreter.ExpressionSizeLimit+1)

	native := WriteValues{
		Operations: 1,
		Sized:      []interpreter.LabeledExpression{{Label: "ConditionExpression", Expression: big, SkipSyntax: true}},
	}
	require.NoError(t, ValidateWriteValues([]WriteValues{native}))

	dynamo := WriteValues{
		Operations: 1,
		Sized:      []interpreter.LabeledExpression{{Label: "ConditionExpression", Expression: big}},
	}
	err := ValidateWriteValues([]WriteValues{dynamo})
	require.ErrorContains(t, err, "Expression size has exceeded the maximum allowed size")
}

// A native updater has no size limit either, nor are its operands sized: its text is a Go
// function's, whatever DynamoDB's parser would make of it (#449). The text below parses, over 4096
// bytes and with operands over 400 KB, so a DynamoDB UpdateExpression of it is rejected for its
// size first.
func TestValidateWriteValuesNativeUpdaterHasNoSizeLimit(t *testing.T) {
	text := "SET a = :v" + strings.Repeat(" ", interpreter.ExpressionSizeLimit)
	values := map[string]*types.Item{":v": {S: new(strings.Repeat("x", 401*1024))}}

	update := func(native bool) WriteValues {
		return WriteValues{
			Operations:       1,
			Update:           true,
			UpdateExpression: text,
			Expression:       values,
			Expressions:      []string{text},
			Sized:            []interpreter.LabeledExpression{{Label: "UpdateExpression", Expression: text, SkipSyntax: native}},
		}
	}

	require.NoError(t, ValidateWriteValues([]WriteValues{update(true)}))
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{update(false)}), "Expression size has exceeded the maximum allowed size")

	// With the text in range, a DynamoDB update is still sized by its operands, a native one is not.
	short := update(true)
	short.UpdateExpression, short.Expressions = "SET a = :v", []string{"SET a = :v"}
	short.Sized = []interpreter.LabeledExpression{{Label: "UpdateExpression", Expression: "SET a = :v", SkipSyntax: true}}
	require.NoError(t, ValidateWriteValues([]WriteValues{short}))

	short.Sized[0].SkipSyntax = false
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{short}), "Item size to update has exceeded the maximum allowed size")
}
