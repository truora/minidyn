package core

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// The error of a request keeps the wording of a batch, a transaction or a read, and PutItemError
// and UpdateItemError give the one of a standalone write where it is recorded to differ (#472).
func TestStandaloneWriteErrorTexts(t *testing.T) {
	const (
		detected = "1 validation error detected: "
		bad      = "The parameter cannot be converted to a numeric value: abc"
		overflow = "Number overflow. Attempting to store a number with magnitude larger than supported range"
		wrapper  = "ExpressionAttributeValues contains invalid value: "
		tooLong  = "Attribute name is too large, must be less than 65536 bytes"
	)

	number := func(n string) map[string]*types.Item { return map[string]*types.Item{":v": {N: new(n)}} }
	besideNull := map[string]*types.Item{":v": {N: new("abc")}, ":w": {SS: []*string{nil}}}
	long := strings.Repeat("n", 65536)

	for name, tt := range map[string]struct {
		err                error
		other, put, update string
	}{
		"bad number in an item":   {validateItemValues(number("abc")), bad, detected + bad, bad},
		"overflow in an item":     {validateItemValues(number("1e126")), overflow, detected + overflow, overflow},
		"empty set in an item":    {validateItemValues(map[string]*types.Item{"s": {SS: []*string{}}}), "One or more parameter values were invalid: An string set  may not be empty", "", ""},
		"bad number in a value":   {validateExpressionValues(number("abc")), bad, detected + bad, detected + bad},
		"overflow in a value":     {validateExpressionValues(number("1e126")), wrapper + overflow + " for key :v", wrapper + overflow + " for key :v", detected + overflow},
		"item beside a null":      {validateItemValues(besideNull), bad, bad, bad},
		"value beside a null":     {validateExpressionValues(besideNull), wrapper + bad + " for key :v", wrapper + bad + " for key :v", wrapper + bad + " for key :v"},
		"long name in an item":    {validateItemNameLengths(map[string]*types.Item{long: {S: new("x")}}), tooLong, detected + tooLong, tooLong},
		"long alias":              {ValidateExpressionNames(map[string]string{"#t": long}), "ExpressionAttributeNames contains invalid value: " + tooLong + " for key #t", "ExpressionAttributeNames contains invalid value: " + tooLong + " for key #t", detected + tooLong + " for key #t"},
		"another error":           {TransactNullEntryError(0), "TransactItems can't be null", "", ""},
		"no problem of a value":   {itemValueError(errors.New("boom")), "boom", "", ""},
		"a null entry of a write": {ValidateWriteValues([]WriteValues{{Null: true}}), "TransactItems can't be null", "", ""},
	} {
		t.Run(name, func(t *testing.T) {
			text := func(err error) string {
				var typed types.Error

				require.ErrorAs(t, err, &typed)

				msg, _, _ := strings.Cut(typed.Message(), " | ")

				return msg
			}

			if tt.put == "" {
				tt.put = tt.other
			}

			if tt.update == "" {
				tt.update = tt.other
			}

			require.Equal(t, tt.other, text(tt.err))
			require.Equal(t, tt.put, text(PutItemError(tt.err)))
			require.Equal(t, tt.update, text(UpdateItemError(tt.err)))
		})
	}
}
