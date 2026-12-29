package types

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A bad number keeps the wrapper of its placeholder when a set of the values has a null member,
// as real DynamoDB answers it (ItemNullBinarySet, R2WriteNullBS), and is bare otherwise (#472).
func TestValidateExpressionAttributeValuesBadNumberBesideANullMember(t *testing.T) {
	t.Parallel()

	const (
		bare    = "The parameter cannot be converted to a numeric value: abc"
		wrapped = "ExpressionAttributeValues contains invalid value: " + bare + " for key :a"
	)

	for name, tt := range map[string]struct {
		other *Item
		want  string
	}{
		"nothing":             {&Item{SS: []*string{new("x")}}, bare},
		"a null value":        {&Item{L: []*Item{nil}}, bare},
		"null String member":  {&Item{SS: []*string{nil}}, wrapped},
		"null Number member":  {&Item{NS: []*string{nil}}, wrapped},
		"null in a list":      {&Item{L: []*Item{{SS: []*string{nil}}}}, wrapped},
		"null in a map":       {&Item{M: map[string]*Item{"k": {NS: []*string{nil}}}}, wrapped},
		"null next to a list": {&Item{L: []*Item{{S: new("x")}, {NS: []*string{nil}}}}, wrapped},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			values := map[string]*Item{":a": {N: new("abc")}, ":b": tt.other}
			err := ValidateExpressionAttributeValues(values, func() []string { return []string{":a"} })
			require.Error(t, err)

			text, _, _ := strings.Cut(err.Error(), " | ")
			require.Equal(t, tt.want, text)

			var value *ValueError

			require.ErrorAs(t, err, &value)
			require.Equal(t, tt.want == wrapped, value.BesideNullSetMember())
		})
	}
}

// A null Binary Set member comes first, and is not itself marked as beside one.
func TestValidateItemMapMarksANumberErrorBesideANullMember(t *testing.T) {
	t.Parallel()

	var value *ValueError

	err := ValidateItemMap(map[string]*Item{"a": {N: new("abc")}, "b": {SS: []*string{nil}}})
	require.ErrorAs(t, err, &value)
	require.True(t, value.BesideNullSetMember())

	err = ValidateItemMap(map[string]*Item{"a": {BS: [][]byte{nil}}, "b": {BS: [][]byte{nil}}})
	require.ErrorAs(t, err, &value)
	require.False(t, value.BesideNullSetMember())
}

// LocalText keeps DynamoDB Local's text of a number error, and the text of any other problem.
func TestValueErrorLocalText(t *testing.T) {
	t.Parallel()

	var value *ValueError

	require.ErrorAs(t, ValidateItemAttributeValue(&Item{N: new("abc")}), &value)
	require.Equal(t, ErrInvalidNumber.Error()+" | number: abc", value.LocalText())

	require.ErrorAs(t, ValidateItemAttributeValue(&Item{SS: []*string{}}), &value)
	require.Equal(t, value.Error(), value.LocalText())
}

// Only the text of a value that is not a number follows real DynamoDB; the others name no number.
func TestNumberErrorText(t *testing.T) {
	t.Parallel()

	require.Equal(t, "The parameter cannot be converted to a numeric value: abc", NumberErrorText(ErrInvalidNumber, "abc"))
	require.Equal(t, ErrNumberOverflow.Error(), NumberErrorText(ErrNumberOverflow, "1e126"))
}
