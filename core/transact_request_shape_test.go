package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateTransactGetCount(t *testing.T) {
	tests := []struct {
		name  string
		count int
		want  string
	}{
		// DynamoDB Local words an empty list as a null one, unlike TransactWriteItems.
		{"Empty", 0, "Value null at 'transactItems' failed to satisfy constraint: Member must not be null"},
		{"One", 1, ""},
		{"Hundred", 100, ""},
		{"HundredAndOne", 101, "Member must have length less than or equal to 100 | items: 101"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireShapeResult(t, ValidateTransactGetCount(tt.count), tt.want)
		})
	}
}

func TestTransactGetNoGetError(t *testing.T) {
	requireShapeResult(t, TransactGetNoGetError(2),
		"Value null at 'transactItems' failed to satisfy constraint: Member must not be null | index: 2; field: Get")
}

func TestValidateClientRequestToken(t *testing.T) {
	const suffix = " at 'clientRequestToken' failed to satisfy constraint: Member must have length less than or equal to 36"
	// The API reference gives the token a minimum length of 1 (D1); DynamoDB Local accepts "".
	const emptyMessage = "Value '' at 'clientRequestToken' failed to satisfy constraint: Member must have length greater than or equal to 1"

	long := strings.Repeat("x", 37)
	// Length is counted in UTF-16 code units, as DynamoDB does: an emoji is two.
	emoji := strings.Repeat("\U0001F600", 19)

	tests := []struct {
		name  string
		token *string
		want  string
	}{
		{"Nil", nil, ""},
		{"Empty", new(""), emptyMessage},
		{"Short", new("abc"), ""},
		{"OneCharacter", new("x"), ""},
		{"Limit", new(strings.Repeat("x", 36)), ""},
		{"Accents", new(strings.Repeat("é", 36)), ""},
		{"OverLimit", new(long), "Value " + long + suffix},
		{"Emoji", new(emoji), "Value " + emoji + suffix},
		{"EmojiAtLimit", new(strings.Repeat("\U0001F600", 18)), ""},
		{"EmojiAndTwoAscii", new(strings.Repeat("\U0001F600", 17) + "aa"), ""},
		{"EmojiAndThreeAscii", new(strings.Repeat("\U0001F600", 17) + "aaa"), "Value " + strings.Repeat("\U0001F600", 17) + "aaa" + suffix},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireShapeResult(t, ValidateClientRequestToken(tt.token), tt.want)
		})
	}
}

// The check runs on every TransactWriteItems call, and the SDK fills in a 36 character token
// when the caller sets none, so it must not allocate.
func TestValidateClientRequestTokenDoesNotAllocate(t *testing.T) {
	token := new(strings.Repeat("x", 36))

	require.Zero(t, testing.AllocsPerRun(100, func() {
		_ = ValidateClientRequestToken(token)
	}))
}

// requireShapeResult checks a shape check's answer: no error when want is empty, else a
// ValidationException with that text.
func requireShapeResult(t *testing.T, err error, want string) {
	t.Helper()

	if want == "" {
		require.NoError(t, err)

		return
	}

	requireValidationError(t, err, want)
}
