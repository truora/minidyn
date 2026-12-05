package server

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// DynamoDB Local quotes the offending key: Syntax error; key: "#invalid-name".
func TestValidatePlaceholderKeysQuotesKey(t *testing.T) {
	require.NoError(t, validatePlaceholderKeys([]string{"#ok"}, true, invalidExpressionAttributeName))

	err := validatePlaceholderKeys([]string{"#ok", "#invalid-name"}, true, invalidExpressionAttributeName)
	require.EqualError(t, err,
		"api error ValidationException: ExpressionAttributeNames contains invalid key: Syntax error; key: \"#invalid-name\"")

	err = validatePlaceholderKeys([]string{":invalid-value"}, false, invalidExpressionAttributeValue)
	require.EqualError(t, err,
		"api error ValidationException: ExpressionAttributeValues contains invalid key: Syntax error; key: \":invalid-value\"")
}

// The empty key has DynamoDB Local's text, with the key in the detail, and comes first: it is the
// lowest. A key over 255 bytes says its size in the names' text only (#362, #140).
func TestValidatePlaceholderKeysEmptyAndTooLong(t *testing.T) {
	err := validatePlaceholderKeys([]string{"#a-b", ""}, true, invalidExpressionAttributeName)
	require.EqualError(t, err,
		"api error ValidationException: ExpressionAttributeNames contains invalid key: The expression attribute map contains an empty key; | key: \"\"")

	err = validatePlaceholderKeys([]string{""}, false, invalidExpressionAttributeValue)
	require.EqualError(t, err,
		"api error ValidationException: ExpressionAttributeValues contains invalid key: The expression attribute map contains an empty key; | key: \"\"")

	longName := "#" + strings.Repeat("a", 255)
	require.EqualError(t, validatePlaceholderKeys([]string{longName}, true, invalidExpressionAttributeName),
		"api error ValidationException: ExpressionAttributeNames contains invalid key: The expression attribute map contains a key that is too long; size of key: 256 | size: 256; limit: 255")

	longValue := ":" + strings.Repeat("a", 255)
	require.EqualError(t, validatePlaceholderKeys([]string{longValue}, false, invalidExpressionAttributeValue),
		"api error ValidationException: ExpressionAttributeValues contains invalid key: The expression attribute map contains a key that is too long; | size: 256; limit: 255")

	require.NoError(t, validatePlaceholderKeys([]string{"#" + strings.Repeat("a", 254)}, true, invalidExpressionAttributeName))
}
