package core

import "strings"

// reservedAliases returns the ExpressionAttributeNames for the placeholders #name, #type, #rank and #status that
// the expressions use. The attributes the test tables key on are called name, type and rank, which are
// reserved words: DynamoDB rejects them as bare names in any expression (#338), so the tests
// spell them as placeholders.
func reservedAliases(exprs ...string) map[string]string {
	aliases := map[string]string{}

	for _, e := range exprs {
		for _, word := range []string{"name", "type", "rank", "status"} {
			if strings.Contains(e, "#"+word) {
				aliases["#"+word] = word
			}
		}
	}

	return aliases
}
