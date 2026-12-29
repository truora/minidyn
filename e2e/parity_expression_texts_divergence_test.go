package e2e

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const (
	realTypeNames  = "{S,SS,N,NS,B,BS,BOOL,NULL,L,M}"
	localTypeNames = "{N,BS,L,B,NULL,M,S,SS,NS,BOOL}"
)

var (
	updateTextRE  = regexp.MustCompile(`^(SET|REMOVE|ADD|DELETE) `)
	clauseRE      = regexp.MustCompile(`(?:^| )(?:SET|REMOVE|ADD|DELETE) `)
	placeholderRE = regexp.MustCompile(`[#:][A-Za-z0-9_]+`)
	undefinedRE   = regexp.MustCompile(`An expression attribute (name|value) used in .* is not defined; attribute (name|value): [#:]\w+`)
)

// maskTypeNames removes the valid types of attribute_type, which each engine lists in its own order.
func maskTypeNames(msg string) string {
	return strings.NewReplacer(realTypeNames, "{types}", localTypeNames, "{types}").Replace(msg)
}

// maskRealTexts removes from an error the two parts minidyn takes from real DynamoDB, which differ
// from DynamoDB Local (#473): the order of the valid types of attribute_type, and which undefined name
// or value an update reports when two actions have one. TestE2E_ExpressionTextsDivergence asserts them.
func maskRealTexts(text, msg string) string {
	msg = maskTypeNames(msg)

	if updateTextRE.MatchString(text) && undefinedInTwoActions(text) {
		return undefinedRE.ReplaceAllString(msg, "undefined name or value")
	}

	return msg
}

// undefinedInTwoActions reports whether the engines name another undefined placeholder of an update.
// Both read the targets first and each action from left to right, so they differ only when two targets
// have one or, with none in a target, when the operands of two actions do.
func undefinedInTwoActions(text string) bool {
	update, _, _ := strings.Cut(text, " || ")
	names, values := syntaxNames(text), invalidValues(text)

	undefined := func(part string) bool {
		return slices.ContainsFunc(placeholderRE.FindAllString(part, -1), func(placeholder string) bool {
			_, isName := names[placeholder]
			_, isValue := values[placeholder]

			return !isName && !isValue
		})
	}

	targets, operands := 0, 0

	for _, action := range updateActions(update) {
		target, operand, _ := strings.Cut(action, " ")

		if undefined(target) {
			targets++
		}

		if undefined(operand) {
			operands++
		}
	}

	return targets > 1 || targets == 0 && operands > 1
}

// updateActions splits an update into its actions, "target operand" or "target = operand": at a clause
// keyword, and at a comma that is not inside a function call.
func updateActions(update string) []string {
	var actions []string

	for _, clause := range clauseRE.Split(update, -1) {
		depth, start := 0, 0

		for i, r := range clause {
			switch r {
			case '(':
				depth++
			case ')':
				depth--
			case ',':
				if depth == 0 {
					actions = append(actions, strings.TrimSpace(clause[start:i]))
					start = i + 1
				}
			}
		}

		actions = append(actions, strings.TrimSpace(clause[start:]))
	}

	return actions
}

func TestUndefinedInTwoActions(t *testing.T) {
	for text, want := range map[string]bool{
		"SET a = :x, b = :y":                   true,
		"ADD b :x DELETE c :y":                 true,
		"SET #b = :w, #c = :w":                 true,
		"REMOVE #b, #c":                        true,
		"SET a = if_not_exists(b, :x), c = :y": true,
		"SET a = :x + :y":                      false,
		"SET a = if_not_exists(#b, #c)":        false,
		"SET a = :x, #b = :w":                  false,
		"SET a = :x REMOVE #b":                 false,
		"SET a = :w, b = :y":                   false,
		"SET a = :x || b = :y":                 false,
	} {
		require.Equal(t, want, undefinedInTwoActions(text), text)
	}
}

// TestE2E_ExpressionTextsDivergence pins an intentional divergence from DynamoDB Local (#473): the
// texts of real DynamoDB (R3TextAttributeType, R3TextPlaceholderKeys) where Local's differ.
func TestE2E_ExpressionTextsDivergence(t *testing.T) {
	const (
		name  = "An expression attribute name used in the document path is not defined; attribute name: "
		value = "An expression attribute value used in expression is not defined; attribute value: "
	)

	cases := []struct{ text, minidyn, local string }{
		{
			"attribute_type(a, b)",
			"Incorrect operand type for operator or function; operator or function: attribute_type, operand type: " +
				"{S,SS,N,NS,B,BS,BOOL,NULL,L,M,HD,DOUBLE,FLOAT,HDS,FS,DOUBLESET,DICT,DECIMAL,INT,DECIMALSET,INTSET}",
			"Incorrect operand type for operator or function; operator or function: attribute_type, operand type: {types}",
		},
		{
			"attribute_type(a, :v)",
			"Invalid attribute type name found; type: x, valid types: " + realTypeNames,
			"Invalid attribute type name found; type: x, valid types: " + localTypeNames,
		},
		{"SET #b = :w, #c = :w", name + "#b", name + "#c"},
		{"SET a = #b, c = #c", name + "#b", name + "#c"},
		{"SET a = :x, b = :y", value + ":x", value + ":y"},
		{"SET a = :x, b = #b", value + ":x", name + "#b"},
	}

	table := fuzzTable

	run := func(t *testing.T, client *dynamodb.Client, want func(i int) string) {
		t.Helper()

		ctx := context.Background()
		item := fuzzKey("a", "1")
		item["a"], item["b"] = fzS("x"), fzS("S")
		fuzzSetup(ctx, t, client, item)

		for i, tc := range cases {
			var err error

			if updateTextRE.MatchString(tc.text) {
				_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName: &table, Key: fuzzKey("a", "1"), UpdateExpression: &tc.text,
					ExpressionAttributeValues: invalidValues(tc.text), ExpressionAttributeNames: syntaxNames(tc.text),
				})
			} else {
				_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
					TableName: &table, Item: map[string]dynamodbtypes.AttributeValue(item), ConditionExpression: &tc.text,
					ExpressionAttributeValues: invalidValues(tc.text),
				})
			}

			got := fuzzErrString(err)
			if _, after, found := strings.Cut(got, "Expression: "); found {
				got = after
			}

			// Local lists the types a path may have in an order that changes from run to run (#341).
			if strings.HasSuffix(want(i), "{types}") {
				before, _, _ := strings.Cut(got, "{")
				got = before + "{types}"
			}

			require.Equal(t, want(i), got, tc.text)
		}
	}

	t.Run("minidyn", func(t *testing.T) {
		run(t, newTracedSDKClient(t, setupMinidynEndpoint(t), &traceRecorder{}), func(i int) string { return cases[i].minidyn })
	})

	t.Run("dynamodb-local", func(t *testing.T) {
		run(t, newTracedSDKClient(t, setupDynamoDBLocalEndpoint(t), &traceRecorder{}), func(i int) string { return cases[i].local })
	})
}
