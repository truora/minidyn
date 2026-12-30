package e2e

import (
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/require"
)

// Real DynamoDB validates the enums of a request ahead of the rest of it, and so does minidyn
// (#463). DynamoDB Local validates them late or not at all, so a case that pairs an invalid enum
// with another problem asserts each engine separately (see "Intentional divergences" in
// e2e/README.md). The two answers are compared whole once the one error is replaced by the other,
// so what was left stored still has to be the same.
type enumAhead struct{ minidyn, local string }

func enumCapacity(value string) string {
	return "Value '" + value + "' at 'returnConsumedCapacity' failed to satisfy constraint: " +
		"Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"
}

func enumOnConditionFailure(value, at string) string {
	return "Value '" + value + "' at '" + at + "' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]"
}

const enumReturnValuesConstraint = "Failed to satisfy constraint: Member must satisfy enum value set: " +
	"[ALL_OLD, UPDATED_OLD, ALL_NEW, UPDATED_NEW, NONE]"

// enumOne is the text of one failed constraint, as every operation but UpdateItem reports it.
func enumOne(constraint string) string {
	return "api error ValidationException: 1 validation error detected: " + constraint
}

// enumBare is the text of an UpdateItem, which has no prefix.
func enumBare(constraint string) string {
	return "api error ValidationException: " + constraint
}

func enumTwo(first, second string) string {
	return "api error ValidationException: 2 validation errors detected: " + first + "; " + second
}

// runEnumOrder runs a case with RunE2EKnown, unless ahead lists it: then each engine is asserted
// to give its own answer.
func runEnumOrder[T any](
	t *testing.T, ahead map[string]enumAhead, name, knownIssue string, fn func(t *testing.T, client *dynamodb.Client) T,
) {
	t.Helper()

	want, ok := ahead[name]
	if !ok {
		RunE2EKnown(t, knownIssue, fn)

		return
	}

	var gotMinidyn, gotLocal string

	run := func(endpoint func(*testing.T) string, got *string, answer string) func(t *testing.T) {
		return func(t *testing.T) {
			*got = fmt.Sprintf("%v", fn(t, newTracedSDKClient(t, endpoint(t), &traceRecorder{})))
			require.Contains(t, *got, answer)
		}
	}

	minidynOK := t.Run("minidyn", run(setupMinidynEndpoint, &gotMinidyn, want.minidyn))
	localOK := t.Run("dynamodb-local", run(setupDynamoDBLocalEndpoint, &gotLocal, want.local))

	// an engine that was skipped, as without Docker, leaves nothing to compare
	if minidynOK && localOK && gotLocal != "" {
		require.Equal(t, gotLocal, strings.Replace(gotMinidyn, want.minidyn, want.local, 1))
	}
}

// runMaskedEnumOrder is runEnumOrder with the texts of #472 masked in the cases ahead does not list.
func runMaskedEnumOrder[T any](
	t *testing.T, ahead map[string]enumAhead, name, knownIssue string, fn func(t *testing.T, client *dynamodb.Client) T,
) {
	t.Helper()

	if _, ok := ahead[name]; !ok {
		fn = recordedTexts(fn)
	}

	runEnumOrder(t, ahead, name, knownIssue, fn)
}

// runEnumOrderLines is runEnumOrder for a case that returns one "name => answer" line per request. The
// texts of #472 are masked in the lines ahead does not list.
func runEnumOrderLines(t *testing.T, ahead map[string]enumAhead, fn func(t *testing.T, client *dynamodb.Client) []string) {
	t.Helper()

	var gotMinidyn, gotLocal []string

	run := func(endpoint func(*testing.T) string, got *[]string) func(t *testing.T) {
		return func(t *testing.T) {
			*got = fn(t, newTracedSDKClient(t, endpoint(t), &traceRecorder{}))
		}
	}

	minidynOK := t.Run("minidyn", run(setupMinidynEndpoint, &gotMinidyn))
	localOK := t.Run("dynamodb-local", run(setupDynamoDBLocalEndpoint, &gotLocal))

	if !minidynOK || !localOK || gotLocal == nil {
		return
	}

	seen := 0

	require.Len(t, gotMinidyn, len(gotLocal))

	for i, line := range gotMinidyn {
		name, _, _ := strings.Cut(line, " => ")

		want, ok := ahead[name]
		if !ok {
			gotMinidyn[i] = maskText(recordedTextMasks, engineMinidyn, line)
			gotLocal[i] = maskText(recordedTextMasks, engineLocal, gotLocal[i])

			continue
		}

		seen++

		require.Contains(t, line, want.minidyn, name)
		require.Contains(t, gotLocal[i], want.local, name)

		gotMinidyn[i] = strings.Replace(line, want.minidyn, want.local, 1)
	}

	require.Equal(t, len(ahead), seen, "every case listed as diverging ran")
	require.Equal(t, gotLocal, gotMinidyn)
}
