package e2e

import (
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/require"
)

// recordedText rewrites one text the two engines word differently on purpose (#472): minidyn takes
// real DynamoDB's. Each side has its own pattern, applied to that engine's answers only, so an
// engine that gives the other's text still fails a parity test. Whether minidyn puts the prefix or the
// wrapper depends on the operation, which a mask does not know, and the names and sizes only minidyn
// gives are dropped: TestE2E_ErrorTextsDivergence asserts the exact text of each engine by operation.
type recordedText struct {
	minidyn, local *regexp.Regexp
	with           string
	// except finds the answers left as they are, by the label the test gives them; nil is none.
	except *regexp.Regexp
}

// longExponent finds a number whose exponent does not fit in 32 bits, or is about to not. minidyn
// keeps Local's text of one, so the answers labelled with one are compared as they are.
var longExponent = regexp.MustCompile(`^(?:\S+ ")?[-+]?[\d.]+[eE][-+]?\d{10,}(?:" =>|$)`)

// localNumberText finds the labels of the answers whose bad number keeps Local's text on minidyn: a
// long exponent, and any number of an ExclusiveStartKey, which #472 leaves.
var localNumberText = regexp.MustCompile(longExponent.String() + `|^\S*exclusiveStartKey `)

// the engines of RunE2E, as the names of its subtests end.
const (
	engineMinidyn = "minidyn"
	engineLocal   = "dynamodb-local"
)

const (
	// badValues are the values that are not numbers that the masked tests send, and no other.
	badValues      = `abc|x|not-a-number|-| 5|1e|0x10|NaN|Infinity`
	realBadNumber  = `The parameter cannot be converted to a numeric value:(?: (?:` + badValues + `)?)?`
	localBadNumber = `A value provided cannot be converted into a number`
	localWrapper   = `ExpressionAttributeValues contains invalid value: `
	nullNumber     = `One or more parameter values were invalid: Numeric sets may not contain null`
	overflowText   = `Number overflow\. Attempting to store a number with magnitude larger than supported range`
	// afterValue is what can follow the value at the end of a text, so no longer value matches.
	afterValue = `(["\]\n ;,}|)]|$)`
)

var recordedTextMasks = []recordedText{
	// A value that is not a number. Real DynamoDB names it and no placeholder, with the prefix on a
	// standalone write.
	{
		regexp.MustCompile(`(?:1 validation error detected: )?` + realBadNumber + afterValue),
		regexp.MustCompile(`(?:` + localWrapper + localBadNumber + ` for key :\w+|` + localBadNumber + `)()`),
		"{bad number}$1", localNumberText,
	},
	// A number out of range: minidyn differs by the prefix alone, or by the prefix for Local's wrapper.
	{
		regexp.MustCompile(`(?:1 validation error detected: (` + overflowText + `)|` + localWrapper + `(` + overflowText + `) for key :\w+)`),
		regexp.MustCompile(localWrapper + `(` + overflowText + `) for key :\w+()`),
		"${1}${2}", nil,
	},
	{regexp.MustCompile(`(Type mismatch for Index Key) \S+ Expected: \w+ Actual: \w+ IndexName: [\w.-]+`), nil, "$1", nil},
	{
		regexp.MustCompile(`(Size limit exceeded) for Index Key \S+ Actual Size: \d+ bytes Max Size: \d+ bytes IndexName: [\w.-]+`),
		nil, "$1", nil,
	},
	// A long expression attribute name of a standalone write: minidyn's text becomes Local's.
	{
		regexp.MustCompile(`1 validation error detected: (Attribute name is too large, must be less than 65536 bytes for key )`),
		nil, "ExpressionAttributeNames contains invalid value: $1", nil,
	},
	{
		regexp.MustCompile(`1 validation error detected: Value at 'ClientRequestToken' failed`),
		regexp.MustCompile(`Value [^"\n]*? at 'clientRequestToken' failed`),
		"{token} failed", nil,
	},
	{
		regexp.MustCompile(`TransactItems can't be null`),
		regexp.MustCompile(`Value null at 'transactItems' failed to satisfy constraint: Member must not be null`),
		"{null entry}", nil,
	},
	{
		regexp.MustCompile(`One or more parameter values were invalid: ProvisionedThroughput must be specified for index: [\w.-]+`),
		regexp.MustCompile(`No provisioned throughput specified for the global secondary index`),
		"{kept index capacity}", nil,
	},
	{
		regexp.MustCompile(`(UnknownOperationException): UnknownError`),
		regexp.MustCompile(`(UnknownOperationException): An unknown operation was requested\.`),
		"$1: {unknown}", nil,
	},
}

// nullMemberTextMasks are for the tests that send a null member of a set, ahead of the others.
var nullMemberTextMasks = append([]recordedText{
	// Real DynamoDB has its own text for a null member of a Number Set, and keeps the wrapper of a
	// bad number beside a null member. Local words the null member as it words a bad number, in the
	// same places, so its side cannot tell them apart: all of them are one token.
	{
		regexp.MustCompile(localWrapper + `(?:` + realBadNumber + `|` + nullNumber + `) for key :\w+|` + nullNumber + `()`),
		nil, "{bad number}$1", nil,
	},
}, recordedTextMasks...)

func maskText(masks []recordedText, engine, msg string) string {
	for _, mask := range masks {
		if mask.except != nil && mask.except.MatchString(msg) {
			continue
		}

		re := mask.minidyn
		if engine == engineLocal {
			re = mask.local
		}

		if re != nil {
			msg = re.ReplaceAllString(msg, mask.with)
		}
	}

	return msg
}

// engineOf is the engine of a test RunE2E runs.
func engineOf(t *testing.T) string {
	t.Helper()

	if strings.Contains(t.Name(), "/"+engineLocal) {
		return engineLocal
	}

	require.Contains(t, t.Name(), "/"+engineMinidyn)

	return engineMinidyn
}

// recordedTexts masks every string of what fn returns, for RunE2E.
func recordedTexts[T any](fn func(t *testing.T, client *dynamodb.Client) T) func(t *testing.T, client *dynamodb.Client) T {
	return maskedResult(recordedTextMasks, fn)
}

// recordedNullMemberTexts is recordedTexts for a test that sends a null member of a set.
func recordedNullMemberTexts[T any](fn func(t *testing.T, client *dynamodb.Client) T) func(t *testing.T, client *dynamodb.Client) T {
	return maskedResult(nullMemberTextMasks, fn)
}

func maskedResult[T any](masks []recordedText, fn func(t *testing.T, client *dynamodb.Client) T) func(t *testing.T, client *dynamodb.Client) T {
	return func(t *testing.T, client *dynamodb.Client) T {
		t.Helper()

		engine := engineOf(t)
		got := fn(t, client)
		maskStrings(reflect.ValueOf(&got).Elem(), func(msg string) string { return maskText(masks, engine, msg) })

		return got
	}
}

// maskStrings rewrites in place the strings reachable from v through exported fields.
func maskStrings(v reflect.Value, mask func(string) string) {
	switch v.Kind() {
	case reflect.String:
		if v.CanSet() {
			v.SetString(mask(v.String()))
		}
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			maskStrings(v.Index(i), mask)
		}
	case reflect.Pointer:
		if !v.IsNil() {
			maskStrings(v.Elem(), mask)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Field(i).CanSet() {
				maskStrings(v.Field(i), mask)
			}
		}
	case reflect.Interface:
		if !v.IsNil() && v.CanSet() {
			v.Set(maskedCopy(v.Elem(), mask))
		}
	case reflect.Map:
		maskMap(v, mask)
	}
}

func maskMap(v reflect.Value, mask func(string) string) {
	for _, key := range v.MapKeys() {
		v.SetMapIndex(key, maskedCopy(v.MapIndex(key), mask))
	}
}

// maskedCopy returns a masked copy of a value that can't be rewritten in place, such as a map's.
func maskedCopy(v reflect.Value, mask func(string) string) reflect.Value {
	held := reflect.New(v.Type()).Elem()
	held.Set(v)
	maskStrings(held, mask)

	return held
}

func TestMaskRecordedText(t *testing.T) {
	mask := func(engine, msg string) string { return maskText(recordedTextMasks, engine, msg) }

	for local, minidyn := range map[string]string{
		"ExpressionAttributeValues contains invalid value: A value provided cannot be converted into a number for key :v": "1 validation error detected: The parameter cannot be converted to a numeric value: abc",
		"A value provided cannot be converted into a number ekeys=[]":                                                     "The parameter cannot be converted to a numeric value: abc ekeys=[]",
		"ValidationException: A value provided cannot be converted into a number":                                         "ValidationException: The parameter cannot be converted to a numeric value: ",
		"One or more parameter values were invalid: Type mismatch for Index Key":                                          "One or more parameter values were invalid: Type mismatch for Index Key g Expected: S Actual: N IndexName: by-g",
		"One or more parameter values were invalid: Size limit exceeded":                                                  "One or more parameter values were invalid: Size limit exceeded for Index Key g Actual Size: 2049 bytes Max Size: 2048 bytes IndexName: by-g",
		"Value xxx at 'clientRequestToken' failed":                                                                        "1 validation error detected: Value at 'ClientRequestToken' failed",
	} {
		require.Equal(t, mask(engineLocal, local), mask(engineMinidyn, minidyn))
	}

	// neither engine may give the other's text, an unknown value or a wrapper of its own
	for _, msg := range []string{
		"A value provided cannot be converted into a number",
		"The parameter cannot be converted to a numeric value: abcd",
		"ExpressionAttributeValues contains invalid value: The parameter cannot be converted to a numeric value: abc for key :v",
		"One or more parameter values were invalid: Numeric sets may not contain null",
	} {
		require.NotEqual(t, mask(engineLocal, "A value provided cannot be converted into a number"), mask(engineMinidyn, msg), msg)
	}
}
