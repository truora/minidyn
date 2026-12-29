package e2e

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// A name that no ProjectionExpression of a BatchGetItem uses is reported in Local's order (#446):
// after the problems of the table the entry names (a missing table) and of its keys, and after the
// problems of the projection itself (its syntax, a reserved word, paths that overlap), as GetItem
// does (#243). The request is sent as a raw body so that the order of the tables on the wire is
// fixed. Most cases with two tables put their problems in different passes (names with no
// projection, then every table and its keys, then each projection), so the earlier pass wins
// whatever the order of the tables. Where both problems are in the same pass, Local goes by the
// iteration order of a Java HashMap of the names (#341): "ekeys2" before "ekeys", as
// TestE2E_BatchGetKeyOrder pins. Each case compares the error text.

// bgEntry is one table of a BatchGetItem with a projection and its names.
func bgEntry(name, projection, names string, keys ...string) string {
	entry := `"` + name + `":{"Keys":[` + strings.Join(keys, ",") + `]`

	if projection != "" {
		entry += `,"ProjectionExpression":"` + projection + `"`
	}

	if names != "" {
		entry += `,"ExpressionAttributeNames":{` + names + `}`
	}

	return entry + `}`
}

// bgManyKeys is n keys that differ.
func bgManyKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = bgKey(bgS("a"), bgS(strconv.Itoa(i)))
	}

	return keys
}

// bgLegacy is an entry with AttributesToGet, the parameter ProjectionExpression replaces; rest is
// more of its fields.
func bgLegacy(name, rest string, keys ...string) string {
	return `"` + name + `":{"Keys":[` + strings.Join(keys, ",") + `],"AttributesToGet":["a"]` + rest + `}`
}

// bgWithCapacity is body with a ReturnConsumedCapacity that is not a mode.
func bgWithCapacity(body string) string {
	return strings.TrimSuffix(body, "}") + `,"ReturnConsumedCapacity":"FOO"}`
}

func TestE2E_BatchGetUnusedNames(t *testing.T) {
	ahead := map[string]enumAhead{
		"NamesNoProjectionCapacityInvalid":             {enumOne(enumCapacity("FOO")), "api error ValidationException: ExpressionAttributeNames can only be specified when using expressions"},
		"NamesNoProjectionBadNumberCapacityInvalid":    {enumOne(enumCapacity("FOO")), "api error ValidationException: ExpressionAttributeNames can only be specified when using expressions"},
		"NamesNoProjectionMissingTableCapacityInvalid": {enumOne(enumCapacity("FOO")), "api error ValidationException: ExpressionAttributeNames can only be specified when using expressions"},
		"UnusedCapacityInvalid":                        {enumOne(enumCapacity("FOO")), "api error ValidationException: Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"},
	}

	const (
		// "First" and "Second" in the names of the cases are the places on the wire; Local
		// visits ekeys2 before ekeys, so a table's place on the wire is not its turn.
		ekeys, ekeys2 = "ekeys", "ekeys2"
		unknown       = "aaa"
		// sorts after both tables, so it is visited last
		last   = "zzz"
		unused = `"#u":"u"`
	)

	var (
		good      = bgKey(bgS("a"), bgS("1"))
		emptyPK   = bgKey(bgS(""), bgS("1"))
		wrongPK   = bgKey(`{"N":"1"}`, bgS("1"))
		missingSK = `{"pk":` + bgS("a") + `}`
		badNumber = bgKey(bgS("a"), bgS("1"), "x", `{"N":"abc"}`)
		emptySet  = bgKey(bgS("a"), bgS("1"), "x", `{"SS":[]}`)
	)

	tests := []struct{ name, body string }{
		// the control: the unused name alone
		{"UnusedAlone", bgRequest(bgEntry(ekeys, "a", unused, good))},
		{"UnusedTwoNames", bgRequest(bgEntry(ekeys, "a", unused+`,"#v":"v"`, good))},
		{"UsedAndUnused", bgRequest(bgEntry(ekeys, "#a", `"#a":"a",`+unused, good))},

		// against the table and the keys of its entry
		{"UnusedMissingTable", bgRequest(bgEntry(unknown, "a", unused, good))},
		{"UnusedMissingTableEmptyKey", bgRequest(bgEntry(unknown, "a", unused, emptyPK))},
		{"UnusedEmptyKey", bgRequest(bgEntry(ekeys, "a", unused, emptyPK))},
		{"UnusedMissingRangeKey", bgRequest(bgEntry(ekeys, "a", unused, missingSK))},
		{"UnusedWrongKeyType", bgRequest(bgEntry(ekeys, "a", unused, wrongPK))},
		{"UnusedBadNumber", bgRequest(bgEntry(ekeys, "a", unused, badNumber))},
		{"UnusedEmptySet", bgRequest(bgEntry(ekeys, "a", unused, emptySet))},
		{"UnusedDuplicateKeys", bgRequest(bgEntry(ekeys, "a", unused, good, good))},
		{"UnusedGoodThenBadKey", bgRequest(bgEntry(ekeys, "a", unused, good, wrongPK))},

		// against the problems of the projection itself
		{"UnusedSyntaxError", bgRequest(bgEntry(ekeys, "a,", unused, good))},
		{"UnusedReservedWord", bgRequest(bgEntry(ekeys, "name", unused, good))},
		{"UnusedOverlap", bgRequest(bgEntry(ekeys, "a, a", unused, good))},
		{"UnusedOverlapNested", bgRequest(bgEntry(ekeys, "a.b, a", unused, good))},
		{"UnusedConflict", bgRequest(bgEntry(ekeys, "a[0], a.b", unused, good))},
		{"UnusedUndeclaredName", bgRequest(bgEntry(ekeys, "#x", unused, good))},
		{"UnusedBadListIndex", bgRequest(bgEntry(ekeys, "a[x]", unused, good))},

		// the projection's problem with a key's problem: the keys come first
		{"SyntaxErrorEmptyKey", bgRequest(bgEntry(ekeys, "a,", "", emptyPK))},
		{"UnusedSyntaxErrorEmptyKey", bgRequest(bgEntry(ekeys, "a,", unused, emptyPK))},
		{"UnusedOverlapEmptyKey", bgRequest(bgEntry(ekeys, "a, a", unused, emptyPK))},
		{"UnusedOverlapMissingTable", bgRequest(bgEntry(unknown, "a, a", unused, good))},
		{"UnusedSyntaxErrorMissingTable", bgRequest(bgEntry(unknown, "a,", unused, good))},

		// the keys of the names, and names without a projection, against the table and the keys
		{"InvalidNameKeyMissingTable", bgRequest(bgEntry(unknown, "a", `"u":"u"`, good))},
		{"InvalidNameKeyEmptyKey", bgRequest(bgEntry(ekeys, "a", `"u":"u"`, emptyPK))},
		{"InvalidNameKeyWrongKeyType", bgRequest(bgEntry(ekeys, "a", `"u":"u"`, wrongPK))},
		{"InvalidNameKeySyntaxError", bgRequest(bgEntry(ekeys, "a,", `"u":"u"`, good))},
		{"NamesNoProjectionMissingTable", bgRequest(bgEntry(unknown, "", unused, good))},
		{"NamesNoProjectionEmptyKey", bgRequest(bgEntry(ekeys, "", unused, emptyPK))},
		{"NamesNoProjectionWrongKeyType", bgRequest(bgEntry(ekeys, "", unused, wrongPK))},
		{"EmptyProjectionMissingTable", bgRequest(`"` + unknown + `":{"Keys":[` + good + `],"ProjectionExpression":""}`)},
		{"EmptyProjectionUnusedMissingTable", bgRequest(`"` + unknown + `":{"Keys":[` + good + `],"ProjectionExpression":"","ExpressionAttributeNames":{` + unused + `}}`)},
		{"EmptyProjectionUnusedEmptyKey", bgRequest(`"` + ekeys + `":{"Keys":[` + emptyPK + `],"ProjectionExpression":"","ExpressionAttributeNames":{` + unused + `}}`)},
		{"BlankProjectionUnusedMissingTable", bgRequest(bgEntry(unknown, " ", unused, good))},
		{"OversizedProjectionUnusedMissingTable", bgRequest(bgEntry(unknown, "a"+strings.Repeat(" ", 4100), unused, good))},
		{"OversizedProjectionUnusedEmptyKey", bgRequest(bgEntry(ekeys, "a"+strings.Repeat(" ", 4100), unused, emptyPK))},

		// names with no projection, against the checks of the keys' values and the duplicates, which
		// come before them: in the same entry and in the other one
		{"NamesNoProjectionBadNumber", bgRequest(bgEntry(ekeys, "", unused, badNumber))},
		{"NamesNoProjectionEmptySet", bgRequest(bgEntry(ekeys, "", unused, emptySet))},
		{"NamesNoProjectionDuplicateKeys", bgRequest(bgEntry(ekeys, "", unused, good, good))},
		{"NamesNoProjectionBadNumberMissingTable", bgRequest(bgEntry(unknown, "", unused, badNumber))},
		{"NamesNoProjectionDuplicateKeysMissingTable", bgRequest(bgEntry(unknown, "", unused, good, good))},
		{"TwoTablesNamesNoProjectionFirstBadNumberSecond", bgRequest(bgEntry(ekeys, "", unused, good), bgEntry(ekeys2, "a", "", badNumber))},
		{"TwoTablesBadNumberFirstNamesNoProjectionSecond", bgRequest(bgEntry(ekeys, "a", "", badNumber), bgEntry(ekeys2, "", unused, good))},
		{"TwoTablesNamesNoProjectionFirstDuplicateKeysSecond", bgRequest(bgEntry(ekeys, "", unused, good), bgEntry(ekeys2, "a", "", good, good))},
		{"TwoTablesDuplicateKeysFirstNamesNoProjectionSecond", bgRequest(bgEntry(ekeys, "a", "", good, good), bgEntry(ekeys2, "", unused, good))},

		// names with no projection, against the other shape checks of the batch: a table with no
		// keys, more keys than the limit, the legacy parameters and ReturnConsumedCapacity
		{"NamesNoProjectionNoKeys", bgRequest(bgEntry(ekeys, "", unused))},
		{"NamesNoProjectionTooManyKeys", bgRequest(bgEntry(ekeys, "", unused, bgManyKeys(101)...))},
		{"NamesNoProjectionTooManyKeysDuplicate", bgRequest(bgEntry(ekeys, "", unused, append(bgManyKeys(101), good, good)...))},
		{"TwoTablesNamesNoProjectionFirstNoKeysSecond", bgRequest(bgEntry(ekeys, "", unused, good), bgEntry(ekeys2, "a", ""))},
		{"TwoTablesNoKeysFirstNamesNoProjectionSecond", bgRequest(bgEntry(ekeys, "a", ""), bgEntry(ekeys2, "", unused, good))},
		{"TwoTablesNamesNoProjectionFirstTooManySecond", bgRequest(bgEntry(ekeys, "", unused, good), bgEntry(ekeys2, "a", "", bgManyKeys(101)...))},
		{"TwoTablesTooManyFirstNamesNoProjectionSecond", bgRequest(bgEntry(ekeys, "a", "", bgManyKeys(101)...), bgEntry(ekeys2, "", unused, good))},
		{"NamesNoProjectionLegacy", bgRequest(bgLegacy(ekeys, `,"ExpressionAttributeNames":{`+unused+`}`, good))},
		{"NamesNoProjectionLegacyOtherEntry", bgRequest(bgLegacy(ekeys, "", good), bgEntry(ekeys2, "", unused, good))},
		{"NamesNoProjectionOtherEntryLegacy", bgRequest(bgEntry(ekeys, "", unused, good), bgLegacy(ekeys2, "", good))},
		{"NamesNoProjectionLegacyBadNumber", bgRequest(bgLegacy(ekeys, `,"ExpressionAttributeNames":{`+unused+`}`, badNumber))},
		{"NamesNoProjectionCapacityInvalid", bgWithCapacity(bgRequest(bgEntry(ekeys, "", unused, good)))},
		{"NamesNoProjectionBadNumberCapacityInvalid", bgWithCapacity(bgRequest(bgEntry(ekeys, "", unused, badNumber)))},
		{"NamesNoProjectionMissingTableCapacityInvalid", bgWithCapacity(bgRequest(bgEntry(unknown, "", unused, good)))},
		{"UnusedCapacityInvalid", bgWithCapacity(bgRequest(bgEntry(ekeys, "a", unused, good)))},

		// names sent as {} with a projection sent as ""
		{"EmptyNamesEmptyProjection", bgRequest(`"` + ekeys + `":{"Keys":[` + good + `],"ProjectionExpression":"","ExpressionAttributeNames":{}}`)},
		{"EmptyNamesEmptyProjectionMissingTable", bgRequest(`"` + unknown + `":{"Keys":[` + good + `],"ProjectionExpression":"","ExpressionAttributeNames":{}}`)},
		{"EmptyNamesEmptyProjectionEmptyKey", bgRequest(`"` + ekeys + `":{"Keys":[` + emptyPK + `],"ProjectionExpression":"","ExpressionAttributeNames":{}}`)},

		// two tables: the unused name in the first entry, the problem in the second, and the reverse
		{"TwoTablesUnusedFirstMissingAaaListedSecond", bgRequest(bgEntry(ekeys, "a", unused, good), bgEntry(unknown, "a", "", good))},
		// a missing table that is visited last, against the problems of the first entry
		{"TwoTablesUnusedFirstMissingZzz", bgRequest(bgEntry(ekeys, "a", unused, good), bgEntry(last, "a", "", good))},
		{"TwoTablesSyntaxFirstMissingZzz", bgRequest(bgEntry(ekeys, "a,", "", good), bgEntry(last, "a", "", good))},
		{"TwoTablesBadNameKeyFirstMissingZzz", bgRequest(bgEntry(ekeys, "a", `"u":"u"`, good), bgEntry(last, "a", "", good))},
		{"TwoTablesOverlapFirstMissingZzz", bgRequest(bgEntry(ekeys, "a, a", unused, good), bgEntry(last, "a", "", good))},
		{"TwoTablesEmptyNamesFirstMissingZzz", bgRequest(bgEntry(ekeys, "a", " ", good), bgEntry(last, "a", "", good))},
		{"TwoTablesMissingZzzFirstOnWireUnusedSecond", bgRequest(bgEntry(last, "a", "", good), bgEntry(ekeys, "a", unused, good))},

		// names sent as {}, against the table, the keys and the projection
		{"EmptyNamesAlone", bgRequest(bgEntry(ekeys, "a", " ", good))},
		{"EmptyNamesMissingTable", bgRequest(bgEntry(unknown, "a", " ", good))},
		{"EmptyNamesMissingTableZzz", bgRequest(bgEntry(last, "a", " ", good))},
		{"EmptyNamesEmptyKey", bgRequest(bgEntry(ekeys, "a", " ", emptyPK))},
		{"EmptyNamesWrongKeyType", bgRequest(bgEntry(ekeys, "a", " ", wrongPK))},
		{"EmptyNamesMissingRangeKey", bgRequest(bgEntry(ekeys, "a", " ", missingSK))},
		{"EmptyNamesSyntaxError", bgRequest(bgEntry(ekeys, "a,", " ", good))},
		{"EmptyNamesOverlap", bgRequest(bgEntry(ekeys, "a, a", " ", good))},
		{"EmptyNamesNoProjection", bgRequest(bgEntry(ekeys, "", " ", good))},
		{"EmptyNamesNoProjectionMissingTable", bgRequest(bgEntry(unknown, "", " ", good))},
		{"EmptyNamesNoProjectionEmptyKey", bgRequest(bgEntry(ekeys, "", " ", emptyPK))},
		{"TwoTablesMissingAaaFirstEmptyNamesSecond", bgRequest(bgEntry(unknown, "a", "", good), bgEntry(ekeys, "a", " ", good))},
		{"TwoTablesEmptyNamesFirstMissingAaaSecond", bgRequest(bgEntry(ekeys, "a", " ", good), bgEntry(unknown, "a", "", good))},
		{"TwoTablesEmptyKeyFirstEmptyNamesSecond", bgRequest(bgEntry(ekeys, "a", "", emptyPK), bgEntry(ekeys2, "a", " ", good))},
		{"TwoTablesEmptyNamesFirstEmptyKeySecond", bgRequest(bgEntry(ekeys, "a", " ", good), bgEntry(ekeys2, "a", "", emptyPK))},
		{"TwoTablesEmptyNamesFirstSyntaxSecond", bgRequest(bgEntry(ekeys, "a", " ", good), bgEntry(ekeys2, "a,", "", good))},
		{"TwoTablesSyntaxFirstEmptyNamesSecond", bgRequest(bgEntry(ekeys, "a,", "", good), bgEntry(ekeys2, "a", " ", good))},
		{"TwoTablesEmptyNamesFirstUnusedSecond", bgRequest(bgEntry(ekeys, "a", " ", good), bgEntry(ekeys2, "a", unused, good))},
		{"TwoTablesUnusedFirstEmptyNamesSecond", bgRequest(bgEntry(ekeys, "a", unused, good), bgEntry(ekeys2, "a", " ", good))},
		{"TwoTablesEmptyNamesFirstNoProjectionSecond", bgRequest(bgEntry(ekeys, "a", " ", good), bgEntry(ekeys2, "", unused, good))},
		{"TwoTablesNoProjectionFirstEmptyNamesSecond", bgRequest(bgEntry(ekeys, "", unused, good), bgEntry(ekeys2, "a", " ", good))},
		{"TwoTablesMissingFirstUnusedSecond", bgRequest(bgEntry(unknown, "a", "", good), bgEntry(ekeys, "a", unused, good))},
		{"TwoTablesUnusedFirstEmptyKeySecond", bgRequest(bgEntry(ekeys, "a", unused, good), bgEntry(ekeys2, "a", "", emptyPK))},
		{"TwoTablesEmptyKeyFirstUnusedSecond", bgRequest(bgEntry(ekeys, "a", "", emptyPK), bgEntry(ekeys2, "a", unused, good))},
		{"TwoTablesUnusedFirstWrongKeySecond", bgRequest(bgEntry(ekeys, "a", unused, good), bgEntry(ekeys2, "a", "", wrongPK))},
		{"TwoTablesWrongKeyFirstUnusedSecond", bgRequest(bgEntry(ekeys, "a", "", wrongPK), bgEntry(ekeys2, "a", unused, good))},
		{"TwoTablesUnusedFirstSyntaxSecond", bgRequest(bgEntry(ekeys, "a", unused, good), bgEntry(ekeys2, "a,", "", good))},
		{"TwoTablesSyntaxFirstUnusedSecond", bgRequest(bgEntry(ekeys, "a,", "", good), bgEntry(ekeys2, "a", unused, good))},
		{"TwoTablesUnusedFirstOverlapSecond", bgRequest(bgEntry(ekeys, "a", unused, good), bgEntry(ekeys2, "a, a", "", good))},
		{"TwoTablesOverlapFirstUnusedSecond", bgRequest(bgEntry(ekeys, "a, a", "", good), bgEntry(ekeys2, "a", unused, good))},
		{"TwoTablesSyntaxFirstEmptyKeySecond", bgRequest(bgEntry(ekeys, "a,", "", good), bgEntry(ekeys2, "a", "", emptyPK))},
		{"TwoTablesEmptyKeyFirstSyntaxSecond", bgRequest(bgEntry(ekeys, "a", "", emptyPK), bgEntry(ekeys2, "a,", "", good))},
		{"TwoTablesOverlapFirstWrongKeySecond", bgRequest(bgEntry(ekeys, "a, a", "", good), bgEntry(ekeys2, "a", "", wrongPK))},
		{"TwoTablesBadNameKeyFirstWrongKeySecond", bgRequest(bgEntry(ekeys, "a", `"u":"u"`, good), bgEntry(ekeys2, "a", "", wrongPK))},
		{"TwoTablesBadNameKeyFirstMissingAaaListedSecond", bgRequest(bgEntry(ekeys, "a", `"u":"u"`, good), bgEntry(unknown, "a", "", good))},
		{"TwoTablesUnusedFirstBadNameKeyZzzCheck", bgRequest(bgEntry(ekeys, "a", unused, good), bgEntry(last, "a", `"u":"u"`, good))},
		{"TwoTablesBadNameKeyFirstUnusedSecond", bgRequest(bgEntry(ekeys, "a", `"u":"u"`, good), bgEntry(ekeys2, "a", unused, good))},
		{"TwoTablesUnusedFirstBadNameKeySecond", bgRequest(bgEntry(ekeys, "a", unused, good), bgEntry(ekeys2, "a", `"u":"u"`, good))},
		{"TwoTablesBadNameKeyFirstSyntaxSecond", bgRequest(bgEntry(ekeys, "a", `"u":"u"`, good), bgEntry(ekeys2, "a,", "", good))},
		{"TwoTablesSyntaxFirstBadNameKeySecond", bgRequest(bgEntry(ekeys, "a,", "", good), bgEntry(ekeys2, "a", `"u":"u"`, good))},
		{"TwoTablesNamesNoProjectionSecondEmptyKeyFirst", bgRequest(bgEntry(ekeys, "a", "", emptyPK), bgEntry(ekeys2, "", unused, good))},
		{"TwoTablesNamesNoProjectionSecondMissingFirst", bgRequest(bgEntry(unknown, "a", "", good), bgEntry(ekeys, "", unused, good))},
		{"TwoTablesNamesNoProjectionFirstEmptyKeySecond", bgRequest(bgEntry(ekeys, "", unused, good), bgEntry(ekeys2, "a", "", emptyPK))},
		{"TwoTablesUnusedBoth", bgRequest(bgEntry(ekeys, "a", unused, good), bgEntry(ekeys2, "a", `"#v":"v"`, good))},
		{"TwoTablesUnusedFirstReservedSecond", bgRequest(bgEntry(ekeys, "a", unused, good), bgEntry(ekeys2, "name", "", good))},
		{"TwoTablesReservedFirstUnusedSecond", bgRequest(bgEntry(ekeys, "name", "", good), bgEntry(ekeys2, "a", unused, good))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runMaskedEnumOrder(t, ahead, tt.name, "", voRun(func(ctx context.Context, client *dynamodb.Client) string {
				bdCreateSecondTable(ctx, t, client)

				_, err := bgRawClient(t, client, tt.body).BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
					RequestItems: map[string]dynamodbtypes.KeysAndAttributes{ekeys: {Keys: []ekItem{{"pk": ekS("a")}}}},
				})

				return fuzzErrString(err)
			}))
		})
	}
}

// A name is used when it is a token of the projection, not when its text is part of another: with
// #a and #ab declared, "#ab" does not use #a (#446). GetItem, BatchGetItem and the items of a
// TransactGetItems agree.
func TestE2E_UnusedNameIsAToken(t *testing.T) {
	cases := []struct {
		projection string
		names      map[string]string
	}{
		{"#ab", map[string]string{"#a": "a", "#ab": "b"}},
		{"#a", map[string]string{"#a": "a", "#ab": "b"}},
		{"#a, #ab", map[string]string{"#a": "a", "#ab": "b"}},
		{"#a.#ab", map[string]string{"#a": "a", "#ab": "b", "#abc": "c"}},
		// one unused name: Local lists several in an order of its own (#341)
		{"#abc", map[string]string{"#ab": "b", "#abc": "c"}},
	}

	reads := map[string]func(ctx context.Context, t *testing.T, c *dynamodb.Client, projection string, names map[string]string) error{
		"GetItem": func(ctx context.Context, _ *testing.T, c *dynamodb.Client, projection string, names map[string]string) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{
				TableName: aws.String(emptyKeyTable), Key: ekItem{"pk": ekS("a"), "sk": ekS("1")},
				ProjectionExpression: &projection, ExpressionAttributeNames: names,
			})

			return err
		},
		"BatchGetItem": func(ctx context.Context, _ *testing.T, c *dynamodb.Client, projection string, names map[string]string) error {
			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				emptyKeyTable: {
					Keys:                 []ekItem{{"pk": ekS("a"), "sk": ekS("1")}},
					ProjectionExpression: &projection, ExpressionAttributeNames: names,
				},
			}})

			return err
		},
		"TransactGetItems": func(ctx context.Context, _ *testing.T, c *dynamodb.Client, projection string, names map[string]string) error {
			_, err := c.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{{
				Get: &dynamodbtypes.Get{
					TableName: aws.String(emptyKeyTable), Key: ekItem{"pk": ekS("a"), "sk": ekS("1")},
					ProjectionExpression: &projection, ExpressionAttributeNames: names,
				},
			}}})

			return err
		},
	}

	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			RunE2E(t, voRun(func(ctx context.Context, client *dynamodb.Client) string {
				var sb strings.Builder

				for _, tc := range cases {
					sb.WriteString(tc.projection + " => " + fuzzErrString(read(ctx, t, client, tc.projection, tc.names)) + "\n")
				}

				return sb.String()
			}))
		})
	}
}
