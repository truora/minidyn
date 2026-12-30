package server

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The order and the texts real DynamoDB answers for the request enums (#463), from the records of
// docs/verification/real-dynamodb-2026-12-10: R2OrderConsumedCapacityFOO, CapInvalidModeOrder,
// CapInvalidMode, R2OrderRVOCCF, TxnReturnValuesOrder, TxnTokenReplayInvalidCapacity and
// R4RequestEnumOrder.

const (
	eoPrefix = "1 validation error detected: "
	eoCap    = "Value 'FOO' at 'returnConsumedCapacity' failed to satisfy constraint: " +
		"Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"
	eoOCCF = "Value 'BOGUS' at 'returnValuesOnConditionCheckFailure' failed to satisfy constraint: " +
		"Member must satisfy enum value set: [ALL_OLD, NONE]"
	eoRV        = "Failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, UPDATED_OLD, ALL_NEW, UPDATED_NEW, NONE]"
	eoNullName  = "Value null at 'tableName' failed to satisfy constraint: Member must not be null"
	eoShortName = "Value 'ab' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"
	eoLimit     = "Limit must be greater than or equal to 1"
)

func eoBoth(first, second string) string {
	return "2 validation errors detected: " + first + "; " + second
}

type eoCase struct {
	name string
	call func(f dfFront) error
	want string
}

func eoKey() map[string]ddbtypes.AttributeValue {
	return map[string]ddbtypes.AttributeValue{"id": avS("001")}
}

func eoPut(set func(*dynamodb.PutItemInput)) func(dfFront) error {
	return func(f dfFront) error {
		in := &dynamodb.PutItemInput{TableName: aws.String("plain"), Item: eoKey()}
		set(in)
		_, err := f.PutItem(bg, in)

		return err
	}
}

func eoUpdate(set func(*dynamodb.UpdateItemInput)) func(dfFront) error {
	return func(f dfFront) error {
		in := &dynamodb.UpdateItemInput{TableName: aws.String("plain"), Key: eoKey()}
		set(in)
		_, err := f.UpdateItem(bg, in)

		return err
	}
}

func eoDelete(set func(*dynamodb.DeleteItemInput)) func(dfFront) error {
	return func(f dfFront) error {
		in := &dynamodb.DeleteItemInput{TableName: aws.String("plain"), Key: eoKey()}
		set(in)
		_, err := f.DeleteItem(bg, in)

		return err
	}
}

func eoSingleCases() []eoCase {
	const (
		foo   = ddbtypes.ReturnConsumedCapacity("FOO")
		bogus = ddbtypes.ReturnValuesOnConditionCheckFailure("BOGUS")
		badRV = ddbtypes.ReturnValue("BOGUS")
	)

	fails := aws.String("attribute_not_exists(id)")

	return []eoCase{
		{"put condition fails", eoPut(func(in *dynamodb.PutItemInput) { in.ReturnConsumedCapacity, in.ConditionExpression = foo, fails }), eoPrefix + eoCap},
		{"put condition syntax", eoPut(func(in *dynamodb.PutItemInput) {
			in.ReturnConsumedCapacity, in.ConditionExpression = foo, aws.String("(")
		}), eoPrefix + eoCap},
		{"put missing table", eoPut(func(in *dynamodb.PutItemInput) { in.ReturnConsumedCapacity, in.TableName = foo, aws.String("nope") }), eoPrefix + eoCap},
		{"put RVOCCF", eoPut(func(in *dynamodb.PutItemInput) {
			in.ReturnConsumedCapacity, in.ReturnValuesOnConditionCheckFailure = foo, bogus
		}), eoBoth(eoCap, eoOCCF)},
		{"put ReturnValues", eoPut(func(in *dynamodb.PutItemInput) { in.ReturnConsumedCapacity, in.ReturnValues = foo, badRV }), eoBoth(eoCap, eoRV)},
		{"put null table name", eoPut(func(in *dynamodb.PutItemInput) { in.ReturnConsumedCapacity, in.TableName = foo, nil }), eoBoth(eoCap, eoNullName)},
		{"put short table name", eoPut(func(in *dynamodb.PutItemInput) { in.ReturnConsumedCapacity, in.TableName = foo, aws.String("ab") }), eoBoth(eoShortName, eoCap)},
		{"put RVOCCF before the syntax", eoPut(func(in *dynamodb.PutItemInput) {
			in.ReturnValuesOnConditionCheckFailure, in.ConditionExpression = bogus, aws.String("(")
		}), eoPrefix + eoOCCF},

		{"delete condition fails", eoDelete(func(in *dynamodb.DeleteItemInput) { in.ReturnConsumedCapacity, in.ConditionExpression = foo, fails }), eoPrefix + eoCap},
		{"delete RVOCCF", eoDelete(func(in *dynamodb.DeleteItemInput) {
			in.ReturnConsumedCapacity, in.ReturnValuesOnConditionCheckFailure = foo, bogus
		}), eoBoth(eoCap, eoOCCF)},
		{"delete ReturnValues", eoDelete(func(in *dynamodb.DeleteItemInput) { in.ReturnConsumedCapacity, in.ReturnValues = foo, badRV }), eoBoth(eoCap, eoRV)},
		{"delete RVOCCF before the syntax", eoDelete(func(in *dynamodb.DeleteItemInput) {
			in.ReturnValuesOnConditionCheckFailure, in.ConditionExpression = bogus, aws.String("(")
		}), eoPrefix + eoOCCF},

		{"update capacity", eoUpdate(func(in *dynamodb.UpdateItemInput) { in.ReturnConsumedCapacity = foo }), eoCap},
		{"update condition fails", eoUpdate(func(in *dynamodb.UpdateItemInput) { in.ReturnConsumedCapacity, in.ConditionExpression = foo, fails }), eoCap},
		{"update syntax", eoUpdate(func(in *dynamodb.UpdateItemInput) {
			in.ReturnConsumedCapacity, in.UpdateExpression = foo, aws.String("SET = :v")
		}), eoCap},
		{"update RVOCCF alone", eoUpdate(func(in *dynamodb.UpdateItemInput) {
			in.ReturnConsumedCapacity, in.ReturnValuesOnConditionCheckFailure = foo, bogus
		}), eoOCCF},
		{"update RVOCCF before the syntax", eoUpdate(func(in *dynamodb.UpdateItemInput) {
			in.ReturnValuesOnConditionCheckFailure, in.UpdateExpression = bogus, aws.String("SET = :v")
		}), eoOCCF},
		{"update ReturnValues alone", eoUpdate(func(in *dynamodb.UpdateItemInput) { in.ReturnConsumedCapacity, in.ReturnValues = foo, badRV }), "Return values set to invalid value"},

		{"get missing table", func(f dfFront) error {
			_, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: aws.String("nope"), Key: eoKey(), ReturnConsumedCapacity: foo})

			return err
		}, eoPrefix + eoCap},
		{"get null table name", func(f dfFront) error {
			_, err := f.GetItem(bg, &dynamodb.GetItemInput{Key: eoKey(), ReturnConsumedCapacity: foo})

			return err
		}, eoBoth(eoNullName, eoCap)},
		{"get short table name", func(f dfFront) error {
			_, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: aws.String("ab"), Key: eoKey(), ReturnConsumedCapacity: foo})

			return err
		}, eoBoth(eoShortName, eoCap)},
	}
}

func eoScan(set func(*dynamodb.ScanInput)) func(dfFront) error {
	return func(f dfFront) error {
		in := &dynamodb.ScanInput{TableName: aws.String("plain"), ReturnConsumedCapacity: "FOO"}
		set(in)
		_, err := f.Scan(bg, in)

		return err
	}
}

func eoQuery(set func(*dynamodb.QueryInput)) func(dfFront) error {
	return func(f dfFront) error {
		in := &dynamodb.QueryInput{
			TableName: aws.String("plain"), ReturnConsumedCapacity: "FOO", KeyConditionExpression: aws.String("id = :id"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":id": avS("001")},
		}
		set(in)
		_, err := f.Query(bg, in)

		return err
	}
}

func eoSearchCases() []eoCase {
	return []eoCase{
		{"query select", eoQuery(func(in *dynamodb.QueryInput) { in.Select = "BOGUS" }), eoPrefix + eoCap},
		{"scan select", eoScan(func(in *dynamodb.ScanInput) { in.Select = "BOGUS" }), eoPrefix + eoCap},
		{"scan missing table", eoScan(func(in *dynamodb.ScanInput) { in.TableName = aws.String("nope") }), eoPrefix + eoCap},
		{"scan filter syntax", eoScan(func(in *dynamodb.ScanInput) { in.FilterExpression = aws.String("(") }), eoPrefix + eoCap},
		{"scan null table name", eoScan(func(in *dynamodb.ScanInput) { in.TableName = nil }), eoBoth(eoCap, eoNullName)},
		{"scan short table name", eoScan(func(in *dynamodb.ScanInput) { in.TableName = aws.String("ab") }), eoBoth(eoShortName, eoCap)},
		{"query limit", eoQuery(func(in *dynamodb.QueryInput) { in.Limit = aws.Int32(0) }), eoLimit},
		{"scan limit", eoScan(func(in *dynamodb.ScanInput) { in.Limit = aws.Int32(0) }), eoLimit},
	}
}

func eoTransactPut(id string, rv ddbtypes.ReturnValuesOnConditionCheckFailure, condition *string) ddbtypes.TransactWriteItem {
	return ddbtypes.TransactWriteItem{Put: &ddbtypes.Put{
		TableName: aws.String("plain"), Item: map[string]ddbtypes.AttributeValue{"id": avS(id)},
		ConditionExpression: condition, ReturnValuesOnConditionCheckFailure: rv,
	}}
}

func eoTransact(mode ddbtypes.ReturnConsumedCapacity, items ...ddbtypes.TransactWriteItem) func(dfFront) error {
	return func(f dfFront) error {
		_, err := f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: items, ReturnConsumedCapacity: mode})

		return err
	}
}

func eoBatchAndTransactCases() []eoCase {
	const syntax = "Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"(\""

	occfAt := func(n string) string {
		return eoPrefix + "Value 'BOGUS' at 'transactItems." + n + ".member.put.returnValuesOnConditionCheckFailure' " +
			"failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]"
	}

	batch := func(requests map[string][]ddbtypes.WriteRequest) func(dfFront) error {
		return func(f dfFront) error {
			_, err := f.BatchWriteItem(bg, &dynamodb.BatchWriteItemInput{RequestItems: requests, ReturnConsumedCapacity: "FOO"})

			return err
		}
	}
	del := ddbtypes.WriteRequest{DeleteRequest: &ddbtypes.DeleteRequest{Key: eoKey()}}

	return []eoCase{
		{"batch missing table", batch(map[string][]ddbtypes.WriteRequest{"nope": {del}}), eoPrefix + eoCap},
		{"batch duplicate", batch(map[string][]ddbtypes.WriteRequest{"plain": {del, del}}), eoPrefix + eoCap},
		{"batch empty list", batch(map[string][]ddbtypes.WriteRequest{"plain": {}}), "The batch write request list for a table cannot be null or empty: plain"},
		{"batch get missing table", func(f dfFront) error {
			_, err := f.BatchGetItem(bg, &dynamodb.BatchGetItemInput{
				ReturnConsumedCapacity: "FOO",
				RequestItems:           map[string]ddbtypes.KeysAndAttributes{"nope": {Keys: []map[string]ddbtypes.AttributeValue{eoKey()}}},
			})

			return err
		}, eoPrefix + eoCap},
		{"batch get legacy parameter with an expression", func(f dfFront) error {
			_, err := f.BatchGetItem(bg, &dynamodb.BatchGetItemInput{
				ReturnConsumedCapacity: "FOO",
				RequestItems: map[string]ddbtypes.KeysAndAttributes{"plain": {
					Keys: []map[string]ddbtypes.AttributeValue{eoKey()}, AttributesToGet: []string{"id"}, ProjectionExpression: aws.String("id"),
				}},
			})

			return err
		}, eoPrefix + eoCap},
		{"transact get missing table", func(f dfFront) error {
			_, err := f.TransactGetItems(bg, &dynamodb.TransactGetItemsInput{
				ReturnConsumedCapacity: "FOO",
				TransactItems:          []ddbtypes.TransactGetItem{{Get: &ddbtypes.Get{TableName: aws.String("nope"), Key: eoKey()}}},
			})

			return err
		}, eoPrefix + eoCap},
		{"transact syntax", eoTransact("FOO", eoTransactPut("1", "", aws.String("("))), eoPrefix + eoCap},
		{"transact RVOCCF", eoTransact("FOO", eoTransactPut("1", "BOGUS", nil)), eoPrefix + eoCap},
		{"transact duplicate", eoTransact("FOO", eoTransactPut("1", "", nil), eoTransactPut("1", "", nil)), eoPrefix + eoCap},
		{"transact BOGUS then syntax", eoTransact("", eoTransactPut("1", "BOGUS", nil), eoTransactPut("2", "", aws.String("("))), occfAt("1")},
		{"transact BOGUS and syntax in one item", eoTransact("", eoTransactPut("1", "BOGUS", aws.String("("))), occfAt("1")},
		{"transact syntax then BOGUS", eoTransact("", eoTransactPut("1", "", aws.String("(")), eoTransactPut("2", "BOGUS", nil)), syntax},
	}
}

// The combinations of R4RequestEnumOrder.
func eoCombinedCases() []eoCase { //nolint:gocognit // one table of independent cases
	const (
		foo     = ddbtypes.ReturnConsumedCapacity("FOO")
		bogus   = ddbtypes.ReturnValuesOnConditionCheckFailure("BOGUS")
		badRV   = ddbtypes.ReturnValue("BOGUS")
		namedRV = "Value 'BOGUS' at 'returnValues' failed to satisfy constraint: " +
			"Member must satisfy enum value set: [ALL_NEW, UPDATED_OLD, ALL_OLD, NONE, UPDATED_NEW]"
		badName = "Invalid table/index name.  Table/index names must be between 3 and 255 characters long, " +
			"and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'"
		alone = "Return values set to invalid value"
	)

	all := func(parts ...string) string {
		return fmt.Sprintf("%d validation errors detected: %s", len(parts), strings.Join(parts, "; "))
	}

	var cases []eoCase

	// PutItem and DeleteItem answer alike.
	for _, c := range []struct {
		name         string
		table        *string
		rcc, rv, occ bool
		want         string
	}{
		{"RV and RVOCCF", aws.String("plain"), false, true, true, all(eoRV, eoOCCF)},
		{"three enums", aws.String("plain"), true, true, true, all(eoCap, eoRV, eoOCCF)},
		{"null table name, capacity", nil, true, false, false, all(eoCap, eoNullName)},
		{"null table name, RV", nil, false, true, false, all(namedRV, eoNullName)},
		{"null table name, RVOCCF", nil, false, false, true, all(eoOCCF, eoNullName)},
		{"null table name, three enums", nil, true, true, true, all(eoCap, namedRV, eoOCCF, eoNullName)},
		{"short table name, RV", aws.String("ab"), false, true, false, all(eoShortName, eoRV)},
		{"short table name, RVOCCF", aws.String("ab"), false, false, true, all(eoShortName, eoOCCF)},
		{"short table name, three enums", aws.String("ab"), true, true, true, all(eoShortName, eoCap, eoRV, eoOCCF)},
		{"empty table name", aws.String(""), true, true, true, badName},
	} {
		cases = append(cases,
			eoCase{"put " + c.name, eoPut(func(in *dynamodb.PutItemInput) {
				in.TableName = c.table
				if c.rcc {
					in.ReturnConsumedCapacity = foo
				}
				if c.rv {
					in.ReturnValues = badRV
				}
				if c.occ {
					in.ReturnValuesOnConditionCheckFailure = bogus
				}
			}), c.want},
			eoCase{"delete " + c.name, eoDelete(func(in *dynamodb.DeleteItemInput) {
				in.TableName = c.table
				if c.rcc {
					in.ReturnConsumedCapacity = foo
				}
				if c.rv {
					in.ReturnValues = badRV
				}
				if c.occ {
					in.ReturnValuesOnConditionCheckFailure = bogus
				}
			}), c.want})
	}

	for _, c := range []struct {
		name         string
		table        *string
		rcc, rv, occ bool
		want         string
	}{
		{"RV and RVOCCF", aws.String("plain"), false, true, true, alone},
		{"three enums", aws.String("plain"), true, true, true, alone},
		{"null table name, capacity", nil, true, false, false, all(eoCap, eoNullName)},
		{"null table name, RV", nil, false, true, false, all(eoNullName, namedRV)},
		{"null table name, RVOCCF", nil, false, false, true, all(eoNullName, eoOCCF)},
		{"null table name, three enums", nil, true, true, true, all(eoCap, eoNullName, namedRV)},
		{"short table name, three enums", aws.String("ab"), true, true, true, badName},
		{"empty table name", aws.String(""), true, false, false, badName},
	} {
		cases = append(cases, eoCase{"update " + c.name, eoUpdate(func(in *dynamodb.UpdateItemInput) {
			in.TableName = c.table
			if c.rcc {
				in.ReturnConsumedCapacity = foo
			}
			if c.rv {
				in.ReturnValues = badRV
			}
			if c.occ {
				in.ReturnValuesOnConditionCheckFailure = bogus
			}
		}), c.want})
	}

	getEmpty := func(f dfFront) error {
		_, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: aws.String(""), Key: eoKey(), ReturnConsumedCapacity: foo})

		return err
	}

	tooBig := func(id string) ddbtypes.TransactWriteItem {
		item := eoTransactPut(id, "", nil)
		item.Put.Item["d"] = avS(strings.Repeat("x", 410*1024))

		return item
	}
	with := func(rv ddbtypes.ReturnValuesOnConditionCheckFailure, name string, v ddbtypes.AttributeValue) ddbtypes.TransactWriteItem {
		item := eoTransactPut("9", rv, nil)
		item.Put.Item[name] = v

		return item
	}
	badNumber := &ddbtypes.AttributeValueMemberN{Value: "abc"}
	occfAt := func(n string) string {
		return eoPrefix + "Value 'BOGUS' at 'transactItems." + n + ".member.put.returnValuesOnConditionCheckFailure' " +
			"failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]"
	}

	return append(cases,
		eoCase{"get empty table name", getEmpty, badName},
		eoCase{"scan empty table name", eoScan(func(in *dynamodb.ScanInput) { in.TableName = aws.String("") }), badName},
		eoCase{"query empty table name", eoQuery(func(in *dynamodb.QueryInput) { in.TableName = aws.String("") }), badName},
		eoCase{"query short table name", eoQuery(func(in *dynamodb.QueryInput) { in.TableName = aws.String("ab") }), eoBoth(eoShortName, eoCap)},
		eoCase{"query null table name", eoQuery(func(in *dynamodb.QueryInput) { in.TableName = nil }), eoBoth(eoCap, eoNullName)},

		eoCase{"scan segment over the total", eoScan(func(in *dynamodb.ScanInput) {
			in.Segment, in.TotalSegments = aws.Int32(2), aws.Int32(2)
		}), eoPrefix + eoCap},
		eoCase{"scan segment without a total", eoScan(func(in *dynamodb.ScanInput) { in.Segment = aws.Int32(0) }), eoPrefix + eoCap},
		// Not recorded (#530): what follows from the two above and the one below.
		eoCase{"scan total without a segment", eoScan(func(in *dynamodb.ScanInput) { in.TotalSegments = aws.Int32(2) }), eoPrefix + eoCap},
		eoCase{"scan negative segment without a total", eoScan(func(in *dynamodb.ScanInput) { in.Segment = aws.Int32(-1) }), eoPrefix + eoCap},
		eoCase{"scan segment and total over the limit", eoScan(func(in *dynamodb.ScanInput) {
			in.Segment, in.TotalSegments = aws.Int32(2000000), aws.Int32(2000000)
		}), eoPrefix + "Value '2000000' at 'totalSegments' failed to satisfy constraint: Member must have value less than or equal to 1000000"},
		eoCase{"scan total of 0", eoScan(func(in *dynamodb.ScanInput) {
			in.Segment, in.TotalSegments = aws.Int32(0), aws.Int32(0)
		}), eoPrefix + "Value '0' at 'segment' failed to satisfy constraint: Member must have value less than or equal to -1"},

		eoCase{"transact number and BOGUS in one item", eoTransact("", with("BOGUS", "n", badNumber)), "The parameter cannot be converted to a numeric value: abc"},
		eoCase{"transact number then BOGUS", eoTransact("", with("", "n", badNumber), eoTransactPut("2", "BOGUS", nil)), "The parameter cannot be converted to a numeric value: abc"},
		eoCase{"transact BOGUS then number", eoTransact("", eoTransactPut("1", "BOGUS", nil), with("", "n", badNumber)), occfAt("1")},
		eoCase{"transact empty name and BOGUS in one item", eoTransact("", with("BOGUS", "", avS("x"))), "Empty attribute name"},
		eoCase{"transact empty name then BOGUS", eoTransact("", with("", "", avS("x")), eoTransactPut("2", "BOGUS", nil)), "Empty attribute name"},
		eoCase{"transact too big then BOGUS", eoTransact("", tooBig("1"), eoTransactPut("2", "BOGUS", nil)), occfAt("2")},
		eoCase{"transact too big, then two BOGUS", eoTransact("", tooBig("1"), eoTransactPut("2", "BOGUS", nil), eoTransactPut("3", "BOGUS", nil)), occfAt("2")},
		eoCase{"transact too big alone", eoTransact("", tooBig("1"), eoTransactPut("2", "", nil)), "Item size has exceeded the maximum allowed size"},
		eoCase{"transact BOGUS before the token", func(f dfFront) error {
			in := &dynamodb.TransactWriteItemsInput{
				ClientRequestToken: aws.String("eo-token"), TransactItems: []ddbtypes.TransactWriteItem{eoTransactPut("t1", "", nil)},
			}
			if _, err := f.TransactWriteItems(bg, in); err != nil {
				return err
			}

			in.TransactItems = []ddbtypes.TransactWriteItem{eoTransactPut("t2", "BOGUS", nil)}
			_, err := f.TransactWriteItems(bg, in)

			return err
		}, occfAt("1")},
	)
}

func TestBothFrontEndsCheckTheRequestEnumsInTheOrderOfDynamoDB(t *testing.T) {
	cases := append(append(eoSingleCases(), eoSearchCases()...), eoBatchAndTransactCases()...)
	cases = append(cases, eoCombinedCases()...)

	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			seedCapacityTables(t, f)

			for _, tc := range cases {
				// Like the SDK, the aws-v2 client refuses a missing TableName before any check.
				if name == "aws-v2" && strings.Contains(tc.name, "null table name") {
					continue
				}

				t.Run(tc.name, func(t *testing.T) {
					requireAPIErrorStarting(t, tc.call(f), "ValidationException", tc.want)
				})
			}
		})
	}
}

// An emulated failure keeps its place ahead of the enums (D13).
func TestBothFrontEndsAnswerAnEmulatedFailureBeforeTheRequestEnums(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			seedCapacityTables(t, f)
			f.failure(true)

			for _, call := range []func(dfFront) error{
				eoPut(func(in *dynamodb.PutItemInput) {
					in.ReturnConsumedCapacity, in.ReturnValuesOnConditionCheckFailure = "FOO", "BOGUS"
				}),
				eoUpdate(func(in *dynamodb.UpdateItemInput) { in.ReturnValues = "BOGUS" }),
				eoScan(func(*dynamodb.ScanInput) {}),
				eoTransact("FOO", eoTransactPut("1", "BOGUS", nil)),
			} {
				require.ErrorContains(t, call(f), "InternalServerError")
			}
		})
	}
}

// Only raw JSON can send an enum as "", which DynamoDB rejects and which is not leaving it out.
func TestTheHandlerRejectsAnEnumSentEmpty(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	answerOverHTTP(t, ts.URL, "CreateTable", `{"TableName":"plain","KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],
		"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST"}`)

	const (
		key      = `{"id":{"S":"001"}}`
		capEmpty = "Value '' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"
		occf     = "Value '' at 'returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]"
		txOCCF   = "Value '' at 'transactItems.2.member.delete.returnValuesOnConditionCheckFailure' failed to satisfy constraint: " +
			"Member must satisfy enum value set: [ALL_OLD, NONE]"
	)

	mode := `,"ReturnConsumedCapacity":""}`
	rejected := func(target, request, want string) {
		t.Helper()
		failedOverHTTP(t, ts.URL, target, request, "ValidationException", want)
	}

	rejected("GetItem", `{"TableName":"plain","Key":`+key+mode, eoPrefix+capEmpty)
	rejected("PutItem", `{"TableName":"plain","Item":`+key+mode, eoPrefix+capEmpty)
	rejected("DeleteItem", `{"TableName":"plain","Key":`+key+mode, eoPrefix+capEmpty)
	rejected("UpdateItem", `{"TableName":"plain","Key":`+key+mode, capEmpty)
	rejected("Query", `{"TableName":"plain"`+mode, eoPrefix+capEmpty)
	rejected("Scan", `{"TableName":"plain"`+mode, eoPrefix+capEmpty)
	rejected("BatchGetItem", `{"RequestItems":{"plain":{"Keys":[`+key+`]}}`+mode, eoPrefix+capEmpty)
	// the lengths of the lists answer first, but never a key of another list
	rejected("BatchGetItem", `{"RequestItems":{"aaa":{"Keys":[`+key+`,`+key+`]},"plain":{"Keys":[]}}`+mode,
		"plain has empty list")
	rejected("BatchWriteItem", `{"RequestItems":{"plain":[{"PutRequest":{"Item":`+key+`}}]}`+mode, eoPrefix+capEmpty)
	rejected("TransactGetItems", `{"TransactItems":[{"Get":{"TableName":"plain","Key":`+key+`}}]`+mode, eoPrefix+capEmpty)
	rejected("TransactWriteItems", `{"TransactItems":[{"Put":{"TableName":"plain","Item":`+key+`}}]`+mode, eoPrefix+capEmpty)

	rejected("PutItem", `{"TableName":"plain","Item":`+key+`,"ReturnValuesOnConditionCheckFailure" : ""}`, eoPrefix+occf)
	rejected("DeleteItem", `{"TableName":"plain","Key":`+key+`,"ReturnValuesOnConditionCheckFailure":""}`, eoPrefix+occf)
	rejected("UpdateItem", `{"TableName":"plain","Key":`+key+`,"ReturnValuesOnConditionCheckFailure":""}`, occf)
	rejected("TransactWriteItems", `{"TransactItems":[{"Put":{"TableName":"plain","Item":{"id":{"S":"a"}}}},
		{"Delete":{"TableName":"plain","Key":`+key+`,"ReturnValuesOnConditionCheckFailure":""}}]}`, txOCCF)

	rejected("PutItem", `{"TableName":"plain","Item":`+key+`,"ReturnValuesOnConditionCheckFailure":"",
		"ReturnConsumedCapacity":
		""}`, "2 validation errors detected: "+capEmpty+"; "+occf)

	// A name placeholder that ends like one of the two is an error of the names.
	failedOverHTTP(t, ts.URL, "PutItem", `{"TableName":"plain","Item":`+key+`,"ConditionExpression":"attribute_exists(id)",
		"ExpressionAttributeNames":{"#ReturnConsumedCapacity":""}}`, "ValidationException", "ExpressionAttributeNames")

	// Left out or null is not "", and an empty string elsewhere is a value.
	answerOverHTTP(t, ts.URL, "PutItem", `{"TableName":"plain","Item":{"id":{"S":"001"},"s":{"S":""}},
		"ReturnConsumedCapacity":null,"ReturnValuesOnConditionCheckFailure":null}`)
	answerOverHTTP(t, ts.URL, "TransactWriteItems", `{"TransactItems":[{"Put":{"TableName":"plain","Item":{"id":{"S":"b"},"s":{"S":""}}}}]}`)
}
