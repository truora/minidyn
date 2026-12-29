package e2e

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// TestE2E_TransactWriteItemsShape pins the structural checks of TransactWriteItems (#291), and
// their order against the table lookup, the duplicate targets, the key checks and the numbers.
// DynamoDB Local rejects an empty list ("Value [] at 'transactItems' ..."), a missing one
// ("Value null ..."), more than 100 items, an item with no operation and an item with several,
// all as a ValidationException and before it reads any table or applies any item. It checks
// the count first; then the items in request order, each one's operation count before its
// numbers, so an invalid number in an earlier item comes before the shape of a later one.
//
// Not pinned, because they are not shape checks: Local ignores a bad ReturnConsumedCapacity on
// this operation, which minidyn rejects (see e2e/README.md), and the emulated failures are
// minidyn-only.
func TestE2E_TransactWriteItemsShape(t *testing.T) {
	put := func(id string) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
			TableName: aws.String(parityPokemonTable),
			Item:      map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: id}},
		}}
	}
	del := func(id string) *dynamodbtypes.Delete {
		return &dynamodbtypes.Delete{
			TableName: aws.String(parityPokemonTable),
			Key:       map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: id}},
		}
	}
	many := func(n int) []dynamodbtypes.TransactWriteItem {
		items := make([]dynamodbtypes.TransactWriteItem, n)
		for i := range items {
			items[i] = put(strconv.Itoa(i))
		}

		return items
	}
	both := func(id string) dynamodbtypes.TransactWriteItem {
		item := put(id)
		item.Delete = del(id)

		return item
	}
	badNumber := put("n")
	badNumber.Put.Item["n"] = &dynamodbtypes.AttributeValueMemberN{Value: "abc"}
	noKey := dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
		TableName: aws.String(parityPokemonTable), Item: map[string]dynamodbtypes.AttributeValue{},
	}}
	missingTable := put("m")
	missingTable.Put.TableName = aws.String("missing-table")
	check := dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
		TableName:           aws.String(parityPokemonTable),
		Key:                 map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "1"}},
		ConditionExpression: aws.String("attribute_exists(id)"),
	}}
	putAndCheck := put("1")
	putAndCheck.ConditionCheck = check.ConditionCheck
	badNumberAndDelete := badNumber
	badNumberAndDelete.Delete = del("n")
	longToken := aws.String(strings.Repeat("x", 40))
	empty := dynamodbtypes.TransactWriteItem{}

	tests := []struct {
		name  string
		input *dynamodb.TransactWriteItemsInput
		opts  []func(*dynamodb.Options)
	}{
		{"EmptyList", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{}}, nil},
		{"MissingList", &dynamodb.TransactWriteItemsInput{}, []func(*dynamodb.Options){skipClientValidation}},
		{"HundredItems", &dynamodb.TransactWriteItemsInput{TransactItems: many(100)}, nil},
		{"HundredAndOneItems", &dynamodb.TransactWriteItemsInput{TransactItems: many(101)}, nil},
		{"HundredAndOneBeatsMissingTable", &dynamodb.TransactWriteItemsInput{TransactItems: append(many(100), missingTable)}, nil},
		{"HundredAndOneBeatsNoOperation", &dynamodb.TransactWriteItemsInput{TransactItems: append(many(100), empty)}, nil},
		{"EmptyListBeatsLongToken", &dynamodb.TransactWriteItemsInput{
			ClientRequestToken: longToken, TransactItems: []dynamodbtypes.TransactWriteItem{},
		}, nil},
		{"HundredAndOneBeatsLongToken", &dynamodb.TransactWriteItemsInput{ClientRequestToken: longToken, TransactItems: many(101)}, nil},
		{"NoOperation", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{empty}}, nil},
		{"ValidThenNoOperation", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{put("1"), empty}}, nil},
		{"NoOperationThenValid", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{empty, put("1")}}, nil},
		{"PutAndDelete", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{both("1")}}, nil},
		{"PutAndConditionCheck", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{putAndCheck}}, nil},
		{"TwoOperationsThenNoOperation", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{both("1"), empty}}, nil},
		{"NoOperationThenTwoOperations", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{empty, both("1")}}, nil},
		{"NoOperationBeatsMissingTable", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{missingTable, empty}}, nil},
		{"TwoOperationsBeatsMissingTable", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{missingTable, both("1")}}, nil},
		{"NoOperationBeatsDuplicate", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{put("1"), put("1"), empty}}, nil},
		{"NoOperationBeatsInvalidKey", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{noKey, empty}}, nil},
		{"NumberThenNoOperation", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{badNumber, empty}}, nil},
		{"NoOperationThenNumber", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{empty, badNumber}}, nil},
		{"NumberThenTwoOperations", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{badNumber, both("1")}}, nil},
		{"TwoOperationsBeatsOwnNumber", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{badNumberAndDelete}}, nil},
		{"TwoOperationsThenNumber", &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{both("1"), badNumber}}, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			run := func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				ctx := context.Background()

				parityCreatePokemonTable(ctx, t, client)

				_, err := client.TransactWriteItems(ctx, tt.input, tt.opts...)

				// A rejected request applies nothing.
				scan, scanErr := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable)})
				require.NoError(t, scanErr)

				return map[string]any{"error": fuzzErrString(err), "items": scan.Count}
			}
			// only a null entry and a bad number have real DynamoDB's text on minidyn (#472)
			if strings.Contains(tt.name, "NullEntry") || strings.Contains(tt.name, "Number") {
				run = recordedTexts(run)
			}

			RunE2E(t, run)
		})
	}
}
