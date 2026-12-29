package e2e

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A TransactWriteItems judges every item and answers the reason of each one that fails: a
// TransactionCanceledException with one reason per item, ValidationError with its message for a
// failing one and None for the others (#181). Some errors are not the reason of an item but an
// error of the whole request, and win over the reasons wherever they are: a ValidationException
// (the shape of a key, an empty key value, an invalid expression, an item over the size limit, the
// same item twice) or ResourceNotFoundException. The same item twice is found when the second
// operation is judged, after its own failure: an item that fails never takes its target.
//
// A TransactGetItems has no reasons: a key with the wrong type, with the wrong number of
// attributes or without a key attribute cancels the transaction with the text of the problem as the
// message, in item order.
//
// txCase is one request of a case table; txRun answers each one as a line of text: the exception
// and, for a cancelled transaction, the code and message of every reason.
type txCase struct {
	name  string
	write []dynamodbtypes.TransactWriteItem
	get   []dynamodbtypes.TransactGetItem
}

func txRun(t *testing.T, client *dynamodb.Client, cases []txCase) []string {
	t.Helper()

	ctx := context.Background()
	out := make([]string, 0, len(cases))

	for _, c := range cases {
		var err error

		if c.get != nil {
			_, err = client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: c.get})
		} else {
			_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: c.write})
		}

		out = append(out, c.name+" => "+cancellationString(err))
	}

	if testing.Verbose() {
		for _, l := range out {
			t.Log(l)
		}
	}

	return out
}

// The keys of the ekeys table are strings: a number is a key of the wrong type, and a
// key 2049 bytes long is over the limit.
func TestE2E_TransactCancellationReasons_StringKeys(t *testing.T) {
	RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		ctx := context.Background()
		ekCreateTables(ctx, t, client)

		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(emptyKeyTable), Item: ekItem{
			"pk": ekS("a"), "sk": ekS("1"), "big": ksS(408000), "s": ekS("str"),
		}})
		require.NoError(t, err)

		tbl := aws.String(emptyKeyTable)
		num := voN("1")
		good := ekItem{"pk": ekS("a"), "sk": ekS("1")}
		bad1 := ekItem{"pk": num, "sk": ekS("1")}
		bad2 := ekItem{"pk": ekS("a"), "sk": num}
		missing := ekItem{"pk": ekS("a"), "sk": ekS("404")}
		other := ekItem{"pk": ekS("a"), "sk": ekS("2")}

		put := func(item ekItem, cond string) dynamodbtypes.TransactWriteItem {
			p := &dynamodbtypes.Put{TableName: tbl, Item: item}
			if cond != "" {
				p.ConditionExpression = aws.String(cond)
			}

			return dynamodbtypes.TransactWriteItem{Put: p}
		}
		del := func(key ekItem, cond string) dynamodbtypes.TransactWriteItem {
			d := &dynamodbtypes.Delete{TableName: tbl, Key: key}
			if cond != "" {
				d.ConditionExpression = aws.String(cond)
			}

			return dynamodbtypes.TransactWriteItem{Delete: d}
		}
		upd := func(key ekItem, expr string, vals ekItem) dynamodbtypes.TransactWriteItem {
			u := &dynamodbtypes.Update{TableName: tbl, Key: key, UpdateExpression: aws.String(expr)}
			if vals != nil {
				u.ExpressionAttributeValues = vals
			}

			return dynamodbtypes.TransactWriteItem{Update: u}
		}
		check := func(key ekItem, cond string) dynamodbtypes.TransactWriteItem {
			return dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName: tbl, Key: key, ConditionExpression: aws.String(cond),
			}}
		}
		upd2 := func(key ekItem, cond string) dynamodbtypes.TransactWriteItem {
			it := upd(key, "SET x = :v", ekItem{":v": ekS("x")})
			it.Update.ConditionExpression = aws.String(cond)

			return it
		}
		w := func(name string, items ...dynamodbtypes.TransactWriteItem) txCase {
			return txCase{name: name, write: items}
		}
		v := ekItem{":v": ekS("x")}
		grow := upd(good, "SET g2 = :v", ekItem{":v": ksS(3000)})
		ccf := check(good, "attribute_not_exists(pk)")
		ok := check(good, "attribute_exists(pk)")

		return txRun(t, client, []txCase{
			// the same bad key in two members
			w("sameWrongKey/checkCheck", check(bad1, "attribute_exists(pk)"), check(bad1, "attribute_exists(pk)")),
			w("sameWrongKey/putPut", put(bad1, ""), put(bad1, "")),
			w("sameWrongKey/deleteDelete", del(bad1, ""), del(bad1, "")),
			w("sameWrongKey/updateUpdate", upd(bad1, "SET x = :v", v), upd(bad1, "SET x = :v", v)),
			w("sameWrongKey/putDelete", put(bad1, ""), del(bad1, "")),
			w("sameWrongKey/oversizedDelete", del(ekItem{"pk": ksS(2049), "sk": ekS("1")}, ""), del(ekItem{"pk": ksS(2049), "sk": ekS("1")}, "")),
			// several bad members, in any position
			w("severalBad/okBadBad", ok, del(bad1, ""), del(bad2, "")),
			w("severalBad/badOkBad", del(bad1, ""), check(other, "attribute_not_exists(pk)"), del(bad2, "")),
			w("severalBad/badBad", del(bad1, ""), upd(bad2, "SET x = :v", v)),
			// against failed conditions
			w("conditions/ccfBadCcf", ccf, del(bad1, ""), check(other, "attribute_exists(pk)")),
			w("conditions/ccfBadCcf2", ccf, del(bad1, ""), put(missing, "attribute_exists(pk)")),
			w("conditions/badCcf", del(bad1, ""), ccf),
			w("conditions/ccfBad", ccf, del(bad1, "")),
			w("conditions/ccfCcf", ccf, put(missing, "attribute_exists(pk)")),
			w("conditions/ccfBadMissingKeyPut", ccf, put(ekItem{"pk": ekS("a")}, "")),
			// a per-item error beats the duplicate target check (#320)
			w("duplicates/grownThenSame", grow, upd(good, "SET g2 = :v", v)),
			w("duplicates/sameThenGrown", upd(good, "SET g2 = :v", v), grow),
			w("duplicates/plain", upd(good, "SET x = :v", v), upd(good, "SET x = :v", v)),
			w("duplicates/ccfThenSame", ccf, upd(good, "SET x = :v", v)),
			w("duplicates/badKeyThenOtherSame", del(bad1, ""), del(other, ""), del(other, "")),
			w("duplicates/sameThenBadKey", del(other, ""), del(other, ""), del(bad1, "")),
			w("dup/checkThenUpdateOk", ok, upd(good, "SET x = :v", v)),
			w("dup/updateThenCheckOk", upd(good, "SET x = :v", v), ok),
			w("dup/updateThenCheckCcf", upd(good, "SET x = :v", v), ccf),
			w("dup/updateCcfThenUpdate", upd(good, "SET x = :v", v), upd(good, "SET x = :v", v), ccf),
			w("dup/ccfThenOtherDup", ccf, del(other, ""), del(other, "")),
			w("dup/otherDupThenCcf", del(other, ""), del(other, ""), ccf),
			w("dup/ccfUpdThenSameUpd", upd2(good, "attribute_not_exists(pk)"), upd(good, "SET x = :v", v)),
			w("dup/missingKeyThenDup", put(ekItem{"pk": ekS("a")}, ""), del(other, ""), del(other, "")),
			w("dup/wrongTypeIndexThenDup", put(ekItem{"pk": ekS("a"), "sk": ekS("5"), "g": num}, ""), del(other, ""), del(other, "")),
			w("dup/oversizeKeyThenDup", del(ekItem{"pk": ksS(2049), "sk": ekS("1")}, ""), del(other, ""), del(other, "")),
			w("dup/dupThenBadKey", del(other, ""), del(other, ""), del(bad1, "")),
			w("dup/growThenOtherDup", grow, del(other, ""), del(other, "")),
			// errors found while applying an item
			w("apply/updateOperandType", upd(good, "SET s = s + :v", ekItem{":v": voN("1")})),
			w("apply/updateAddToString", upd(good, "ADD s :v", ekItem{":v": voN("1")})),
			w("apply/updateDeleteFromString", upd(good, "DELETE s :v", ekItem{":v": esSS("a")})),
			w("apply/updateListAppendString", upd(good, "SET s = list_append(s, :v)", ekItem{":v": numValList(ekS("a"))})),
			w("apply/updateOperandTypeTwice", upd(good, "SET s = s + :v", ekItem{":v": voN("1")}), upd(other, "SET s = s + :v", ekItem{":v": voN("1")})),
			w("apply/updateOperandTypeAfterCcf", ccf, upd(other, "SET s = s + :v", ekItem{":v": voN("1")})),
			w("apply/updateTargetsKey", upd(good, "SET pk = :v", v)),
			w("apply/updateItemSize", grow),
			w("apply/updateItemSizeAfterCcf", ccf, upd(other, "SET g2 = :v", ekItem{":v": ksS(3000)}), grow),
			w("apply/putItemSize", put(ekItem{"pk": ekS("a"), "sk": ekS("3"), "big": ksS(410000)}, "")),
			w("apply/putItemSizeTwice", put(ekItem{"pk": ekS("a"), "sk": ekS("3"), "big": ksS(410000)}, ""), put(ekItem{"pk": ekS("a"), "sk": ekS("4"), "big": ksS(410000)}, "")),
			w("apply/putMissingSortKey", put(ekItem{"pk": ekS("a")}, "")),
			w("apply/putMissingSortKeyTwice", put(ekItem{"pk": ekS("a")}, ""), put(ekItem{"pk": ekS("b")}, "")),
			w("apply/putIndexKeyWrongType", put(ekItem{"pk": ekS("a"), "sk": ekS("5"), "g": num}, "")),
			w("apply/putIndexKeyWrongTypeTwice", put(ekItem{"pk": ekS("a"), "sk": ekS("5"), "g": num}, ""), put(ekItem{"pk": ekS("a"), "sk": ekS("6"), "g": num}, "")),
			w("apply/putIndexKeyWrongTypeAfterBadKey", del(bad1, ""), put(ekItem{"pk": ekS("a"), "sk": ekS("5"), "g": num}, "")),
			// the request itself
			w("request/emptyKeyValueAfterBad", del(bad1, ""), del(ekItem{"pk": ekS(""), "sk": ekS("1")}, "")),
			w("request/emptyKeyValueBeforeBad", del(ekItem{"pk": ekS(""), "sk": ekS("1")}, ""), del(bad1, "")),
			w("request/emptyKeyValueAfterCcf", ccf, del(ekItem{"pk": ekS(""), "sk": ekS("1")}, "")),
			w("request/emptyKeyValueBeforeCcf", del(ekItem{"pk": ekS(""), "sk": ekS("1")}, ""), ccf),
			w("request/indexKeyOversizeAfterBad", del(bad1, ""), put(ekItem{"pk": ekS("a"), "sk": ekS("7"), "g": ksS(2049)}, "")),
			w("request/indexKeyOversizeBeforeBad", put(ekItem{"pk": ekS("a"), "sk": ekS("7"), "g": ksS(2049)}, ""), del(bad1, "")),
			w("request/indexKeyOversizeAfterCcf", ccf, put(ekItem{"pk": ekS("a"), "sk": ekS("7"), "g": ksS(2049)}, "")),
			w("request/missingTableAfterBad", del(bad1, ""), dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: aws.String("nope"), Key: good}}),
			w("request/badConditionSyntaxAfterBad", del(bad1, ""), del(good, "attribute_exists(")),
			w("request/badConditionSyntaxBeforeBad", del(good, "attribute_exists("), del(bad1, "")),
			w("request/unusedValueAfterBad", del(bad1, ""), dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: tbl, Key: good, ExpressionAttributeValues: v}}),
			w("request/duplicateAfterBad", del(bad1, ""), del(other, ""), del(other, "")),
		})
	}))
}

// The table has a string hash key and a number range key: its keys have every shape.
func TestE2E_TransactCancellationReasons_NumberKeys(t *testing.T) {
	RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		env := emptySetSetup(t, client)
		table := aws.String(fuzzTable)
		ok := numAV{"pk": fzS("a"), "sk": fzN("1")}
		shapes := []struct {
			name string
			key  numAV
		}{
			{"noAttributes", numAV{}},
			{"extraAttribute", numAV{"pk": fzS("a"), "sk": fzN("1"), "x": fzS("1")}},
			{"missingRange", numAV{"pk": fzS("a")}},
			{"notAKeyAttribute", numAV{"zzz": fzS("1")}},
			{"invalidNumber", numAV{"pk": fzS("a"), "sk": fzN("abc")}},
			{"emptyString", numAV{"pk": fzS(""), "sk": fzN("1")}},
			{"set", numAV{"pk": fzS("a"), "sk": esSS("a")}},
			{"wrongType", numAV{"pk": fzN("1"), "sk": fzN("1")}},
		}

		var cases []txCase

		get := func(key numAV) dynamodbtypes.TransactGetItem {
			return dynamodbtypes.TransactGetItem{Get: &dynamodbtypes.Get{TableName: table, Key: key}}
		}
		del := func(key numAV) dynamodbtypes.TransactWriteItem {
			return dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: table, Key: key}}
		}
		check := func(key numAV) dynamodbtypes.TransactWriteItem {
			return dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName: table, Key: key, ConditionExpression: aws.String("attribute_exists(pk)"),
			}}
		}
		upd := func(key numAV) dynamodbtypes.TransactWriteItem {
			return dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
				TableName: table, Key: key, UpdateExpression: aws.String("SET y = :o"), ExpressionAttributeValues: numAV{":o": fzN("1")},
			}}
		}

		for _, sh := range shapes {
			cases = append(cases,
				txCase{name: "write/" + sh.name + "/check", write: []dynamodbtypes.TransactWriteItem{check(sh.key)}},
				txCase{name: "write/" + sh.name + "/delete", write: []dynamodbtypes.TransactWriteItem{del(sh.key)}},
				txCase{name: "write/" + sh.name + "/update", write: []dynamodbtypes.TransactWriteItem{upd(sh.key)}},
				txCase{name: "write/" + sh.name + "/okThenCheck", write: []dynamodbtypes.TransactWriteItem{check(ok), check(sh.key)}},
				txCase{name: "write/" + sh.name + "/checkThenOk", write: []dynamodbtypes.TransactWriteItem{check(sh.key), check(ok)}},
				txCase{name: "write/" + sh.name + "/twice", write: []dynamodbtypes.TransactWriteItem{check(sh.key), del(sh.key)}},
				txCase{name: "write/" + sh.name + "/afterWrongType", write: []dynamodbtypes.TransactWriteItem{del(numAV{"pk": fzN("1"), "sk": fzN("1")}), check(sh.key)}},
				txCase{name: "write/" + sh.name + "/beforeWrongType", write: []dynamodbtypes.TransactWriteItem{check(sh.key), del(numAV{"pk": fzN("1"), "sk": fzN("1")})}},
				txCase{name: "get/" + sh.name, get: []dynamodbtypes.TransactGetItem{get(sh.key)}},
				txCase{name: "get/" + sh.name + "/okThen", get: []dynamodbtypes.TransactGetItem{get(ok), get(sh.key)}},
				txCase{name: "get/" + sh.name + "/thenOk", get: []dynamodbtypes.TransactGetItem{get(sh.key), get(ok)}},
				txCase{name: "get/" + sh.name + "/twice", get: []dynamodbtypes.TransactGetItem{get(sh.key), get(sh.key)}},
				txCase{name: "get/" + sh.name + "/afterWrongType", get: []dynamodbtypes.TransactGetItem{get(numAV{"pk": fzN("1"), "sk": fzN("1")}), get(sh.key)}},
				txCase{name: "get/" + sh.name + "/beforeWrongType", get: []dynamodbtypes.TransactGetItem{get(sh.key), get(numAV{"pk": fzN("1"), "sk": fzN("1")})}},
			)
		}

		proj := dynamodbtypes.TransactGetItem{Get: &dynamodbtypes.Get{
			TableName: table, Key: ok, ProjectionExpression: aws.String("a b"),
		}}
		wrongProj := dynamodbtypes.TransactGetItem{Get: &dynamodbtypes.Get{
			TableName: table, Key: numAV{"pk": fzN("1"), "sk": fzN("1")}, ProjectionExpression: aws.String("a b"),
		}}
		wrong := get(numAV{"pk": fzN("1"), "sk": fzN("1")})
		cases = append(cases,
			txCase{name: "get/projectionThenWrongType", get: []dynamodbtypes.TransactGetItem{proj, wrong}},
			txCase{name: "get/wrongTypeThenProjection", get: []dynamodbtypes.TransactGetItem{wrong, proj}},
			txCase{name: "get/wrongTypeWithProjection", get: []dynamodbtypes.TransactGetItem{wrongProj}},
			txCase{name: "get/duplicateThenWrongType", get: []dynamodbtypes.TransactGetItem{get(ok), get(ok), wrong}},
			txCase{name: "get/wrongTypeThenDuplicate", get: []dynamodbtypes.TransactGetItem{wrong, get(ok), get(ok)}},
		)

		return txRun(t, env.client, cases)
	}))
}

// The key of the pokemon table is one string: the shape of a key in a table without a range key.
func TestE2E_TransactCancellationReasons_HashKeys(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		ctx := context.Background()
		parityCreatePokemonTable(ctx, t, client)
		parityCreatePokemon(ctx, t, client, parityPokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})

		table := aws.String(parityPokemonTable)
		ok := numAV{"id": fzS("001")}
		shapes := []struct {
			name string
			key  numAV
		}{
			{"notTheKeyAttribute", numAV{"zzz": fzS("1")}},
			{"extraAttribute", numAV{"id": fzS("1"), "zzz": fzS("1")}},
			{"noAttributes", numAV{}},
			{"wrongType", numAV{"id": fzN("1")}},
			{"emptyString", numAV{"id": fzS("")}},
			{"nullValue", numAV{"id": &dynamodbtypes.AttributeValueMemberNULL{Value: true}}},
			{"boolValue", numAV{"id": &dynamodbtypes.AttributeValueMemberBOOL{Value: true}}},
			{"listValue", numAV{"id": &dynamodbtypes.AttributeValueMemberL{}}},
		}

		var cases []txCase

		for _, sh := range shapes {
			cases = append(cases,
				txCase{name: "write/" + sh.name + "/check", write: []dynamodbtypes.TransactWriteItem{{ConditionCheck: &dynamodbtypes.ConditionCheck{
					TableName: table, Key: sh.key, ConditionExpression: aws.String("attribute_exists(id)"),
				}}}},
				txCase{name: "write/" + sh.name + "/delete", write: []dynamodbtypes.TransactWriteItem{{Delete: &dynamodbtypes.Delete{TableName: table, Key: sh.key}}}},
				txCase{name: "get/" + sh.name, get: []dynamodbtypes.TransactGetItem{{Get: &dynamodbtypes.Get{TableName: table, Key: sh.key}}}},
				txCase{name: "get/" + sh.name + "/okThen", get: []dynamodbtypes.TransactGetItem{{Get: &dynamodbtypes.Get{TableName: table, Key: ok}}, {Get: &dynamodbtypes.Get{TableName: table, Key: sh.key}}}},
			)
		}

		return txRun(t, client, cases)
	})
}

// An entry of ExpressionAttributeNames that no expression uses is an error of a TransactGetItems
// item, in item order with the other problems of an item (#181).
func TestE2E_TransactGetUnusedNames(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		ctx := context.Background()
		parityCreatePokemonTable(ctx, t, client)
		parityCreatePokemon(ctx, t, client, parityPokemon{ID: "001", Type: "grass", Name: "x"})

		table := aws.String(parityPokemonTable)
		get := func(key numAV, projection string, names map[string]string) dynamodbtypes.TransactGetItem {
			g := &dynamodbtypes.Get{TableName: table, Key: key, ExpressionAttributeNames: names}
			if projection != "" {
				g.ProjectionExpression = aws.String(projection)
			}

			return dynamodbtypes.TransactGetItem{Get: g}
		}

		ok := numAV{"id": fzS("001")}
		wrong := numAV{"id": fzN("1")}
		shape := numAV{"zzz": fzS("1")}
		unused := map[string]string{"#u": "x"}

		return txRun(t, client, []txCase{
			{name: "alone", get: []dynamodbtypes.TransactGetItem{get(ok, "id", unused)}},
			{name: "usedAndUnused", get: []dynamodbtypes.TransactGetItem{get(ok, "#a", map[string]string{"#a": "id", "#u": "x"})}},
			{name: "sameItemWrongType", get: []dynamodbtypes.TransactGetItem{get(wrong, "id", unused)}},
			{name: "sameItemShape", get: []dynamodbtypes.TransactGetItem{get(shape, "id", unused)}},
			{name: "sameItemProjectionSyntax", get: []dynamodbtypes.TransactGetItem{get(ok, "a b", unused)}},
			{name: "sameItemUndeclaredName", get: []dynamodbtypes.TransactGetItem{get(ok, "#z", unused)}},
			{name: "thenWrongTypeLater", get: []dynamodbtypes.TransactGetItem{get(ok, "id", unused), get(wrong, "", nil)}},
			{name: "afterWrongTypeEarlier", get: []dynamodbtypes.TransactGetItem{get(wrong, "", nil), get(ok, "id", unused)}},
			{name: "thenProjectionSyntaxLater", get: []dynamodbtypes.TransactGetItem{get(ok, "id", unused), get(ok, "a b", nil)}},
			{name: "afterProjectionSyntaxEarlier", get: []dynamodbtypes.TransactGetItem{get(ok, "a b", nil), get(ok, "id", unused)}},
			{name: "afterDuplicate", get: []dynamodbtypes.TransactGetItem{get(ok, "", nil), get(ok, "", nil), get(ok, "id", unused)}},
			{name: "beforeDuplicate", get: []dynamodbtypes.TransactGetItem{get(ok, "id", unused), get(ok, "", nil), get(ok, "", nil)}},
		})
	})
}

// A cancelled transaction leaves the table as it was, also when the items after a failing one
// are applied, and the table takes writes afterwards.
func TestE2E_TransactCancellationReasons_TableAfterCancel(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		ctx := context.Background()
		parityCreatePokemonTableWithByTypeIndex(ctx, t, client)
		parityCreatePokemon(ctx, t, client, parityPokemon{ID: "before", Type: "grass", Name: "x"})

		put := func(id string) dynamodbtypes.TransactWriteItem {
			item := parityPokemonKey(id)
			item["type"] = &dynamodbtypes.AttributeValueMemberS{Value: "grass"}

			return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
				TableName: aws.String(parityPokemonTable), Item: item,
			}}
		}
		check := dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
			TableName: aws.String(parityPokemonTable), Key: parityPokemonKey("a"),
			ConditionExpression: aws.String("attribute_not_exists(zz) AND attribute_exists(zz)"),
		}}

		var out []string

		state := func(label string) {
			scan, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable)})
			require.NoError(t, err)

			ids := make([]string, 0, len(scan.Items))
			for _, it := range scan.Items {
				ids = append(ids, parityAttrValueString(it["id"]))
			}

			sort.Strings(ids)
			out = append(out, label+" scan "+strings.Join(ids, ","))

			// the index and the reads do not walk the scan order: they see the data itself
			byType := parityGetPokemonsByType(ctx, t, client, "grass")
			ids = ids[:0]

			for _, it := range byType {
				ids = append(ids, parityAttrValueString(it["id"]))
			}

			sort.Strings(ids)
			out = append(out, label+" index "+strings.Join(ids, ","))

			for _, id := range []string{"a", "c", "d", "before", "later"} {
				got, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(parityPokemonTable), Key: parityPokemonKey(id)})
				require.NoError(t, err)

				out = append(out, label+" get "+id+" "+strconv.Itoa(len(got.Item)))
			}
		}

		for _, items := range [][]dynamodbtypes.TransactWriteItem{
			{put("a"), check, put("c")},
			{put("d"), put("d")},
		} {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})
			out = append(out, cancellationString(err))
			state("after")
		}

		parityCreatePokemon(ctx, t, client, parityPokemon{ID: "later", Type: "grass", Name: "y"})
		state("later")

		return out
	})
}

// Intentional divergence (#181): when an Update sets an attribute of the primary key, DynamoDB Local
// answers a TransactionCanceledException with ONE reason, ValidationError, wherever the item is,
// whatever the other items do: the reasons do not line up with the items. minidyn answers one reason
// per item, as it does for every other reason: each at its place. See
// "Intentional divergences" in e2e/README.md.
func TestE2E_TransactCancellationReasons_UpdateOfKeyDivergence(t *testing.T) {
	const (
		minidyn = "minidyn"
		local   = "dynamodb-local"
	)

	for engine, endpoint := range map[string]func(*testing.T) string{
		minidyn: setupMinidynEndpoint,
		local:   setupDynamoDBLocalEndpoint,
	} {
		t.Run(engine, func(t *testing.T) {
			client := newSDKClient(t, endpoint(t))
			ctx := context.Background()

			ekCreateTables(ctx, t, client)

			tbl := aws.String(emptyKeyTable)
			check := dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName: tbl, Key: ekItem{"pk": ekS("a"), "sk": ekS("1")}, ConditionExpression: aws.String("attribute_exists(zz)"),
			}}
			update := dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
				TableName: tbl, Key: ekItem{"pk": ekS("a"), "sk": ekS("2")},
				UpdateExpression: aws.String("SET pk = :v"), ExpressionAttributeValues: ekItem{":v": ekS("x")},
			}}

			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{check, update}})

			var canceled *dynamodbtypes.TransactionCanceledException

			require.ErrorAs(t, err, &canceled)

			var codes []string
			for _, r := range canceled.CancellationReasons {
				codes = append(codes, aws.ToString(r.Code))
			}

			if engine == local {
				require.Equal(t, []string{"ValidationError"}, codes)

				return
			}

			require.Equal(t, []string{"ConditionalCheckFailed", "ValidationError"}, codes)
		})
	}
}
