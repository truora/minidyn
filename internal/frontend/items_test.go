package frontend

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// These tests are the ones the single-item operations of server and aws-v2/client had, moved to the
// engine they now run in: what each asserts of a message, of the order of the checks, of what an
// operation returns and of what it bills is asserted here, over core's types.

const (
	legacyMessage = "minidyn does not support the legacy parameter "
	// mixedMessage is DynamoDB Local's answer to a legacy parameter next to a ConditionExpression (#447).
	mixedMessage = "Can not use both expression and non-expression parameters in the same request: " +
		"Non-expression parameters: {Expected} Expression parameters: {ConditionExpression}"
	namesWithoutExpressionMessage = "ExpressionAttributeNames can only be specified when using expressions"
	invalidReturnValues           = "Return values set to invalid value"
	rvoccfMessage                 = "1 validation error detected: Value 'BOGUS' at 'returnValuesOnConditionCheckFailure' " +
		"failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]"
)

func str(v string) *types.Item { return &types.Item{S: new(v)} }

func idKey(id string) map[string]*types.Item { return map[string]*types.Item{"id": str(id)} }

func pokemon(id, name string) map[string]*types.Item {
	return map[string]*types.Item{"id": str(id), "name": str(name)}
}

// pokemonsEngine is an engine with the table pokemons, keyed by the string id.
func pokemonsEngine(t *testing.T, empty sdkmap.Empty) *Engine {
	t.Helper()

	e := New(Options{Empty: empty})

	_, err := e.CreateTable(createRequest("pokemons"))
	require.NoError(t, err)

	return e
}

// putRequest builds what the adapters build: the request that the checks read before the items.
func putRequest(in *types.PutItemInput) *Request {
	return &Request{
		Table:                  in.TableName,
		ReturnConsumedCapacity: valueOf(in.ReturnConsumedCapacity),
		NamesEmpty:             core.EmptyMap(in.ExpressionAttributeNames),
		ValuesEmpty:            core.EmptyMap(in.ExpressionAttributeValues),
		ExpressionSent:         core.AnySent(in.ConditionExpression),
	}
}

func deleteRequest(in *types.DeleteItemInput) *Request {
	return &Request{
		Table:                  in.TableName,
		ReturnConsumedCapacity: valueOf(in.ReturnConsumedCapacity),
		NamesEmpty:             core.EmptyMap(in.ExpressionAttributeNames),
		ValuesEmpty:            core.EmptyMap(in.ExpressionAttributeValues),
		ExpressionSent:         core.AnySent(in.ConditionExpression),
	}
}

func valueOf(s *string) string {
	if s == nil {
		return ""
	}

	return *s
}

// outcome is what an operation passed to its done function. Ran says it was called.
type outcome struct {
	Result
	Ran bool
}

func recorder(out *outcome) func(Result) {
	return func(res Result) { *out = outcome{Result: res, Ran: true} }
}

func put(e *Engine, in types.PutItemInput) (outcome, error) {
	var out outcome

	err := e.PutItem(putRequest(&in), func() types.PutItemInput { return in }, recorder(&out))

	return out, err
}

func del(e *Engine, in types.DeleteItemInput) (outcome, error) {
	var out outcome

	err := e.DeleteItem(deleteRequest(&in), func() types.DeleteItemInput { return in }, recorder(&out))

	return out, err
}

func update(e *Engine, in types.UpdateItemInput) (outcome, error) {
	var out outcome

	err := e.UpdateItem(
		&Request{Table: in.TableName, ReturnConsumedCapacity: valueOf(in.ReturnConsumedCapacity)},
		func() types.UpdateItemInput { return in },
		recorder(&out),
	)

	return out, err
}

func get(e *Engine, table string, key map[string]*types.Item, mut func(*GetItem)) (outcome, error) {
	var out outcome

	req := &GetItem{Request: Request{Table: &table}}
	if mut != nil {
		mut(req)
	}

	err := e.GetItem(req, func() map[string]*types.Item { return key }, recorder(&out))

	return out, err
}

func ignore(Result) {}

func TestPutItemStoresTheItemAndReturnsTheOldOneWhenAsked(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	run := func(id, name string, rv *string) outcome {
		res, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon(id, name), ReturnValues: rv})
		require.NoError(t, err)

		return res
	}

	require.Empty(t, run("025", "Pichu", nil).Item)
	require.Empty(t, run("025", "Pikachu", new("NONE")).Item)
	require.Equal(t, pokemon("025", "Pikachu"), run("025", "Raichu", new("ALL_OLD")).Item)
	require.Empty(t, run("026", "Meowth", new("ALL_OLD")).Item, "a new item has no old one")

	moves := map[string]*types.Item{"id": str("004"), "moves": {L: []*types.Item{str("ember")}}}
	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: moves})
	require.NoError(t, err)
	require.Equal(t, moves, run("004", "Charmeleon", new("ALL_OLD")).Item)

	for _, rv := range []string{"ALL_NEW", "UPDATED_OLD", "UPDATED_NEW", "BOGUS"} {
		_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: idKey("999"), ReturnValues: new(rv)})
		requireError(t, err, "ValidationException", invalidReturnValues)
	}

	require.Equal(t, 3, itemCount(t, e, "pokemons"), "an item that is rejected is not written")
}

func TestPutItemTheTableAnswersErrorsWithTheCodeAndTheText(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: map[string]*types.Item{"name": str("x")}})
	requireError(t, err, "ValidationException", "One of the required keys was not given a value | field: id")

	_, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: idKey("1"), ConditionExpression: new("attribute_exists(#a)")})
	requireError(t, err, "ValidationException", "Invalid ConditionExpression: An expression attribute name used in the document path is not defined; attribute name: #a")

	_, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: idKey("1"), ReturnConsumedCapacity: new("BOGUS")})
	requireError(t, err, "ValidationException", "Value 'BOGUS' at 'returnConsumedCapacity'")
}

// The checks of every single-item operation run in the order of D13, and a request that fails one of
// them is not mapped: the load function is only called once the table is found.
func TestSingleItemOperationsCheckInOrderAndMapLast(t *testing.T) {
	var loaded atomic.Int32

	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	runs := map[string]func(request Request) error{
		"PutItem": func(r Request) error {
			return e.PutItem(&r, func() types.PutItemInput { loaded.Add(1); return types.PutItemInput{Item: idKey("1")} }, ignore)
		},
		"DeleteItem": func(r Request) error {
			return e.DeleteItem(&r, func() types.DeleteItemInput { loaded.Add(1); return types.DeleteItemInput{Key: idKey("1")} }, ignore)
		},
		"UpdateItem": func(r Request) error {
			return e.UpdateItem(&r, func() types.UpdateItemInput { loaded.Add(1); return types.UpdateItemInput{Key: idKey("1")} }, ignore)
		},
		"GetItem": func(r Request) error {
			return e.GetItem(&GetItem{Request: r}, func() map[string]*types.Item { loaded.Add(1); return idKey("1") }, ignore)
		},
	}

	for name, run := range runs {
		t.Run(name, func(t *testing.T) {
			loaded.Store(0)

			// an invalid name, a missing table and an emulated failure: the failure is first
			e.SetFailure(errEmulated)
			require.Equal(t, errEmulated, run(Request{Table: new("x")}), "a failure comes before the name")
			require.Equal(t, errEmulated, run(Request{Table: new("missing")}))
			require.Equal(t, errEmulated, run(Request{}), "and before a null name")
			e.SetFailure(nil)

			requireError(t, run(Request{Table: new("x")}), "ValidationException", "Invalid table/index name")
			requireError(t, run(Request{Table: new("x"), NamesEmpty: true, ExpressionSent: true}), "ValidationException", "Invalid table/index name")
			requireError(t, run(Request{}), "ValidationException", "Member must not be null")
			requireError(t, run(Request{Table: new("missing")}), "ResourceNotFoundException", "Cannot do operations on a non-existent table")

			require.Zero(t, loaded.Load(), "nothing was mapped for a request that fails before the table")

			require.NoError(t, run(Request{Table: new("pokemons")}))
			require.Equal(t, int32(1), loaded.Load(), "the request is mapped once, when the table is found")
		})
	}
}

// A failure armed for a table is the failure of that table only, and one armed for an index does not
// fail an operation on the table.
func TestSingleItemOperationsFailWithTheFailureOfTheirTable(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	_, err := e.CreateTable(createRequest("other"))
	require.NoError(t, err)

	e.SetTableFailure("pokemons", "", errEmulated)
	e.SetTableFailure("other", "by_name", errEmulated)

	_, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: idKey("1")})
	require.Equal(t, errEmulated, err)

	_, err = del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("1")})
	require.Equal(t, errEmulated, err)

	_, err = update(e, types.UpdateItemInput{TableName: new("pokemons"), Key: idKey("1")})
	require.Equal(t, errEmulated, err)

	_, err = get(e, "pokemons", idKey("1"), nil)
	require.Equal(t, errEmulated, err)

	_, err = put(e, types.PutItemInput{TableName: new("other"), Item: idKey("1")})
	require.NoError(t, err, "a failure of an index of the table is not the failure of the table")

	e.SetTableFailure("pokemons", "", nil)

	_, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: idKey("1")})
	require.NoError(t, err)
}

// A names or a values map that is sent as {} next to an expression is an error, the names first;
// next to no expression it is not (#336).
func TestEmptyMapsNextToAnExpressionAreRejectedBeforeTheTable(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	empty := map[string]string{}
	emptyValues := map[string]*types.Item{}

	condition := new("attribute_exists(id)")

	for name, run := range map[string]func(in func(*types.PutItemInput)) error{
		"PutItem": func(mut func(*types.PutItemInput)) error {
			in := types.PutItemInput{TableName: new("missing"), Item: idKey("1")}
			mut(&in)

			_, err := put(e, in)

			return err
		},
		"DeleteItem": func(mut func(*types.PutItemInput)) error {
			in := types.PutItemInput{TableName: new("missing")}
			mut(&in)

			return e.DeleteItem(
				&Request{
					Table:          in.TableName,
					NamesEmpty:     core.EmptyMap(in.ExpressionAttributeNames),
					ValuesEmpty:    core.EmptyMap(in.ExpressionAttributeValues),
					ExpressionSent: core.AnySent(in.ConditionExpression),
				},
				func() types.DeleteItemInput { return types.DeleteItemInput{Key: idKey("1")} },
				ignore,
			)
		},
	} {
		t.Run(name, func(t *testing.T) {
			requireError(t, run(func(in *types.PutItemInput) {
				in.ConditionExpression, in.ExpressionAttributeNames = condition, empty
			}), "ValidationException", "ExpressionAttributeNames must not be empty")

			requireError(t, run(func(in *types.PutItemInput) {
				in.ConditionExpression, in.ExpressionAttributeValues = condition, emptyValues
			}), "ValidationException", "ExpressionAttributeValues must not be empty")

			requireError(t, run(func(in *types.PutItemInput) {
				in.ConditionExpression, in.ExpressionAttributeNames, in.ExpressionAttributeValues = condition, empty, emptyValues
			}), "ValidationException", "ExpressionAttributeNames must not be empty")

			// no expression: the maps are not looked at, and the missing table is what is reported
			requireError(t, run(func(in *types.PutItemInput) {
				in.ExpressionAttributeNames, in.ExpressionAttributeValues = empty, emptyValues
			}), "ResourceNotFoundException", "Cannot do operations on a non-existent table")
		})
	}

	_, err := get(e, "missing", idKey("1"), func(r *GetItem) {
		r.NamesEmpty, r.ExpressionSent, r.Projection, r.Names = true, true, new("id"), map[string]string{}
	})
	requireError(t, err, "ValidationException", "ExpressionAttributeNames must not be empty")

	// An UpdateItem does not run this check before the table: core checks its maps itself, in its place
	// among the other checks, so the engine does not look at the fields, whatever they say, and a
	// missing table is what is reported.
	err = e.UpdateItem(
		&Request{Table: new("missing"), NamesEmpty: true, ValuesEmpty: true, ExpressionSent: true},
		func() types.UpdateItemInput { return types.UpdateItemInput{Key: idKey("1")} },
		ignore,
	)
	requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
}

// done is the answer of an operation that succeeded, and only of that one: a request that fails before
// the table, or that the table rejects, never calls it. aws-v2 builds its empty PutItemOutput for a
// table error from what its own load function saw.
func TestDoneRunsOnlyWhenTheOperationSucceeds(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsMap)

	noKey := map[string]*types.Item{"name": str("x")}

	res, err := put(e, types.PutItemInput{TableName: new("missing"), Item: idKey("1")})
	requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
	require.False(t, res.Ran, "a table that is not there")

	res, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: noKey})
	requireError(t, err, "ValidationException", "One of the required keys was not given a value")
	require.False(t, res.Ran, "an item that the table rejects")

	res, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: idKey("1")})
	require.NoError(t, err)
	require.True(t, res.Ran)

	res, err = put(e, types.PutItemInput{
		TableName:           new("pokemons"),
		Item:                idKey("1"),
		ConditionExpression: new("attribute_not_exists(id)"),
	})
	requireError(t, err, "ConditionalCheckFailedException", "The conditional request failed")
	require.False(t, res.Ran, "a condition that failed")

	res, err = del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: noKey})
	requireError(t, err, "ValidationException", "One of the required keys was not given a value")
	require.False(t, res.Ran)

	res, err = update(e, types.UpdateItemInput{TableName: new("pokemons"), Key: noKey})
	requireError(t, err, "ValidationException", "One of the required keys was not given a value")
	require.False(t, res.Ran)

	res, err = get(e, "missing", idKey("1"), nil)
	requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
	require.False(t, res.Ran)

	res, err = get(e, "pokemons", noKey, nil)
	requireError(t, err, "ValidationException", "One of the required keys was not given a value")
	require.False(t, res.Ran)
}

func TestDeleteItemRemovesTheItemAndReturnsItWhenAsked(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("025", "Pikachu")})
	require.NoError(t, err)

	res, err := del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("025"), ReturnValues: new("ALL_OLD")})
	require.NoError(t, err)
	require.Equal(t, pokemon("025", "Pikachu"), res.Item)
	require.Zero(t, itemCount(t, e, "pokemons"))

	res, err = del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("025"), ReturnValues: new("ALL_OLD")})
	require.NoError(t, err)
	require.Nil(t, res.Item, "there was nothing to return")

	for _, rv := range []string{"ALL_NEW", "UPDATED_OLD", "BOGUS"} {
		_, err = del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("1"), ReturnValues: new(rv)})
		requireError(t, err, "ValidationException", invalidReturnValues)
	}

	_, err = del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: map[string]*types.Item{"name": str("x")}})
	require.Error(t, err)
}

func TestGetItemReadsTheItemAndProjectsIt(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("025", "Pikachu")})
	require.NoError(t, err)

	res, err := get(e, "pokemons", idKey("025"), nil)
	require.NoError(t, err)
	require.Equal(t, pokemon("025", "Pikachu"), res.Item)
	require.Nil(t, res.Consumed, "capacity is billed only when asked")

	res, err = get(e, "pokemons", idKey("025"), func(r *GetItem) {
		r.Projection = new("#n")
		r.ExpressionSent, r.Names = true, map[string]string{"#n": "name"}
	})
	require.NoError(t, err)
	require.Equal(t, map[string]*types.Item{"name": str("Pikachu")}, res.Item)

	res, err = get(e, "pokemons", idKey("404"), nil)
	require.NoError(t, err)
	require.Empty(t, res.Item, "a missing item is an empty answer, not an error")

	_, err = get(e, "pokemons", map[string]*types.Item{}, nil)
	requireError(t, err, "ValidationException", "The number of conditions on the keys is invalid")

	_, err = get(e, "pokemons", map[string]*types.Item{"id": {N: new("1")}}, nil)
	requireError(t, err, "ValidationException", "Type mismatch for key")

	_, err = get(e, "pokemons", idKey(""), nil)
	requireError(t, err, "ValidationException", "The AttributeValue for a key attribute cannot contain an empty string value. Key: id")
}

// DynamoDB checks the projection of a GetItem before the key.
func TestGetItemChecksTheProjectionBeforeTheKey(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	projection := func(expr string) func(*GetItem) {
		return func(r *GetItem) { r.Projection, r.ExpressionSent = new(expr), true }
	}

	for name, key := range map[string]map[string]*types.Item{
		"an empty key":   idKey(""),
		"a missing key":  {},
		"a wrong type":   {"id": {N: new("1")}},
		"a valid key":    idKey("ana"),
		"a missing item": idKey("nobody"),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := get(e, "pokemons", key, projection("#x"))
			requireError(t, err, "ValidationException", "Invalid ProjectionExpression: An expression attribute name used in the document path is not defined; attribute name: #x")

			_, err = get(e, "pokemons", key, projection("id,,"))
			requireError(t, err, "ValidationException", "Invalid ProjectionExpression: ")
		})
	}
}

// Names with no projection are reported before the table is looked up (#243), and the legacy
// AttributesToGet before the table too, but after the name of the table (#156).
func TestGetItemReportsNamesAndLegacyParametersBeforeTheTable(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	_, err := get(e, "missing", idKey("1"), func(r *GetItem) { r.Names = map[string]string{"#n": "name"} })
	requireError(t, err, "ValidationException", namesWithoutExpressionMessage)

	_, err = get(e, "missing", idKey("1"), func(r *GetItem) { r.AttributesToGet = true })
	requireError(t, err, "ValidationException", legacyMessage+"AttributesToGet; use ProjectionExpression")

	_, err = get(e, "x", idKey("1"), func(r *GetItem) { r.AttributesToGet = true })
	requireError(t, err, "ValidationException", "Invalid table/index name")

	_, err = get(e, "pokemons", idKey("1"), func(r *GetItem) { r.AttributesToGet = true })
	requireError(t, err, "ValidationException", legacyMessage+"AttributesToGet; use ProjectionExpression")

	_, err = get(e, "missing", idKey("1"), nil)
	requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
}

func TestUpdateItemUpdatesTheItemAndReturnsTheValuesAsked(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	run := func(id, name string, rv string) outcome {
		res, err := update(e, types.UpdateItemInput{
			TableName:                 new("pokemons"),
			Key:                       idKey(id),
			UpdateExpression:          "SET #n = :n",
			ExpressionAttributeNames:  map[string]string{"#n": "name"},
			ExpressionAttributeValues: map[string]*types.Item{":n": str(name)},
			ReturnValues:              new(rv),
		})
		require.NoError(t, err)

		return res
	}

	// an update that creates the item has no old item (#214)
	require.Empty(t, run("025", "Pichu", "ALL_OLD").Item)
	require.Equal(t, pokemon("025", "Pichu"), run("025", "Pikachu", "ALL_OLD").Item)
	require.Equal(t, pokemon("025", "Raichu"), run("025", "Raichu", "ALL_NEW").Item)
	require.Equal(t, map[string]*types.Item{"name": str("Raichu")}, run("025", "Raichu", "UPDATED_OLD").Item)
	require.Equal(t, map[string]*types.Item{"name": str("Pikachu")}, run("025", "Pikachu", "UPDATED_NEW").Item)
	require.Empty(t, run("025", "Pikachu", "NONE").Item)
}

// An invalid ReturnValues has the text PutItem and DeleteItem use, and DynamoDB reports it before
// the key and the expressions, but after the table.
func TestUpdateItemInvalidReturnValuesComeBeforeTheKeyAndTheExpressions(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	values := map[string]*types.Item{":v": str("x")}

	for name, in := range map[string]types.UpdateItemInput{
		"valid key":       {Key: idKey("025"), UpdateExpression: "SET n = :v", ExpressionAttributeValues: values},
		"empty key":       {Key: idKey(""), UpdateExpression: "SET n = :v", ExpressionAttributeValues: values},
		"undefined value": {Key: idKey("025"), UpdateExpression: "SET n = :v"},
		"undeclared name": {Key: idKey("025"), UpdateExpression: "SET #n = :v", ExpressionAttributeValues: values},
		"syntax error":    {Key: idKey("025"), UpdateExpression: "SET"},
		"invalid RVOCCF": {
			Key: idKey(""), UpdateExpression: "SET n = :v", ExpressionAttributeValues: values,
			ReturnValuesOnConditionCheckFailure: new("BOGUS"),
		},
	} {
		t.Run(name, func(t *testing.T) {
			in.TableName, in.ReturnValues = new("pokemons"), new("BOGUS")

			_, err := update(e, in)
			requireError(t, err, "ValidationException", invalidReturnValues)
			require.NotContains(t, err.Error(), "validation error detected")
		})
	}

	_, err := update(e, types.UpdateItemInput{
		TableName: new("no-such-table"), Key: idKey("025"), UpdateExpression: "SET n = :v", ReturnValues: new("BOGUS"),
	})
	requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
}

// An UpdateItem with a Key and no UpdateExpression creates the key-only item or leaves the stored
// one as it is, honors ReturnValues, and bills the write (#438).
func TestUpdateItemWithoutAnUpdateExpression(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	res, err := update(e, types.UpdateItemInput{
		TableName: new("pokemons"), Key: idKey("1"), ReturnValues: new("ALL_NEW"), ReturnConsumedCapacity: new("TOTAL"),
	})
	require.NoError(t, err)
	require.Equal(t, idKey("1"), res.Item)
	require.NotNil(t, res.Consumed)
	require.InDelta(t, 1.0, res.Consumed.CapacityUnits, 0)

	_, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("2", "x")})
	require.NoError(t, err)

	res, err = update(e, types.UpdateItemInput{TableName: new("pokemons"), Key: idKey("2"), ReturnValues: new("ALL_OLD")})
	require.NoError(t, err)
	require.Equal(t, "x", *res.Item["name"].S)

	_, err = update(e, types.UpdateItemInput{
		TableName: new("pokemons"), Key: idKey("3"), EmptyExpressions: types.EmptyOf(new(""), types.UpdateExpr),
	})
	requireError(t, err, "ValidationException", "The expression can not be empty")
}

// DynamoDB Local validates the UpdateExpression in full before the ConditionExpression (#296).
func TestUpdateItemValidatesTheUpdateExpressionBeforeTheCondition(t *testing.T) {
	const (
		rangeErr       = "Invalid UpdateExpression: List index is not within the allowable range; index: [2147483648]"
		undefinedValue = "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :uv"
		undeclared     = "Invalid UpdateExpression: An expression attribute name used in the document path is not defined; attribute name: #un"
	)

	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	x := str("x")
	values := map[string]*types.Item{":v": x, ":c": x}
	onlyC := map[string]*types.Item{":c": x}

	tests := map[string]struct {
		update, condition string
		names             map[string]string
		values            map[string]*types.Item
		want              string
	}{
		"range beats a condition placeholder index": {"SET l[2147483648] = :v", "l[:i] = :c", nil, values, rangeErr},
		"undefined value beats a condition range":   {"SET a = :uv", "l[2147483648] = :c", nil, values, undefinedValue},
		"undefined value beats an undeclared name":  {"SET a = :uv", "attribute_exists(#cn)", nil, values, undefinedValue},
		"undeclared name beats a condition syntax":  {"SET #un = :v", "l[:i] = :c", nil, values, undeclared},
		"undeclared name beats an unused value": {
			"SET #un = :v", "a = :c", nil, map[string]*types.Item{":v": x, ":c": x, ":unused": x}, undeclared,
		},
		"undefined value beats an unused name": {
			"SET a = :uv", "a = :c", map[string]string{"#unused": "z"}, values, undefinedValue,
		},
		"empty update beats a failing condition":        {"SET", "a = :c", nil, onlyC, `Invalid UpdateExpression: Syntax error; token: "<EOF>", near: "SET"`},
		"empty update beats a condition range":          {"SET", "l[2147483648] = :c", nil, onlyC, `Invalid UpdateExpression: Syntax error; token: "<EOF>", near: "SET"`},
		"update syntax error beats a failing condition": {"SET a = :c, =", "a = :c", nil, onlyC, "Syntax error"},
		"update syntax error beats a condition range":   {"SET a = :c, =", "l[2147483648] = :c", nil, onlyC, "Syntax error"},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := update(e, types.UpdateItemInput{
				TableName: new("pokemons"), Key: idKey("001"), UpdateExpression: tt.update,
				ConditionExpression: new(tt.condition), ExpressionAttributeNames: tt.names,
				ExpressionAttributeValues: tt.values,
			})
			requireError(t, err, "ValidationException", tt.want)
		})
	}
}

// A list index is a literal: a placeholder between the brackets is a syntax error that names the
// token, before the placeholders are checked (#164, #267).
func TestUpdateItemRejectsAPlaceholderListIndex(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	_, err := update(e, types.UpdateItemInput{
		TableName: new("pokemons"), Key: idKey("a"), UpdateExpression: "SET l[:i] = :v",
		ExpressionAttributeValues: map[string]*types.Item{":v": str("w")},
	})
	requireError(t, err, "ValidationException", `Expression: Syntax error; token: ":i", near: "[:i]"`)
}

// minidyn rejects the legacy, non-expression parameters instead of ignoring them (#156), where
// DynamoDB Local reports the mixed-parameter error.
func TestLegacyParametersAreRejectedWhereLocalReportsThem(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("alice", "first")})
	require.NoError(t, err)

	legacyPut := func(mut func(*types.PutItemInput)) error {
		in := types.PutItemInput{TableName: new("pokemons"), Item: idKey("alice"), Legacy: types.LegacyParameters{Expected: true}}
		mut(&in)

		_, err := put(e, in)

		return err
	}

	legacyDelete := func(mut func(*types.DeleteItemInput)) error {
		in := types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("alice"), Legacy: types.LegacyParameters{Expected: true}}
		mut(&in)

		_, err := del(e, in)

		return err
	}

	legacyUpdate := func(mut func(*types.UpdateItemInput)) error {
		in := types.UpdateItemInput{
			TableName: new("pokemons"), Key: idKey("alice"),
			Legacy: types.LegacyParameters{AttributeUpdates: true},
		}
		mut(&in)

		_, err := update(e, in)

		return err
	}

	t.Run("each parameter of each operation", func(t *testing.T) {
		requireError(t, legacyPut(func(*types.PutItemInput) {}), "ValidationException", legacyMessage+"Expected; use ConditionExpression")
		requireError(t, legacyPut(func(in *types.PutItemInput) {
			in.Legacy = types.LegacyParameters{ConditionalOperator: true}
		}), "ValidationException", legacyMessage+"ConditionalOperator; use ConditionExpression")
		requireError(t, legacyDelete(func(*types.DeleteItemInput) {}), "ValidationException", legacyMessage+"Expected; use ConditionExpression")
		requireError(t, legacyUpdate(func(*types.UpdateItemInput) {}), "ValidationException", legacyMessage+"AttributeUpdates; use UpdateExpression")
		requireError(t, legacyUpdate(func(in *types.UpdateItemInput) {
			in.Legacy = types.LegacyParameters{Expected: true}
		}), "ValidationException", legacyMessage+"Expected")

		got, err := get(e, "pokemons", idKey("alice"), nil)
		require.NoError(t, err)
		require.Equal(t, "first", *got.Item["name"].S, "a rejected request changes nothing")
	})

	t.Run("a write reports them after the table and ReturnValues, before the key", func(t *testing.T) {
		requireError(t, legacyPut(func(in *types.PutItemInput) { in.TableName = new("missing") }), "ResourceNotFoundException", "Cannot do operations on a non-existent table")
		requireError(t, legacyPut(func(in *types.PutItemInput) { in.ReturnValues = new("ALL_NEW") }), "ValidationException", invalidReturnValues)
		requireError(t, legacyUpdate(func(in *types.UpdateItemInput) {
			in.Key = map[string]*types.Item{"zz": str("1")}
			in.Legacy = types.LegacyParameters{Expected: true}
		}), "ValidationException", legacyMessage+"Expected")
	})

	t.Run("they come before the placeholders", func(t *testing.T) {
		unused := map[string]string{"#a": "name"}
		badKey := map[string]string{"a": "name"}

		requireError(t, legacyPut(func(in *types.PutItemInput) { in.ConditionExpression = new("attribute_exists(#a)") }), "ValidationException", mixedMessage)
		requireError(t, legacyPut(func(in *types.PutItemInput) { in.ExpressionAttributeNames = unused }), "ValidationException", namesWithoutExpressionMessage)
		requireError(t, legacyPut(func(in *types.PutItemInput) { in.ExpressionAttributeNames = badKey }), "ValidationException", namesWithoutExpressionMessage)
		// an expression sent as "" is no expression for the mixed-parameter error
		requireError(t, legacyPut(func(in *types.PutItemInput) { in.ConditionExpression = new("") }), "ValidationException", "Invalid ConditionExpression: The expression can not be empty")
		requireError(t, legacyDelete(func(in *types.DeleteItemInput) { in.ConditionExpression = new("") }), "ValidationException", "Invalid ConditionExpression: The expression can not be empty")
		requireError(t, legacyPut(func(in *types.PutItemInput) {
			in.TableName, in.ExpressionAttributeNames = new("missing"), unused
		}), "ResourceNotFoundException", "Cannot do operations on a non-existent table")
		requireError(t, legacyPut(func(in *types.PutItemInput) {
			in.ExpressionAttributeNames, in.ReturnValues = unused, new("ALL_NEW")
		}), "ValidationException", invalidReturnValues)
		requireError(t, legacyUpdate(func(in *types.UpdateItemInput) { in.ExpressionAttributeNames = unused }), "ValidationException", namesWithoutExpressionMessage)
		requireError(t, legacyUpdate(func(in *types.UpdateItemInput) {
			in.TableName, in.ExpressionAttributeNames = new("missing"), unused
		}), "ResourceNotFoundException", "Cannot do operations on a non-existent table")
		requireError(t, legacyUpdate(func(in *types.UpdateItemInput) {
			in.Legacy, in.ExpressionAttributeNames = types.LegacyParameters{Expected: true}, unused
			in.TableName = new("missing")
		}), "ResourceNotFoundException", "Cannot do operations on a non-existent table")
		requireError(t, legacyUpdate(func(in *types.UpdateItemInput) {
			in.TableName, in.ReturnValuesOnConditionCheckFailure = new("missing"), new("FOO")
		}), "ResourceNotFoundException", "Cannot do operations on a non-existent table")
		requireError(t, legacyUpdate(func(in *types.UpdateItemInput) {
			in.TableName, in.ReturnValues = new("missing"), new("FOO")
		}), "ResourceNotFoundException", "Cannot do operations on a non-existent table")
		requireError(t, legacyDelete(func(in *types.DeleteItemInput) { in.ConditionExpression = new("attribute_exists(#a)") }), "ValidationException", mixedMessage)
		requireError(t, legacyDelete(func(in *types.DeleteItemInput) { in.ExpressionAttributeNames = map[string]*string{"#a": new("name")} }), "ValidationException", namesWithoutExpressionMessage)
		requireError(t, legacyDelete(func(in *types.DeleteItemInput) { in.ExpressionAttributeNames = map[string]*string{"a": new("name")} }), "ValidationException", namesWithoutExpressionMessage)
		requireError(t, legacyDelete(func(in *types.DeleteItemInput) {
			in.TableName, in.ExpressionAttributeNames = new("missing"), map[string]*string{"#a": new("name")}
		}), "ResourceNotFoundException", "Cannot do operations on a non-existent table")
		requireError(t, legacyDelete(func(in *types.DeleteItemInput) {
			in.ExpressionAttributeNames, in.ReturnValues = map[string]*string{"#a": new("name")}, new("ALL_NEW")
		}), "ValidationException", invalidReturnValues)
	})
}

// A ConditionalCheckFailedException carries the stored item only for ReturnValuesOnConditionCheckFailure
// ALL_OLD, in every write that has a condition (#243).
func TestConditionFailuresCarryTheStoredItemOnlyForAllOld(t *testing.T) {
	failing := new("attribute_not_exists(id)")
	missing := new("attribute_exists(id)")

	ops := map[string]func(e *Engine, rvoccf *string, cond *string) error{
		"PutItem": func(e *Engine, rvoccf, cond *string) error {
			_, err := put(e, types.PutItemInput{
				TableName: new("pokemons"), Item: pokemon("001", "Impostor"),
				ConditionExpression: cond, ReturnValuesOnConditionCheckFailure: rvoccf,
			})

			return err
		},
		"DeleteItem": func(e *Engine, rvoccf, cond *string) error {
			_, err := del(e, types.DeleteItemInput{
				TableName: new("pokemons"), Key: idKey("001"),
				ConditionExpression: cond, ReturnValuesOnConditionCheckFailure: rvoccf,
			})

			return err
		},
		"UpdateItem": func(e *Engine, rvoccf, cond *string) error {
			_, err := update(e, types.UpdateItemInput{
				TableName: new("pokemons"), Key: idKey("001"), UpdateExpression: "SET #n = :n",
				ExpressionAttributeNames:            map[string]string{"#n": "name"},
				ExpressionAttributeValues:           map[string]*types.Item{":n": str("Impostor")},
				ConditionExpression:                 cond,
				ReturnValuesOnConditionCheckFailure: rvoccf,
			})

			return err
		},
	}

	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			seeded := func() *Engine {
				e := pokemonsEngine(t, sdkmap.EmptyAsNil)
				_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("001", "Bulbasaur")})
				require.NoError(t, err)

				return e
			}

			ccf, ok := errors.AsType[*ddbtypes.ConditionalCheckFailedException](op(seeded(), new("ALL_OLD"), failing))
			require.True(t, ok)
			require.Equal(t, "Bulbasaur", ccf.Item["name"].(*ddbtypes.AttributeValueMemberS).Value)
			require.Contains(t, *ccf.Message, "The conditional request failed")

			for _, rvoccf := range []*string{nil, new("NONE")} {
				ccf, ok = errors.AsType[*ddbtypes.ConditionalCheckFailedException](op(seeded(), rvoccf, failing))
				require.True(t, ok)
				require.Empty(t, ccf.Item)
			}

			ccf, ok = errors.AsType[*ddbtypes.ConditionalCheckFailedException](op(pokemonsEngine(t, sdkmap.EmptyAsNil), new("ALL_OLD"), missing))
			require.True(t, ok)
			require.Nil(t, ccf.Item, "a missing item has nothing to return")
		})
	}
}

// The Empty option is what the item of a ConditionalCheckFailedException becomes when it is empty. The
// item of an error that carries one is the same for both options, and a missing item, which core
// never turns into an empty map, is nil for both.
func TestTheEmptyOptionShapesTheItemOfAConditionFailure(t *testing.T) {
	for name, empty := range map[string]sdkmap.Empty{"EmptyAsNil": sdkmap.EmptyAsNil, "EmptyAsMap": sdkmap.EmptyAsMap} {
		t.Run(name, func(t *testing.T) {
			e := pokemonsEngine(t, empty)

			_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("001", "Bulbasaur")})
			require.NoError(t, err)

			_, err = del(e, types.DeleteItemInput{
				TableName: new("pokemons"), Key: idKey("001"),
				ConditionExpression: new("attribute_not_exists(id)"), ReturnValuesOnConditionCheckFailure: new("ALL_OLD"),
			})

			ccf, ok := errors.AsType[*ddbtypes.ConditionalCheckFailedException](err)
			require.True(t, ok)
			require.Equal(t, map[string]ddbtypes.AttributeValue{
				"id":   &ddbtypes.AttributeValueMemberS{Value: "001"},
				"name": &ddbtypes.AttributeValueMemberS{Value: "Bulbasaur"},
			}, ccf.Item, "the item the error carries is mapped as it is")

			_, err = put(e, types.PutItemInput{
				TableName: new("pokemons"), Item: pokemon("002", "Impostor"),
				ConditionExpression: new("attribute_exists(id)"), ReturnValuesOnConditionCheckFailure: new("ALL_OLD"),
			})

			ccf, ok = errors.AsType[*ddbtypes.ConditionalCheckFailedException](err)
			require.True(t, ok)
			require.Nil(t, ccf.Item)
		})
	}
}

// The text DynamoDB gives an invalid ReturnValuesOnConditionCheckFailure, which PutItem and
// DeleteItem report.
func TestInvalidReturnValuesOnConditionCheckFailure(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: idKey("001"), ReturnValuesOnConditionCheckFailure: new("BOGUS")})
	requireError(t, err, "ValidationException", rvoccfMessage)

	_, err = del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("001"), ReturnValuesOnConditionCheckFailure: new("BOGUS")})
	requireError(t, err, "ValidationException", rvoccfMessage)
}

// Expressions that the native interpreter runs are registered on the engine's interpreter: one
// registered after the table was created takes effect, and a table the interpreter is activated for
// later takes it too.
func TestTheNativeInterpreterRunsTheConditionsAndUpdatesOfSingleItemOperations(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("001", "Bulbasaur")})
	require.NoError(t, err)

	e.ActivateNativeInterpreter()

	native := e.Native()
	native.AddMatcher("pokemons", interpreter.ExpressionTypeConditional, "always_false", func(_, _ map[string]*types.Item) bool { return false })
	native.AddMatcher("pokemons", interpreter.ExpressionTypeConditional, "always_true", func(_, _ map[string]*types.Item) bool { return true })
	native.AddUpdater("pokemons", "SET x = :v", func(item, values map[string]*types.Item) { item["x"] = values[":v"] })

	requireError(t, func() error {
		_, perr := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("002", "x"), ConditionExpression: new("always_false")})

		return perr
	}(), "ConditionalCheckFailedException", "The conditional request failed")

	requireError(t, func() error {
		_, derr := del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("001"), ConditionExpression: new("always_false")})

		return derr
	}(), "ConditionalCheckFailedException", "The conditional request failed")

	requireError(t, func() error {
		_, uerr := update(e, types.UpdateItemInput{
			TableName: new("pokemons"), Key: idKey("001"), UpdateExpression: "SET #n = :n", ConditionExpression: new("always_false"),
			ExpressionAttributeNames: map[string]string{"#n": "name"}, ExpressionAttributeValues: map[string]*types.Item{":n": str("x")},
		})

		return uerr
	}(), "ConditionalCheckFailedException", "The conditional request failed")

	_, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("003", "Squirtle"), ConditionExpression: new("always_true")})
	require.NoError(t, err)

	res, err := update(e, types.UpdateItemInput{
		TableName: new("pokemons"), Key: idKey("001"), UpdateExpression: "SET x = :v", ReturnValues: new("ALL_NEW"),
		ExpressionAttributeValues: map[string]*types.Item{":v": str("native")},
	})
	require.NoError(t, err)
	require.Equal(t, "native", *res.Item["x"].S, "the updater registered for the expression ran")

	// a native interpreter that is not the engine's own is the one the tables use
	other := interpreter.NewNativeInterpreter()
	other.AddMatcher("pokemons", interpreter.ExpressionTypeConditional, "always_false", func(_, _ map[string]*types.Item) bool { return true })
	e.SetNativeInterpreter(other)

	_, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("004", "Eevee"), ConditionExpression: new("always_false")})
	require.NoError(t, err, "the tables use the interpreter that was set")
}

// The capacity a single-item operation bills: the larger of the item a write replaces and the item it
// writes, the item a delete removes, the stored item a read returns whatever its projection (#243),
// and an invalid mode is an error that comes where DynamoDB Local reports it.
func TestSingleItemOperationsBillTheCapacityAsked(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	big := idKey("big")
	big["blob"] = &types.Item{S: new(string(make([]byte, 1500)))}

	res, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("1", "x"), ReturnConsumedCapacity: new("TOTAL")})
	require.NoError(t, err)
	require.Equal(t, "pokemons", res.Consumed.TableName)
	require.InDelta(t, 1.0, res.Consumed.CapacityUnits, 0)

	res, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: big, ReturnConsumedCapacity: new("TOTAL")})
	require.NoError(t, err)
	require.InDelta(t, 2.0, res.Consumed.CapacityUnits, 0, "a 1.5 KB item is 2 write units")

	res, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("big", "small"), ReturnConsumedCapacity: new("TOTAL")})
	require.NoError(t, err)
	require.InDelta(t, 2.0, res.Consumed.CapacityUnits, 0, "replacing a large item bills the large one")

	res, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("2", "x"), ReturnConsumedCapacity: new("INDEXES")})
	require.NoError(t, err)
	require.True(t, res.Consumed.Breakdown)
	require.InDelta(t, 1.0, res.Consumed.TableUnits, 0)

	res, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("3", "x"), ReturnConsumedCapacity: new("NONE")})
	require.NoError(t, err)
	require.Nil(t, res.Consumed)

	_, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: big})
	require.NoError(t, err)

	res, err = del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("big"), ReturnConsumedCapacity: new("TOTAL")})
	require.NoError(t, err)
	require.InDelta(t, 2.0, res.Consumed.CapacityUnits, 0, "a delete bills the item it removes")

	res, err = del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("nobody"), ReturnConsumedCapacity: new("TOTAL")})
	require.NoError(t, err)
	require.InDelta(t, 1.0, res.Consumed.CapacityUnits, 0)

	res, err = update(e, types.UpdateItemInput{
		TableName: new("pokemons"), Key: idKey("1"), UpdateExpression: "SET x = :v", ReturnConsumedCapacity: new("TOTAL"),
		ExpressionAttributeValues: map[string]*types.Item{":v": str("y")},
	})
	require.NoError(t, err)
	require.InDelta(t, 1.0, res.Consumed.CapacityUnits, 0)

	res, err = get(e, "pokemons", idKey("1"), func(r *GetItem) { r.ReturnConsumedCapacity = "TOTAL" })
	require.NoError(t, err)
	require.InDelta(t, 0.5, res.Consumed.CapacityUnits, 0, "an eventually consistent read of 4 KB or less is half a unit")

	res, err = get(e, "pokemons", idKey("1"), func(r *GetItem) { r.ReturnConsumedCapacity, r.ConsistentRead = "TOTAL", true })
	require.NoError(t, err)
	require.InDelta(t, 1.0, res.Consumed.CapacityUnits, 0)

	res, err = get(e, "pokemons", idKey("nobody"), func(r *GetItem) { r.ReturnConsumedCapacity, r.ConsistentRead = "TOTAL", true })
	require.NoError(t, err)
	require.Empty(t, res.Item)
	require.InDelta(t, 1.0, res.Consumed.CapacityUnits, 0, "a missing item is billed by its key")

	// the projection does not change what is billed: the stored item is read
	_, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: big})
	require.NoError(t, err)

	res, err = get(e, "pokemons", idKey("big"), func(r *GetItem) {
		r.ReturnConsumedCapacity, r.Projection, r.ExpressionSent = "TOTAL", new("id"), true
	})
	require.NoError(t, err)
	require.Equal(t, idKey("big"), res.Item)
	require.InDelta(t, 0.5, res.Consumed.CapacityUnits, 0)

	// A stored item of 5 KB is 2 read units of 4 KB, billed 1.0 eventually consistent and 2.0 strongly
	// consistent, and the projection of its id alone, a few bytes, must not lower that.
	huge := idKey("huge")
	huge["blob"] = &types.Item{S: new(string(make([]byte, 5*1024)))}

	_, err = put(e, types.PutItemInput{TableName: new("pokemons"), Item: huge})
	require.NoError(t, err)

	for _, consistent := range []bool{false, true} {
		res, err = get(e, "pokemons", idKey("huge"), func(r *GetItem) {
			r.ReturnConsumedCapacity, r.Projection, r.ExpressionSent, r.ConsistentRead = "TOTAL", new("id"), true, consistent
		})
		require.NoError(t, err)
		require.Equal(t, idKey("huge"), res.Item, "the answer is projected")

		want := 1.0
		if consistent {
			want = 2.0
		}

		require.InDelta(t, want, res.Consumed.CapacityUnits, 0, "a projected read bills the stored item (consistent: %t)", consistent)
	}

	// an invalid mode: a read reports it after the read answered, a write where core reports it
	_, err = get(e, "pokemons", idKey("1"), func(r *GetItem) { r.ReturnConsumedCapacity = "BOGUS" })
	requireError(t, err, "ValidationException", "Value 'BOGUS' at 'returnConsumedCapacity'")

	_, err = get(e, "missing", idKey("1"), func(r *GetItem) { r.ReturnConsumedCapacity = "BOGUS" })
	requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")

	_, err = get(e, "pokemons", map[string]*types.Item{}, func(r *GetItem) { r.ReturnConsumedCapacity = "BOGUS" })
	requireError(t, err, "ValidationException", "The number of conditions on the keys is invalid")

	_, err = del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("1"), ReturnConsumedCapacity: new("BOGUS")})
	requireError(t, err, "ValidationException", "Value 'BOGUS' at 'returnConsumedCapacity'")

	_, err = update(e, types.UpdateItemInput{
		TableName: new("pokemons"), Key: idKey("1"), UpdateExpression: "SET x = :v", ReturnConsumedCapacity: new("BOGUS"),
		ExpressionAttributeValues: map[string]*types.Item{":v": str("bogus")},
	})
	requireError(t, err, "ValidationException", "Value 'BOGUS' at 'returnConsumedCapacity'")

	update1, err := get(e, "pokemons", idKey("1"), nil)
	require.NoError(t, err)
	require.Equal(t, "y", *update1.Item["x"].S, "an UpdateItem that failed on its capacity mode did not write")

	require.Equal(t, 1, countOf(t, e, "pokemons", "1"), "a request that failed on its capacity mode did not write")
}

func countOf(t *testing.T, e *Engine, table, id string) int {
	t.Helper()

	e.Lock()
	defer e.Unlock()

	tbl, err := e.GetTable(table)
	require.NoError(t, err)

	n := 0

	for _, item := range tbl.Data {
		if item["id"] != nil && *item["id"].S == id {
			n++
		}
	}

	return n
}

// Every operation waits for the client lock (D7), and the Locked variants, which BatchWriteItem calls
// while it holds it, do not take it.
func TestSingleItemOperationsTakeTheClientLockUnlessLocked(t *testing.T) {
	operations := map[string]func(e *Engine){
		"PutItem": func(e *Engine) { _, _ = put(e, types.PutItemInput{TableName: new("pokemons"), Item: idKey("1")}) },
		"DeleteItem": func(e *Engine) {
			_, _ = del(e, types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("1")})
		},
		"UpdateItem": func(e *Engine) { _, _ = update(e, types.UpdateItemInput{TableName: new("pokemons"), Key: idKey("1")}) },
		"GetItem":    func(e *Engine) { _, _ = get(e, "pokemons", idKey("1"), nil) },
	}

	for name, operation := range operations {
		t.Run(name+" waits", func(t *testing.T) {
			e := pokemonsEngine(t, sdkmap.EmptyAsNil)

			e.Lock()

			done := make(chan struct{})

			go func() {
				operation(e)
				close(done)
			}()

			select {
			case <-done:
				e.Unlock()
				t.Fatal("the operation returned while the client lock was held")
			case <-time.After(50 * time.Millisecond):
			}

			e.Unlock()

			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("the operation did not return after the client lock was released")
			}

			require.True(t, e.TryLock(), "the operation released the lock")
			e.Unlock()
		})
	}

	lockedOperations := map[string]func(e *Engine){
		"PutItemLocked": func(e *Engine) {
			in := types.PutItemInput{TableName: new("pokemons"), Item: idKey("1")}
			_ = e.PutItemLocked(putRequest(&in), func() types.PutItemInput { return in }, ignore)
		},
		"DeleteItemLocked": func(e *Engine) {
			in := types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("1")}
			_ = e.DeleteItemLocked(deleteRequest(&in), func() types.DeleteItemInput { return in }, ignore)
		},
	}

	for name, operation := range lockedOperations {
		t.Run(name+" runs under the lock of its caller", func(t *testing.T) {
			e := pokemonsEngine(t, sdkmap.EmptyAsNil)

			e.Lock()

			done := make(chan struct{})

			go func() {
				operation(e)
				close(done)
			}()

			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("the Locked variant waited for a lock that its caller holds")
			}

			require.False(t, e.TryLock(), "and it left the lock to its caller")
			e.Unlock()
		})
	}
}

// load, key and done are front-end code that the engine runs under the client lock (D7): done maps an
// item that can be the stored one, and the mapping must not race with a writer.
func TestLoadAndDoneRunUnderTheClientLock(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	seen := map[string]bool{}

	// held says the lock is taken, as the engine took it, without keeping it
	held := func(where string) {
		locked := !e.TryLock()
		if !locked {
			e.Unlock()
		}

		seen[where] = locked
	}

	in := types.PutItemInput{TableName: new("pokemons"), Item: idKey("1")}
	require.NoError(t, e.PutItem(putRequest(&in), func() types.PutItemInput { held("PutItem load"); return in }, func(Result) { held("PutItem done") }))

	delIn := types.DeleteItemInput{TableName: new("pokemons"), Key: idKey("1")}
	require.NoError(t, e.DeleteItem(deleteRequest(&delIn), func() types.DeleteItemInput { held("DeleteItem load"); return delIn }, func(Result) { held("DeleteItem done") }))

	require.NoError(t, e.PutItem(putRequest(&in), func() types.PutItemInput { return in }, ignore))

	upIn := types.UpdateItemInput{TableName: new("pokemons"), Key: idKey("1"), UpdateExpression: "SET hp = :v", ExpressionAttributeValues: map[string]*types.Item{":v": str("20")}}
	require.NoError(t, e.UpdateItem(
		&Request{Table: upIn.TableName},
		func() types.UpdateItemInput { held("UpdateItem load"); return upIn },
		func(Result) { held("UpdateItem done") },
	))

	require.NoError(t, e.GetItem(
		&GetItem{Request: Request{Table: new("pokemons")}},
		func() map[string]*types.Item { held("GetItem key"); return idKey("1") },
		func(Result) { held("GetItem done") },
	))

	require.Equal(t, map[string]bool{
		"PutItem load": true, "PutItem done": true,
		"DeleteItem load": true, "DeleteItem done": true,
		"UpdateItem load": true, "UpdateItem done": true,
		"GetItem key": true, "GetItem done": true,
	}, seen, "every callback ran, and under the lock")
}

// A GetItem that reads the item it answers in done, while an UpdateItem rewrites it, is the case that
// failed when the answer was mapped after the lock was released. Run with -race.
func TestAnswerMappedInDoneDoesNotRaceAWriter(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	in := types.PutItemInput{TableName: new("pokemons"), Item: map[string]*types.Item{"id": str("1"), "hp": str("0")}}
	require.NoError(t, e.PutItem(putRequest(&in), func() types.PutItemInput { return in }, ignore))

	const rounds = 300

	var wg sync.WaitGroup

	// The goroutines report through the channel and the test asserts after they are done: a failed
	// require in a goroutine other than the test's does not stop the test.
	errs := make(chan error, 2*rounds)

	wg.Add(2)

	go func() {
		defer wg.Done()

		for range rounds {
			up := types.UpdateItemInput{
				TableName:                 new("pokemons"),
				Key:                       idKey("1"),
				UpdateExpression:          "SET hp = :v, extra = :v",
				ExpressionAttributeValues: map[string]*types.Item{":v": str("x")},
				ReturnValues:              new("ALL_NEW"),
			}

			errs <- e.UpdateItem(&Request{Table: up.TableName}, func() types.UpdateItemInput { return up }, ignore)
		}
	}()

	go func() {
		defer wg.Done()

		for range rounds {
			errs <- e.GetItem(
				&GetItem{Request: Request{Table: new("pokemons")}},
				func() map[string]*types.Item { return idKey("1") },
				func(res Result) {
					for _, value := range res.Item {
						_ = *value.S
					}
				},
			)
		}
	}()

	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
}

// An UpdateItem bills the larger of the item before and the item after: a shrunk item is billed as it
// was, and a grown one as it became.
func TestUpdateItemBillsTheLargerOfTheItemBeforeAndAfter(t *testing.T) {
	// 7 bytes of names and id ("id", "big", "xl"), so this item is 100 bytes under 20 KB: 20 write units
	big := strings.Repeat("x", 20*1024-7-100)

	bill := func(e *Engine, value string) float64 {
		t.Helper()

		res, err := update(e, types.UpdateItemInput{
			TableName:                 new("pokemons"),
			Key:                       idKey("big"),
			UpdateExpression:          "SET xl = :v",
			ExpressionAttributeValues: map[string]*types.Item{":v": str(value)},
			ReturnConsumedCapacity:    new("TOTAL"),
		})
		require.NoError(t, err)

		return res.Consumed.CapacityUnits
	}

	seed := func(e *Engine, value string) {
		t.Helper()

		_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: map[string]*types.Item{"id": str("big"), "xl": str(value)}})
		require.NoError(t, err)
	}

	t.Run("big to small is billed as the big one", func(t *testing.T) {
		e := pokemonsEngine(t, sdkmap.EmptyAsNil)
		seed(e, big)

		require.InDelta(t, 20, bill(e, "x"), 0, "the item before")
	})

	t.Run("small to big is billed as the big one", func(t *testing.T) {
		e := pokemonsEngine(t, sdkmap.EmptyAsNil)
		seed(e, "x")

		require.InDelta(t, 20, bill(e, big), 0, "the item after")
	})

	t.Run("small to small is one unit", func(t *testing.T) {
		e := pokemonsEngine(t, sdkmap.EmptyAsNil)
		seed(e, "x")

		require.InDelta(t, 1, bill(e, "y"), 0)
	})
}
