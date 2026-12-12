package server

import (
	"fmt"
	"hash/fnv"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
)

// notModeled are the fields that one side of a conversion has and the other does not, by "path of
// the field". The adapter of the differential test cannot carry them, so a case that sets one
// would test nothing; this list is the explicit, reviewed set of those, each with the reason. It
// is empty today: the server's request types have every field of the SDK's, and the SDK's output
// types have every field of the server's.
var notModeled = map[string]string{}

// maxFieldDepth is how deep the walker goes into a request or an output. A type that is deeper
// fails the test, so that a field is never skipped for being too far down.
const maxFieldDepth = 12

var (
	sdkAttributeValue = reflect.TypeOf((*ddbtypes.AttributeValue)(nil)).Elem()
	srvAttributeValue = reflect.TypeOf((*AttributeValue)(nil))
)

// pathNumber is a number, from 1 to 1000, that depends on the path of a leaf only.
func pathNumber(path string) uint64 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(path))

	return uint64(h.Sum32()%1000) + 1
}

// fillValue sets every exported field of v with a value that is derived from its path, so that two
// leaves never hold the same value by chance: a string is its own path, a number or a time is a
// hash of it, a bool is true, a map has one entry (whose key is the path with "{key}") and a slice
// one element. An attribute value, of the SDK or of the server, is a string with the path. A
// type deeper than maxFieldDepth fails the test.
func fillValue(t *testing.T, v reflect.Value, path string, depth int) {
	t.Helper()

	if depth > maxFieldDepth {
		t.Fatalf("%s is deeper than %d levels: raise maxFieldDepth or the walker skips fields", path, maxFieldDepth)
	}

	switch v.Kind() {
	case reflect.String:
		v.SetString(path)
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(int64(pathNumber(path)))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(pathNumber(path))
	case reflect.Float32, reflect.Float64:
		v.SetFloat(float64(pathNumber(path)))
	case reflect.Pointer:
		if v.Type() == srvAttributeValue {
			s := path
			v.Set(reflect.ValueOf(&AttributeValue{S: &s}))

			return
		}

		v.Set(reflect.New(v.Type().Elem()))
		fillValue(t, v.Elem(), path, depth+1)
	case reflect.Slice:
		s := reflect.MakeSlice(v.Type(), 1, 1)
		fillValue(t, s.Index(0), path+"[]", depth+1)
		v.Set(s)
	case reflect.Map:
		m := reflect.MakeMap(v.Type())
		k := reflect.New(v.Type().Key()).Elem()
		fillValue(t, k, path+"{key}", depth+1)

		e := reflect.New(v.Type().Elem()).Elem()
		fillValue(t, e, path+"{}", depth+1)
		m.SetMapIndex(k, e)
		v.Set(m)
	case reflect.Interface:
		if v.Type() != sdkAttributeValue {
			t.Fatalf("%s: the walker does not know the interface %s", path, v.Type())
		}

		v.Set(reflect.ValueOf(&ddbtypes.AttributeValueMemberS{Value: path}))
	case reflect.Struct:
		if v.Type() == reflect.TypeOf(time.Time{}) {
			v.Set(reflect.ValueOf(time.Unix(int64(pathNumber(path)), 0)))

			return
		}

		for i := range v.NumField() {
			if f := v.Type().Field(i); f.IsExported() {
				fillValue(t, v.Field(i), path+"."+f.Name, depth+1)
			}
		}
	default:
		t.Fatalf("%s: the walker does not know the kind %s", path, v.Kind())
	}
}

// scalarLeaf is the value of a string, bool, number, time or attribute value, in a form that does
// not depend on its type. It reports false for a value that holds others, and for a nil one.
func scalarLeaf(v reflect.Value) (any, bool) {
	switch v.Kind() {
	case reflect.Interface:
		if s, ok := v.Interface().(*ddbtypes.AttributeValueMemberS); ok && !v.IsNil() {
			return "attribute value " + s.Value, true
		}
	case reflect.Pointer:
		if s, ok := v.Interface().(*AttributeValue); ok && s != nil && s.S != nil {
			return "attribute value " + *s.S, true
		}
	case reflect.Struct:
		if tm, ok := v.Interface().(time.Time); ok {
			return tm.Unix(), true
		}
	case reflect.String:
		return v.String(), true
	case reflect.Bool:
		return v.Bool(), true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int(), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return int64(v.Uint()), true
	case reflect.Float32, reflect.Float64:
		return v.Float(), true
	}

	return nil, false
}

// leaves collects the value of every leaf that is set under v, by path, in a form that does not
// depend on the type that holds it: a named string is a string, any integer is an int64, an
// attribute value is the string it holds.
func leaves(t *testing.T, v reflect.Value, path string, depth int, out map[string]any) {
	t.Helper()

	if depth > maxFieldDepth {
		t.Fatalf("%s is deeper than %d levels: raise maxFieldDepth or the walker skips fields", path, maxFieldDepth)
	}

	if leaf, ok := scalarLeaf(v); ok {
		out[path] = leaf

		return
	}

	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			leaves(t, v.Elem(), path, depth+1, out)
		}
	case reflect.Slice:
		for i := range v.Len() {
			leaves(t, v.Index(i), path+"[]", depth+1, out)
		}
	case reflect.Map:
		for _, k := range v.MapKeys() {
			leaves(t, k, path+"{key}", depth+1, out)
			leaves(t, v.MapIndex(k), path+"{}", depth+1, out)
		}
	case reflect.Interface:
		requireNilInterface(t, v, path)
	case reflect.Struct:
		for i := range v.NumField() {
			if f := v.Type().Field(i); f.IsExported() {
				leaves(t, v.Field(i), path+"."+f.Name, depth+1, out)
			}
		}
	default:
		t.Fatalf("%s: the walker does not know the kind %s", path, v.Kind())
	}
}

// requireNilInterface fails the test for an interface that holds anything. An attribute value that
// holds a string was taken by scalarLeaf, so any other, but nil, is a member that fillValue does
// not set.
func requireNilInterface(t *testing.T, v reflect.Value, path string) {
	t.Helper()

	if !v.IsNil() {
		t.Fatalf("%s: an interface holds %T, and the walker knows only a nil one or *AttributeValueMemberS", path, v.Interface())
	}
}

// dropped fills every field of from, converts it with convert, and returns the paths of the
// leaves that did not arrive in the result with the same value, unless the path is in notModeled.
// It records in used the notModeled paths it skipped.
func dropped(t *testing.T, name string, from any, convert func() any, used map[string]bool) []string {
	t.Helper()

	fillValue(t, reflect.ValueOf(from).Elem(), name, 0)

	want, got := map[string]any{}, map[string]any{}
	leaves(t, reflect.ValueOf(from).Elem(), name, 0, want)
	leaves(t, reflect.ValueOf(convert()).Elem(), name, 0, got)

	var out []string

	for path, w := range want {
		if _, ok := notModeled[path]; ok {
			used[path] = true

			continue
		}

		g, ok := got[path]

		switch {
		case !ok:
			out = append(out, path+" is dropped")
		case !reflect.DeepEqual(w, g):
			out = append(out, fmt.Sprintf("%s is %v, was %v", path, g, w))
		}
	}

	sort.Strings(out)

	return out
}

// TestDroppedFindsAFieldThatIsDroppedOrChanged is the check on the check: a field the conversion
// leaves out, one it changes, and one inside a map of structs are reported.
func TestDroppedFindsAFieldThatIsDroppedOrChanged(t *testing.T) {
	in := &dynamodb.BatchGetItemInput{}
	assert.Empty(t, dropped(t, "BatchGetItem", in, func() any { return toSrvBatchGet(in) }, map[string]bool{}))

	in = &dynamodb.BatchGetItemInput{}
	got := dropped(t, "BatchGetItem", in, func() any {
		srv := toSrvBatchGet(in)
		srv.ReturnConsumedCapacity = ""

		for k, v := range srv.RequestItems {
			v.ProjectionExpression = nil
			srv.RequestItems[k] = v
		}

		for k, v := range srv.RequestItems {
			if len(v.Keys) > 0 {
				for name := range v.Keys[0] {
					v.Keys[0][name] = &AttributeValue{S: ptrTo("another")}
				}
			}

			srv.RequestItems[k] = v
		}

		return srv
	}, map[string]bool{})

	assert.Contains(t, got, "BatchGetItem.ReturnConsumedCapacity is , was BatchGetItem.ReturnConsumedCapacity")
	assert.Contains(t, got, "BatchGetItem.RequestItems{}.ProjectionExpression is dropped")
	assert.Contains(t, got, "BatchGetItem.RequestItems{}.Keys[]{} is attribute value another, was attribute value BatchGetItem.RequestItems{}.Keys[]{}")
	assert.Len(t, got, 3)
}

func ptrTo[T any](v T) *T { return &v }

// TestAdapterMapsEveryField fills every field of each SDK request with a value of its own,
// converts it the way the differential test does, and fails if a field is dropped or changed on
// the server's request. It does the same from every output of the server to the SDK's output,
// which is what the test compares. A case of the differential test that sets a field the adapter
// drops would otherwise compare two runs of a request that is not the one it says.
func TestAdapterMapsEveryField(t *testing.T) {
	type conv struct {
		name string
		from any
		to   func(any) any
	}

	// The outputs of CreateTable, UpdateTable, DescribeTable and DeleteTable are not here: each
	// carries the SDK's own *TableDescription, unchanged, inside unsetFieldsOmitted, so there is no
	// field mapping to check. If the server's type for it changes, srvDescription's type assertion
	// panics.
	cases := []conv{
		{"CreateTable", &dynamodb.CreateTableInput{}, func(in any) any { return toSrvCreateTable(in.(*dynamodb.CreateTableInput)) }},
		{"UpdateTable", &dynamodb.UpdateTableInput{}, func(in any) any { return toSrvUpdateTable(in.(*dynamodb.UpdateTableInput)) }},
		{"DescribeTable", &dynamodb.DescribeTableInput{}, func(in any) any { return toSrvDescribeTable(in.(*dynamodb.DescribeTableInput)) }},
		{"DeleteTable", &dynamodb.DeleteTableInput{}, func(in any) any { return toSrvDeleteTable(in.(*dynamodb.DeleteTableInput)) }},
		{"ListTables", &dynamodb.ListTablesInput{}, func(in any) any { return toSrvListTables(in.(*dynamodb.ListTablesInput)) }},
		{"PutItem", &dynamodb.PutItemInput{}, func(in any) any { return toSrvPut(in.(*dynamodb.PutItemInput)) }},
		{"GetItem", &dynamodb.GetItemInput{}, func(in any) any { return toSrvGet(in.(*dynamodb.GetItemInput)) }},
		{"UpdateItem", &dynamodb.UpdateItemInput{}, func(in any) any { return toSrvUpdate(in.(*dynamodb.UpdateItemInput)) }},
		{"DeleteItem", &dynamodb.DeleteItemInput{}, func(in any) any { return toSrvDelete(in.(*dynamodb.DeleteItemInput)) }},
		{"Query", &dynamodb.QueryInput{}, func(in any) any { return toSrvQuery(in.(*dynamodb.QueryInput)) }},
		{"Scan", &dynamodb.ScanInput{}, func(in any) any { return toSrvScan(in.(*dynamodb.ScanInput)) }},
		{"BatchGetItem", &dynamodb.BatchGetItemInput{}, func(in any) any { return toSrvBatchGet(in.(*dynamodb.BatchGetItemInput)) }},
		{"BatchWriteItem", &dynamodb.BatchWriteItemInput{}, func(in any) any { return toSrvBatchWrite(in.(*dynamodb.BatchWriteItemInput)) }},
		{"TransactGetItems", &dynamodb.TransactGetItemsInput{}, func(in any) any { return toSrvTransactGet(in.(*dynamodb.TransactGetItemsInput)) }},
		{"TransactWriteItems", &dynamodb.TransactWriteItemsInput{}, func(in any) any { return toSrvTransactWrite(in.(*dynamodb.TransactWriteItemsInput)) }},
		{"ListTablesOutput", &ListTablesOutput{}, func(out any) any { return fromSrvListTables(out.(*ListTablesOutput)) }},
		{"PutItemOutput", &PutItemOutput{}, func(out any) any { return fromSrvPut(out.(*PutItemOutput)) }},
		{"GetItemOutput", &GetItemOutput{}, func(out any) any { return fromSrvGet(out.(*GetItemOutput)) }},
		{"UpdateItemOutput", &UpdateItemOutput{}, func(out any) any { return fromSrvUpdate(out.(*UpdateItemOutput)) }},
		{"DeleteItemOutput", &DeleteItemOutput{}, func(out any) any { return fromSrvDelete(out.(*DeleteItemOutput)) }},
		{"QueryOutput", &QueryOutput{}, func(out any) any { return fromSrvQuery(out.(*QueryOutput)) }},
		{"ScanOutput", &ScanOutput{}, func(out any) any { return fromSrvScan(out.(*ScanOutput)) }},
		{"BatchGetItemOutput", &BatchGetItemOutput{}, func(out any) any { return fromSrvBatchGet(out.(*BatchGetItemOutput)) }},
		{"BatchWriteItemOutput", &BatchWriteItemOutput{}, func(out any) any { return fromSrvBatchWrite(out.(*BatchWriteItemOutput)) }},
		{"TransactGetItemsOutput", &TransactGetItemsOutput{}, func(out any) any { return fromSrvTransactGet(out.(*TransactGetItemsOutput)) }},
		{"TransactWriteItemsOutput", &TransactWriteItemsOutput{}, func(out any) any { return fromSrvTransactWrite(out.(*TransactWriteItemsOutput)) }},
	}

	used := map[string]bool{}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, problem := range dropped(t, tc.name, tc.from, func() any { return tc.to(tc.from) }, used) {
				assert.Fail(t, "the adapter loses a field", problem)
			}
		})
	}

	for path := range notModeled {
		assert.True(t, used[path], "notModeled lists %q, which no case reaches", path)
	}
}
