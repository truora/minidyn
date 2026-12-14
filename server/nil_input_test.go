package server

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A Go program that calls Client directly may pass a nil request. Like the client of the SDK, and
// like aws-v2/client, Client answers it as the empty request, with the same output and error, and
// never panics. Over HTTP the request is always decoded into a value, so this is only for direct
// callers. The test finds the operations by reflection, so an operation added later with the same
// shape, (ctx, *XxxInput), is covered; the list below checks that none of today's is skipped.
func TestClientTreatsNilInputAsEmpty(t *testing.T) {
	ctx := reflect.ValueOf(context.Background())
	clientType := reflect.TypeOf(NewClient())
	ops := map[string]bool{}

	for i := range clientType.NumMethod() {
		method := clientType.Method(i)

		inputType, ok := clientOperationInput(method.Type)
		if !ok {
			continue
		}

		ops[method.Name] = true

		t.Run(method.Name, func(t *testing.T) {
			call := func(input reflect.Value) []reflect.Value {
				// A fresh client per call keeps the two calls independent.
				return reflect.ValueOf(NewClient()).MethodByName(method.Name).Call([]reflect.Value{ctx, input})
			}

			var empty []reflect.Value

			require.NotPanics(t, func() { empty = call(reflect.New(inputType.Elem())) })

			var withNil []reflect.Value

			require.NotPanics(t, func() { withNil = call(reflect.Zero(inputType)) })

			require.Equal(t, errorOf(empty[1]), errorOf(withNil[1]))
			require.Equal(t, empty[0].Interface(), withNil[0].Interface())
		})
	}

	for _, op := range []string{
		"CreateTable", "UpdateTable", "DeleteTable", "DescribeTable", "ListTables",
		"PutItem", "DeleteItem", "UpdateItem", "GetItem", "Query", "Scan",
		"BatchWriteItem", "BatchGetItem", "TransactWriteItems", "TransactGetItems",
	} {
		require.True(t, ops[op], "%s was not found by reflection", op)
	}
}

// clientOperationInput returns the request type of a Client operation, a method shaped
// func(*Client, context.Context, *XxxInput) (*XxxOutput, error).
func clientOperationInput(fn reflect.Type) (reflect.Type, bool) {
	if fn.NumIn() != 3 || fn.NumOut() != 2 || fn.In(1) != reflect.TypeFor[context.Context]() {
		return nil, false
	}

	input := fn.In(2)
	if input.Kind() != reflect.Pointer || !strings.HasSuffix(input.Elem().Name(), "Input") {
		return nil, false
	}

	return input, true
}

func errorOf(v reflect.Value) string {
	if v.IsNil() {
		return ""
	}

	return v.Interface().(error).Error()
}
