package client

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The SDK replaces a nil input with an empty one in every operation, so a nil
// input must behave like the empty one and never panic. The test finds the
// operations by reflection: any method taking (ctx, *XxxInput, ...opts) is
// covered, including operations added later.
func TestClientTreatsNilInputAsEmpty(t *testing.T) {
	ctx := reflect.ValueOf(context.Background())
	clientType := reflect.TypeOf(NewClient())
	ops := map[string]bool{}

	for i := range clientType.NumMethod() {
		method := clientType.Method(i)

		inputType, ok := operationInputType(method.Type, 1)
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

			require.Equal(t, errorText(empty[1]), errorText(withNil[1]))
			require.Equal(t, empty[0].Interface(), withNil[0].Interface())
		})
	}

	require.NotEmpty(t, ops, "no operation found by reflection")

	// Every operation of the FakeClient interface must be covered above, and
	// the client must not carry an input-taking method the interface lacks.
	require.Equal(t, fakeClientOperations(), ops,
		"the operations found on Client differ from those of FakeClient")
}

// fakeClientOperations lists, by reflection on the FakeClient interface, the
// methods shaped (ctx, *XxxInput, ...opts).
func fakeClientOperations() map[string]bool {
	fakeType := reflect.TypeOf((*FakeClient)(nil)).Elem()
	ops := map[string]bool{}

	for i := range fakeType.NumMethod() {
		method := fakeType.Method(i)

		if _, ok := operationInputType(method.Type, 0); ok {
			ops[method.Name] = true
		}
	}

	return ops
}

// operationInputType returns the input type of a client operation, which has
// the shape func(context.Context, *XxxInput, ...opts) (*XxxOutput, error).
// recv is 1 for a method taken from a concrete type, whose first parameter is
// the receiver, and 0 for a method of an interface type.
func operationInputType(fn reflect.Type, recv int) (reflect.Type, bool) {
	if fn.NumIn() < recv+2 || fn.NumOut() != 2 || fn.In(recv) != reflect.TypeOf((*context.Context)(nil)).Elem() {
		return nil, false
	}

	input := fn.In(recv + 1)
	if input.Kind() != reflect.Pointer || !strings.HasSuffix(input.Elem().Name(), "Input") {
		return nil, false
	}

	return input, true
}

func errorText(v reflect.Value) string {
	if v.IsNil() {
		return ""
	}

	return v.Interface().(error).Error()
}
