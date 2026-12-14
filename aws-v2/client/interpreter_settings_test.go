package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/interpreter"
)

// SetInterpreter takes any Interpreter but a nil one, and GetNativeInterpreter returns the native
// one it set (#250, #297). The engine tests hold how a setting reaches every table.

// fakeInterpreter is an Interpreter that is not *interpreter.Native (#297).
type fakeInterpreter struct {
	matches int
	updates int
}

func (f *fakeInterpreter) Match(interpreter.MatchInput) (bool, error) {
	f.matches++

	return false, nil
}

func (f *fakeInterpreter) Update(interpreter.UpdateInput) error {
	f.updates++

	return nil
}

func TestSetInterpreterAcceptsAnyInterpreter(t *testing.T) {
	ctx := context.Background()
	c := NewClient()
	fake := &fakeInterpreter{}

	require.NoError(t, AddTable(ctx, c, "before", "id", ""))

	require.NotPanics(t, func() { c.SetInterpreter(fake) })

	require.NoError(t, AddTable(ctx, c, "after", "id", ""))
	c.ActivateNativeInterpreter()

	for _, name := range []string{"before", "after"} {
		_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
			TableName:           aws.String(name),
			Item:                idItem("1"),
			ConditionExpression: aws.String("attribute_not_exists(id)"),
		})
		require.Error(t, err, "the custom interpreter rejects the condition in %q", name)
	}

	require.Equal(t, 2, fake.matches)
	require.Nil(t, c.GetNativeInterpreter(), "no *Native is in use")
}

func TestSetInterpreterRejectsNilInterfaces(t *testing.T) {
	c := NewClient()

	require.PanicsWithValue(t, "invalid interpreter type", func() { c.SetInterpreter(nil) })
}

func TestSetInterpreterRejectsTypedNilPointers(t *testing.T) {
	c := NewClient()

	require.PanicsWithValue(t, "invalid interpreter type", func() { c.SetInterpreter((*interpreter.Language)(nil)) })
	require.PanicsWithValue(t, "invalid interpreter type", func() { c.SetInterpreter((*fakeInterpreter)(nil)) })
}

func TestSetInterpreterNativeAgainReturnsIt(t *testing.T) {
	c := NewClient()
	native := interpreter.NewNativeInterpreter()

	c.SetInterpreter(&fakeInterpreter{})
	c.SetInterpreter(native)

	require.Same(t, native, c.GetNativeInterpreter())
}
