package language

import (
	"testing"

	"github.com/truora/minidyn/types"
)

func TestMapToObjectEmptyBinary(t *testing.T) {
	obj, err := MapToObject(&types.Item{B: []byte{}})
	if err != nil {
		t.Fatal(err)
	}

	bin, ok := obj.(*Binary)
	if !ok {
		t.Fatalf("expected a binary, got %T", obj)
	}

	if bin.Value == nil || len(bin.Value) != 0 {
		t.Fatalf("expected an empty non-nil value, got %#v", bin.Value)
	}

	if back := bin.ToDynamoDB(); back.B == nil || len(back.B) != 0 {
		t.Fatalf("expected an empty non-nil B back, got %#v", back.B)
	}
}

func TestMapToObjectNilBinaryIsNotABinary(t *testing.T) {
	if _, err := MapToObject(&types.Item{}); err == nil {
		t.Fatal("an item with no value must stay unsupported")
	}
}
