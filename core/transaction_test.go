package core

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

func TestTransactionCanceledMessage(t *testing.T) {
	c := require.New(t)

	codes := []string{"None", "ConditionalCheckFailed", "None"}
	c.Equal(
		"Transaction cancelled, please refer cancellation reasons for specific reasons [None, ConditionalCheckFailed, None]",
		TransactionCanceledMessage(codes),
	)
}

func TestConditionalCheckFailedReasonMessageDependsOnTheKind(t *testing.T) {
	require.Equal(t, "The conditional request failed.", ConditionalCheckFailedReasonMessage(TransactItemConditionCheck))

	for _, kind := range []TransactItemKind{TransactItemPut, TransactItemUpdate, TransactItemDelete} {
		require.Equal(t, "The conditional request failed", ConditionalCheckFailedReasonMessage(kind))
	}
}

func TestTransactItemReason(t *testing.T) {
	validation := cancellingError{
		inner: types.NewError("ValidationException", "bad key"+types.Detail("field", "id"), nil),
		code:  CancellationReasonCodeValidationError,
	}
	item := map[string]*types.Item{"id": {S: new("1")}}

	tests := []struct {
		name string
		kind TransactItemKind
		err  error
		want CancellationReason
		ok   bool
	}{
		{"validation error", TransactItemDelete, validation, CancellationReason{Code: "ValidationError", Message: "bad key"}, true},
		{
			"failed condition", TransactItemConditionCheck,
			&types.ConditionalCheckFailedException{MessageText: "x", Item: item},
			CancellationReason{Code: "ConditionalCheckFailed", Message: "The conditional request failed.", Item: item},
			true,
		},
		{
			"failed condition of a write", TransactItemPut,
			&types.ConditionalCheckFailedException{MessageText: "x"},
			CancellationReason{Code: "ConditionalCheckFailed", Message: "The conditional request failed"},
			true,
		},
		{"error of the request", TransactItemPut, types.NewError("ValidationException", "bad", nil), CancellationReason{}, false},
		{"plain error", TransactItemPut, errors.New("boom"), CancellationReason{}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := TransactItemReason(tt.kind, tt.err)
			require.Equal(t, tt.ok, ok)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestTableTransactTarget(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	id, ok := table.TransactTarget(map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}})
	require.True(t, ok)
	require.Equal(t, table.Name+"|"+encS("001")+encS("Bulbasaur"), id)

	for name, key := range map[string]map[string]*types.Item{
		"a key of the wrong type":  {"id": {N: new("1")}, "name": {S: new("a")}},
		"a key without attributes": {},
	} {
		id, ok = table.TransactTarget(key)
		require.False(t, ok, name)
		require.Empty(t, id, name)
	}
}

func TestTransactCancellation(t *testing.T) {
	c := NewTransactCancellation(3)
	require.False(t, c.Failed())

	c.Set(2, CancellationReason{Code: "ValidationError", Message: "m"})
	c.Set(0, CancellationReason{Code: "ConditionalCheckFailed"})
	require.True(t, c.Failed())
	require.Equal(t, []CancellationReason{
		{Code: "ConditionalCheckFailed"},
		{Code: "None"},
		{Code: "ValidationError", Message: "m"},
	}, c.Reasons())
	require.Equal(t,
		"Transaction cancelled, please refer cancellation reasons for specific reasons [ConditionalCheckFailed, None, ValidationError]",
		c.Message())
}

// fakeTransactWrite is a TransactWrite whose items are scripted: the target of each, and what
// applying it does.
type fakeTransactWrite struct {
	targets  []string // "" is an item with no target
	failures map[int]CancellationReason
	errs     map[int]error
	applied  []int
	rewinds  []int // the number of items applied when the state was rewound
}

func (f *fakeTransactWrite) Target(i int) (string, bool) { return f.targets[i], f.targets[i] != "" }

func (f *fakeTransactWrite) Rewind() { f.rewinds = append(f.rewinds, len(f.applied)) }

func (f *fakeTransactWrite) Apply(i int) (CancellationReason, bool, error) {
	f.applied = append(f.applied, i)

	if err := f.errs[i]; err != nil {
		return CancellationReason{}, false, err
	}

	reason, failed := f.failures[i]

	return reason, failed, nil
}

func (f *fakeTransactWrite) Duplicate() error { return errors.New("duplicate") }

func TestApplyTransactWrite(t *testing.T) {
	ccf := CancellationReason{Code: CancellationReasonCodeConditionalCheckFailed}
	bad := CancellationReason{Code: CancellationReasonCodeValidationError}
	boom := errors.New("boom")

	tests := []struct {
		name    string
		fake    fakeTransactWrite
		reasons []string // nil: the transaction is not cancelled
		err     string
		rewinds []int
	}{
		{name: "every item applies", fake: fakeTransactWrite{targets: []string{"a", "b"}}},
		{
			name:    "every failing item has its reason",
			fake:    fakeTransactWrite{targets: []string{"a", "b", "c", "d"}, failures: map[int]CancellationReason{0: ccf, 2: bad, 3: ccf}},
			reasons: []string{"ConditionalCheckFailed", "None", "ValidationError", "ConditionalCheckFailed"},
		},
		{
			name:    "the same target in two failing items is two reasons",
			fake:    fakeTransactWrite{targets: []string{"a", "a"}, failures: map[int]CancellationReason{0: bad, 1: bad}},
			reasons: []string{"ValidationError", "ValidationError"},
		},
		{
			name:    "a failing item does not take its target",
			fake:    fakeTransactWrite{targets: []string{"a", "a"}, failures: map[int]CancellationReason{0: ccf}},
			reasons: []string{"ConditionalCheckFailed", "None"},
		},
		{
			name: "an error of the request wins over the reasons before it",
			fake: fakeTransactWrite{targets: []string{"a", "b", "c"}, failures: map[int]CancellationReason{0: ccf}, errs: map[int]error{1: boom}},
			err:  "boom",
		},
		{
			name: "a second operation on a target",
			fake: fakeTransactWrite{targets: []string{"a", "b", "a"}},
			err:  "duplicate", rewinds: []int{2},
		},
		{
			name: "a second operation on a target wins over the reasons before it",
			fake: fakeTransactWrite{targets: []string{"a", "b", "b"}, failures: map[int]CancellationReason{0: ccf}},
			err:  "duplicate", rewinds: []int{2},
		},
		{
			name:    "the second operation is judged by the state before the first",
			fake:    fakeTransactWrite{targets: []string{"a", "a"}, failures: map[int]CancellationReason{1: ccf}},
			reasons: []string{"None", "ConditionalCheckFailed"}, rewinds: []int{1},
		},
		{
			name: "an item without a target is never a second operation",
			fake: fakeTransactWrite{targets: []string{"", "", "a"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cancel, err := ApplyTransactWrite(len(tt.fake.targets), &tt.fake)

			if tt.err != "" {
				require.EqualError(t, err, tt.err)
				require.Equal(t, tt.rewinds, tt.fake.rewinds)

				return
			}

			require.NoError(t, err)

			require.Equal(t, tt.rewinds, tt.fake.rewinds)

			if tt.reasons == nil {
				require.False(t, cancel.Failed())

				return
			}

			var codes []string
			for _, r := range cancel.Reasons() {
				codes = append(codes, r.Code)
			}

			require.Equal(t, tt.reasons, codes)
		})
	}
}
