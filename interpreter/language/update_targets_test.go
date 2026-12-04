package language

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

func assertPrimaryKeyUpdateError(t *testing.T, err error, wantSubstr string) {
	t.Helper()

	if err == nil {
		t.Fatal("expected error")
	}

	if wantSubstr != "" && !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("error %q does not contain %q", err.Error(), wantSubstr)
	}

	if !strings.Contains(err.Error(), "part of the key") {
		t.Fatalf("error %q missing key suffix", err.Error())
	}
}

func parseUpdateForTest(t *testing.T, expr string) *UpdateStatement {
	t.Helper()

	p := NewUpdateParser(NewLexer(expr))
	stmt := p.ParseUpdateExpression()

	if len(p.Errors()) != 0 {
		return nil
	}

	return stmt
}

func TestValidateUpdateExpressionDoesNotTargetPrimaryKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		expr       string
		aliases    map[string]string
		hashKey    string
		rangeKey   string
		wantErr    bool
		wantSubstr string
	}{
		{
			name:    "empty expression",
			expr:    "   ",
			hashKey: "id",
			wantErr: false,
		},
		{
			name:       "SET partition key literal",
			expr:       "SET id = :new",
			hashKey:    "id",
			wantErr:    true,
			wantSubstr: "Cannot update attribute id",
		},
		{
			name:       "SET partition key via name alias",
			expr:       "SET #pk = :new",
			aliases:    map[string]string{"#pk": "id"},
			hashKey:    "id",
			wantErr:    true,
			wantSubstr: "Cannot update attribute id",
		},
		{
			name:    "SET non-key attribute",
			expr:    "SET type = :t",
			hashKey: "id",
			wantErr: false,
		},
		{
			name:       "REMOVE partition key",
			expr:       "REMOVE id",
			hashKey:    "id",
			wantErr:    true,
			wantSubstr: "Cannot update attribute id",
		},
		{
			name:       "SET sort key when table has range",
			expr:       "SET sk = :s",
			hashKey:    "pk",
			rangeKey:   "sk",
			wantErr:    true,
			wantSubstr: "Cannot update attribute sk",
		},
		{
			name:     "SET attribute same name as range but no range on table",
			expr:     "SET sk = :s",
			hashKey:  "pk",
			rangeKey: "",
			wantErr:  false,
		},
		{
			name:       "nested path root is key",
			expr:       "SET id[0] = :x",
			hashKey:    "id",
			wantErr:    true,
			wantSubstr: "Cannot update attribute id",
		},
		{
			name:    "parse error defers to interpreter",
			expr:    "SET",
			hashKey: "id",
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			paths := UpdateTargetPaths(parseUpdateForTest(t, tt.expr), tt.aliases)
			err := ValidatePathsDoNotTargetPrimaryKey(paths, tt.hashKey, tt.rangeKey)
			if tt.wantErr {
				assertPrimaryKeyUpdateError(t, err, tt.wantSubstr)

				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestUpdateTargetPaths(t *testing.T) {
	key := func(k string) PathElement { return PathElement{Kind: PathKindMapKey, Key: k} }
	idx := func(i int64) PathElement { return PathElement{Kind: PathKindListIndex, Index: i} }

	tests := []struct {
		name    string
		expr    string
		aliases map[string]string
		want    [][]PathElement
	}{
		{name: "set", expr: "SET a = :v", want: [][]PathElement{{key("a")}}},
		{
			name: "every action", expr: "SET a = :v, b = :v REMOVE c ADD d :v DELETE e :v",
			want: [][]PathElement{{key("a")}, {key("b")}, {key("c")}, {key("d")}, {key("e")}},
		},
		{name: "alias", expr: "SET #a = :v", aliases: map[string]string{"#a": "real"}, want: [][]PathElement{{key("real")}}},
		{name: "nested", expr: "SET m.a.b = :v", want: [][]PathElement{{key("m"), key("a"), key("b")}}},
		{
			name: "nested alias", expr: "REMOVE #m.#a", aliases: map[string]string{"#m": "m", "#a": "x.y"},
			want: [][]PathElement{{key("m"), key("x.y")}},
		},
		{
			name: "list index", expr: "SET l[1] = :v REMOVE m.l[0].k",
			want: [][]PathElement{{key("l"), idx(1)}, {key("m"), key("l"), idx(0), key("k")}},
		},
		// A literal above 2147483647 cannot be extracted: the target keeps its prefix. The parser
		// reports it as a range error, so this is the path of a tree that was not rejected.
		{
			name: "out of range index before another target", expr: "SET l[2147483648] = :v, n = :v",
			want: [][]PathElement{{key("l")}, {key("n")}},
		},
		{
			name: "out of range index after another target", expr: "SET n = :v, l[2147483648] = :v",
			want: [][]PathElement{{key("n")}, {key("l")}},
		},
		{
			name: "nested out of range index keeps prefix", expr: "SET m.l[2147483648].k = :v, n = :v",
			want: [][]PathElement{{key("m"), key("l")}, {key("n")}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, UpdateTargetPaths(parseUpdateForTest(t, tt.expr), tt.aliases))
		})
	}

	t.Run("no statement", func(t *testing.T) {
		require.Empty(t, UpdateTargetPaths(nil, nil))
		require.Empty(t, UpdateTargetPaths(parseUpdateForTest(t, ""), nil))
	})
}

func TestUpdateStoredTargetPaths(t *testing.T) {
	key := func(k string) PathElement { return PathElement{Kind: PathKindMapKey, Key: k} }

	stmt := parseUpdateForTest(t, "SET a = :v, b = :v REMOVE c ADD d :v DELETE e :v")
	require.Equal(t, [][]PathElement{{key("a")}, {key("b")}, {key("d")}}, UpdateStoredTargetPaths(stmt, nil))
	require.Empty(t, UpdateStoredTargetPaths(parseUpdateForTest(t, "REMOVE c DELETE e :v"), nil))
}

func TestUpdateNestedRootAttributes(t *testing.T) {
	tests := []struct {
		name    string
		expr    string
		aliases map[string]string
		want    []string
	}{
		{name: "target", expr: "SET a.b = :v", want: []string{"a"}},
		{name: "list target", expr: "SET a[0] = :v", want: []string{"a"}},
		{name: "operand", expr: "SET z = a.b", want: []string{"a"}},
		{name: "function operand", expr: "SET z = if_not_exists(a.b, :v)", want: []string{"a"}},
		{name: "arithmetic operand", expr: "SET z = a[1] + :v", want: []string{"a"}},
		{name: "remove", expr: "REMOVE a.b", want: []string{"a"}},
		{name: "add and delete", expr: "ADD a.b :v DELETE c.d :w", want: []string{"a", "c"}},
		{name: "aliased", expr: "SET #k.x = :v", aliases: map[string]string{"#k": "real"}, want: []string{"real"}},
		{name: "once each, in order", expr: "SET b.x = :v, a.y = :v, b.z = :v", want: []string{"b", "a"}},
		{name: "whole attributes", expr: "SET a = :v, z = b REMOVE c"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, UpdateNestedRootAttributes(parseUpdateForTest(t, tt.expr), tt.aliases))
		})
	}

	t.Run("no statement", func(t *testing.T) {
		require.Empty(t, UpdateNestedRootAttributes(nil, nil))
		require.Empty(t, UpdateNestedRootAttributes(parseUpdateForTest(t, ""), nil))
	})
}

// UpdateOperandBytes adds up, for the SET and ADD actions, the bytes of the names of the targets and
// the size of the value placeholders of the operands (#343).
func TestUpdateOperandBytes(t *testing.T) {
	size := func(it *types.Item) int {
		if it == nil || it.S == nil {
			return 0
		}

		return len(*it.S)
	}
	value := func(n int) *types.Item { return &types.Item{S: new(strings.Repeat("v", n))} }
	values := map[string]*types.Item{":v": value(10), ":w": value(100)}
	aliases := map[string]string{"#long": "abcdef"}

	tests := []struct {
		name string
		expr string
		want int64
	}{
		{"a name and a value", "SET a = :v", 1 + 10},
		{"an alias counts its value", "SET #long = :v", 6 + 10},
		{"every name of a path, no list index", "SET a.b[3].c = :v", 3 + 10},
		{"a placeholder counts each time", "SET a = :v, b = :v", 2 + 20},
		{"ADD", "ADD a :w", 1 + 100},
		{"a function counts its values and no path", "SET a = if_not_exists(b, :v)", 1 + 10},
		{"list_append", "SET a = list_append(:v, :w)", 1 + 110},
		{"an arithmetic operand", "SET a = b + :v", 1 + 10},
		{"a path operand with an index counts nothing", "SET a = x[1]", 1},
		{"REMOVE counts nothing", "REMOVE abcdef", 0},
		{"DELETE counts nothing", "DELETE a :w", 0},
		{"the clauses add up", "SET a = :v REMOVE zz ADD b :w DELETE c :w", 1 + 10 + 1 + 100},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt := parseUpdateForTest(t, tt.expr)
			require.NotNil(t, stmt)
			require.Equal(t, tt.want, UpdateOperandBytes(stmt, aliases, values, size))
		})
	}

	require.Zero(t, UpdateOperandBytes(nil, nil, nil, size))
	require.Zero(t, UpdateOperandBytes(&UpdateStatement{}, nil, nil, size))
}

// The total is an int64: 4096 references to a 1 MiB value add up to 4 GiB, which a 32-bit int
// wraps to zero, so the update would pass the size limit.
func TestUpdateOperandBytesDoesNotOverflow(t *testing.T) {
	const mib = 1 << 20

	size := func(*types.Item) int { return mib }
	expr := "SET a = list_append(" + strings.Repeat(":v, ", 4095) + ":v)"
	stmt := parseUpdateForTest(t, expr)
	require.NotNil(t, stmt)

	total := UpdateOperandBytes(stmt, nil, map[string]*types.Item{":v": {}}, size)
	require.Equal(t, int64(4096*mib+1), total)
}
