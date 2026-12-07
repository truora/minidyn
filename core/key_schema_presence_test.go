package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A key schema element sent with an empty member, which only raw JSON can do, is not one with the
// member left out (#417): the server front end flags it, and core answers as DynamoDB Local does.
func TestValidateKeySchemaShapeEmptyMembers(t *testing.T) {
	tests := []struct {
		name    string
		element *types.KeySchemaElement
		message string
	}{
		{"KeyType left out", &types.KeySchemaElement{AttributeName: "id"}, msgKeyNotHashOrRange},
		{"KeyType sent empty", &types.KeySchemaElement{AttributeName: "id", KeyTypeEmpty: true}, msgNoHashKey},
		{"AttributeName left out", &types.KeySchemaElement{KeyType: "HASH"}, msgNoKeyAttribute},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateKeySchemaShape([]*types.KeySchemaElement{tt.element}, false, "table", "pokemons")
			requireValidation(t, err, "ValidationException", tt.message+" | table: pokemons")
		})
	}

	t.Run("AttributeName sent empty passes the shape", func(t *testing.T) {
		element := &types.KeySchemaElement{KeyType: "HASH", AttributeNameEmpty: true}
		require.NoError(t, validateKeySchemaShape([]*types.KeySchemaElement{element}, false, "table", "pokemons"))
	})

	// Local reads any key type but HASH as a range key: the table it creates describes the element
	// as RANGE
	t.Run("an empty KeyType is a range key", func(t *testing.T) {
		schema := []*types.KeySchemaElement{
			{AttributeName: "id", KeyType: "HASH"},
			{AttributeName: "r", KeyTypeEmpty: true},
		}
		require.NoError(t, validateKeySchemaShape(schema, false, "table", "pokemons"))
		require.Equal(t, keySchema{HashKey: "id", RangeKey: "r"}, parseKeySchema(schema))
	})
}

func TestValidateTableReferenceOfNull(t *testing.T) {
	err := ValidateTableReferenceOf(nil)
	requireValidation(t, err, "ValidationException", "Value null at 'tableName' failed to satisfy constraint: Member must not be null")

	empty := ""
	requireValidation(t, ValidateTableReferenceOf(&empty), "ValidationException", msgInvalidIndexName)

	name := "pokemons"
	require.NoError(t, ValidateTableReferenceOf(&name))
}
