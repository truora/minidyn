package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

func TestClearTable(t *testing.T) {
	c := require.New(t)
	client := NewClient()

	err := ensurePokemonTable(client)
	c.NoError(err)

	err = ensurePokemonTypeIndex(client)
	c.NoError(err)

	err = createPokemon(client, pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})
	c.NoError(err)

	item, err := getPokemon(client, "001")
	c.NoError(err)
	c.Equal(&dynamodbtypes.AttributeValueMemberS{Value: "Bulbasaur"}, item["name"])

	items, err := getPokemonsByType(client, "grass")
	c.NoError(err)
	c.Len(items, 1)

	err = ClearTable(client, tableName)
	c.NoError(err)

	item, err = getPokemon(client, "001")
	c.NoError(err)
	c.Empty(item)

	items, err = getPokemonsByType(client, "grass")
	c.NoError(err)
	c.Empty(items)
}

func TestClearTableRejectsAnUnknownTableAndAForeignClient(t *testing.T) {
	c := require.New(t)

	var apiErr *dynamodbtypes.ResourceNotFoundException

	c.ErrorAs(ClearTable(NewClient(), "ghost"), &apiErr)

	cfg, err := config.LoadDefaultConfig(context.Background())
	c.NoError(err)

	c.PanicsWithValue("ClearTable: invalid client type", func() { _ = ClearTable(dynamodb.NewFromConfig(cfg), tableName) })
}

func TestEmulateFailure(t *testing.T) {
	c := require.New(t)

	c.Panics(func() {
		cfg, err := config.LoadDefaultConfig(context.Background())
		c.NoError(err)

		client := dynamodb.NewFromConfig(cfg)
		EmulateFailure(client, FailureConditionInternalServerError)
	})

	client := NewClient()
	EmulateFailure(client, FailureConditionInternalServerError)
}

func TestEmulateFailureForTable(t *testing.T) {
	c := require.New(t)

	c.Panics(func() {
		cfg, err := config.LoadDefaultConfig(context.Background())
		c.NoError(err)

		client := dynamodb.NewFromConfig(cfg)
		EmulateFailureForTable(client, tableName, FailureConditionInternalServerError)
	})

	client := NewClient()

	err := ensurePokemonTable(client)
	c.NoError(err)

	EmulateFailureForTable(client, tableName, FailureConditionInternalServerError)

	err = createPokemon(client, pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})

	var internal *dynamodbtypes.InternalServerError

	c.ErrorAs(err, &internal)

	EmulateFailureForTable(client, tableName, FailureConditionNone)

	err = createPokemon(client, pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	c.NoError(err)
}

func TestAddIndex(t *testing.T) {
	c := require.New(t)

	client := NewClient()

	err := AddIndex(context.Background(), client, tableName, "bad-index", "hk", "rk")
	c.Equal("ResourceNotFoundException: Cannot do operations on a non-existent table | table: "+tableName, err.Error())

	err = ensurePokemonTable(client)
	c.NoError(err)

	err = AddIndex(context.Background(), client, tableName, "index", "hk", "rk")
	c.NoError(err)

	c.Len(client.engine.LockedTables()[tableName].Indexes, 1)
}

func BenchmarkClearTable(b *testing.B) {
	c := require.New(b)
	client := NewClient()

	err := ensurePokemonTable(client)
	c.NoError(err)

	err = createPokemon(client, pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})
	c.NoError(err)

	item, err := getData(client, tableName, "a", "x")
	c.NoError(err)
	c.Equal(&dynamodbtypes.AttributeValueMemberS{Value: "a"}, item["partition"])

	items, err := getDataInIndex(client, "custom-index", tableName, "a", "")
	c.NoError(err)
	c.Len(items, 1)

	for i := 0; i < b.N; i++ {
		err = ClearTable(client, tableName)
		c.NoError(err)
	}
}

// AddTable with a range key makes a table keyed by both: two items with the same hash key are two
// items, and the key schema lists the hash key and then the range key.
func TestAddTableWithARangeKey(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	require.NoError(t, AddTable(ctx, c, "ranged", "pk", "sk"))

	described, err := c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("ranged")})
	require.NoError(t, err)
	require.Equal(t, []dynamodbtypes.KeySchemaElement{
		{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash},
		{AttributeName: aws.String("sk"), KeyType: dynamodbtypes.KeyTypeRange},
	}, described.Table.KeySchema)

	for _, sk := range []string{"1", "2"} {
		_, err = c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("ranged"), Item: map[string]dynamodbtypes.AttributeValue{
			"pk": &dynamodbtypes.AttributeValueMemberS{Value: "a"}, "sk": &dynamodbtypes.AttributeValueMemberS{Value: sk},
		}})
		require.NoError(t, err)
	}

	scanned, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("ranged")})
	require.NoError(t, err)
	require.Len(t, scanned.Items, 2)
}
