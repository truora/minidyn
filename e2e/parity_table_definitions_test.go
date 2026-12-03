package e2e

import (
	"context"
	"sort"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The cases of this file send CreateTable and UpdateTable requests whose key schemas, index names
// and index definitions are invalid (#212), in pairs where two problems share a request, so the
// order DynamoDB Local reports them in is pinned too.
//
// DynamoDB Local reads a CreateTable request in this order: the key schema of the table (its
// shape), the attribute definitions (none at all, then each entry, then the key of the table
// against them), the local indexes (all of them), the global ones, and, last, the attribute
// definitions no key uses and the capacity of the table. Each index is read in order: for a
// global one its capacity, then for both its name, whether the name came before, its projection,
// the shape of its key schema, then whether its key attributes are defined.

type (
	defAttrs = []dynamodbtypes.AttributeDefinition
	defKeys  = []dynamodbtypes.KeySchemaElement
)

func defKey(name string, keyType dynamodbtypes.KeyType) dynamodbtypes.KeySchemaElement {
	return dynamodbtypes.KeySchemaElement{AttributeName: aws.String(name), KeyType: keyType}
}

func defHash(name string) dynamodbtypes.KeySchemaElement {
	return defKey(name, dynamodbtypes.KeyTypeHash)
}

func defRange(name string) dynamodbtypes.KeySchemaElement {
	return defKey(name, dynamodbtypes.KeyTypeRange)
}

func defKeys2(keys ...dynamodbtypes.KeySchemaElement) defKeys { return keys }

func defGSI(name string, keys ...dynamodbtypes.KeySchemaElement) dynamodbtypes.GlobalSecondaryIndex {
	return dynamodbtypes.GlobalSecondaryIndex{IndexName: aws.String(name), KeySchema: keys, Projection: gsiAll()}
}

func defLSI(name string, keys ...dynamodbtypes.KeySchemaElement) dynamodbtypes.LocalSecondaryIndex {
	return dynamodbtypes.LocalSecondaryIndex{IndexName: aws.String(name), KeySchema: keys, Projection: gsiAll()}
}

// defGSIs returns a non-nil slice even without arguments: an empty one goes on the wire as [],
// where a nil one is left out by the SDK.
func defGSIs(gsis ...dynamodbtypes.GlobalSecondaryIndex) []dynamodbtypes.GlobalSecondaryIndex {
	return append([]dynamodbtypes.GlobalSecondaryIndex{}, gsis...)
}

// defLSIs is defGSIs for local indexes.
func defLSIs(lsis ...dynamodbtypes.LocalSecondaryIndex) []dynamodbtypes.LocalSecondaryIndex {
	return append([]dynamodbtypes.LocalSecondaryIndex{}, lsis...)
}

// defCreate sends the request on an on-demand table named "pokemons" and returns OK and what
// DescribeTable lists (the attribute definitions in the order it gives, then the index names),
// or the error text.
func defCreate(t *testing.T, client *dynamodb.Client, in *dynamodb.CreateTableInput) string {
	t.Helper()

	ctx := context.Background()
	in.TableName = aws.String(parityPokemonTable)

	if in.BillingMode == "" {
		in.BillingMode = dynamodbtypes.BillingModePayPerRequest
	}

	if _, err := client.CreateTable(ctx, in, skipClientValidation); err != nil {
		return normalizeSDKErrorString(err.Error())
	}

	out, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(parityPokemonTable)})
	require.NoError(t, err)

	described := []string{}
	for _, a := range out.Table.AttributeDefinitions {
		described = append(described, aws.ToString(a.AttributeName)+":"+string(a.AttributeType))
	}

	indexes := []string{}
	for _, g := range out.Table.GlobalSecondaryIndexes {
		indexes = append(indexes, "G:"+aws.ToString(g.IndexName))
	}

	for _, l := range out.Table.LocalSecondaryIndexes {
		indexes = append(indexes, "L:"+aws.ToString(l.IndexName))
	}

	sort.Strings(indexes)

	return "OK attributes: " + strings.Join(described, ",") + " | indexes: " + strings.Join(indexes, ",")
}

func defNames(n int) string { return strings.Repeat("a", n) }

func TestE2E_CreateTableKeySchemaShape(t *testing.T) {
	attrs := unusedAttrs3("id", "sk", "x")
	noType := dynamodbtypes.KeySchemaElement{AttributeName: aws.String("id")}
	noName := dynamodbtypes.KeySchemaElement{KeyType: dynamodbtypes.KeyTypeHash}

	tests := []struct {
		name string
		in   dynamodb.CreateTableInput
	}{
		{name: "OK", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("id", "sk"), KeySchema: defKeys2(defHash("id"), defRange("sk"))}},
		{name: "Empty", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys{}}},
		{name: "Missing", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs}},
		{name: "TooBig", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(defHash("id"), defRange("sk"), defRange("x"))}},
		{name: "TooBigBeforeNoHash", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(defRange("id"), defRange("sk"), defRange("x"))}},
		{name: "TooBigBeforeSameName", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(defHash("id"), defRange("sk"), defHash("id"))}},
		{name: "TooBigBeforeKeyWithoutName", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(noName, defRange("sk"), defRange("x"))}},
		{name: "OnlyRange", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(defRange("sk"))}},
		{name: "TwoRange", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(defRange("id"), defRange("sk"))}},
		{name: "TwoHash", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(defHash("id"), defHash("sk"))}},
		{name: "SameNameHashRange", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(defHash("id"), defRange("id"))}},
		{name: "SameNameTwoHash", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(defHash("id"), defHash("id"))}},
		{name: "SameNameBeforeNoHash", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(defRange("id"), defRange("id"))}},
		{name: "SameNameBeforeOrder", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(defRange("id"), defHash("id"))}},
		{name: "RangeFirst", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(defRange("sk"), defHash("id"))}},
		// both engines read a key type that is not HASH as RANGE
		{name: "UnknownKeyTypeIsRange", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("id", "sk"), KeySchema: defKeys2(defHash("id"), defKey("sk", "FOO"))}},
		{name: "KeyWithoutType", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(noType)}},
		{name: "KeyWithoutName", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(noName)}},
		{name: "KeyWithoutNameOrType", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(dynamodbtypes.KeySchemaElement{})}},
		{name: "KeyWithoutTypeBeforeSameName", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(noType, defHash("id"))}},
		{name: "KeyWithoutNameBeforeKeyWithoutType", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(noName, noType)}},
		{name: "KeyWithoutTypeBeforeKeyWithoutName", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(noType, noName)}},
		{name: "KeyWithoutNameInRange", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: defKeys2(defHash("id"), dynamodbtypes.KeySchemaElement{KeyType: dynamodbtypes.KeyTypeRange})}},
		// the key schema comes before the attribute definitions
		{name: "ShapeBeforeBadAttributeEntry", in: dynamodb.CreateTableInput{
			AttributeDefinitions: defAttrs{{AttributeType: dynamodbtypes.ScalarAttributeTypeS}}, KeySchema: defKeys2(defHash("id"), defRange("id")),
		}},
		{name: "ShapeBeforeNoAttributes", in: dynamodb.CreateTableInput{KeySchema: defKeys2(defRange("sk"))}},
		{name: "ShapeBeforeDuplicateAttributes", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("id", "id"), KeySchema: defKeys2(defHash("id"), defHash("sk"))}},
		{name: "ShapeBeforeKeyNotDefined", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("x"), KeySchema: defKeys2(defRange("id"), defHash("sk"))}},
		// no attribute definitions at all
		{name: "NoAttributes", in: dynamodb.CreateTableInput{KeySchema: defKeys2(defHash("id"))}},
		{name: "EmptyAttributes", in: dynamodb.CreateTableInput{AttributeDefinitions: defAttrs{}, KeySchema: defKeys2(defHash("id"))}},
		{name: "NoAttributesBeforeBadIndexName", in: dynamodb.CreateTableInput{
			KeySchema: defKeys2(defHash("id")), GlobalSecondaryIndexes: defGSIs(defGSI("ab", defHash("gk"))),
		}},
		{name: "NoAttributesBeforeLSIOnHashTable", in: dynamodb.CreateTableInput{
			KeySchema: defKeys2(defHash("id")), LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), defRange("lk"))),
		}},
		// the key of the table is checked before any index
		{name: "KeyNotDefinedBeforeBadIndexName", in: dynamodb.CreateTableInput{
			AttributeDefinitions: unusedAttrs3("x"), KeySchema: defKeys2(defHash("id")), GlobalSecondaryIndexes: defGSIs(defGSI("ab", defHash("x"))),
		}},
		{name: "KeyNotDefinedBeforeDuplicateIndex", in: dynamodb.CreateTableInput{
			AttributeDefinitions: unusedAttrs3("x"), KeySchema: defKeys2(defHash("id")),
			GlobalSecondaryIndexes: defGSIs(defGSI("by-x", defHash("x")), defGSI("by-x", defHash("x"))),
		}},
		{name: "SortKeyNotDefinedBeforeLSI", in: dynamodb.CreateTableInput{
			AttributeDefinitions: unusedAttrs3("id", "x"), KeySchema: defKeys2(defHash("id"), defRange("sk")),
			LocalSecondaryIndexes: defLSIs(defLSI("by-x", defHash("x"), defRange("x"))),
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defCreate(t, client, &tt.in)
			})
		})
	}
}

func TestE2E_CreateTableIndexNames(t *testing.T) {
	attrs := unusedAttrs3("id", "sk", "gk", "lk")
	table := defKeys2(defHash("id"), defRange("sk"))

	names := []struct{ name, value string }{
		{"ThreeCharacters", "abc"},
		{"TwoCharacters", "ab"},
		{"OneCharacter", "a"},
		{"Space", "a b"},
		{"Slash", "a/b"},
		{"Colon", "a:b"},
		{"NonASCII", "nén"},
		{"Allowed", "A_b-c.9"},
		{"Longest", defNames(255)},
		{"TooLong", defNames(256)},
	}

	for _, n := range names {
		t.Run("GSI"+n.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defCreate(t, client, &dynamodb.CreateTableInput{
					AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI(n.value, defHash("gk"))),
				})
			})
		})

		t.Run("LSI"+n.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defCreate(t, client, &dynamodb.CreateTableInput{
					AttributeDefinitions: attrs, KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI(n.value, defHash("id"), defRange("lk"))),
				})
			})
		})
	}

	tests := []struct {
		name string
		in   dynamodb.CreateTableInput
	}{
		{name: "GSINameBeforeProjection", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{{IndexName: aws.String("ab"), KeySchema: defKeys2(defHash("gk"))}},
		}},
		{name: "LSINameBeforeProjection", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			LocalSecondaryIndexes: []dynamodbtypes.LocalSecondaryIndex{{IndexName: aws.String("ab"), KeySchema: defKeys2(defHash("id"), defRange("lk"))}},
		}},
		{name: "GSINameBeforeKeySchema", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("ab", defHash("gk"), defHash("gk"))),
		}},
		{name: "GSINameBeforeUndefinedAttribute", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("ab", defHash("w"))),
		}},
		{name: "LSINameBeforeHashMismatch", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("ab", defHash("gk"), defRange("lk"))),
		}},
		{name: "BadNameTwice", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("ab", defHash("gk")), defGSI("ab", defHash("gk"))),
		}},
		{name: "ProvisionedGSIWithoutCapacityBeforeBadName", in: dynamodb.CreateTableInput{
			BillingMode: dynamodbtypes.BillingModeProvisioned, ProvisionedThroughput: settingsThroughput(5, 5),
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("ab", defHash("gk"))),
		}},
		{name: "ProvisionedGSIWithoutCapacityBeforeNoProjection", in: dynamodb.CreateTableInput{
			BillingMode: dynamodbtypes.BillingModeProvisioned, ProvisionedThroughput: settingsThroughput(5, 5),
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{{IndexName: aws.String("by-gk"), KeySchema: defKeys2(defHash("gk"))}},
		}},
		{name: "ProvisionedGSIWithoutCapacityBeforeUndefinedAttribute", in: dynamodb.CreateTableInput{
			BillingMode: dynamodbtypes.BillingModeProvisioned, ProvisionedThroughput: settingsThroughput(5, 5),
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-w", defHash("w"))),
		}},
		{name: "ProvisionedGSIWithZeroCapacityBeforeKeySchema", in: dynamodb.CreateTableInput{
			BillingMode: dynamodbtypes.BillingModeProvisioned, ProvisionedThroughput: settingsThroughput(5, 5),
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{{
				IndexName: aws.String("by-gk"), KeySchema: defKeys2(defHash("gk"), defHash("gk")), Projection: gsiAll(),
				ProvisionedThroughput: settingsThroughput(0, 5),
			}},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defCreate(t, client, &tt.in)
			})
		})
	}
}

func TestE2E_CreateTableDuplicateIndexNames(t *testing.T) {
	attrs := unusedAttrs3("id", "sk", "gk", "lk", "mk")
	table := defKeys2(defHash("id"), defRange("sk"))
	noProjection := dynamodbtypes.GlobalSecondaryIndex{IndexName: aws.String("by-gk"), KeySchema: defKeys2(defHash("gk"))}
	noProjectionLSI := dynamodbtypes.LocalSecondaryIndex{IndexName: aws.String("by-lk"), KeySchema: defKeys2(defHash("id"), defRange("lk"))}

	tests := []struct {
		name string
		in   dynamodb.CreateTableInput
	}{
		{name: "GSI", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk")), defGSI("by-gk", defHash("gk"))),
		}},
		{name: "LSI", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), defRange("lk")), defLSI("by-lk", defHash("id"), defRange("lk"))),
		}},
		{name: "GSIAndLSI", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk"))),
			LocalSecondaryIndexes:  defLSIs(defLSI("by-gk", defHash("id"), defRange("lk"))),
		}},
		{name: "SeparatedByAnotherGSI", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk")), defGSI("by-mk", defHash("mk")), defGSI("by-gk", defHash("gk"))),
		}},
		// the name is compared before the rest of the index
		{name: "GSIBeforeNoProjection", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{defGSI("by-gk", defHash("gk")), noProjection},
		}},
		{name: "LSIBeforeNoProjection", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			LocalSecondaryIndexes: []dynamodbtypes.LocalSecondaryIndex{defLSI("by-lk", defHash("id"), defRange("lk")), noProjectionLSI},
		}},
		{name: "GSIBeforeKeySchemaShape", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk")), defGSI("by-gk", defHash("gk"), defRange("gk"))),
		}},
		{name: "LSIBeforeKeySchemaShape", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), defRange("lk")), defLSI("by-lk", defRange("lk"))),
		}},
		{name: "GSIBeforeUndefinedAttributeOfLaterIndex", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk")), defGSI("by-gk", defHash("gk")), defGSI("by-w", defHash("w"))),
		}},
		// the indexes are read in order, so an earlier problem comes first
		{name: "UndefinedAttributeBeforeDuplicate", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("w")), defGSI("by-gk", defHash("gk"))),
		}},
		{name: "BadNameInLaterIndexAfterDuplicate", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk")), defGSI("by-gk", defHash("gk")), defGSI("ab", defHash("gk"))),
		}},
		{name: "LSIProblemBeforeGSIDuplicate", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk")), defGSI("by-gk", defHash("gk"))),
			LocalSecondaryIndexes:  defLSIs(defLSI("by-lk", defHash("id"), defRange("w"))),
		}},
		{name: "GSIAndLSIBeforeUndefinedGSIAttribute", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(defGSI("by-lk", defHash("w"))),
			LocalSecondaryIndexes:  defLSIs(defLSI("by-lk", defHash("id"), defRange("lk"))),
		}},
		{name: "GSIAndLSIBeforeNoProjection", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{{IndexName: aws.String("by-lk"), KeySchema: defKeys2(defHash("gk"))}},
			LocalSecondaryIndexes:  defLSIs(defLSI("by-lk", defHash("id"), defRange("lk"))),
		}},
		{name: "DifferentNamesAreFine", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk")), defGSI("by-mk", defHash("mk"))),
			LocalSecondaryIndexes:  defLSIs(defLSI("by-lk", defHash("id"), defRange("lk"))),
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defCreate(t, client, &tt.in)
			})
		})
	}
}

func TestE2E_CreateTableLocalIndexDefinition(t *testing.T) {
	attrs := unusedAttrs3("id", "sk", "lk", "gk")
	table := defKeys2(defHash("id"), defRange("sk"))
	hashOnly := defKeys2(defHash("id"))
	noType := dynamodbtypes.KeySchemaElement{AttributeName: aws.String("lk")}
	noName := dynamodbtypes.KeySchemaElement{KeyType: dynamodbtypes.KeyTypeRange}

	tests := []struct {
		name string
		in   dynamodb.CreateTableInput
	}{
		{name: "OK", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:3], KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), defRange("lk")))}},
		{name: "OnHashTable", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:3], KeySchema: hashOnly, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), defRange("lk")))}},
		{name: "OnHashTableBeforeBadName", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:3], KeySchema: hashOnly, LocalSecondaryIndexes: defLSIs(defLSI("ab", defHash("id"), defRange("lk")))}},
		{name: "OnHashTableBeforeNoProjection", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs[:3], KeySchema: hashOnly,
			LocalSecondaryIndexes: []dynamodbtypes.LocalSecondaryIndex{{IndexName: aws.String("by-lk"), KeySchema: defKeys2(defHash("id"), defRange("lk"))}},
		}},
		{name: "OnHashTableBeforeNoRange", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:3], KeySchema: hashOnly, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id")))}},
		{name: "OnHashTableBeforeGSIProblem", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: hashOnly,
			LocalSecondaryIndexes:  defLSIs(defLSI("by-lk", defHash("id"), defRange("lk"))),
			GlobalSecondaryIndexes: defGSIs(defGSI("ab", defHash("gk"))),
		}},
		// a key type that is not RANGE is no range key of a local index, though a table takes it
		{name: "UnknownKeyTypeIsNoRange", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:3], KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), defKey("lk", "FOO")))}},
		{name: "DifferentHash", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("gk"), defRange("lk")))}},
		{name: "DifferentHashNotDefined", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:2], KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("w"), defRange("sk")))}},
		{name: "DifferentHashBeforeUndefinedRange", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs[:2], KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("w"), defRange("v"))),
		}},
		{name: "NoRange", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id")))}},
		{name: "NoRangeBeforeDifferentHash", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("gk")))}},
		{name: "OnlyRange", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defRange("lk")))}},
		{name: "RangeFirst", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defRange("lk"), defHash("id")))}},
		{name: "TwoHash", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), defHash("lk")))}},
		{name: "TooBig", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), defRange("lk"), defRange("gk")))}},
		{name: "SameName", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), defRange("id")))}},
		{name: "SameNameBeforeDifferentHash", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("gk"), defRange("gk")))}},
		{name: "KeyWithoutType", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), noType))}},
		{name: "KeyWithoutName", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), noName))}},
		{name: "RangeNotDefined", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:2], KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), defRange("lk")))}},
		{name: "SameRangeAsTable", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:2], KeySchema: table, LocalSecondaryIndexes: defLSIs(defLSI("by-sk", defHash("id"), defRange("sk")))}},
		{name: "NoProjectionBeforeKeySchema", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			LocalSecondaryIndexes: []dynamodbtypes.LocalSecondaryIndex{{IndexName: aws.String("by-lk"), KeySchema: defKeys2(defRange("lk"))}},
		}},
		{name: "ProblemBeforeGSIProblem", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			LocalSecondaryIndexes:  defLSIs(defLSI("by-lk", defHash("id"))),
			GlobalSecondaryIndexes: defGSIs(defGSI("ab", defHash("gk"))),
		}},
		{name: "ProblemBeforeProvisionedGSICapacity", in: dynamodb.CreateTableInput{
			BillingMode: dynamodbtypes.BillingModeProvisioned, ProvisionedThroughput: settingsThroughput(5, 5),
			AttributeDefinitions: attrs, KeySchema: table,
			LocalSecondaryIndexes:  defLSIs(defLSI("by-lk", defHash("id"))),
			GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk"))),
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defCreate(t, client, &tt.in)
			})
		})
	}
}

func TestE2E_CreateTableGlobalIndexDefinition(t *testing.T) {
	attrs := unusedAttrs3("id", "gk", "gr")
	table := defKeys2(defHash("id"))
	noType := dynamodbtypes.KeySchemaElement{AttributeName: aws.String("gk")}
	noName := dynamodbtypes.KeySchemaElement{KeyType: dynamodbtypes.KeyTypeHash}

	tests := []struct {
		name string
		in   dynamodb.CreateTableInput
	}{
		{name: "OK", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk"), defRange("gr")))}},
		{name: "OnlyRange", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defRange("gk")))}},
		{name: "RangeFirst", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defRange("gr"), defHash("gk")))}},
		{name: "SameName", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk"), defRange("gk")))}},
		{name: "SameNameTwoHash", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk"), defHash("gk")))}},
		{name: "KeyWithoutType", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", noType))}},
		{name: "KeyWithoutName", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", noName))}},
		{name: "ShapeBeforeUndefinedAttribute", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:1], KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-w", defHash("w"), defHash("w")))}},
		{name: "HashNotDefined", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:1], KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-w", defHash("w")))}},
		{name: "RangeNotDefined", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:2], KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk"), defRange("w")))}},
		{name: "HashAndRangeNotDefined", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:1], KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-w", defHash("w"), defRange("v")))}},
		{name: "OnlyRangeBeforeUndefinedAttribute", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:1], KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-w", defRange("w")))}},
		{name: "UndefinedAttributeOfLaterIndex", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk")), defGSI("by-w", defHash("w"))),
		}},
		{name: "ProblemBeforeUnusedAttribute", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(defGSI("by-w", defHash("w"))),
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defCreate(t, client, &tt.in)
			})
		})
	}
}

func TestE2E_CreateTableEmptyIndexLists(t *testing.T) {
	attrs := unusedAttrs3("id", "sk", "lk")
	table := defKeys2(defHash("id"), defRange("sk"))

	tests := []struct {
		name string
		in   dynamodb.CreateTableInput
	}{
		{name: "EmptyGSIList", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:2], KeySchema: table, GlobalSecondaryIndexes: defGSIs()}},
		{name: "EmptyLSIList", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:2], KeySchema: table, LocalSecondaryIndexes: defLSIs()}},
		{name: "BothEmpty", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:2], KeySchema: table, GlobalSecondaryIndexes: defGSIs(), LocalSecondaryIndexes: defLSIs()}},
		{name: "EmptyLSIListOnHashTable", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:1], KeySchema: defKeys2(defHash("id")), LocalSecondaryIndexes: defLSIs()}},
		{name: "EmptyGSIListWithLSI", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(), LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), defRange("lk"))),
		}},
		// the table is read first, then the local indexes, then the list of global ones
		{name: "EmptyGSIListAfterKeyShape", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs[:2], KeySchema: defKeys2(defHash("id"), defHash("id")), GlobalSecondaryIndexes: defGSIs()}},
		{name: "EmptyGSIListAfterNoAttributes", in: dynamodb.CreateTableInput{KeySchema: table, GlobalSecondaryIndexes: defGSIs()}},
		{name: "EmptyGSIListAfterDuplicateAttributes", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("id", "id"), KeySchema: table, GlobalSecondaryIndexes: defGSIs()}},
		{name: "EmptyGSIListAfterKeyNotDefined", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("x"), KeySchema: table, GlobalSecondaryIndexes: defGSIs()}},
		{name: "EmptyGSIListAfterLSIProblem", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(), LocalSecondaryIndexes: defLSIs(defLSI("ab", defHash("id"), defRange("lk"))),
		}},
		{name: "EmptyGSIListAfterLSIOnHashTable", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs[:3], KeySchema: defKeys2(defHash("id")), GlobalSecondaryIndexes: defGSIs(), LocalSecondaryIndexes: defLSIs(defLSI("by-lk", defHash("id"), defRange("lk"))),
		}},
		{name: "EmptyGSIListBeforeUnusedAttribute", in: dynamodb.CreateTableInput{AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs()}},
		{name: "EmptyGSIListBeforeMissingCapacity", in: dynamodb.CreateTableInput{
			BillingMode: dynamodbtypes.BillingModeProvisioned, AttributeDefinitions: attrs[:2], KeySchema: table, GlobalSecondaryIndexes: defGSIs(),
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defCreate(t, client, &tt.in)
			})
		})
	}
}

// DynamoDB Local lists the attribute definitions of a new table in the order of the request.
func TestE2E_CreateTableDescribesAttributesInRequestOrder(t *testing.T) {
	tests := []struct {
		name string
		in   dynamodb.CreateTableInput
	}{
		{name: "KeyLast", in: dynamodb.CreateTableInput{
			AttributeDefinitions: unusedAttrs3("z", "gk", "id"), KeySchema: defKeys2(defHash("id")),
			GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk")), defGSI("by-z", defHash("z"))),
		}},
		{name: "SortKeyFirst", in: dynamodb.CreateTableInput{
			AttributeDefinitions: unusedAttrs3("sk", "id"), KeySchema: defKeys2(defHash("id"), defRange("sk")),
		}},
		{name: "WithLocalIndex", in: dynamodb.CreateTableInput{
			AttributeDefinitions: unusedAttrs3("m", "z", "sk", "id", "a"), KeySchema: defKeys2(defHash("id"), defRange("sk")),
			LocalSecondaryIndexes:  defLSIs(defLSI("by-m", defHash("id"), defRange("m"))),
			GlobalSecondaryIndexes: defGSIs(defGSI("by-za", defHash("z"), defRange("a"))),
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defCreate(t, client, &tt.in)
			})
		})
	}
}

// defUpdate creates a table with a key "id" and a global secondary index "existing" on "gk", sends
// the UpdateTable request and returns OK or the error text, then the attribute definitions and
// indexes DescribeTable lists, by name: after an index change Local lists them in the order of
// its own hash map.
func defUpdate(t *testing.T, client *dynamodb.Client, provisioned bool, in *dynamodb.UpdateTableInput) string {
	t.Helper()

	ctx := context.Background()
	defCreateUpdatable(ctx, t, client, provisioned)

	in.TableName = aws.String(parityPokemonTable)

	return defSendUpdate(ctx, t, client, in)
}

func defCreateUpdatable(ctx context.Context, t *testing.T, client *dynamodb.Client, provisioned bool) {
	t.Helper()

	create := &dynamodb.CreateTableInput{
		TableName:              aws.String(parityPokemonTable),
		BillingMode:            dynamodbtypes.BillingModePayPerRequest,
		KeySchema:              defKeys2(defHash("id")),
		AttributeDefinitions:   unusedAttrs3("id", "gk"),
		GlobalSecondaryIndexes: defGSIs(defGSI("existing", defHash("gk"))),
	}

	if provisioned {
		create.BillingMode = dynamodbtypes.BillingModeProvisioned
		create.ProvisionedThroughput = settingsThroughput(5, 5)
		create.GlobalSecondaryIndexes[0].ProvisionedThroughput = settingsThroughput(5, 5)
	}

	_, err := client.CreateTable(ctx, create)
	require.NoError(t, err)

	parityWaitUntilGSIActive(ctx, t, client, parityPokemonTable, "existing")
}

func defSendUpdate(ctx context.Context, t *testing.T, client *dynamodb.Client, in *dynamodb.UpdateTableInput) string {
	t.Helper()

	outcome := "OK"
	if _, err := client.UpdateTable(ctx, in, skipClientValidation); err != nil {
		outcome = normalizeSDKErrorString(err.Error())
	}

	return outcome + " | " + defDescribeState(ctx, t, client)
}

// defDescribeState lists the attribute definitions and the indexes DescribeTable reports.
func defDescribeState(ctx context.Context, t *testing.T, client *dynamodb.Client) string {
	t.Helper()

	out, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(parityPokemonTable)})
	require.NoError(t, err)

	attributes := []string{}
	for _, a := range out.Table.AttributeDefinitions {
		attributes = append(attributes, aws.ToString(a.AttributeName)+":"+string(a.AttributeType))
	}

	indexes := []string{}
	for _, g := range out.Table.GlobalSecondaryIndexes {
		// a deleted index stays in the description of DynamoDB Local for a while
		if g.IndexStatus != dynamodbtypes.IndexStatusDeleting {
			indexes = append(indexes, aws.ToString(g.IndexName))
		}
	}

	sort.Strings(attributes)
	sort.Strings(indexes)

	return "attributes: " + strings.Join(attributes, ",") + " | indexes: " + strings.Join(indexes, ",")
}

func defCreateIndex(name string, keys ...dynamodbtypes.KeySchemaElement) dynamodbtypes.GlobalSecondaryIndexUpdate {
	return dynamodbtypes.GlobalSecondaryIndexUpdate{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
		IndexName: aws.String(name), KeySchema: keys, Projection: gsiAll(),
	}}
}

func defDeleteIndex(name string) dynamodbtypes.GlobalSecondaryIndexUpdate {
	return dynamodbtypes.GlobalSecondaryIndexUpdate{Delete: &dynamodbtypes.DeleteGlobalSecondaryIndexAction{IndexName: aws.String(name)}}
}

func TestE2E_UpdateTableCreateIndexDefinition(t *testing.T) {
	type updates = []dynamodbtypes.GlobalSecondaryIndexUpdate

	attrs := unusedAttrs3("id", "gk", "q", "r")
	noProjection := func(name string, keys ...dynamodbtypes.KeySchemaElement) updates {
		return updates{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{IndexName: aws.String(name), KeySchema: keys}}}
	}
	noType := dynamodbtypes.KeySchemaElement{AttributeName: aws.String("q")}
	noName := dynamodbtypes.KeySchemaElement{KeyType: dynamodbtypes.KeyTypeHash}
	numberGK := defAttrs{{AttributeName: aws.String("gk"), AttributeType: dynamodbtypes.ScalarAttributeTypeN}, unusedAttr("q")}
	badEntry := defAttrs{{AttributeType: dynamodbtypes.ScalarAttributeTypeS}}

	tests := []struct {
		name  string
		attrs defAttrs
		ups   updates
	}{
		{name: "OK", attrs: unusedAttrs3("id", "q"), ups: updates{defCreateIndex("fresh", defHash("q"))}},
		{name: "OKOnExistingAttributes", attrs: unusedAttrs3("id"), ups: updates{defCreateIndex("fresh", defHash("gk"))}},
		{name: "OKWithUnused", attrs: attrs, ups: updates{defCreateIndex("fresh", defHash("q"))}},
		{name: "NameTwoCharacters", attrs: attrs, ups: updates{defCreateIndex("ab", defHash("q"))}},
		{name: "NameWithSpace", attrs: attrs, ups: updates{defCreateIndex("a b", defHash("q"))}},
		{name: "NameTooLong", attrs: attrs, ups: updates{defCreateIndex(defNames(256), defHash("q"))}},
		{name: "NameLongest", attrs: attrs, ups: updates{defCreateIndex(defNames(255), defHash("q"))}},
		{name: "NameBeforeProjection", attrs: attrs, ups: noProjection("ab", defHash("q"))},
		{name: "NameBeforeKeySchemaShape", attrs: attrs, ups: updates{defCreateIndex("ab", defHash("q"), defHash("q"))}},
		{name: "NameBeforeUndefinedAttribute", attrs: attrs, ups: updates{defCreateIndex("ab", defHash("w"))}},
		{name: "ExistingNameBeforeProjection", attrs: attrs, ups: noProjection("existing", defHash("q"))},
		{name: "ExistingNameBeforeKeySchemaShape", attrs: attrs, ups: updates{defCreateIndex("existing", defHash("q"), defHash("q"))}},
		{name: "NoProjectionBeforeKeySchema", attrs: attrs, ups: noProjection("fresh")},
		{name: "NoProjectionBeforeUndefinedAttribute", attrs: attrs, ups: noProjection("fresh", defHash("w"))},
		{name: "EmptyKeySchema", attrs: attrs, ups: updates{defCreateIndex("fresh")}},
		{name: "OnlyRange", attrs: attrs, ups: updates{defCreateIndex("fresh", defRange("q"))}},
		{name: "RangeFirst", attrs: attrs, ups: updates{defCreateIndex("fresh", defRange("r"), defHash("q"))}},
		{name: "SameName", attrs: attrs, ups: updates{defCreateIndex("fresh", defHash("q"), defRange("q"))}},
		{name: "SameNameTwoHash", attrs: attrs, ups: updates{defCreateIndex("fresh", defHash("q"), defHash("q"))}},
		{name: "KeyWithoutType", attrs: attrs, ups: updates{defCreateIndex("fresh", noType)}},
		{name: "KeyWithoutName", attrs: attrs, ups: updates{defCreateIndex("fresh", noName)}},
		{name: "ShapeBeforeUndefinedAttribute", attrs: attrs, ups: updates{defCreateIndex("fresh", defHash("w"), defRange("w"))}},
		{name: "OnlyRangeBeforeUndefinedAttribute", attrs: attrs, ups: updates{defCreateIndex("fresh", defRange("w"))}},
		{name: "RangeFirstBeforeUndefinedAttribute", attrs: attrs, ups: updates{defCreateIndex("fresh", defRange("w"), defHash("v"))}},
		{name: "HashNotDefined", attrs: attrs, ups: updates{defCreateIndex("fresh", defHash("w"))}},
		{name: "RangeNotDefined", attrs: attrs, ups: updates{defCreateIndex("fresh", defHash("q"), defRange("w"))}},
		{name: "HashAndRangeNotDefined", attrs: attrs, ups: updates{defCreateIndex("fresh", defHash("w"), defRange("v"))}},
		{name: "NotDefinedInThisRequest", attrs: unusedAttrs3("id"), ups: updates{defCreateIndex("fresh", defHash("q"))}},
		// a create needs attribute definitions in its own request, even when the table has them
		{name: "NoAttributeDefinitions", ups: updates{defCreateIndex("fresh", defHash("gk"))}},
		{name: "EmptyAttributeDefinitions", attrs: defAttrs{}, ups: updates{defCreateIndex("fresh", defHash("gk"))}},
		{name: "NoAttributeDefinitionsBeforeBadName", ups: updates{defCreateIndex("ab", defHash("q"))}},
		{name: "NoAttributeDefinitionsBeforeNoProjection", ups: noProjection("fresh", defHash("q"))},
		{name: "NoAttributeDefinitionsBeforeShape", ups: updates{defCreateIndex("fresh", defHash("q"), defHash("q"))}},
		{name: "NoAttributeDefinitionsAfterExistingName", ups: updates{defCreateIndex("existing", defHash("gk"))}},
		{name: "NoAttributeDefinitionsAfterTwoCreates", ups: updates{defCreateIndex("fresh", defHash("gk")), defCreateIndex("other", defHash("gk"))}},
		{name: "DeleteNeedsNoAttributeDefinitions", ups: updates{defDeleteIndex("existing")}},
		// the type of an attribute the table has can't change
		{name: "RedefinedType", attrs: numberGK, ups: updates{defCreateIndex("fresh", defHash("q"))}},
		{name: "RedefinedTypeWithDelete", attrs: numberGK, ups: updates{defDeleteIndex("existing")}},
		{name: "RedefinedTypeAfterExistingName", attrs: numberGK, ups: updates{defCreateIndex("existing", defHash("q"))}},
		{name: "RedefinedTypeBeforeBadName", attrs: numberGK, ups: updates{defCreateIndex("ab", defHash("q"))}},
		{name: "RedefinedTypeBeforeNoProjection", attrs: numberGK, ups: noProjection("fresh", defHash("q"))},
		{name: "RedefinedTypeBeforeUndefinedAttribute", attrs: numberGK, ups: updates{defCreateIndex("fresh", defHash("w"))}},
		{name: "RedefinedTypeAfterMissingDelete", attrs: numberGK, ups: updates{defDeleteIndex("missing")}},
		{name: "SameTypeAgain", attrs: unusedAttrs3("id", "gk", "q"), ups: updates{defCreateIndex("fresh", defHash("q"))}},
		{name: "BadAttributeEntryBeforeNoProjection", attrs: badEntry, ups: noProjection("fresh", defHash("q"))},
		{name: "BadAttributeEntryBeforeBadName", attrs: badEntry, ups: updates{defCreateIndex("ab", defHash("q"))}},
		{name: "BadAttributeEntryAfterExistingName", attrs: badEntry, ups: updates{defCreateIndex("existing", defHash("q"))}},
		{name: "BadAttributeEntryWithDelete", attrs: badEntry, ups: updates{defDeleteIndex("existing")}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defUpdate(t, client, false, &dynamodb.UpdateTableInput{AttributeDefinitions: tt.attrs, GlobalSecondaryIndexUpdates: tt.ups})
			})
		})
	}
}

// With an index change, the checks of the new index come before the ones of the table settings.
func TestE2E_UpdateTableIndexDefinitionBeforeSettings(t *testing.T) {
	type updates = []dynamodbtypes.GlobalSecondaryIndexUpdate

	attrs := unusedAttrs3("id", "gk", "q")
	provisioned := func(name string, p *dynamodbtypes.ProvisionedThroughput, keys ...dynamodbtypes.KeySchemaElement) updates {
		return updates{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
			IndexName: aws.String(name), KeySchema: keys, Projection: gsiAll(), ProvisionedThroughput: p,
		}}}
	}
	noProjection := updates{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
		IndexName: aws.String("fresh"), KeySchema: defKeys2(defHash("q")), ProvisionedThroughput: settingsThroughput(5, 5),
	}}}

	tests := []struct {
		name  string
		attrs defAttrs
		table *dynamodbtypes.ProvisionedThroughput
		ups   updates
	}{
		{name: "TableCapacityAfterNoProjection", attrs: attrs, table: settingsThroughput(0, 5), ups: noProjection},
		{name: "TableCapacityAfterUndefinedAttribute", attrs: attrs, table: settingsThroughput(0, 5), ups: provisioned("fresh", settingsThroughput(5, 5), defHash("w"))},
		{name: "TableCapacityAfterNoAttributes", table: settingsThroughput(0, 5), ups: provisioned("fresh", settingsThroughput(5, 5), defHash("q"))},
		{name: "TableCapacityAfterBadAttributeEntry", attrs: defAttrs{{AttributeType: dynamodbtypes.ScalarAttributeTypeS}}, table: settingsThroughput(0, 5), ups: provisioned("fresh", settingsThroughput(5, 5), defHash("q"))},
		{name: "SameTableCapacityAfterBadShape", attrs: attrs, table: settingsThroughput(5, 5), ups: provisioned("fresh", settingsThroughput(5, 5), defHash("q"), defHash("q"))},
		{name: "IndexCapacityBeforeTableCapacity", attrs: attrs, table: settingsThroughput(0, 5), ups: provisioned("fresh", settingsThroughput(0, 5), defHash("q"))},
		{name: "IndexCapacityBeforeUndefinedAttribute", attrs: attrs, ups: provisioned("fresh", settingsThroughput(0, 5), defHash("w"))},
		{name: "IndexCapacityBeforeBadName", attrs: attrs, ups: provisioned("ab", settingsThroughput(0, 5), defHash("q"))},
		{name: "IndexCapacityBeforeShape", attrs: attrs, ups: provisioned("fresh", settingsThroughput(0, 5), defHash("q"), defHash("q"))},
		{name: "IndexCapacityAfterNoAttributes", ups: provisioned("fresh", settingsThroughput(0, 5), defHash("q"))},
		{name: "IndexCapacityAfterBadAttributeEntry", attrs: defAttrs{{AttributeType: dynamodbtypes.ScalarAttributeTypeS}}, ups: provisioned("fresh", settingsThroughput(0, 5), defHash("q"))},
		{name: "IndexCapacityAfterExistingName", attrs: attrs, ups: provisioned("existing", settingsThroughput(0, 5), defHash("q"))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defUpdate(t, client, true, &dynamodb.UpdateTableInput{
					AttributeDefinitions: tt.attrs, ProvisionedThroughput: tt.table, GlobalSecondaryIndexUpdates: tt.ups,
				})
			})
		})
	}
}

// Without an index change, DynamoDB Local reads no AttributeDefinitions of an UpdateTable: it
// reports no problem with them, and a later request that creates an index on an attribute they
// defined has to define it again.
func TestE2E_UpdateTableIgnoresAttributeDefinitionsWithoutIndexChange(t *testing.T) {
	protect := aws.Bool(true)
	badEntry := defAttrs{{AttributeType: dynamodbtypes.ScalarAttributeTypeS}}
	numberGK := defAttrs{{AttributeName: aws.String("gk"), AttributeType: dynamodbtypes.ScalarAttributeTypeN}}

	tests := []struct {
		name  string
		attrs defAttrs
	}{
		{name: "BadEntry", attrs: badEntry},
		{name: "RedefinedType", attrs: numberGK},
		{name: "Duplicate", attrs: unusedAttrs3("q", "q")},
		{name: "Unused", attrs: unusedAttrs3("q")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()
				defCreateUpdatable(ctx, t, client, false)

				first := defSendUpdate(ctx, t, client, &dynamodb.UpdateTableInput{
					TableName: aws.String(parityPokemonTable), AttributeDefinitions: tt.attrs, DeletionProtectionEnabled: protect,
				})

				// the index needs "q", defined by the request that did not change an index
				second := defSendUpdate(ctx, t, client, &dynamodb.UpdateTableInput{
					TableName:                   aws.String(parityPokemonTable),
					AttributeDefinitions:        unusedAttrs3("id"),
					GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{defCreateIndex("fresh", defHash("q"))},
				})

				return []string{first, second}
			})
		})
	}
}

// A rejected request keeps nothing of its AttributeDefinitions, whichever check rejects it.
func TestE2E_UpdateTableRejectedKeepsNothing(t *testing.T) {
	type updates = []dynamodbtypes.GlobalSecondaryIndexUpdate

	tests := []struct {
		name   string
		reject updates
	}{
		{name: "MissingDelete", reject: updates{defDeleteIndex("missing")}},
		{name: "ExistingName", reject: updates{defCreateIndex("existing", defHash("q"))}},
		{name: "BadName", reject: updates{defCreateIndex("ab", defHash("q"))}},
		{name: "UndefinedAttribute", reject: updates{defCreateIndex("fresh", defHash("w"))}},
		{name: "BadShape", reject: updates{defCreateIndex("fresh", defHash("q"), defHash("q"))}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()
				defCreateUpdatable(ctx, t, client, false)

				first := defSendUpdate(ctx, t, client, &dynamodb.UpdateTableInput{
					TableName: aws.String(parityPokemonTable), AttributeDefinitions: unusedAttrs3("q"),
					GlobalSecondaryIndexUpdates: tt.reject,
				})

				// "q" is not defined by this request: it must not be defined from the one before
				second := defSendUpdate(ctx, t, client, &dynamodb.UpdateTableInput{
					TableName:                   aws.String(parityPokemonTable),
					AttributeDefinitions:        unusedAttrs3("id"),
					GlobalSecondaryIndexUpdates: updates{defCreateIndex("fresh", defHash("q"))},
				})

				return []string{first, second}
			})
		})
	}
}
