package e2e

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The cases of this file send CreateTable and UpdateTable requests whose global secondary indexes
// have several attributes in a part of their key (#239): a partition key of up to 4 attributes
// and a sort key of up to 4, 8 elements in all, the HASH elements first.
//
// The requests Local rejects are compared in full, in pairs where two problems share a request,
// so the order of the checks is pinned too. The Query, paging, Scan and write cases of an index
// with several attributes follow the creation cases.

// maKS builds a key schema from "attr:H" and "attr:R" elements, separated by spaces.
func maKS(elements string) []dynamodbtypes.KeySchemaElement {
	out := []dynamodbtypes.KeySchemaElement{}

	for _, e := range strings.Fields(elements) {
		name, kind, _ := strings.Cut(e, ":")
		keyType := dynamodbtypes.KeyTypeRange

		if kind == "H" {
			keyType = dynamodbtypes.KeyTypeHash
		}

		out = append(out, dynamodbtypes.KeySchemaElement{AttributeName: aws.String(name), KeyType: keyType})
	}

	return out
}

// maDefs builds attribute definitions from "attr:S|N|B" elements, separated by spaces; a name with
// no type is S, and any other type is sent as is.
func maDefs(elements string) []dynamodbtypes.AttributeDefinition {
	out := []dynamodbtypes.AttributeDefinition{}

	for _, e := range strings.Fields(elements) {
		name, typ, ok := strings.Cut(e, ":")
		if !ok {
			typ = "S"
		}

		out = append(out, dynamodbtypes.AttributeDefinition{
			AttributeName: aws.String(name), AttributeType: dynamodbtypes.ScalarAttributeType(typ),
		})
	}

	return out
}

func maGSI(name, keys string) dynamodbtypes.GlobalSecondaryIndex {
	return dynamodbtypes.GlobalSecondaryIndex{IndexName: aws.String(name), KeySchema: maKS(keys), Projection: gsiAll()}
}

// maGSIWith is maGSI with one more element, which can be one that has no name or no type.
func maGSIWith(keys string, more dynamodbtypes.KeySchemaElement) dynamodbtypes.GlobalSecondaryIndex {
	g := maGSI("by-keys", keys)
	g.KeySchema = append(g.KeySchema, more)

	return g
}

// maSchema prints a key schema as "attr:KEYTYPE ..." in the order it has.
func maSchema(elements []dynamodbtypes.KeySchemaElement) string {
	parts := make([]string, 0, len(elements))

	for _, e := range elements {
		parts = append(parts, aws.ToString(e.AttributeName)+":"+string(e.KeyType))
	}

	return strings.Join(parts, " ")
}

// maDescribe returns what DescribeTable says about the keys of the table and of its indexes,
// without the fields that differ by engine (status, counts, times), the indexes sorted by name.
//
// An UpdateTable that changes an index lists the attribute definitions in the order of a Java
// HashMap on DynamoDB Local and sorted by name on minidyn (#341), so sortAttrs sorts them.
func maDescribe(ctx context.Context, t *testing.T, client *dynamodb.Client, sortAttrs bool) []string {
	t.Helper()

	out, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(parityPokemonTable)})
	require.NoError(t, err)

	res := []string{"table " + maSchema(out.Table.KeySchema)}
	attrs := []string{}

	for _, a := range out.Table.AttributeDefinitions {
		attrs = append(attrs, fmt.Sprintf("attr %s:%s", aws.ToString(a.AttributeName), a.AttributeType))
	}

	if sortAttrs {
		sort.Strings(attrs)
	}

	res = append(res, attrs...)

	gsis := []string{}

	for _, g := range out.Table.GlobalSecondaryIndexes {
		gsis = append(gsis, fmt.Sprintf("gsi %s %s", aws.ToString(g.IndexName), maSchema(g.KeySchema)))
	}

	// Local lists the indexes in the order of a Java HashMap of their names and minidyn by name
	// (#454, see TestE2E_IndexOrder), so they are compared sorted.
	sort.Strings(gsis)

	return append(res, gsis...)
}

// maCreate sends a CreateTable request on a table keyed by pk and returns the error text, or what
// DescribeTable lists.
func maCreate(t *testing.T, client *dynamodb.Client, in *dynamodb.CreateTableInput) any {
	t.Helper()

	ctx := context.Background()
	in.TableName = aws.String(parityPokemonTable)

	if in.BillingMode == "" {
		in.BillingMode = dynamodbtypes.BillingModePayPerRequest
	}

	if in.KeySchema == nil {
		in.KeySchema = maKS("pk:H")
	}

	if _, err := client.CreateTable(ctx, in, skipClientValidation); err != nil {
		return normalizeSDKErrorString(err.Error())
	}

	return maDescribe(ctx, t, client, false)
}

// A global index of up to 4 + 4 attributes of any scalar types, in the order of the request.
func TestE2E_MultiAttributeGSI_CreateTableAccepted(t *testing.T) {
	tests := []struct {
		name string
		defs string
		keys string
	}{
		{"TwoHashTwoRange", "pk a b c:N d:N", "a:H b:H c:R d:R"},
		{"TwoHashOnly", "pk a b", "a:H b:H"},
		{"ThreeHashOnly", "pk a b c", "a:H b:H c:H"},
		{"OneHashTwoRange", "pk a b c", "a:H b:R c:R"},
		{"FourHashFourRange", "pk a b c d e f g h", "a:H b:H c:H d:H e:R f:R g:R h:R"},
		{"OneHashFourRange", "pk a b c d e", "a:H b:R c:R d:R e:R"},
		{"MixedScalarTypes", "pk a b:N c:B d e:N f:B", "a:H b:H c:H d:R e:R f:R"},
		{"HashIncludesTableKey", "pk a", "pk:H a:H"},
		{"OneAttributeEach", "pk a b", "a:H b:R"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return maCreate(t, client, &dynamodb.CreateTableInput{
					AttributeDefinitions:   maDefs(tt.defs),
					GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{maGSI("by-keys", tt.keys)},
				})
			})
		})
	}
}

// The key schemas a global index can't have, and, in pairs, the order Local reads the problems in.
func TestE2E_MultiAttributeGSI_CreateTableRejected(t *testing.T) {
	tests := []struct {
		name string
		defs string
		keys string
	}{
		{"FiveHash", "pk a b c d e", "a:H b:H c:H d:H e:H"},
		{"FiveRange", "pk a b c d e f", "a:H b:R c:R d:R e:R f:R"},
		{"FiveHashThreeRange", "pk a b c d e f g h", "a:H b:H c:H d:H e:H f:R g:R h:R"},
		{"NineElements", "pk a b c d e f g h i", "a:H b:H c:H d:H e:R f:R g:R h:R i:R"},
		{"DuplicateInHash", "pk a b", "a:H a:H b:R"},
		{"DuplicateInRange", "pk a b", "a:H b:R b:R"},
		{"SameAttributeInHashAndRange", "pk a b", "a:H b:H b:R"},
		{"RangeBeforeHash", "pk a b c", "c:R a:H b:H"},
		{"HashAfterRange", "pk a b c", "a:H c:R b:H"},
		{"RangeBeforeSingleHash", "pk a b", "b:R a:H"},
		{"OnlyRange", "pk a b", "a:R b:R"},
		{"SecondHashNotDefined", "pk a c", "a:H b:H c:R"},
		{"FirstMissingDefinitionWins", "pk a", "a:H b:H c:R d:R"},
		{"FirstMissingDefinitionIsRange", "pk a b", "a:H b:H c:R d:R"},
		{"BoolDefinition", "pk a b:BOOL", "a:H b:H"},
		// the total comes before the elements, and the counts after them
		{"NineElementsBeforeOrder", "pk a b c d e f g h i", "i:R a:H b:H c:H d:H e:R f:R g:R h:R"},
		{"NineElementsBeforeDuplicate", "pk a b c d e f g h", "a:H b:H c:H d:H e:R f:R g:R h:R a:R"},
		{"OrderBeforeHashCount", "pk a b c d e f", "f:R a:H b:H c:H d:H e:H"},
		{"HashCountWithRangeLast", "pk a b c d e f", "a:H b:H c:H d:H e:H f:R"},
		{"DuplicateBeforeHashCount", "pk a b c d", "a:H b:H c:H d:H a:H"},
		{"NoHashBeforeRangeCount", "pk a b c d e", "a:R b:R c:R d:R e:R"},
		{"HashCountBeforeMissingDefinition", "pk a b c d", "a:H b:H c:H d:H e:H"},
		{"HashCountBeforeMissingDefinitionOfFirst", "pk b c d e", "a:H b:H c:H d:H e:H"},
		// each element in order: a problem of one comes before one of the next
		{"OrderBeforeLaterDuplicate", "pk a c", "c:R a:H a:H"},
		{"DuplicateBeforeLaterOrder", "pk a c", "a:H c:R a:H c:R"},
		{"DuplicateBeforeOrderAtOneElement", "pk a b", "a:R a:H"},
		{"DuplicateBeforeNoHash", "pk a", "a:R a:R"},
		{"NoHashBeforeMissingDefinition", "pk a", "a:R b:R"},
		{"DuplicateBeforeMissingDefinition", "pk a", "a:H a:H b:R"},
		{"BoolBeforeDuplicate", "pk a b:BOOL", "a:H a:H b:R"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return maCreate(t, client, &dynamodb.CreateTableInput{
					AttributeDefinitions:   maDefs(tt.defs),
					GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{maGSI("by-keys", tt.keys)},
				})
			})
		})
	}
}

// An element that has no name or no type is read at its place: after the problems of the elements
// before it, and before the counts.
func TestE2E_MultiAttributeGSI_CreateTableElementsInOrder(t *testing.T) {
	nameless := dynamodbtypes.KeySchemaElement{KeyType: dynamodbtypes.KeyTypeRange}
	typeless := dynamodbtypes.KeySchemaElement{AttributeName: aws.String("c")}
	named := func(name string) dynamodbtypes.KeySchemaElement {
		return dynamodbtypes.KeySchemaElement{AttributeName: aws.String(name)}
	}

	tests := []struct {
		name string
		defs string
		gsi  dynamodbtypes.GlobalSecondaryIndex
	}{
		{"NineElementsBeforeNameless", "pk a b c d e f g h", maGSIWith("a:H b:H c:H d:H e:R f:R g:R h:R", nameless)},
		{"NamelessBeforeHashCount", "pk a b c d e", maGSIWith("a:H b:H c:H d:H e:H", nameless)},
		{"OrderBeforeLaterNameless", "pk a b", maGSIWith("a:R b:H", nameless)},
		{"OrderBeforeLaterTypeless", "pk a b", maGSIWith("a:R b:H", typeless)},
		{"DuplicateBeforeLaterNameless", "pk a b", maGSIWith("a:H a:H", nameless)},
		{"TypelessBeforeDuplicateName", "pk a b", maGSIWith("a:H", named("a"))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return maCreate(t, client, &dynamodb.CreateTableInput{
					AttributeDefinitions:   maDefs(tt.defs),
					GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{tt.gsi},
				})
			})
		})
	}

	t.Run("FirstIndexRejectedBeforeSecond", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			return maCreate(t, client, &dynamodb.CreateTableInput{
				AttributeDefinitions:   maDefs("pk a b c d e"),
				GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{maGSI("first", "a:H b:H c:H d:H e:H"), maGSI("second", "a:H a:H")},
			})
		})
	})

	// the first index is fine, and the second one is the problem
	t.Run("SecondIndexRejectedAfterAcceptedFirst", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			return maCreate(t, client, &dynamodb.CreateTableInput{
				AttributeDefinitions:   maDefs("pk a b"),
				GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{maGSI("good", "a:H b:H"), maGSI("bad", "a:H a:H")},
			})
		})
	})

	// an unused definition is an error even next to a valid multi-attribute key
	t.Run("UnusedDefinitionBeforeMultiAttributeKey", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			return maCreate(t, client, &dynamodb.CreateTableInput{
				AttributeDefinitions:   maDefs("pk a b unused"),
				GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{maGSI("by-keys", "a:H b:H")},
			})
		})
	})
}

// The primary key and a local index keep one HASH and at most one RANGE element.
func TestE2E_MultiAttributeGSI_TableAndLocalIndexKeys(t *testing.T) {
	lsi := func(keys string) []dynamodbtypes.LocalSecondaryIndex {
		return []dynamodbtypes.LocalSecondaryIndex{{IndexName: aws.String("by-local"), KeySchema: maKS(keys), Projection: gsiAll()}}
	}

	tests := []struct {
		name string
		defs string
		keys string
		lsis []dynamodbtypes.LocalSecondaryIndex
	}{
		{"LocalIndexTwoRange", "pk sk l1 l2", "pk:H sk:R", lsi("pk:H l1:R l2:R")},
		{"LocalIndexTwoHash", "pk sk l1", "pk:H sk:R", lsi("pk:H l1:H sk:R")},
		{"LocalIndexRangeFirst", "pk sk l1", "pk:H sk:R", lsi("l1:R pk:H")},
		{"LocalIndexThreeElementsBeforeDuplicate", "pk sk l1", "pk:H sk:R", lsi("pk:H l1:R pk:H")},
		{"TableThreeElementsBeforeOrder", "pk sk", "sk:R pk:H pk:H", nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return maCreate(t, client, &dynamodb.CreateTableInput{
					AttributeDefinitions: maDefs(tt.defs), KeySchema: maKS(tt.keys), LocalSecondaryIndexes: tt.lsis,
				})
			})
		})
	}
}

// UpdateTable reads the key schema of an index to create as CreateTable does.
func TestE2E_MultiAttributeGSI_UpdateTable(t *testing.T) {
	tests := []struct {
		name string
		defs string
		keys string
	}{
		{"TwoHashTwoRange", "a b c:N d:N", "a:H b:H c:R d:R"},
		{"FiveHash", "a b c d e", "a:H b:H c:H d:H e:H"},
		{"FiveRange", "a b c d e f", "a:H b:R c:R d:R e:R f:R"},
		{"NineElements", "a b c d e f g h i", "a:H b:H c:H d:H e:R f:R g:R h:R i:R"},
		{"Duplicate", "a b", "a:H a:H b:R"},
		{"MissingDefinition", "a c", "a:H b:H c:R"},
		{"KeyOrder", "a b", "b:R a:H"},
		{"BoolDefinition", "a b:BOOL", "a:H b:H"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()

				_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
					TableName: aws.String(parityPokemonTable), KeySchema: maKS("pk:H"), AttributeDefinitions: maDefs("pk"),
					BillingMode: dynamodbtypes.BillingModePayPerRequest,
				})
				require.NoError(t, err)

				_, err = client.UpdateTable(ctx, &dynamodb.UpdateTableInput{
					TableName:                   aws.String(parityPokemonTable),
					AttributeDefinitions:        maDefs("pk " + tt.defs),
					GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{defCreateIndex("by-new", maKS(tt.keys)...)},
				}, skipClientValidation)
				if err != nil {
					return normalizeSDKErrorString(err.Error())
				}

				parityWaitUntilGSIActive(ctx, t, client, parityPokemonTable, "by-new")

				return maDescribe(ctx, t, client, true)
			})
		})
	}

	t.Run("AlongsideAnExistingIndex", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			ctx := context.Background()

			_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
				TableName: aws.String(parityPokemonTable), KeySchema: maKS("pk:H"), AttributeDefinitions: maDefs("pk gk"),
				GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{maGSI("existing", "gk:H")},
				BillingMode:            dynamodbtypes.BillingModePayPerRequest,
			})
			require.NoError(t, err)

			_, err = client.UpdateTable(ctx, &dynamodb.UpdateTableInput{
				TableName:                   aws.String(parityPokemonTable),
				AttributeDefinitions:        maDefs("pk gk q r"),
				GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{defCreateIndex("fresh", maKS("q:H r:H")...)},
			}, skipClientValidation)
			if err != nil {
				return normalizeSDKErrorString(err.Error())
			}

			parityWaitUntilGSIActive(ctx, t, client, parityPokemonTable, "fresh")

			return maDescribe(ctx, t, client, true)
		})
	})
}

// An attribute definition whose type is not B, N or S is rejected: in its entry for a CreateTable,
// where a name repeated after it is not reported, and after the types that change for an
// UpdateTable. The other problems with the request that follow the table name come first or after,
// whatever the attribute is used for.
func TestE2E_MultiAttributeGSI_AttributeType(t *testing.T) {
	bool2 := maDefs("pk a:BOOL")

	creates := []struct {
		name string
		in   dynamodb.CreateTableInput
	}{
		{"OnAnAttributeNoKeyUses", dynamodb.CreateTableInput{AttributeDefinitions: bool2, KeySchema: maKS("pk:H")}},
		{"AfterTheKeySchemaShape", dynamodb.CreateTableInput{AttributeDefinitions: bool2, KeySchema: maKS("pk:H a:R b:R")}},
		{"AfterAnEmptyKeySchema", dynamodb.CreateTableInput{AttributeDefinitions: bool2, KeySchema: []dynamodbtypes.KeySchemaElement{}}},
		{"AfterADuplicateDefinition", dynamodb.CreateTableInput{AttributeDefinitions: maDefs("pk pk a:BOOL"), KeySchema: maKS("pk:H")}},
		{"BeforeADuplicateDefinition", dynamodb.CreateTableInput{AttributeDefinitions: maDefs("a:BOOL pk pk"), KeySchema: maKS("pk:H")}},
		{"BeforeTheKeyIsDefined", dynamodb.CreateTableInput{AttributeDefinitions: maDefs("a:BOOL"), KeySchema: maKS("pk:H")}},
		{"BeforeABadIndexName", dynamodb.CreateTableInput{
			AttributeDefinitions: bool2, KeySchema: maKS("pk:H"), GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{maGSI("ab", "a:H")},
		}},
		{"OnATableKey", dynamodb.CreateTableInput{AttributeDefinitions: maDefs("pk:BOOL"), KeySchema: maKS("pk:H")}},
		{"UnknownType", dynamodb.CreateTableInput{AttributeDefinitions: maDefs("pk a:X"), KeySchema: maKS("pk:H")}},
		{"AfterABadName", dynamodb.CreateTableInput{
			AttributeDefinitions: append([]dynamodbtypes.AttributeDefinition{{AttributeType: "BOOL"}}, maDefs("pk")...), KeySchema: maKS("pk:H"),
		}},
	}

	for _, tt := range creates {
		t.Run("CreateTable"+tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defCreate(t, client, &tt.in)
			})
		})
	}

	// the table has id and gk, both S, and an index on gk
	updates := []struct {
		name string
		defs string
		keys string
	}{
		{"WithAnIndexToCreate", "id gk q:BOOL", "q:H"},
		{"BeforeABadIndexName", "id gk q:BOOL", "ab:H"},
		{"AfterARedefinedType", "id gk:N q:BOOL", "q:H"},
		{"AfterARedefinedTypeInALaterEntry", "id q:BOOL gk:N", "q:H"},
		{"RedefinedToBool", "id gk:BOOL q", "q:H"},
	}

	for _, tt := range updates {
		t.Run("UpdateTable"+tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				name := "fresh"
				if tt.name == "BeforeABadIndexName" {
					name = "ab"
				}

				return defUpdate(t, client, false, &dynamodb.UpdateTableInput{
					AttributeDefinitions:        maDefs(tt.defs),
					GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{defCreateIndex(name, maKS(tt.keys)...)},
				})
			})
		})
	}

	t.Run("UpdateTableWithADelete", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			return defUpdate(t, client, false, &dynamodb.UpdateTableInput{
				AttributeDefinitions:        maDefs("id gk q:BOOL"),
				GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{defDeleteIndex("existing")},
			})
		})
	})

	// Local reads no definition of a request that changes no index
	t.Run("UpdateTableWithNoIndexChange", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			return defUpdate(t, client, false, &dynamodb.UpdateTableInput{
				AttributeDefinitions:      maDefs("id gk q:BOOL"),
				DeletionProtectionEnabled: aws.Bool(true),
			})
		})
	})
}

// The capacity of the table is read before the capacity of an index with a multi-attribute key.
func TestE2E_MultiAttributeGSI_CapacityBeforeTheLimit(t *testing.T) {
	t.Run("CreateTableWithNoTableCapacity", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			gsi := maGSI("by-keys", "a:H b:H")
			gsi.ProvisionedThroughput = settingsThroughput(1, 1)

			return maCreate(t, client, &dynamodb.CreateTableInput{
				AttributeDefinitions:   maDefs("pk a b"),
				GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{gsi},
				ProvisionedThroughput:  settingsThroughput(0, 1),
				BillingMode:            dynamodbtypes.BillingModeProvisioned,
			})
		})
	})

	t.Run("UpdateTableWithNoTableCapacity", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			create := defCreateIndex("by-keys", maKS("a:H b:H")...)
			create.Create.ProvisionedThroughput = settingsThroughput(1, 1)

			return defUpdate(t, client, true, &dynamodb.UpdateTableInput{
				AttributeDefinitions:        maDefs("id gk a b"),
				ProvisionedThroughput:       settingsThroughput(0, 1),
				GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{create},
			})
		})
	})
}
