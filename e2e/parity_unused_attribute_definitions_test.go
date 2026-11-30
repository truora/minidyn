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

// The cases of this file send CreateTable and UpdateTable requests whose AttributeDefinitions
// name an attribute that no key schema uses (#272), or name one twice.
//
// DynamoDB Local rejects an unused definition in CreateTable with a message about counts that
// names no attribute (minidyn adds the attributes as detail), and takes it in UpdateTable. It
// reads the definitions in order (the name of each entry, whether it came before, then its
// type), and reports the unused ones after every problem with the key schema and the indexes
// and before the capacity and limits of the table.

type unusedAttrs = []dynamodbtypes.AttributeDefinition

func unusedAttr(name string) dynamodbtypes.AttributeDefinition {
	return dynamodbtypes.AttributeDefinition{AttributeName: aws.String(name), AttributeType: dynamodbtypes.ScalarAttributeTypeS}
}

func unusedAttrs3(names ...string) unusedAttrs {
	out := unusedAttrs{}
	for _, n := range names {
		out = append(out, unusedAttr(n))
	}

	return out
}

func unusedHash(name string) dynamodbtypes.KeySchemaElement {
	return dynamodbtypes.KeySchemaElement{AttributeName: aws.String(name), KeyType: dynamodbtypes.KeyTypeHash}
}

func unusedRange(name string) dynamodbtypes.KeySchemaElement {
	return dynamodbtypes.KeySchemaElement{AttributeName: aws.String(name), KeyType: dynamodbtypes.KeyTypeRange}
}

// unusedCreate sends the request and returns the error text, or OK and the attribute definitions
// DescribeTable reports.
func unusedCreate(t *testing.T, client *dynamodb.Client, in *dynamodb.CreateTableInput) string {
	t.Helper()

	ctx := context.Background()
	in.TableName = aws.String(parityPokemonTable)

	if in.BillingMode == "" {
		in.BillingMode = dynamodbtypes.BillingModePayPerRequest
	}

	if in.KeySchema == nil {
		in.KeySchema = []dynamodbtypes.KeySchemaElement{unusedHash("id")}
	}

	if _, err := client.CreateTable(ctx, in, skipClientValidation); err != nil {
		return normalizeSDKErrorString(err.Error())
	}

	out, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(parityPokemonTable)})
	require.NoError(t, err)

	return "OK " + unusedDescribed(out.Table)
}

// unusedDescribed lists the attribute definitions of a description by name: Local lists the key
// of the table first.
func unusedDescribed(d *dynamodbtypes.TableDescription) string {
	described := []string{}
	for _, a := range d.AttributeDefinitions {
		described = append(described, fmt.Sprintf("%s:%s", aws.ToString(a.AttributeName), a.AttributeType))
	}

	sort.Strings(described)

	return strings.Join(described, ",")
}

func unusedGSI(name string, keys ...dynamodbtypes.KeySchemaElement) dynamodbtypes.GlobalSecondaryIndex {
	return dynamodbtypes.GlobalSecondaryIndex{IndexName: aws.String(name), KeySchema: keys, Projection: gsiAll()}
}

func unusedLSI(name string, keys ...dynamodbtypes.KeySchemaElement) dynamodbtypes.LocalSecondaryIndex {
	return dynamodbtypes.LocalSecondaryIndex{IndexName: aws.String(name), KeySchema: keys, Projection: gsiAll()}
}

func TestE2E_CreateTableUnusedAttributeDefinitions(t *testing.T) {
	idRange := []dynamodbtypes.KeySchemaElement{unusedHash("id"), unusedRange("sk")}

	tests := []struct {
		name string
		in   dynamodb.CreateTableInput
	}{
		{name: "OneUnused", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("id", "extra")}},
		{name: "UnusedFirst", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("extra", "id")}},
		// Local names none of them, so the order of the names is minidyn's (sorted)
		{name: "TwoUnused", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("id", "x", "y")}},
		{name: "TwoUnusedReversed", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("id", "y", "x")}},
		{name: "ThreeUnused", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("z", "id", "y", "x")}},
		{name: "UnusedSortKey", in: dynamodb.CreateTableInput{KeySchema: idRange, AttributeDefinitions: unusedAttrs3("id", "sk", "extra")}},
		// the attributes an index names are used, wherever the index is
		{name: "UsedByGSI", in: dynamodb.CreateTableInput{
			AttributeDefinitions:   unusedAttrs3("id", "gk"),
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{unusedGSI("by-gk", unusedHash("gk"))},
		}},
		{name: "UsedByGSISortKey", in: dynamodb.CreateTableInput{
			AttributeDefinitions:   unusedAttrs3("id", "gk", "gr"),
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{unusedGSI("by-gk", unusedHash("gk"), unusedRange("gr"))},
		}},
		{name: "UsedByLSI", in: dynamodb.CreateTableInput{
			KeySchema:             idRange,
			AttributeDefinitions:  unusedAttrs3("id", "sk", "lk"),
			LocalSecondaryIndexes: []dynamodbtypes.LocalSecondaryIndex{unusedLSI("by-lk", unusedHash("id"), unusedRange("lk"))},
		}},
		{name: "UsedByTwoIndexes", in: dynamodb.CreateTableInput{
			AttributeDefinitions: unusedAttrs3("id", "gk"),
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{
				unusedGSI("by-gk", unusedHash("gk")), unusedGSI("by-gk-too", unusedHash("gk")), unusedGSI("by-id", unusedHash("id")),
			},
		}},
		{name: "UnusedBesideUsedByGSI", in: dynamodb.CreateTableInput{
			AttributeDefinitions:   unusedAttrs3("id", "gk", "extra"),
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{unusedGSI("by-gk", unusedHash("gk"))},
		}},
		{name: "OnlyTheKeyOfTheTableUsedByAnIndex", in: dynamodb.CreateTableInput{
			AttributeDefinitions:   unusedAttrs3("id", "extra"),
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{unusedGSI("by-id", unusedHash("id"))},
		}},
		// a name that repeats, whatever the type and whether the key uses it
		{name: "DuplicateKey", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("id", "id")}},
		{name: "DuplicateUnused", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("id", "x", "x")}},
		{name: "DuplicateUnusedFirst", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("x", "x", "id")}},
		{name: "DuplicateOtherType", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs{
			unusedAttr("id"), {AttributeName: aws.String("id"), AttributeType: dynamodbtypes.ScalarAttributeTypeN},
		}}},
		// the entries are read in order: name, repeat, type
		{name: "DuplicateBeforeMissingType", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs{
			unusedAttr("id"), {AttributeName: aws.String("id")},
		}}},
		{name: "MissingTypeBeforeDuplicate", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs{
			{AttributeName: aws.String("id")}, unusedAttr("id"),
		}}},
		{name: "DuplicateBeforeMissingName", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs{
			unusedAttr("id"), unusedAttr("id"), {AttributeType: dynamodbtypes.ScalarAttributeTypeS},
		}}},
		{name: "MissingNameBeforeDuplicate", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs{
			{AttributeType: dynamodbtypes.ScalarAttributeTypeS}, unusedAttr("id"), unusedAttr("id"),
		}}},
		{name: "EmptyNameBeforeDuplicate", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("", "id", "id")}},
		{name: "DuplicateBeforeEmptyName", in: dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3("id", "id", "")}},
		// a repeat comes before the key attribute missing from the definitions, and an unused
		// definition does not hide that one
		{name: "DuplicateBeforeKeyNotDefined", in: dynamodb.CreateTableInput{
			KeySchema: []dynamodbtypes.KeySchemaElement{unusedHash("w")}, AttributeDefinitions: unusedAttrs3("x", "x"),
		}},
		{name: "UnusedAndKeyNotDefined", in: dynamodb.CreateTableInput{
			KeySchema: []dynamodbtypes.KeySchemaElement{unusedHash("w")}, AttributeDefinitions: unusedAttrs3("x"),
		}},
		{name: "UnusedAndSortKeyNotDefined", in: dynamodb.CreateTableInput{
			KeySchema: idRange, AttributeDefinitions: unusedAttrs3("id", "x"),
		}},
		// after the problems with an index
		{name: "UnusedAfterGSIWithoutProjection", in: dynamodb.CreateTableInput{
			AttributeDefinitions: unusedAttrs3("id", "extra"),
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{
				{IndexName: aws.String("by-id"), KeySchema: []dynamodbtypes.KeySchemaElement{unusedHash("id")}},
			},
		}},
		{name: "UnusedAfterGSIWithoutName", in: dynamodb.CreateTableInput{
			AttributeDefinitions: unusedAttrs3("id", "extra"),
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{
				{KeySchema: []dynamodbtypes.KeySchemaElement{unusedHash("id")}, Projection: gsiAll()},
			},
		}},
		{name: "UnusedAfterLSIWithoutName", in: dynamodb.CreateTableInput{
			KeySchema:            idRange,
			AttributeDefinitions: unusedAttrs3("id", "sk", "extra"),
			LocalSecondaryIndexes: []dynamodbtypes.LocalSecondaryIndex{
				{KeySchema: idRange, Projection: gsiAll()},
			},
		}},
		{name: "UnusedAfterProvisionedGSIWithoutCapacity", in: dynamodb.CreateTableInput{
			BillingMode:           dynamodbtypes.BillingModeProvisioned,
			ProvisionedThroughput: settingsThroughput(5, 5),
			AttributeDefinitions:  unusedAttrs3("id", "extra"),
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{
				unusedGSI("by-id", unusedHash("id")),
			},
		}},
		{name: "UnusedAfterProvisionedGSIWithZeroCapacity", in: dynamodb.CreateTableInput{
			BillingMode:           dynamodbtypes.BillingModeProvisioned,
			ProvisionedThroughput: settingsThroughput(5, 5),
			AttributeDefinitions:  unusedAttrs3("id", "extra"),
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{
				{IndexName: aws.String("by-id"), KeySchema: []dynamodbtypes.KeySchemaElement{unusedHash("id")}, Projection: gsiAll(), ProvisionedThroughput: settingsThroughput(0, 5)},
			},
		}},
		// before the capacity and the limits of the table
		{name: "UnusedBeforeMissingCapacity", in: dynamodb.CreateTableInput{
			BillingMode: dynamodbtypes.BillingModeProvisioned, AttributeDefinitions: unusedAttrs3("id", "extra"),
		}},
		{name: "UnusedBeforeZeroCapacity", in: dynamodb.CreateTableInput{
			BillingMode: dynamodbtypes.BillingModeProvisioned, ProvisionedThroughput: settingsThroughput(0, 5),
			AttributeDefinitions: unusedAttrs3("id", "extra"),
		}},
		{name: "UnusedBeforeBadLimits", in: dynamodb.CreateTableInput{
			OnDemandThroughput: settingsLimits(0, -5), AttributeDefinitions: unusedAttrs3("id", "extra"),
		}},
		{name: "UnusedWithDeletionProtection", in: dynamodb.CreateTableInput{
			DeletionProtectionEnabled: aws.Bool(true), AttributeDefinitions: unusedAttrs3("id", "extra"),
		}},
		// and the table settings still apply once every definition is used
		{name: "UsedWithMissingCapacity", in: dynamodb.CreateTableInput{
			BillingMode: dynamodbtypes.BillingModeProvisioned, AttributeDefinitions: unusedAttrs3("id"),
		}},
		// the capacity error of an index is reported before the one of the table
		{name: "NoTableCapacityGSIWithoutCapacity", in: dynamodb.CreateTableInput{
			BillingMode: dynamodbtypes.BillingModeProvisioned, AttributeDefinitions: unusedAttrs3("id"),
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{unusedGSI("by-id", unusedHash("id"))},
		}},
		{name: "NoTableCapacityGSIWithZeroCapacity", in: dynamodb.CreateTableInput{
			BillingMode: dynamodbtypes.BillingModeProvisioned, AttributeDefinitions: unusedAttrs3("id"),
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{
				{IndexName: aws.String("by-id"), KeySchema: []dynamodbtypes.KeySchemaElement{unusedHash("id")}, Projection: gsiAll(), ProvisionedThroughput: settingsThroughput(0, 0)},
			},
		}},
		{name: "ZeroTableCapacityGSIWithoutCapacity", in: dynamodb.CreateTableInput{
			BillingMode: dynamodbtypes.BillingModeProvisioned, ProvisionedThroughput: settingsThroughput(0, 5),
			AttributeDefinitions:   unusedAttrs3("id"),
			GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{unusedGSI("by-id", unusedHash("id"))},
		}},
		{name: "UsedWithBadLimits", in: dynamodb.CreateTableInput{
			OnDemandThroughput: settingsLimits(0, -5), AttributeDefinitions: unusedAttrs3("id"),
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return unusedCreate(t, client, &tt.in)
			})
		})
	}
}

// TestE2E_CreateTableInvalidBillingModeBeforeUnusedAttributes covers the divergence of
// TestE2E_CreateTableInvalidBillingMode (a 500 on DynamoDB Local) with an unused definition: the
// billing mode is reported first by both.
func TestE2E_CreateTableInvalidBillingModeBeforeUnusedAttributes(t *testing.T) {
	bad := func(in *dynamodb.CreateTableInput) {
		in.BillingMode = "FOO"
		in.ProvisionedThroughput = settingsThroughput(5, 5)
		in.AttributeDefinitions = append(in.AttributeDefinitions, unusedAttr("extra"))
	}
	noTable := "describe: operation error DynamoDB: DescribeTable, https response error StatusCode: 400, RequestID: , ResourceNotFoundException: Cannot do operations on a non-existent table"

	runDivergence(t, []settingsCreateOption{bad}, nil,
		[]string{"create: operation error DynamoDB: CreateTable, https response error StatusCode: 400, RequestID: , api error ValidationException: " + settingsBadModeMessage, noTable},
		[]string{"create: " + settingsLocal500Create, noTable})
}

// unusedUpdate creates a table with a key and, when withIndex, a global secondary index on "type",
// sends the UpdateTable request and returns OK or the error text, then the attribute definitions
// and indexes DescribeTable reports.
func unusedUpdate(t *testing.T, client *dynamodb.Client, withIndex bool, in *dynamodb.UpdateTableInput) string {
	t.Helper()

	ctx := context.Background()

	create := &dynamodb.CreateTableInput{
		TableName:            aws.String(parityPokemonTable),
		BillingMode:          dynamodbtypes.BillingModePayPerRequest,
		KeySchema:            []dynamodbtypes.KeySchemaElement{unusedHash("id")},
		AttributeDefinitions: unusedAttrs3("id"),
	}

	if withIndex {
		create.AttributeDefinitions = unusedAttrs3("id", "type")
		create.GlobalSecondaryIndexes = []dynamodbtypes.GlobalSecondaryIndex{unusedGSI("existing", unusedHash("type"))}
	}

	_, err := client.CreateTable(ctx, create)
	require.NoError(t, err)

	if withIndex {
		parityWaitUntilGSIActive(ctx, t, client, parityPokemonTable, "existing")
	}

	in.TableName = aws.String(parityPokemonTable)

	outcome := "OK"
	if _, updateErr := client.UpdateTable(ctx, in, skipClientValidation); updateErr != nil {
		outcome = normalizeSDKErrorString(updateErr.Error())
	}

	out, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(parityPokemonTable)})
	require.NoError(t, err)

	// with index changes, Local keeps the unused definitions of the request in the description
	attributes := ""
	if len(in.GlobalSecondaryIndexUpdates) == 0 {
		attributes = " | attributes: " + unusedDescribed(out.Table)
	}

	return outcome + attributes + " | protected: " + fmt.Sprint(aws.ToBool(out.Table.DeletionProtectionEnabled))
}

func unusedCreateIndex(name, attr string) dynamodbtypes.GlobalSecondaryIndexUpdate {
	return dynamodbtypes.GlobalSecondaryIndexUpdate{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
		IndexName: aws.String(name), KeySchema: []dynamodbtypes.KeySchemaElement{unusedHash(attr)}, Projection: gsiAll(),
	}}
}

// DynamoDB Local takes AttributeDefinitions that no index of an UpdateTable uses, and a name that
// repeats. DescribeTable does not report them when the UpdateTable changes no index; with a GSI
// create or delete Local keeps them.
func TestE2E_UpdateTableUnusedAttributeDefinitions(t *testing.T) {
	protect := aws.Bool(true)

	tests := []struct {
		name      string
		withIndex bool
		in        dynamodb.UpdateTableInput
	}{
		{name: "OneUnused", in: dynamodb.UpdateTableInput{AttributeDefinitions: unusedAttrs3("extra"), DeletionProtectionEnabled: protect}},
		{name: "TwoUnused", in: dynamodb.UpdateTableInput{AttributeDefinitions: unusedAttrs3("y", "x"), DeletionProtectionEnabled: protect}},
		{name: "AlreadyDefinedAndUsed", in: dynamodb.UpdateTableInput{AttributeDefinitions: unusedAttrs3("id"), DeletionProtectionEnabled: protect}},
		{name: "Duplicate", in: dynamodb.UpdateTableInput{AttributeDefinitions: unusedAttrs3("id", "id", "extra"), DeletionProtectionEnabled: protect}},
		{name: "DuplicateUnused", in: dynamodb.UpdateTableInput{AttributeDefinitions: unusedAttrs3("x", "x"), DeletionProtectionEnabled: protect}},
		{name: "UnusedWithIndexCreate", in: dynamodb.UpdateTableInput{
			AttributeDefinitions:        unusedAttrs3("type", "extra"),
			GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{unusedCreateIndex("fresh", "type")},
		}},
		{name: "UsedByIndexCreate", in: dynamodb.UpdateTableInput{
			AttributeDefinitions:        unusedAttrs3("type"),
			GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{unusedCreateIndex("fresh", "type")},
		}},
		{name: "DuplicateWithIndexCreate", in: dynamodb.UpdateTableInput{
			AttributeDefinitions:        unusedAttrs3("type", "type"),
			GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{unusedCreateIndex("fresh", "type")},
		}},
		{name: "UnusedWithIndexDelete", withIndex: true, in: dynamodb.UpdateTableInput{
			AttributeDefinitions: unusedAttrs3("extra"),
			GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{
				{Delete: &dynamodbtypes.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("existing")}},
			},
		}},
		{name: "UnusedWithExistingIndex", withIndex: true, in: dynamodb.UpdateTableInput{AttributeDefinitions: unusedAttrs3("extra"), DeletionProtectionEnabled: protect}},
		// an unused definition changes none of the other checks
		{name: "UnusedWithZeroCapacity", in: dynamodb.UpdateTableInput{
			AttributeDefinitions: unusedAttrs3("extra"), ProvisionedThroughput: settingsThroughput(0, 1),
		}},
		{name: "UnusedWithMissingIndexDelete", in: dynamodb.UpdateTableInput{
			AttributeDefinitions: unusedAttrs3("extra"),
			GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{
				{Delete: &dynamodbtypes.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("missing")}},
			},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return unusedUpdate(t, client, tt.withIndex, &tt.in)
			})
		})
	}
}
