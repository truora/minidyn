package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// The cases of this file build a table as the front ends do for CreateTable: the attribute
// definitions, the primary key, the indexes, then the checks that need all of them.

type createRequest struct {
	attrs   []*types.AttributeDefinition
	billing string
	input   types.CreateTableInput
	gsis    []*types.GlobalSecondaryIndex
	lsis    []*types.LocalSecondaryIndex
}

func attrDef(name, typ string) *types.AttributeDefinition {
	return &types.AttributeDefinition{AttributeName: new(name), AttributeType: new(typ)}
}

func hashKeySchema(name string) []*types.KeySchemaElement {
	return []*types.KeySchemaElement{{AttributeName: name, KeyType: "HASH"}}
}

func hashRangeKeySchema(hash, rng string) []*types.KeySchemaElement {
	return []*types.KeySchemaElement{{AttributeName: hash, KeyType: "HASH"}, {AttributeName: rng, KeyType: "RANGE"}}
}

func gsiOn(name string, ks ...*types.KeySchemaElement) *types.GlobalSecondaryIndex {
	return &types.GlobalSecondaryIndex{IndexName: new(name), KeySchema: ks, Projection: gsiAllProjection()}
}

func lsiOn(name string, ks []*types.KeySchemaElement) *types.LocalSecondaryIndex {
	return &types.LocalSecondaryIndex{IndexName: new(name), KeySchema: ks, Projection: gsiAllProjection()}
}

func (r createRequest) run() error {
	table := NewTable("described")

	if err := table.ValidateCreateKeySchema(r.input.KeySchema); err != nil {
		return err
	}

	if err := table.SetCreateAttributeDefinitions(r.attrs); err != nil {
		return err
	}

	table.BillingMode = new(r.billing)

	if err := table.CreatePrimaryIndex(&r.input); err != nil {
		return err
	}

	if err := table.AddIndexes(r.gsis, r.lsis); err != nil {
		return err
	}

	return table.ValidateCreate(&r.input)
}

func onDemandRequest(attrs ...*types.AttributeDefinition) createRequest {
	return createRequest{
		attrs:   attrs,
		billing: "PAY_PER_REQUEST",
		input:   types.CreateTableInput{KeySchema: hashKeySchema("pk")},
	}
}

const testMsgUnusedAttributes = "The number of attributes in key schema must match the number of attributes defined in attribute definitions."

func TestCreateTableRejectsAttributeDefinitionsNoKeyUses(t *testing.T) {
	r := onDemandRequest(attrDef("pk", "S"), attrDef("extra", "S"))

	err := r.run()
	requireValidation(t, err, "ValidationException",
		types.WithDetail(testMsgUnusedAttributes, "table", "described", "unused", "extra"))
}

func TestCreateTableNamesEveryUnusedAttributeByName(t *testing.T) {
	// the order of the request does not decide the order of the names
	for _, attrs := range [][]*types.AttributeDefinition{
		{attrDef("pk", "S"), attrDef("zz", "S"), attrDef("aa", "N")},
		{attrDef("aa", "N"), attrDef("zz", "S"), attrDef("pk", "S")},
	} {
		err := onDemandRequest(attrs...).run()
		requireValidation(t, err, "ValidationException",
			types.WithDetail(testMsgUnusedAttributes, "table", "described", "unused", "aa, zz"))
	}
}

func TestCreateTableAcceptsAttributesUsedByAnyKey(t *testing.T) {
	// a global secondary index key, two indexes sharing an attribute, and the key of the table
	// used again by an index
	r := onDemandRequest(attrDef("pk", "S"), attrDef("g1", "S"), attrDef("g2", "N"))
	r.gsis = []*types.GlobalSecondaryIndex{
		gsiOn("one", hashKeySchema("g1")[0], &types.KeySchemaElement{AttributeName: "g2", KeyType: "RANGE"}),
		gsiOn("two", hashKeySchema("g1")[0]),
		gsiOn("three", hashKeySchema("pk")[0]),
	}
	require.NoError(t, r.run())

	// a local secondary index sort key
	r = onDemandRequest(attrDef("pk", "S"), attrDef("sk", "S"), attrDef("lk", "S"))
	r.input.KeySchema = hashRangeKeySchema("pk", "sk")
	r.lsis = []*types.LocalSecondaryIndex{lsiOn("local", hashRangeKeySchema("pk", "lk"))}
	require.NoError(t, r.run())

	// an attribute used only by a global index and only by a local one
	r = onDemandRequest(attrDef("pk", "S"), attrDef("sk", "S"), attrDef("lk", "S"), attrDef("gk", "S"))
	r.input.KeySchema = hashRangeKeySchema("pk", "sk")
	r.lsis = []*types.LocalSecondaryIndex{lsiOn("local", hashRangeKeySchema("pk", "lk"))}
	r.gsis = []*types.GlobalSecondaryIndex{gsiOn("global", hashKeySchema("gk")[0])}
	require.NoError(t, r.run())
}

func TestCreateTableUnusedAttributeWithIndexes(t *testing.T) {
	r := onDemandRequest(attrDef("pk", "S"), attrDef("g1", "S"), attrDef("extra", "S"))
	r.gsis = []*types.GlobalSecondaryIndex{gsiOn("one", hashKeySchema("g1")[0])}

	requireValidation(t, r.run(), "ValidationException",
		types.WithDetail(testMsgUnusedAttributes, "table", "described", "unused", "extra"))
}

func TestCreateTableRejectsDuplicateAttributeDefinitions(t *testing.T) {
	const message = "Cannot have two attributes with the same name"

	// the same type or another one, used or not: the second entry is the duplicate
	for _, attrs := range [][]*types.AttributeDefinition{
		{attrDef("pk", "S"), attrDef("pk", "S")},
		{attrDef("pk", "S"), attrDef("pk", "N")},
		{attrDef("pk", "S"), attrDef("x", "S"), attrDef("x", "S")},
	} {
		err := NewTable("described").SetCreateAttributeDefinitions(attrs)
		requireValidation(t, err, "ValidationException",
			types.WithDetail(message, "attribute", types.StringValue(attrs[len(attrs)-1].AttributeName), "table", "described"))
	}

	// UpdateTable takes a repeated definition, DynamoDB Local does
	require.NoError(t, NewTable("described").SetAttributeDefinition([]*types.AttributeDefinition{attrDef("pk", "S"), attrDef("pk", "S")}))
}

// DynamoDB Local reads each entry in order: its name, then whether the name came before, then its
// type. So a repeat is reported before the missing type of the same entry, and a malformed entry
// before a repeat that comes after it.
func TestCreateTableAttributeDefinitionEntriesAreReadInOrder(t *testing.T) {
	const duplicate = "Cannot have two attributes with the same name"

	noType := &types.AttributeDefinition{AttributeName: new("pk")}
	err := NewTable("described").SetCreateAttributeDefinitions([]*types.AttributeDefinition{attrDef("pk", "S"), noType})
	requireValidation(t, err, "ValidationException", types.WithDetail(duplicate, "attribute", "pk", "table", "described"))

	err = NewTable("described").SetCreateAttributeDefinitions([]*types.AttributeDefinition{noType, attrDef("pk", "S")})
	requireValidation(t, err, "ValidationException", types.WithDetail(msgNoAttributeType, "attribute", "pk", "table", "described"))

	noName := &types.AttributeDefinition{AttributeType: new("S")}
	err = NewTable("described").SetCreateAttributeDefinitions([]*types.AttributeDefinition{noName, attrDef("pk", "S"), attrDef("pk", "S")})
	requireValidation(t, err, "ValidationException", types.WithDetail(msgNoKeyAttribute, "table", "described"))

	err = NewTable("described").SetCreateAttributeDefinitions([]*types.AttributeDefinition{attrDef("pk", "S"), attrDef("pk", "S"), noName})
	requireValidation(t, err, "ValidationException", types.WithDetail(duplicate, "attribute", "pk", "table", "described"))
}

// DynamoDB Local reports the unused attribute after every problem with an index and before the
// capacity and the on-demand limits of the table.
func TestCreateTableUnusedAttributeOrder(t *testing.T) {
	unused := types.WithDetail(testMsgUnusedAttributes, "table", "described", "unused", "extra")

	// before the capacity and the limits of the table
	r := createRequest{
		attrs:   []*types.AttributeDefinition{attrDef("pk", "S"), attrDef("extra", "S")},
		billing: "PROVISIONED",
		input:   types.CreateTableInput{KeySchema: hashKeySchema("pk")},
	}
	requireValidation(t, r.run(), "ValidationException", unused)

	r.input.ProvisionedThroughput = throughput(0, 0)
	requireValidation(t, r.run(), "ValidationException", unused)

	r = onDemandRequest(attrDef("pk", "S"), attrDef("extra", "S"))
	r.input.OnDemandThroughput = onDemand(0, 0)
	requireValidation(t, r.run(), "ValidationException", unused)

	// after the key of the table and the indexes
	r = onDemandRequest(attrDef("extra", "S"))
	requireValidation(t, r.run(), "ValidationException", "Hash Key not specified in Attribute Definitions.  Type unknown.")

	r = onDemandRequest(attrDef("pk", "S"), attrDef("extra", "S"))
	r.gsis = []*types.GlobalSecondaryIndex{gsiOn("one", hashKeySchema("missing")[0])}
	err := r.run()
	require.Error(t, err)
	require.Contains(t, err.Error(), "Attribute missing is not defined in AttributeDefinitions")

	r.gsis = []*types.GlobalSecondaryIndex{{IndexName: new("one"), KeySchema: hashKeySchema("pk")}}
	requireValidation(t, r.run(), "ValidationException", types.WithDetail(msgNoProjection, "index", "one"))
}

// The settings of the table are checked once the definitions are known to be used, so a table with
// a bad capacity is still rejected, with the capacity message.
func TestCreateTableChecksSettingsAfterAttributes(t *testing.T) {
	r := createRequest{
		attrs:   []*types.AttributeDefinition{attrDef("pk", "S")},
		billing: "PROVISIONED",
		input:   types.CreateTableInput{KeySchema: hashKeySchema("pk")},
	}
	requireValidation(t, r.run(), "ValidationException", types.WithDetail(msgNoTableThroughput))

	r.input.ProvisionedThroughput = throughput(1, 0)
	requireValidation(t, r.run(), "ValidationException", msgTableThroughput)

	r = onDemandRequest(attrDef("pk", "S"))
	r.input.OnDemandThroughput = onDemand(0, 0)
	err := r.run()
	require.Error(t, err)
	require.Contains(t, err.Error(), "outside of valid range")

	r.input.OnDemandThroughput = onDemand(5, 5)
	require.NoError(t, r.run())
}

// The front ends read the shape of the key schema before the attribute definitions.
func TestCreateTableReadsTheKeySchemaBeforeTheAttributeDefinitions(t *testing.T) {
	r := createRequest{
		attrs:   []*types.AttributeDefinition{attrDef("pk", "")},
		billing: "PAY_PER_REQUEST",
		input:   types.CreateTableInput{KeySchema: []*types.KeySchemaElement{{AttributeName: "pk", KeyType: "RANGE"}}},
	}

	requireValidation(t, r.run(), "ValidationException", types.WithDetail(msgNoHashKey, "table", "described"))
}
