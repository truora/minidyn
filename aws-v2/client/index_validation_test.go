package client

import (
	"context"
	"sort"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

func requireAPIError(t *testing.T, err error, code, message string) {
	t.Helper()

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, code, apiErr.ErrorCode())
	require.Equal(t, message, apiErr.ErrorMessage())
}

func TestUpdateTableRejectsMalformedGSIUpdates(t *testing.T) {
	keys := []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash}}
	all := &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll}

	tests := []struct {
		name    string
		update  []dynamodbtypes.GlobalSecondaryIndexUpdate
		code    string
		message string
	}{
		{
			"DeleteWithoutIndexName",
			[]dynamodbtypes.GlobalSecondaryIndexUpdate{{Delete: &dynamodbtypes.DeleteGlobalSecondaryIndexAction{}}},
			"ValidationException", "Invalid global secondary index name",
		},
		{
			"CreateWithoutIndexName",
			[]dynamodbtypes.GlobalSecondaryIndexUpdate{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{KeySchema: keys, Projection: all}}},
			"ValidationException", "Invalid global secondary index name",
		},
		{
			"CreateWithoutKeySchema",
			[]dynamodbtypes.GlobalSecondaryIndexUpdate{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{IndexName: aws.String("by-pk"), Projection: all}}},
			"ValidationException", "No defined key schema.  A key schema containing at least a hash key must be defined for all tables | index: by-pk",
		},
		{
			"CreateWithoutProjection",
			[]dynamodbtypes.GlobalSecondaryIndexUpdate{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{IndexName: aws.String("by-pk"), KeySchema: keys}}},
			"ValidationException", "Indexes must have a projection specified | index: by-pk",
		},
		{
			"UpdateWithoutIndexName",
			[]dynamodbtypes.GlobalSecondaryIndexUpdate{{Update: &dynamodbtypes.UpdateGlobalSecondaryIndexAction{}}},
			"ValidationException", "Invalid global secondary index name",
		},
		{
			"NoAction",
			[]dynamodbtypes.GlobalSecondaryIndexUpdate{{}},
			"ValidationException", "Update global secondary index action is null",
		},
		{"TwoCreates", []dynamodbtypes.GlobalSecondaryIndexUpdate{
			{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{IndexName: aws.String("by-a"), KeySchema: keys, Projection: all}},
			{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{IndexName: aws.String("by-b"), KeySchema: keys, Projection: all}},
		}, "LimitExceededException", "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table | table: tbl; changes: 2"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := NewClient()
			createDescribedTable(t, client, "tbl", &dynamodb.CreateTableInput{BillingMode: dynamodbtypes.BillingModePayPerRequest})

			_, err := client.UpdateTable(context.Background(), &dynamodb.UpdateTableInput{
				TableName: aws.String("tbl"), GlobalSecondaryIndexUpdates: tt.update,
				AttributeDefinitions: []dynamodbtypes.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: dynamodbtypes.ScalarAttributeTypeS}},
			})
			requireAPIError(t, err, tt.code, tt.message)

			desc, err := client.DescribeTable(context.Background(), &dynamodb.DescribeTableInput{TableName: aws.String("tbl")})
			require.NoError(t, err)
			require.Empty(t, desc.Table.GlobalSecondaryIndexes)
		})
	}
}

func TestCreateTableRejectsMalformedIndexes(t *testing.T) {
	keys := []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash}}
	// a local index has the hash key of the table and a sort key
	lsiKeys := []dynamodbtypes.KeySchemaElement{
		{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash}, {AttributeName: aws.String("sk"), KeyType: dynamodbtypes.KeyTypeRange},
	}
	all := &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll}
	invalidName := "Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'"

	tests := []struct {
		name    string
		gsis    []dynamodbtypes.GlobalSecondaryIndex
		lsis    []dynamodbtypes.LocalSecondaryIndex
		message string
	}{
		{"GSIWithoutName", []dynamodbtypes.GlobalSecondaryIndex{{KeySchema: keys, Projection: all}}, nil, invalidName},
		{
			"GSIWithoutKeySchema",
			[]dynamodbtypes.GlobalSecondaryIndex{{IndexName: aws.String("by-pk"), Projection: all}},
			nil,
			"No defined key schema.  A key schema containing at least a hash key must be defined for all tables | index: by-pk",
		},
		{"GSIWithoutProjection", []dynamodbtypes.GlobalSecondaryIndex{{IndexName: aws.String("by-pk"), KeySchema: keys}}, nil, "Indexes must have a projection specified | index: by-pk"},
		{"LSIWithoutName", nil, []dynamodbtypes.LocalSecondaryIndex{{KeySchema: lsiKeys, Projection: all}}, invalidName},
		{
			"LSIWithoutKeySchema", nil,
			[]dynamodbtypes.LocalSecondaryIndex{{IndexName: aws.String("by-pk"), Projection: all}},
			"No defined key schema.  A key schema containing at least a hash key must be defined for all tables | index: by-pk",
		},
		// the local indexes are checked before the global ones, name first
		{
			"LSIWithoutNameBeforeGSIWithoutKeySchema",
			[]dynamodbtypes.GlobalSecondaryIndex{{IndexName: aws.String("by-pk"), Projection: all}},
			[]dynamodbtypes.LocalSecondaryIndex{{KeySchema: lsiKeys, Projection: all}},
			invalidName,
		},
		{
			"LSIWithoutKeySchemaBeforeGSIWithoutName",
			[]dynamodbtypes.GlobalSecondaryIndex{{KeySchema: keys, Projection: all}},
			[]dynamodbtypes.LocalSecondaryIndex{{IndexName: aws.String("by-pk"), Projection: all}},
			"No defined key schema.  A key schema containing at least a hash key must be defined for all tables | index: by-pk",
		},
		{
			"LSIWithoutProjectionBeforeGSIWithoutKeySchema",
			[]dynamodbtypes.GlobalSecondaryIndex{{IndexName: aws.String("by-gsi"), Projection: all}},
			[]dynamodbtypes.LocalSecondaryIndex{{IndexName: aws.String("by-lsi"), KeySchema: lsiKeys}},
			"Indexes must have a projection specified | index: by-lsi",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := NewClient()

			_, err := client.CreateTable(context.Background(), &dynamodb.CreateTableInput{
				TableName:   aws.String("tbl"),
				BillingMode: dynamodbtypes.BillingModePayPerRequest,
				KeySchema:   lsiKeys,
				AttributeDefinitions: []dynamodbtypes.AttributeDefinition{
					{AttributeName: aws.String("pk"), AttributeType: dynamodbtypes.ScalarAttributeTypeS},
					{AttributeName: aws.String("sk"), AttributeType: dynamodbtypes.ScalarAttributeTypeS},
				},
				GlobalSecondaryIndexes: tt.gsis,
				LocalSecondaryIndexes:  tt.lsis,
			})
			requireAPIError(t, err, "ValidationException", tt.message)

			_, err = client.DescribeTable(context.Background(), &dynamodb.DescribeTableInput{TableName: aws.String("tbl")})
			require.Error(t, err)
		})
	}
}

// The shape of the key schema is read before the attribute definitions, and a list of global
// indexes with no entry is an error that DynamoDB Local reports once the local indexes are read.
func TestCreateTableReadsTheDefinitionInDynamoDBLocalOrder(t *testing.T) {
	sUnused := []dynamodbtypes.AttributeDefinition{{AttributeType: dynamodbtypes.ScalarAttributeTypeS}}
	id := []dynamodbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: dynamodbtypes.ScalarAttributeTypeS}}
	sameName := []dynamodbtypes.KeySchemaElement{
		{AttributeName: aws.String("id"), KeyType: dynamodbtypes.KeyTypeHash}, {AttributeName: aws.String("id"), KeyType: dynamodbtypes.KeyTypeRange},
	}
	hash := []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: dynamodbtypes.KeyTypeHash}}

	tests := []struct {
		name    string
		in      dynamodb.CreateTableInput
		message string
	}{
		{"KeySchemaBeforeAttributes", dynamodb.CreateTableInput{KeySchema: sameName, AttributeDefinitions: sUnused}, "Two keys can not have the same name | table: tbl"},
		{"NoAttributes", dynamodb.CreateTableInput{KeySchema: hash}, "No Attribute Schema Defined | table: tbl"},
		{"EmptyGSIList", dynamodb.CreateTableInput{KeySchema: hash, AttributeDefinitions: id, GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{}}, "GSI list is empty/invalid | table: tbl"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.in.TableName = aws.String("tbl")
			tt.in.BillingMode = dynamodbtypes.BillingModePayPerRequest

			_, err := NewClient().CreateTable(context.Background(), &tt.in)
			requireAPIError(t, err, "ValidationException", tt.message)
		})
	}

	// an empty list of local indexes is accepted
	_, err := NewClient().CreateTable(context.Background(), &dynamodb.CreateTableInput{
		TableName: aws.String("tbl"), BillingMode: dynamodbtypes.BillingModePayPerRequest, KeySchema: hash, AttributeDefinitions: id,
		LocalSecondaryIndexes: []dynamodbtypes.LocalSecondaryIndex{},
	})
	require.NoError(t, err)
}

// A create needs attribute definitions in its own request, and a rejected request defines nothing.
func TestUpdateTableCreateNeedsAttributeDefinitions(t *testing.T) {
	client := NewClient()
	createDescribedTable(t, client, "tbl", &dynamodb.CreateTableInput{BillingMode: dynamodbtypes.BillingModePayPerRequest})

	create := []dynamodbtypes.GlobalSecondaryIndexUpdate{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
		IndexName:  aws.String("by-gk"),
		KeySchema:  []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String("gk"), KeyType: dynamodbtypes.KeyTypeHash}},
		Projection: &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll},
	}}}
	gkAttr := []dynamodbtypes.AttributeDefinition{{AttributeName: aws.String("gk"), AttributeType: dynamodbtypes.ScalarAttributeTypeS}}
	pkAttr := []dynamodbtypes.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: dynamodbtypes.ScalarAttributeTypeS}}
	ctx := context.Background()

	_, err := client.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: aws.String("tbl"), GlobalSecondaryIndexUpdates: create})
	requireAPIError(t, err, "ValidationException", "No Attribute Schema Defined | table: tbl")

	// without an index change, the definitions of the request are ignored
	_, err = client.UpdateTable(ctx, &dynamodb.UpdateTableInput{
		TableName: aws.String("tbl"), AttributeDefinitions: gkAttr, DeletionProtectionEnabled: aws.Bool(true),
	})
	require.NoError(t, err)

	_, err = client.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: aws.String("tbl"), AttributeDefinitions: pkAttr, GlobalSecondaryIndexUpdates: create})
	requireAPIError(t, err, "ValidationException", "Attribute gk is not defined in AttributeDefinitions")

	_, err = client.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: aws.String("tbl"), AttributeDefinitions: gkAttr, GlobalSecondaryIndexUpdates: create})
	require.NoError(t, err)
}

// After an UpdateTable that changes an index, the table keeps the definitions of its key, of the
// indexes that remain and of that request, as DynamoDB Local does, and forgets the others.
func TestUpdateTableForgetsAttributesNoKeyUses(t *testing.T) {
	attr := func(name string, typ dynamodbtypes.ScalarAttributeType) dynamodbtypes.AttributeDefinition {
		return dynamodbtypes.AttributeDefinition{AttributeName: aws.String(name), AttributeType: typ}
	}
	create := func(name, key string) dynamodbtypes.GlobalSecondaryIndexUpdate {
		return dynamodbtypes.GlobalSecondaryIndexUpdate{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
			IndexName:  aws.String(name),
			KeySchema:  []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String(key), KeyType: dynamodbtypes.KeyTypeHash}},
			Projection: &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll},
		}}
	}
	drop := dynamodbtypes.GlobalSecondaryIndexUpdate{Delete: &dynamodbtypes.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("idx_g1")}}
	s, n := dynamodbtypes.ScalarAttributeTypeS, dynamodbtypes.ScalarAttributeTypeN

	type step struct {
		attrs  []dynamodbtypes.AttributeDefinition
		update dynamodbtypes.GlobalSecondaryIndexUpdate
		err    string
		listed []string
	}

	tests := []struct {
		name  string
		steps []step
	}{
		{"S1DeleteResendingTheDefinition", []step{
			{attrs: []dynamodbtypes.AttributeDefinition{attr("q", s)}, update: create("idx_g1", "q"), listed: []string{"pk:S", "q:S"}},
			{attrs: []dynamodbtypes.AttributeDefinition{attr("pk", s), attr("q", s)}, update: drop, listed: []string{"pk:S", "q:S"}},
			{attrs: []dynamodbtypes.AttributeDefinition{attr("q", n)}, update: create("idx_g2", "q"), err: "SchemaElement redefined", listed: []string{"pk:S", "q:S"}},
		}},
		{"S1bDeleteWithNoDefinitions", []step{
			{attrs: []dynamodbtypes.AttributeDefinition{attr("q", s)}, update: create("idx_g1", "q"), listed: []string{"pk:S", "q:S"}},
			{update: drop, listed: []string{"pk:S"}},
			{attrs: []dynamodbtypes.AttributeDefinition{attr("q", n)}, update: create("idx_g2", "q"), listed: []string{"pk:S", "q:N"}},
		}},
		{"S2DeletedIndexAttribute", []step{
			{attrs: []dynamodbtypes.AttributeDefinition{attr("q", s)}, update: create("idx_g1", "q"), listed: []string{"pk:S", "q:S"}},
			{update: drop, listed: []string{"pk:S"}},
			{attrs: []dynamodbtypes.AttributeDefinition{attr("x", s)}, update: create("idx_g2", "q"), err: "Attribute q is not defined in AttributeDefinitions", listed: []string{"pk:S"}},
			{attrs: []dynamodbtypes.AttributeDefinition{attr("pk", s)}, update: create("idx_g3", "q"), err: "Attribute q is not defined in AttributeDefinitions", listed: []string{"pk:S"}},
		}},
		{"S2bSupersededDeclaredAttribute", []step{
			{attrs: []dynamodbtypes.AttributeDefinition{attr("q", s), attr("extra", s)}, update: create("idx_g1", "q"), listed: []string{"extra:S", "pk:S", "q:S"}},
			{attrs: []dynamodbtypes.AttributeDefinition{attr("q2", s)}, update: create("idx_g2", "q2"), listed: []string{"pk:S", "q:S", "q2:S"}},
			{attrs: []dynamodbtypes.AttributeDefinition{attr("q2", s)}, update: create("idx_g3", "extra"), err: "Attribute extra is not defined in AttributeDefinitions", listed: []string{"pk:S", "q:S", "q2:S"}},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cli := NewClient()
			createDescribedTable(t, cli, "tbl", &dynamodb.CreateTableInput{BillingMode: dynamodbtypes.BillingModePayPerRequest})

			for i, st := range tt.steps {
				_, err := cli.UpdateTable(context.Background(), &dynamodb.UpdateTableInput{
					TableName: aws.String("tbl"), AttributeDefinitions: st.attrs, GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{st.update},
				})

				if st.err == "" {
					require.NoError(t, err, "step %d", i)
				} else {
					var apiErr smithy.APIError

					require.ErrorAs(t, err, &apiErr, "step %d", i)
					require.Contains(t, apiErr.ErrorMessage(), st.err, "step %d", i)
				}

				out, err := cli.DescribeTable(context.Background(), &dynamodb.DescribeTableInput{TableName: aws.String("tbl")})
				require.NoError(t, err)

				sort.Slice(out.Table.AttributeDefinitions, func(i, j int) bool {
					return aws.ToString(out.Table.AttributeDefinitions[i].AttributeName) < aws.ToString(out.Table.AttributeDefinitions[j].AttributeName)
				})

				listed := []string{}
				for _, a := range out.Table.AttributeDefinitions {
					listed = append(listed, aws.ToString(a.AttributeName)+":"+string(a.AttributeType))
				}
				require.Equal(t, st.listed, listed, "step %d", i)
			}
		})
	}
}
