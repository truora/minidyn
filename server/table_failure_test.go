package server

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

func tableFailureClient(t *testing.T, tables ...string) *Client {
	t.Helper()

	c := NewClient()

	for _, name := range tables {
		_, err := c.CreateTable(context.Background(), &CreateTableInput{
			TableName:            aws.String(name),
			KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash}},
			AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
			BillingMode:          ddbtypes.BillingModePayPerRequest,
		})
		require.NoError(t, err)
	}

	return c
}

// The table operations check the emulated failure first, before their own
// validation and the table lookup (#300, D13).
func TestTableOperationsEmulatedFailure(t *testing.T) {
	ctx := context.Background()

	type op struct {
		name string
		call func(c *Client, table string) error
	}

	ops := []op{
		{"CreateTable", func(c *Client, table string) error {
			_, err := c.CreateTable(ctx, &CreateTableInput{
				TableName:            aws.String(table),
				KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash}},
				AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
				BillingMode:          ddbtypes.BillingModePayPerRequest,
			})

			return err
		}},
		{"UpdateTable", func(c *Client, table string) error {
			_, err := c.UpdateTable(ctx, &UpdateTableInput{
				TableName:                 aws.String(table),
				DeletionProtectionEnabled: aws.Bool(true),
			})

			return err
		}},
		{"DeleteTable", func(c *Client, table string) error {
			_, err := c.DeleteTable(ctx, &DeleteTableInput{TableName: aws.String(table)})

			return err
		}},
		{"DescribeTable", func(c *Client, table string) error {
			_, err := c.DescribeTable(ctx, &DescribeTableInput{TableName: aws.String(table)})

			return err
		}},
	}

	for _, o := range ops {
		t.Run(o.name, func(t *testing.T) {
			t.Run("global failure does not apply", func(t *testing.T) {
				c := NewClient()
				c.setFailureCondition(emulatedInternalServerError)

				require.NotErrorIs(t, o.call(c, "missing"), emulatedInternalServerError)
			})

			t.Run("table failure applies to that table", func(t *testing.T) {
				c := NewClient()
				c.setTableFailureCondition("pokemons", "", emulatedInternalServerError)

				require.ErrorIs(t, o.call(c, "pokemons"), emulatedInternalServerError)
			})

			t.Run("table failure leaves other tables alone", func(t *testing.T) {
				c := tableFailureClient(t, "trainers")
				c.setTableFailureCondition("pokemons", "", emulatedInternalServerError)

				require.NotErrorIs(t, o.call(c, "trainers"), emulatedInternalServerError)
			})
		})
	}

	t.Run("a global failure armed before setup lets the table calls succeed", func(t *testing.T) {
		c := NewClient()
		c.setFailureCondition(emulatedInternalServerError)

		_, err := c.CreateTable(ctx, &CreateTableInput{
			TableName:            aws.String("pokemons"),
			KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash}},
			AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
			BillingMode:          ddbtypes.BillingModePayPerRequest,
		})
		require.NoError(t, err)

		_, err = c.DescribeTable(ctx, &DescribeTableInput{TableName: aws.String("pokemons")})
		require.NoError(t, err)

		_, err = c.UpdateTable(ctx, &UpdateTableInput{
			TableName:                 aws.String("pokemons"),
			DeletionProtectionEnabled: aws.Bool(false),
		})
		require.NoError(t, err)

		_, err = c.DeleteTable(ctx, &DeleteTableInput{TableName: aws.String("pokemons")})
		require.NoError(t, err)
	})

	t.Run("CreateTable table failure comes before its validation", func(t *testing.T) {
		c := NewClient()
		c.setTableFailureCondition("bad", "", emulatedInternalServerError)

		_, err := c.CreateTable(ctx, &CreateTableInput{TableName: aws.String("bad")})
		require.ErrorIs(t, err, emulatedInternalServerError)
	})

	t.Run("CreateTable table failure comes before the preexisting-table check", func(t *testing.T) {
		c := tableFailureClient(t, "pokemons")
		c.setTableFailureCondition("pokemons", "", emulatedInternalServerError)

		_, err := c.CreateTable(ctx, &CreateTableInput{TableName: aws.String("pokemons")})
		require.ErrorIs(t, err, emulatedInternalServerError)
	})

	t.Run("an index-scoped failure does not apply", func(t *testing.T) {
		c := tableFailureClient(t, "pokemons")
		c.setTableFailureCondition("pokemons", "type_index", emulatedInternalServerError)

		_, err := c.DescribeTable(ctx, &DescribeTableInput{TableName: aws.String("pokemons")})
		require.NoError(t, err)
	})
}

func TestListTablesEmulatedFailure(t *testing.T) {
	ctx := context.Background()

	t.Run("global failure", func(t *testing.T) {
		c := tableFailureClient(t, "pokemons")
		c.setFailureCondition(emulatedInternalServerError)

		_, err := c.ListTables(ctx, &ListTablesInput{})
		require.ErrorIs(t, err, emulatedInternalServerError)

		_, err = c.ListTables(ctx, &ListTablesInput{Limit: aws.Int32(0)})
		require.ErrorIs(t, err, emulatedInternalServerError, "the failure comes before the Limit check")

		c.setFailureCondition(nil)
		out, err := c.ListTables(ctx, &ListTablesInput{})
		require.NoError(t, err)
		require.Equal(t, []string{"pokemons"}, out.TableNames)
	})

	t.Run("table failure does not apply: ListTables has no table", func(t *testing.T) {
		c := tableFailureClient(t, "pokemons")
		c.setTableFailureCondition("pokemons", "", emulatedInternalServerError)

		out, err := c.ListTables(ctx, &ListTablesInput{})
		require.NoError(t, err)
		require.Equal(t, []string{"pokemons"}, out.TableNames)
	})
}

func TestServerTableOperationsEmulatedFailureOverHTTP(t *testing.T) {
	srv := NewServer()
	ts := httptest.NewServer(srv)

	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	makeBasicTable(t, cli, "pokemons", "pk")
	srv.EmulateFailure(FailureConditionInternalServerError)

	var internal *ddbtypes.InternalServerError

	_, err := cli.ListTables(context.Background(), &dynamodb.ListTablesInput{})
	require.ErrorAs(t, err, &internal)

	_, err = cli.DescribeTable(context.Background(), &dynamodb.DescribeTableInput{TableName: aws.String("pokemons")})
	require.NoError(t, err, "a global failure does not apply to the table calls that name a table")

	srv.EmulateFailure(FailureConditionNone)
	srv.EmulateFailureForTable("pokemons", FailureConditionInternalServerError)

	_, err = cli.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{TableName: aws.String("pokemons")})
	require.ErrorAs(t, err, &internal)

	_, err = cli.ListTables(context.Background(), &dynamodb.ListTablesInput{})
	require.NoError(t, err)
}
