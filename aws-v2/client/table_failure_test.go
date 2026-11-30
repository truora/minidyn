package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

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
			_, err := c.CreateTable(ctx, generateAddTableInput(table, "pk", ""))
			return err
		}},
		{"UpdateTable", func(c *Client, table string) error {
			_, err := c.UpdateTable(ctx, &dynamodb.UpdateTableInput{
				TableName:                 aws.String(table),
				DeletionProtectionEnabled: aws.Bool(true),
			})
			return err
		}},
		{"DeleteTable", func(c *Client, table string) error {
			_, err := c.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(table)})
			return err
		}},
		{"DescribeTable", func(c *Client, table string) error {
			_, err := c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(table)})
			return err
		}},
	}

	for _, o := range ops {
		t.Run(o.name, func(t *testing.T) {
			t.Run("global failure does not apply", func(t *testing.T) {
				c := NewClient()
				EmulateFailure(c, FailureConditionInternalServerError)

				var internal *ddbtypes.InternalServerError

				require.NotErrorAs(t, o.call(c, "missing"), &internal)
			})

			t.Run("table failure applies to that table", func(t *testing.T) {
				c := NewClient()
				EmulateFailureForTable(c, "pokemons", FailureConditionInternalServerError)

				var internal *ddbtypes.InternalServerError

				require.ErrorAs(t, o.call(c, "pokemons"), &internal)
			})

			t.Run("table failure leaves other tables alone", func(t *testing.T) {
				c := NewClient()
				require.NoError(t, AddTable(ctx, c, "trainers", "pk", ""))
				EmulateFailureForTable(c, "pokemons", FailureConditionInternalServerError)

				var internal *ddbtypes.InternalServerError

				require.NotErrorAs(t, o.call(c, "trainers"), &internal)
			})
		})
	}

	t.Run("a global failure armed before setup lets the table calls succeed", func(t *testing.T) {
		c := NewClient()
		EmulateFailure(c, FailureConditionInternalServerError)

		require.NoError(t, AddTable(ctx, c, "pokemons", "pk", ""))

		_, err := c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("pokemons")})
		require.NoError(t, err)

		_, err = c.UpdateTable(ctx, &dynamodb.UpdateTableInput{
			TableName:                 aws.String("pokemons"),
			DeletionProtectionEnabled: aws.Bool(false),
		})
		require.NoError(t, err)

		_, err = c.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("pokemons")})
		require.NoError(t, err)
	})

	t.Run("CreateTable table failure comes before its validation", func(t *testing.T) {
		c := NewClient()
		EmulateFailureForTable(c, "bad", FailureConditionInternalServerError)

		var internal *ddbtypes.InternalServerError

		_, err := c.CreateTable(ctx, &dynamodb.CreateTableInput{TableName: aws.String("bad")})
		require.ErrorAs(t, err, &internal)
	})

	t.Run("CreateTable table failure comes before the preexisting-table check", func(t *testing.T) {
		c := NewClient()
		require.NoError(t, AddTable(ctx, c, "pokemons", "pk", ""))
		EmulateFailureForTable(c, "pokemons", FailureConditionInternalServerError)

		var internal *ddbtypes.InternalServerError

		_, err := c.CreateTable(ctx, generateAddTableInput("pokemons", "pk", ""))
		require.ErrorAs(t, err, &internal)
	})

	t.Run("an index-scoped failure does not apply", func(t *testing.T) {
		c := NewClient()
		require.NoError(t, AddTable(ctx, c, "pokemons", "pk", ""))
		EmulateFailureForTable(c, "pokemons", FailureConditionInternalServerError, "type_index")

		_, err := c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("pokemons")})
		require.NoError(t, err)
	})
}

func TestListTablesEmulatedFailure(t *testing.T) {
	ctx := context.Background()

	t.Run("global failure", func(t *testing.T) {
		c := NewClient()
		require.NoError(t, AddTable(ctx, c, "pokemons", "pk", ""))
		EmulateFailure(c, FailureConditionInternalServerError)

		var internal *ddbtypes.InternalServerError

		_, err := c.ListTables(ctx, &dynamodb.ListTablesInput{})
		require.ErrorAs(t, err, &internal)

		_, err = c.ListTables(ctx, &dynamodb.ListTablesInput{Limit: aws.Int32(0)})
		require.ErrorAs(t, err, &internal, "the failure comes before the Limit check")

		EmulateFailure(c, FailureConditionNone)
		out, err := c.ListTables(ctx, &dynamodb.ListTablesInput{})
		require.NoError(t, err)
		require.Equal(t, []string{"pokemons"}, out.TableNames)
	})

	t.Run("table failure does not apply: ListTables has no table", func(t *testing.T) {
		c := NewClient()
		require.NoError(t, AddTable(ctx, c, "pokemons", "pk", ""))
		EmulateFailureForTable(c, "pokemons", FailureConditionInternalServerError)

		out, err := c.ListTables(ctx, &dynamodb.ListTablesInput{})
		require.NoError(t, err)
		require.Equal(t, []string{"pokemons"}, out.TableNames)
	})
}
