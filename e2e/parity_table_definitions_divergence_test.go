package e2e

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The divergences of the table definitions (#212), listed in e2e/README.md. Each test asserts
// what each engine answers, as it can't compare them.

// defOnEach runs fn against minidyn and DynamoDB Local and hands each result to check.
func defOnEach(t *testing.T, wrap func(http.RoundTripper) http.RoundTripper, fn func(t *testing.T, client *dynamodb.Client) string, minidyn, local func(t *testing.T, got string)) {
	t.Helper()

	t.Run("minidyn", func(t *testing.T) {
		minidyn(t, fn(t, newWrappedSDKClient(t, setupMinidynEndpoint(t), wrap)))
	})

	t.Run("dynamodb-local", func(t *testing.T) {
		local(t, fn(t, newWrappedSDKClient(t, setupDynamoDBLocalEndpoint(t), wrap)))
	})
}

func contains(want string) func(t *testing.T, got string) {
	return func(t *testing.T, got string) {
		t.Helper()
		require.Contains(t, got, want)
	}
}

func equals(want string) func(t *testing.T, got string) {
	return func(t *testing.T, got string) {
		t.Helper()
		require.Equal(t, want, got)
	}
}

// DynamoDB Local takes up to four attributes in each part of the key of a global index.
// minidyn keys an index by one hash and one range attribute, and rejects more (#239).
func TestE2E_GlobalIndexMultiAttributeKey(t *testing.T) {
	const message = "Multi-attribute global secondary index keys are not supported yet (#239)"

	create := func(t *testing.T, in dynamodb.CreateTableInput, keys ...dynamodbtypes.KeySchemaElement) func(*testing.T, *dynamodb.Client) string {
		t.Helper()

		return func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()

			in.KeySchema = defKeys2(defHash("id"))
			in.GlobalSecondaryIndexes = defGSIs(defGSI("by-keys", keys...))

			return defCreate(t, client, &in)
		}
	}

	tests := []struct {
		name  string
		attrs []string
		keys  []dynamodbtypes.KeySchemaElement
		local string
	}{
		{"TwoHash", []string{"id", "a", "b"}, defKeys2(defHash("a"), defHash("b")), "OK attributes: id:S,a:S,b:S | indexes: G:by-keys"},
		{"TwoRange", []string{"id", "a", "b", "c"}, defKeys2(defHash("a"), defRange("b"), defRange("c")), "OK attributes: id:S,a:S,b:S,c:S | indexes: G:by-keys"},
		{
			"FourAndFour",
			[]string{"id", "a", "b", "c", "d", "e", "f", "g", "h"},
			defKeys2(defHash("a"), defHash("b"), defHash("c"), defHash("d"), defRange("e"), defRange("f"), defRange("g"), defRange("h")),
			"OK attributes: id:S,a:S,b:S,c:S,d:S,e:S,f:S,g:S,h:S | indexes: G:by-keys",
		},
	}

	for _, tt := range tests {
		t.Run("CreateTable"+tt.name, func(t *testing.T) {
			in := dynamodb.CreateTableInput{AttributeDefinitions: unusedAttrs3(tt.attrs...)}

			defOnEach(t, nil, create(t, in, tt.keys...), contains(message), equals(tt.local))
		})
	}

	t.Run("UpdateTableCreate", func(t *testing.T) {
		update := func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()

			return defUpdate(t, client, false, &dynamodb.UpdateTableInput{
				AttributeDefinitions:        unusedAttrs3("id", "gk", "q", "r"),
				GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{defCreateIndex("fresh", defHash("q"), defHash("r"))},
			})
		}

		defOnEach(t, nil, update, contains(message), equals("OK | attributes: gk:S,id:S,q:S,r:S | indexes: existing,fresh"))
	})
}

// DynamoDB Local answers a 500 InternalFailure to these requests, which have no valid answer;
// minidyn answers a ValidationException. Local logs the same exception on every run, alone on a
// fresh container with debug logging (-Dlog4j2.level=DEBUG), so the 500 is a property of the
// request:
//   - null GlobalSecondaryIndexes entry: NullPointerException, "gsi" is null, at
//     LocalDBUtils.getGSIDescFrom (LocalDBUtils.java:1036), from CreateTableFunction.apply
//   - UpdateTable create without ProvisionedThroughput: NullPointerException,
//     CreateGlobalSecondaryIndexAction.provisionedThroughput() is null, at
//     UpdateTableFunction$1.criticalSection (UpdateTableFunction.java:206)
func TestE2E_TableDefinitionsLocalFails(t *testing.T) {
	const internalFailure = "StatusCode: 500, RequestID: , api error InternalFailure: The request processing has failed because of an unknown error, exception or failure."

	t.Run("NullGlobalSecondaryIndex", func(t *testing.T) {
		create := func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()

			return defCreate(t, client, &dynamodb.CreateTableInput{
				AttributeDefinitions:   unusedAttrs3("id", "gk"),
				KeySchema:              defKeys2(defHash("id")),
				GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk"))),
			})
		}

		// the SDK can't send a null entry: the only index of the list becomes one
		wrap := func(next http.RoundTripper) http.RoundTripper {
			return rewriteBody{
				next: next, from: []string{`"GlobalSecondaryIndexes":[{"IndexName":"by-gk","KeySchema":[{"AttributeName":"gk","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]`},
				to: []string{`"GlobalSecondaryIndexes":[null]`},
			}
		}

		defOnEach(t, wrap, create, contains("ValidationException: Invalid table/index name."), contains(internalFailure))
	})

	t.Run("UpdateTableCreateWithoutThroughput", func(t *testing.T) {
		update := func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()

			return defUpdate(t, client, true, &dynamodb.UpdateTableInput{
				AttributeDefinitions:        unusedAttrs3("id", "gk", "q"),
				GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{defCreateIndex("fresh", defHash("q"))},
			})
		}

		defOnEach(t, nil, update,
			contains("ValidationException: No provisioned throughput specified for the global secondary index"),
			contains(internalFailure))
	})
}

// defUpdateDescribed is defUpdate that returns the attribute definitions in the order
// DescribeTable lists them, after the UpdateTable.
func defUpdateDescribed(t *testing.T, client *dynamodb.Client, in *dynamodb.UpdateTableInput) string {
	t.Helper()

	ctx := context.Background()
	defCreateUpdatable(ctx, t, client, false)

	in.TableName = aws.String(parityPokemonTable)
	_, err := client.UpdateTable(ctx, in, skipClientValidation)
	require.NoError(t, err)

	out, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(parityPokemonTable)})
	require.NoError(t, err)

	names := []string{}
	for _, a := range out.Table.AttributeDefinitions {
		names = append(names, aws.ToString(a.AttributeName))
	}

	return strings.Join(names, ",")
}

// After an UpdateTable that changes an index, DynamoDB Local lists the attribute definitions in
// the order of a Java HashMap of the names; minidyn lists them sorted by name (#341).
func TestE2E_UpdateTableDescribesAttributesSortedByName(t *testing.T) {
	update := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		return defUpdateDescribed(t, client, &dynamodb.UpdateTableInput{
			AttributeDefinitions: unusedAttrs3("id", "gk", "alpha", "bravo", "charlie", "delta"),
			GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{
				defCreateIndex("fresh", defHash("alpha"), defRange("bravo")),
			},
		})
	}

	defOnEach(t, nil, update, equals("alpha,bravo,charlie,delta,gk,id"), equals("bravo,gk,alpha,delta,id,charlie"))
}
