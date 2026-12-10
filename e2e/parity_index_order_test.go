package e2e

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The order a table description lists the indexes in (#454): the global indexes and then the
// local ones. DynamoDB Local lists each kind in the iteration order of a Java HashMap of the index
// names (the hash of the name, then the order the indexes were added), which is neither the
// order of the request nor name order; the API reference documents no order. minidyn lists each
// kind sorted by name, so the order is the same on every call: an intentional divergence, as for
// the attribute definitions (#341). An index being deleted is listed in its place, as DELETING, by
// both. The names are not in alphabetical order on purpose.

// ioNames lists the indexes of a description as "G:name" and "L:name", a global one that is being
// deleted as "G:name:DELETING". The status of the others differs by engine and is left out.
func ioNames(d *dynamodbtypes.TableDescription) []string {
	out := []string{}

	for _, g := range d.GlobalSecondaryIndexes {
		name := "G:" + aws.ToString(g.IndexName)
		if g.IndexStatus == dynamodbtypes.IndexStatusDeleting {
			name += ":DELETING"
		}

		out = append(out, name)
	}

	for _, l := range d.LocalSecondaryIndexes {
		out = append(out, "L:"+aws.ToString(l.IndexName))
	}

	return out
}

func ioGSIs(names ...string) []dynamodbtypes.GlobalSecondaryIndex {
	out := make([]dynamodbtypes.GlobalSecondaryIndex, 0, len(names))

	for _, n := range names {
		out = append(out, maGSI(n, "gk:H"))
	}

	return out
}

func ioLSIs(names ...string) []dynamodbtypes.LocalSecondaryIndex {
	out := make([]dynamodbtypes.LocalSecondaryIndex, 0, len(names))

	for i, n := range names {
		out = append(out, dynamodbtypes.LocalSecondaryIndex{
			IndexName:  aws.String(n),
			KeySchema:  maKS("pk:H r" + string(rune('0'+i)) + ":R"),
			Projection: gsiAll(),
		})
	}

	return out
}

// ioCreate creates the table with the indexes and returns the indexes the CreateTable response
// lists, then the ones DescribeTable lists.
func ioCreate(ctx context.Context, t *testing.T, client *dynamodb.Client, gsis []dynamodbtypes.GlobalSecondaryIndex, lsis []dynamodbtypes.LocalSecondaryIndex) []string {
	t.Helper()

	defs := "pk sk"
	if len(gsis) > 0 {
		defs += " gk"
	}

	for i := range lsis {
		defs += " r" + string(rune('0'+i))
	}

	out, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(parityPokemonTable), KeySchema: maKS("pk:H sk:R"),
		AttributeDefinitions:   maDefs(defs),
		GlobalSecondaryIndexes: gsis, LocalSecondaryIndexes: lsis,
		BillingMode: dynamodbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)

	res := append([]string{"create"}, ioNames(out.TableDescription)...)

	return append(res, ioDescribe(ctx, t, client)...)
}

func ioDescribe(ctx context.Context, t *testing.T, client *dynamodb.Client) []string {
	t.Helper()

	out, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(parityPokemonTable)})
	require.NoError(t, err)

	return append([]string{"describe"}, ioNames(out.Table)...)
}

// ioUpdate sends the update, waits for the new index and returns the indexes the UpdateTable
// response lists.
func ioUpdate(ctx context.Context, t *testing.T, client *dynamodb.Client, defs string, update dynamodbtypes.GlobalSecondaryIndexUpdate) []string {
	t.Helper()

	out, err := client.UpdateTable(ctx, &dynamodb.UpdateTableInput{
		TableName: aws.String(parityPokemonTable), AttributeDefinitions: maDefs(defs),
		GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{update},
	}, skipClientValidation)
	require.NoError(t, err)

	if update.Create != nil {
		parityWaitUntilGSIActive(ctx, t, client, parityPokemonTable, aws.ToString(update.Create.IndexName))
	}

	return append([]string{"update"}, ioNames(out.TableDescription)...)
}

// DynamoDB Local lists the indexes in the order of a Java HashMap of their names, minidyn by name.
// Each engine's order is asserted on its own, since they differ.
func TestE2E_IndexOrder(t *testing.T) {
	type scenario struct {
		name    string
		fn      func(ctx context.Context, t *testing.T, client *dynamodb.Client) []string
		minidyn string
		local   string
	}

	scenarios := []scenario{
		{
			name: "CreateGlobal",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) []string {
				return ioCreate(ctx, t, client, ioGSIs("zeta", "alpha", "mid", "beta", "omega", "delta"), nil)
			},
			minidyn: "create G:alpha G:beta G:delta G:mid G:omega G:zeta describe G:alpha G:beta G:delta G:mid G:omega G:zeta",
			local:   "create G:zeta G:alpha G:delta G:mid G:beta G:omega describe G:zeta G:alpha G:delta G:mid G:beta G:omega",
		},
		{
			name: "CreateLocal",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) []string {
				return ioCreate(ctx, t, client, nil, ioLSIs("zloc", "aloc", "mloc", "bloc", "oloc"))
			},
			minidyn: "create L:aloc L:bloc L:mloc L:oloc L:zloc describe L:aloc L:bloc L:mloc L:oloc L:zloc",
			local:   "create L:mloc L:bloc L:aloc L:oloc L:zloc describe L:mloc L:bloc L:aloc L:oloc L:zloc",
		},
		{
			name: "CreateBoth",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) []string {
				return ioCreate(ctx, t, client, ioGSIs("zglo", "aglo", "mglo"), ioLSIs("zloc", "aloc", "mloc"))
			},
			minidyn: "create G:aglo G:mglo G:zglo L:aloc L:mloc L:zloc describe G:aglo G:mglo G:zglo L:aloc L:mloc L:zloc",
			local:   "create G:aglo G:zglo G:mglo L:mloc L:aloc L:zloc describe G:aglo G:zglo G:mglo L:mloc L:aloc L:zloc",
		},
		{
			name: "UpdateAddsAnIndex",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) []string {
				res := ioCreate(ctx, t, client, ioGSIs("zeta", "alpha", "mid"), nil)
				res = append(res, ioUpdate(ctx, t, client, "pk sk gk", defCreateIndex("beta", maKS("gk:H")...))...)

				return append(res, ioDescribe(ctx, t, client)...)
			},
			minidyn: "create G:alpha G:mid G:zeta describe G:alpha G:mid G:zeta update G:alpha G:beta G:mid G:zeta describe G:alpha G:beta G:mid G:zeta",
			local:   "create G:zeta G:alpha G:mid describe G:zeta G:alpha G:mid update G:zeta G:alpha G:mid G:beta describe G:zeta G:alpha G:mid G:beta",
		},
		{
			name: "UpdateAddsAnIndexWithLocalOnes",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) []string {
				res := ioCreate(ctx, t, client, ioGSIs("zeta", "alpha"), ioLSIs("zloc", "aloc", "mloc"))
				res = append(res, ioUpdate(ctx, t, client, "pk sk gk r0 r1 r2", defCreateIndex("beta", maKS("gk:H")...))...)

				return append(res, ioDescribe(ctx, t, client)...)
			},
			minidyn: "create G:alpha G:zeta L:aloc L:mloc L:zloc describe G:alpha G:zeta L:aloc L:mloc L:zloc " +
				"update G:alpha G:beta G:zeta L:aloc L:mloc L:zloc describe G:alpha G:beta G:zeta L:aloc L:mloc L:zloc",
			local: "create G:zeta G:alpha L:mloc L:aloc L:zloc describe G:zeta G:alpha L:mloc L:aloc L:zloc " +
				"update G:zeta G:alpha G:beta L:mloc L:aloc L:zloc describe G:zeta G:alpha G:beta L:mloc L:aloc L:zloc",
		},
		{
			// the index being deleted stays in its place, as DELETING, in the UpdateTable response
			name: "UpdateDeletesAnIndex",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) []string {
				res := ioCreate(ctx, t, client, ioGSIs("zeta", "alpha", "mid", "beta"), nil)

				return append(res, ioUpdate(ctx, t, client, "pk sk gk", defDeleteIndex("alpha"))...)
			},
			minidyn: "create G:alpha G:beta G:mid G:zeta describe G:alpha G:beta G:mid G:zeta update G:alpha:DELETING G:beta G:mid G:zeta",
			local:   "create G:zeta G:alpha G:mid G:beta describe G:zeta G:alpha G:mid G:beta update G:zeta G:alpha:DELETING G:mid G:beta",
		},
		{
			name: "DeleteTable",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) []string {
				res := ioCreate(ctx, t, client, ioGSIs("zeta", "alpha", "mid"), ioLSIs("zloc", "aloc"))

				out, err := client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(parityPokemonTable)})
				require.NoError(t, err)

				return append(append(res, "delete"), ioNames(out.TableDescription)...)
			},
			minidyn: "create G:alpha G:mid G:zeta L:aloc L:zloc describe G:alpha G:mid G:zeta L:aloc L:zloc delete G:alpha G:mid G:zeta L:aloc L:zloc",
			local:   "create G:zeta G:alpha G:mid L:aloc L:zloc describe G:zeta G:alpha G:mid L:aloc L:zloc delete G:zeta G:alpha G:mid L:aloc L:zloc",
		},
	}

	for _, s := range scenarios {
		t.Run(s.name, func(t *testing.T) {
			run := func(t *testing.T, client *dynamodb.Client) string {
				t.Helper()

				return strings.Join(s.fn(context.Background(), t, client), " ")
			}

			defOnEach(t, nil, run, equals(s.minidyn), equals(s.local))
		})
	}
}
