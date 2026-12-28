package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const pageSizeTable = "page-size"

// pageSizeCreate makes a table keyed pk/sk with a GSI on g/sk and, unless the projection is ALL
// (Local counts the LSI's copy of an item toward its 400 KB), an LSI on pk/l.
func pageSizeCreate(ctx context.Context, t *testing.T, client *dynamodb.Client, projection dynamodbtypes.Projection) {
	t.Helper()

	keys := func(hash, rng string) []dynamodbtypes.KeySchemaElement {
		return []dynamodbtypes.KeySchemaElement{
			{AttributeName: aws.String(hash), KeyType: dynamodbtypes.KeyTypeHash},
			{AttributeName: aws.String(rng), KeyType: dynamodbtypes.KeyTypeRange},
		}
	}

	in := &dynamodb.CreateTableInput{
		TableName: aws.String(pageSizeTable), BillingMode: dynamodbtypes.BillingModePayPerRequest, KeySchema: keys("pk", "sk"),
		GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{
			{IndexName: aws.String("by-g"), KeySchema: keys("g", "sk"), Projection: &projection},
		},
	}

	attrs := []string{"pk", "sk", "g"}

	if projection.ProjectionType != dynamodbtypes.ProjectionTypeAll {
		attrs = append(attrs, "l")
		in.LocalSecondaryIndexes = []dynamodbtypes.LocalSecondaryIndex{
			{IndexName: aws.String("by-l"), KeySchema: keys("pk", "l"), Projection: &projection},
		}
	}

	for _, name := range attrs {
		in.AttributeDefinitions = append(in.AttributeDefinitions, dynamodbtypes.AttributeDefinition{
			AttributeName: aws.String(name), AttributeType: dynamodbtypes.ScalarAttributeTypeS,
		})
	}

	_, err := client.CreateTable(ctx, in)
	require.NoError(t, err)
}

// pageSizePut stores an item of partition pk that weighs size bytes, names and values.
func pageSizePut(ctx context.Context, t *testing.T, client *dynamodb.Client, pk, sk string, size int) {
	t.Helper()

	rest := len("pk"+"sk"+"g"+"l"+"pad") + len(pk) + 2*len(sk) + len("g")

	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(pageSizeTable),
		Item: map[string]dynamodbtypes.AttributeValue{
			"pk": skS(pk), "sk": skS(sk), "g": skS("g"), "l": skS(sk), "pad": skS(strings.Repeat("x", size-rest)),
		},
	})
	require.NoError(t, err)
}

// pageSizeWalk pages through a Query, or a Scan when it has no key condition, and describes each
// page: the sort keys it returned, Count, ScannedCount and the sort key of LastEvaluatedKey.
func pageSizeWalk(ctx context.Context, t *testing.T, client *dynamodb.Client, in dynamodb.QueryInput) []string {
	t.Helper()

	in.TableName = aws.String(pageSizeTable)

	var pages []string

	for range 20 {
		var out *dynamodb.QueryOutput

		if in.KeyConditionExpression == nil {
			res, err := client.Scan(ctx, &dynamodb.ScanInput{
				TableName: in.TableName, IndexName: in.IndexName, FilterExpression: in.FilterExpression, Limit: in.Limit,
				ExpressionAttributeValues: in.ExpressionAttributeValues, ExclusiveStartKey: in.ExclusiveStartKey,
			})
			require.NoError(t, err)

			out = &dynamodb.QueryOutput{Items: res.Items, Count: res.Count, ScannedCount: res.ScannedCount, LastEvaluatedKey: res.LastEvaluatedKey}
		} else {
			res, err := client.Query(ctx, &in)
			require.NoError(t, err)

			out = res
		}

		sk := func(item map[string]dynamodbtypes.AttributeValue) string {
			s, _ := item["sk"].(*dynamodbtypes.AttributeValueMemberS)
			if s == nil {
				return "-"
			}

			return s.Value
		}

		page := ""
		for _, item := range out.Items {
			page += sk(item)
		}

		pages = append(pages, fmt.Sprintf("%s count=%d scanned=%d next=%s", page, out.Count, out.ScannedCount, sk(out.LastEvaluatedKey)))

		if out.LastEvaluatedKey == nil {
			return pages
		}

		in.ExclusiveStartKey = out.LastEvaluatedKey
	}

	require.Fail(t, "the walk does not end", pages)

	return nil
}

func pageSizeQuery(cond string, values ...string) dynamodb.QueryInput {
	in := dynamodb.QueryInput{KeyConditionExpression: aws.String(cond), ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{}}
	for i := 0; i < len(values); i += 2 {
		in.ExpressionAttributeValues[values[i]] = skS(values[i+1])
	}

	return in
}

func pageSizeWith(in dynamodb.QueryInput, change func(*dynamodb.QueryInput)) dynamodb.QueryInput {
	change(&in)

	return in
}

// A page of a Query or Scan stops after the item that brings what it read to 1048576 bytes,
// before the filter and the projection, and has a LastEvaluatedKey only when another item of the
// range follows (#466). TestE2E_PageSizeQueryFilter has the Query with a filter.
func TestE2E_PageSizeCut(t *testing.T) {
	for _, total := range []int{1048575, 1048576, 1048577} {
		t.Run(fmt.Sprintf("Threshold%d", total), func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				ctx := context.Background()
				pageSizeCreate(ctx, t, client, dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll})

				for i, size := range []int{350000, 350000, total - 700000, 1000} {
					pageSizePut(ctx, t, client, "p", fmt.Sprint(i+1), size)
				}

				return [][]string{
					pageSizeWalk(ctx, t, client, pageSizeQuery("pk = :p", ":p", "p")),
					pageSizeWalk(ctx, t, client, dynamodb.QueryInput{}),
				}
			})
		})
	}

	t.Run("Pages", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			ctx := context.Background()
			pageSizeCreate(ctx, t, client, dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll})

			for i := 1; i <= 7; i++ {
				pageSizePut(ctx, t, client, "p", fmt.Sprint(i), 350000)
			}

			all := pageSizeQuery("pk = :p", ":p", "p")
			from5 := pageSizeQuery("pk = :p AND sk >= :s", ":p", "p", ":s", "5")
			limit := func(n int32) func(*dynamodb.QueryInput) {
				return func(in *dynamodb.QueryInput) { in.Limit = aws.Int32(n) }
			}
			filter := func(in *dynamodb.QueryInput) { in.FilterExpression = aws.String("attribute_exists(nope)") }

			walks := map[string]dynamodb.QueryInput{
				"forward":               all,
				"backward":              pageSizeWith(all, func(in *dynamodb.QueryInput) { in.ScanIndexForward = aws.Bool(false) }),
				"projection":            pageSizeWith(all, func(in *dynamodb.QueryInput) { in.ProjectionExpression = aws.String("sk") }),
				"count":                 pageSizeWith(all, func(in *dynamodb.QueryInput) { in.Select = dynamodbtypes.SelectCount }),
				"on the partition end":  from5,
				"on the bound":          pageSizeQuery("pk = :p AND sk <= :s", ":p", "p", ":s", "3"),
				"before an item out":    pageSizeQuery("pk = :p AND sk < :s", ":p", "p", ":s", "4"),
				"before the bound":      pageSizeQuery("pk = :p AND sk <= :s", ":p", "p", ":s", "4"),
				"Limit first":           pageSizeWith(all, limit(2)),
				"Limit on the same":     pageSizeWith(all, limit(3)),
				"Limit on the same end": pageSizeWith(from5, limit(3)),
				"Limit later":           pageSizeWith(all, limit(5)),
				"index":                 pageSizeWith(pageSizeQuery("g = :g", ":g", "g"), func(in *dynamodb.QueryInput) { in.IndexName = aws.String("by-g") }),
				"scan":                  {},
				"scan with a filter":    pageSizeWith(dynamodb.QueryInput{}, filter),
				"scan of the index":     {IndexName: aws.String("by-g")},
			}

			got := map[string][]string{}
			for name, in := range walks {
				got[name] = pageSizeWalk(ctx, t, client, in)
			}

			return got
		})
	})

	t.Run("LocalIndexThatFetches", func(t *testing.T) {
		RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
			t.Helper()

			ctx := context.Background()
			pageSizeCreate(ctx, t, client, dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeKeysOnly})

			for i := 1; i <= 7; i++ {
				pageSizePut(ctx, t, client, "p", fmt.Sprint(i), 350000)
			}

			in := pageSizeWith(pageSizeQuery("pk = :p", ":p", "p"), func(in *dynamodb.QueryInput) { in.IndexName = aws.String("by-l") })

			return [][]string{
				pageSizeWalk(ctx, t, client, pageSizeWith(in, func(in *dynamodb.QueryInput) { in.Select = dynamodbtypes.SelectAllAttributes })),
				pageSizeWalk(ctx, t, client, pageSizeWith(in, func(in *dynamodb.QueryInput) { in.ProjectionExpression = aws.String("sk, nope") })),
			}
		})
	})
}

// Intentional divergence (#466): for the 1 MiB page cut, minidyn weighs a KEYS_ONLY or INCLUDE
// index by its entries, as real DynamoDB does (R4PageSizeIndex), and DynamoDB Local by the whole
// table items. See "Intentional divergences" in e2e/README.md.
func TestE2E_PageSizeWeighsIndexEntries(t *testing.T) {
	engines := []struct {
		name     string
		endpoint func(t *testing.T) string
		want     []string
	}{
		{"minidyn", setupMinidynEndpoint, []string{"1234 count=4 scanned=4 next=-"}},
		{"dynamodb-local", setupDynamoDBLocalEndpoint, []string{"123 count=3 scanned=3 next=3", "4 count=1 scanned=1 next=-"}},
	}

	projections := map[string]dynamodbtypes.Projection{
		"KeysOnly": {ProjectionType: dynamodbtypes.ProjectionTypeKeysOnly},
		"Include":  {ProjectionType: dynamodbtypes.ProjectionTypeInclude, NonKeyAttributes: []string{"mid"}},
	}

	for name, projection := range projections {
		for _, engine := range engines {
			t.Run(name+"/"+engine.name, func(t *testing.T) {
				ctx := context.Background()
				client := newTracedSDKClient(t, engine.endpoint(t), &traceRecorder{})
				pageSizeCreate(ctx, t, client, projection)

				for i := 1; i <= 4; i++ {
					pageSizePut(ctx, t, client, "p", fmt.Sprint(i), 350000)
				}

				for index, in := range map[string]dynamodb.QueryInput{
					"by-g":      pageSizeQuery("g = :g", ":g", "g"),
					"by-l":      pageSizeQuery("pk = :p", ":p", "p"),
					"by-g Scan": {},
				} {
					in.IndexName = aws.String(strings.TrimSuffix(index, " Scan"))
					require.Equal(t, engine.want, pageSizeWalk(ctx, t, client, in), index)
				}
			})
		}
	}
}

// Intentional divergence (#466): the page cut of a Query counts the items its filter drops, as
// the documentation says and real DynamoDB does (PageSizeCut). DynamoDB Local counts them in a
// Scan, but in a Query only the items that pass. See "Intentional divergences" in e2e/README.md.
func TestE2E_PageSizeQueryFilter(t *testing.T) {
	engines := []struct {
		name     string
		endpoint func(t *testing.T) string
		none     []string
		last     []string
	}{
		{
			"minidyn", setupMinidynEndpoint,
			[]string{" count=0 scanned=3 next=3", " count=0 scanned=3 next=6", " count=0 scanned=1 next=-"},
			[]string{" count=0 scanned=3 next=3", "56 count=2 scanned=3 next=6", "7 count=1 scanned=1 next=-"},
		},
		{
			"dynamodb-local", setupDynamoDBLocalEndpoint,
			[]string{" count=0 scanned=7 next=-"},
			[]string{"567 count=3 scanned=7 next=-"},
		},
	}

	for _, engine := range engines {
		t.Run(engine.name, func(t *testing.T) {
			ctx := context.Background()
			client := newTracedSDKClient(t, engine.endpoint(t), &traceRecorder{})
			pageSizeCreate(ctx, t, client, dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll})

			for i := 1; i <= 7; i++ {
				pageSizePut(ctx, t, client, "p", fmt.Sprint(i), 350000)
			}

			none := pageSizeQuery("pk = :p", ":p", "p")
			none.FilterExpression = aws.String("attribute_exists(nope)")
			require.Equal(t, engine.none, pageSizeWalk(ctx, t, client, none))

			last := pageSizeQuery("pk = :p", ":p", "p", ":l", "5")
			last.FilterExpression = aws.String("l >= :l")
			require.Equal(t, engine.last, pageSizeWalk(ctx, t, client, last))
		})
	}
}
