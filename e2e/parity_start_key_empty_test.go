package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// An empty ExclusiveStartKey map is not "no start key": DynamoDB Local rejects it (#277). The
// SDK sends {} for an empty non-nil map and nothing for a nil one, so both are probed. The
// cases reuse the "startkey" table of skSetup (see parity_start_key_validation_test.go).

func skScanSegmentInput(index string, start skAttrs, segment, total int32) dynamodb.ScanInput {
	in := dynamodb.ScanInput{
		TableName: aws.String(startKeyTable), ExclusiveStartKey: start,
		Segment: aws.Int32(segment), TotalSegments: aws.Int32(total),
	}
	if index != "" {
		in.IndexName = aws.String(index)
	}

	return in
}

func TestE2E_StartKeyEmpty(t *testing.T) {
	empty := skAttrs{}

	tests := []struct {
		name string
		fn   func(ctx context.Context, t *testing.T, client *dynamodb.Client) any
	}{
		{
			name: "Query",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				skSetup(ctx, t, client)

				return skRun(ctx, client, []skProbe{
					skTableProbe("table, nil", nil, "pk = :p", nil),
					skTableProbe("table, empty", empty, "pk = :p", nil),
					skTableProbe("table, empty, range", empty, "pk = :p AND sk > :s", skAttrs{":s": skS("a")}),
					skIndexProbe("gsi, nil", "by-g", "g = :p", skS("g"), nil, nil),
					skIndexProbe("gsi, empty", "by-g", "g = :p", skS("g"), empty, nil),
					skIndexProbe("lsi, nil", "by-l", "pk = :p", skS("p"), nil, nil),
					skIndexProbe("lsi, empty", "by-l", "pk = :p", skS("p"), empty, nil),
				})
			},
		},
		{
			name: "Scan",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				skSetup(ctx, t, client)

				starts := map[string]skAttrs{"nil": nil, "empty": empty}
				order := []string{"nil", "empty"}

				return []any{
					skScan(ctx, client, "", starts, order),
					skScan(ctx, client, "by-g", starts, order),
					skScan(ctx, client, "by-l", starts, order),
				}
			},
		},
		{
			name: "ParallelScan",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				skSetup(ctx, t, client)

				var out []any

				for _, index := range []string{"", "by-g", "by-l"} {
					for _, start := range []skAttrs{nil, empty} {
						in := skScanSegmentInput(index, start, 1, 2)
						_, err := client.Scan(ctx, &in)
						out = append(out, index, start == nil, skScanResult(nil, err))
					}
				}

				return out
			},
		},
		{
			// The empty start key against the other checks of the request: the first error is the
			// one reported, so this is DynamoDB's order. Checks minidyn still makes at another point
			// than Local, with or without a start key (Limit, expression syntax), are left out.
			name: "Order",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				skSetup(ctx, t, client)

				var out []any

				query := func(name string, mod func(in *dynamodb.QueryInput)) {
					for _, start := range []skAttrs{nil, empty} {
						in := dynamodb.QueryInput{
							TableName: aws.String(startKeyTable), KeyConditionExpression: aws.String("pk = :p"),
							ExpressionAttributeValues: skAttrs{":p": skS("p")}, ExclusiveStartKey: start,
						}
						mod(&in)

						res, err := client.Query(ctx, &in)

						var items []map[string]startKeyAV
						if res != nil {
							items = res.Items
						}

						out = append(out, "query "+name, start == nil, skResult(items, err))
					}
				}

				query("plain", func(*dynamodb.QueryInput) {})
				query("undeclared value", func(in *dynamodb.QueryInput) {
					in.ExpressionAttributeValues = nil
				})
				query("undeclared name", func(in *dynamodb.QueryInput) {
					in.KeyConditionExpression = aws.String("#k = :p")
				})
				query("unused value", func(in *dynamodb.QueryInput) {
					in.ExpressionAttributeValues = skAttrs{":p": skS("p"), ":u": skS("u")}
				})
				query("key condition type", func(in *dynamodb.QueryInput) {
					in.ExpressionAttributeValues = skAttrs{":p": skN("1")}
				})
				query("projection syntax", func(in *dynamodb.QueryInput) {
					in.ProjectionExpression = aws.String("a,")
				})
				query("undeclared projection name", func(in *dynamodb.QueryInput) {
					in.ProjectionExpression = aws.String("#n")
				})
				query("filter on key", func(in *dynamodb.QueryInput) {
					in.FilterExpression = aws.String("sk = :p")
				})
				query("select count with projection", func(in *dynamodb.QueryInput) {
					in.Select = dynamodbtypes.SelectCount
					in.ProjectionExpression = aws.String("pk")
				})
				query("select specific without projection", func(in *dynamodb.QueryInput) {
					in.Select = dynamodbtypes.SelectSpecificAttributes
				})
				query("select projected on table", func(in *dynamodb.QueryInput) {
					in.Select = dynamodbtypes.SelectAllProjectedAttributes
				})
				query("table not found", func(in *dynamodb.QueryInput) { in.TableName = aws.String("nope") })

				scan := func(name string, mod func(in *dynamodb.ScanInput)) {
					for _, start := range []skAttrs{nil, empty} {
						in := dynamodb.ScanInput{TableName: aws.String(startKeyTable), ExclusiveStartKey: start}
						mod(&in)

						_, err := client.Scan(ctx, &in)
						out = append(out, "scan "+name, start == nil, skScanResult(nil, err))
					}
				}

				scan("plain", func(*dynamodb.ScanInput) {})
				scan("undeclared name", func(in *dynamodb.ScanInput) { in.FilterExpression = aws.String("#n = :v") })
				scan("total zero", func(in *dynamodb.ScanInput) {
					in.Segment, in.TotalSegments = aws.Int32(0), aws.Int32(0)
				})
				scan("consistent read on gsi", func(in *dynamodb.ScanInput) {
					in.IndexName = aws.String("by-g")
					in.ConsistentRead = aws.Bool(true)
				})

				return out
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				return tt.fn(context.Background(), t, client)
			})
		})
	}
}
