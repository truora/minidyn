package e2e

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// A Query on a table rejects an ExclusiveStartKey equal to the inclusive end of its sort key
// range in the direction of the walk, with "does not match the range key predicate" (#153,
// #466). TableRangePredicateAtBound covers a string key and plain placeholders; these cases add
// attribute name aliases, a number key spelled another way, the operands reversed, a filter
// and a Limit, in both directions. The index case checks that an index still accepts the key.
//
// Real DynamoDB agrees on the table (R2PageHandout, R2PageTable*), but words an `=` condition
// differently, so no `=` case is here.
func TestE2E_StartKeyRangeEnd(t *testing.T) {
	tests := []struct {
		name string
		fn   func(ctx context.Context, t *testing.T, client *dynamodb.Client) any
	}{
		{
			name: "AliasesAndFilter",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				skSetup(ctx, t, client)

				start := func(sk string) skAttrs { return skAttrs{"pk": skS("p"), "sk": skS(sk)} }
				names := map[string]string{"#p": "pk", "#s": "sk"}

				probe := func(name, cond, sk string, all skAttrs, limit *int32, filter *string) skProbe {
					// An unused value is an error of its own: pass only the ones cond names.
					extra := skAttrs{}

					for _, ph := range []string{":s", ":t"} {
						if strings.Contains(cond, ph) {
							extra[ph] = all[ph]
						}
					}

					p := skTableProbe(name, start(sk), cond, extra)
					p.in.ExpressionAttributeNames = names
					p.in.Limit = limit
					p.in.FilterExpression = filter

					return p
				}

				one := int32(1)
				filter := "attribute_exists(l)"
				bounds := skAttrs{":s": skS("b"), ":t": skS("c")}

				return skRun(ctx, client, []skProbe{
					probe("alias <= at the bound", "#p = :p AND #s <= :s", "b", bounds, nil, nil),
					probe("alias >= at the bound", "#p = :p AND #s >= :s", "b", bounds, nil, nil),
					probe("alias BETWEEN at the upper bound", "#p = :p AND #s BETWEEN :s AND :t", "c", bounds, nil, nil),
					probe("alias BETWEEN at the lower bound", "#p = :p AND #s BETWEEN :s AND :t", "b", bounds, nil, nil),
					probe("reversed <= at the bound", "#p = :p AND :s >= #s", "b", bounds, nil, nil),
					probe("reversed >= at the bound", "#p = :p AND :s <= #s", "b", bounds, nil, nil),
					probe("<= at the bound, with Limit", "#p = :p AND #s <= :s", "b", bounds, &one, nil),
					probe("<= at the bound, with a filter", "#p = :p AND #s <= :s", "b", bounds, nil, &filter),
					probe("<= inside the range", "#p = :p AND #s <= :t", "b", bounds, nil, nil),
				})
			},
		},
		{
			name: "NumberKeys",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				startKeyCreate(ctx, t, client, dynamodbtypes.ScalarAttributeTypeN)

				for _, sk := range []string{"2", "10", "100"} {
					startKeyPut(ctx, t, client, skN(sk), sk, sk)
				}

				bound := skAttrs{":s": skN("10")}

				return skRun(ctx, client, []skProbe{
					skTableProbe("<= at the bound", skAttrs{"pk": skS("p"), "sk": skN("10")}, "pk = :p AND sk <= :s", bound),
					skTableProbe("<= at the bound, spelled with an exponent", skAttrs{"pk": skS("p"), "sk": skN("1e1")}, "pk = :p AND sk <= :s", bound),
					skTableProbe("<= at the bound, spelled with a decimal point", skAttrs{"pk": skS("p"), "sk": skN("10.0")}, "pk = :p AND sk <= :s", bound),
					skTableProbe(">= at the bound, spelled with a decimal point", skAttrs{"pk": skS("p"), "sk": skN("10.0")}, "pk = :p AND sk >= :s", bound),
				})
			},
		},
		{
			name: "BetweenEqualBounds",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				skSetup(ctx, t, client)

				cond := "pk = :p AND sk BETWEEN :s AND :t"
				both := skAttrs{":s": skS("b"), ":t": skS("b")}

				return skRun(ctx, client, []skProbe{
					skTableProbe("equal bounds, start at them", skAttrs{"pk": skS("p"), "sk": skS("b")}, cond, both),
					skTableProbe("equal bounds, start below", skAttrs{"pk": skS("p"), "sk": skS("a")}, cond, both),
					skTableProbe("equal bounds, start above", skAttrs{"pk": skS("p"), "sk": skS("c")}, cond, both),
				})
			},
		},
		{
			// An index accepts the start key at the bound its walk ends at.
			name: "IndexAcceptsTheBound",
			fn: func(ctx context.Context, t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				skSetup(ctx, t, client)

				gsiKey := skAttrs{"pk": skS("p"), "sk": skS("b"), "g": skS("g"), "gr": skS("2")}
				lsiKey := skAttrs{"pk": skS("p"), "sk": skS("b"), "l": skS("2")}
				bound := func(v string) skAttrs { return skAttrs{":s": skS(v)} }

				return skRun(ctx, client, []skProbe{
					skIndexProbe("GSI <= at the bound", "by-g", "g = :p AND gr <= :s", skS("g"), gsiKey, bound("2")),
					skIndexProbe("GSI >= at the bound", "by-g", "g = :p AND gr >= :s", skS("g"), gsiKey, bound("2")),
					skIndexProbe("LSI <= at the bound", "by-l", "pk = :p AND l <= :s", skS("p"), lsiKey, bound("2")),
					skIndexProbe("LSI >= at the bound", "by-l", "pk = :p AND l >= :s", skS("p"), lsiKey, bound("2")),
				})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return tt.fn(context.Background(), t, client)
			})
		})
	}
}
