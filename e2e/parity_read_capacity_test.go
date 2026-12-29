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

// Query and Scan capacity bills the items read (#211, #307): the stored items a request
// evaluates, before the FilterExpression and the projection. The cases compare the exact
// TOTAL and INDEXES capacity of both engines.

const (
	readCapTable = "readcap"
	readCapBytes = 5000
)

// readCapDetail is the capacity of one request at TOTAL and at INDEXES.
type readCapDetail struct {
	Total   float64
	Indexes capacityDetailWithLSI
}

type capacityDetailWithLSI struct {
	Present bool
	Total   float64
	Table   float64
	GSI     map[string]float64
	LSI     map[string]float64
}

func detailWithLSI(cc *dynamodbtypes.ConsumedCapacity) capacityDetailWithLSI {
	if cc == nil {
		return capacityDetailWithLSI{}
	}

	d := capacityDetailWithLSI{Present: true, Total: aws.ToFloat64(cc.CapacityUnits)}
	if cc.Table != nil {
		d.Table = aws.ToFloat64(cc.Table.CapacityUnits)
	}

	for name, c := range cc.GlobalSecondaryIndexes {
		if d.GSI == nil {
			d.GSI = map[string]float64{}
		}

		d.GSI[name] = aws.ToFloat64(c.CapacityUnits)
	}

	for name, c := range cc.LocalSecondaryIndexes {
		if d.LSI == nil {
			d.LSI = map[string]float64{}
		}

		d.LSI[name] = aws.ToFloat64(c.CapacityUnits)
	}

	return d
}

// parityCreateReadCapTable creates (or only the table when empty) a table with a GSI and an LSI per projection type and the
// items p/s1..s3 (about readCapBytes each, attribute n = 1..3) and q/s1 (n = 4). Every item
// carries the index keys and a small attribute "a" that INCLUDE indexes project; "big" is
// never projected.
func parityCreateReadCapTable(ctx context.Context, t *testing.T, client *dynamodb.Client, empty bool) {
	t.Helper()

	attr := func(n string) dynamodbtypes.AttributeDefinition {
		return dynamodbtypes.AttributeDefinition{AttributeName: aws.String(n), AttributeType: dynamodbtypes.ScalarAttributeTypeS}
	}
	ks := func(n string, k dynamodbtypes.KeyType) dynamodbtypes.KeySchemaElement {
		return dynamodbtypes.KeySchemaElement{AttributeName: aws.String(n), KeyType: k}
	}
	h, r := dynamodbtypes.KeyTypeHash, dynamodbtypes.KeyTypeRange
	all := &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll}
	ko := &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeKeysOnly}
	inc := &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeInclude, NonKeyAttributes: []string{"a"}}

	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String(readCapTable),
		BillingMode:          dynamodbtypes.BillingModePayPerRequest,
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{attr("pk"), attr("sk"), attr("g"), attr("l")},
		KeySchema:            []dynamodbtypes.KeySchemaElement{ks("pk", h), ks("sk", r)},
		GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{
			{IndexName: aws.String("g-all"), KeySchema: []dynamodbtypes.KeySchemaElement{ks("g", h)}, Projection: all},
			{IndexName: aws.String("g-ko"), KeySchema: []dynamodbtypes.KeySchemaElement{ks("g", h)}, Projection: ko},
			{IndexName: aws.String("g-inc"), KeySchema: []dynamodbtypes.KeySchemaElement{ks("g", h)}, Projection: inc},
		},
		LocalSecondaryIndexes: []dynamodbtypes.LocalSecondaryIndex{
			{IndexName: aws.String("l-all"), KeySchema: []dynamodbtypes.KeySchemaElement{ks("pk", h), ks("l", r)}, Projection: all},
			{IndexName: aws.String("l-ko"), KeySchema: []dynamodbtypes.KeySchemaElement{ks("pk", h), ks("l", r)}, Projection: ko},
			{IndexName: aws.String("l-inc"), KeySchema: []dynamodbtypes.KeySchemaElement{ks("pk", h), ks("l", r)}, Projection: inc},
		},
	})
	require.NoError(t, err)

	for _, name := range []string{"g-all", "g-ko", "g-inc"} {
		parityWaitUntilGSIActive(ctx, t, client, readCapTable, name)
	}

	put := func(pk, sk, g, l, a, n string) {
		_, perr := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(readCapTable), Item: map[string]dynamodbtypes.AttributeValue{
			"pk": capacityStrValue(pk), "sk": capacityStrValue(sk), "g": capacityStrValue(g), "l": capacityStrValue(l),
			"a": capacityStrValue(a), "n": &dynamodbtypes.AttributeValueMemberN{Value: n},
			"big": capacityStrValue(strings.Repeat("x", readCapBytes)),
		}})
		require.NoError(t, perr)
	}

	if empty {
		return
	}

	put("p", "s1", "g", "l1", "a1", "1")
	put("p", "s2", "g", "l2", "a2", "2")
	put("p", "s3", "g", "l3", "a3", "3")
	put("q", "s1", "h", "l1", "a4", "4")
}

// readCapRun sends the request at TOTAL and at INDEXES, through query or scan.
type readCapRequest struct {
	Index         string
	Key           string // partition key of a Query; empty for a Scan
	KeyRange      string // optional extra key condition
	Filter        string
	Projection    string
	Select        dynamodbtypes.Select
	Limit         int32
	Start         map[string]dynamodbtypes.AttributeValue
	Consistent    bool
	Backward      bool
	TotalSegments int32
	Segment       int32
	Empty         bool // no items are stored
	// PastLast and AfterFirst start the request after the last or the first item of the same
	// request without a start key, in the order each engine returns them: Local does not order
	// a scan or the items of a GSI partition like minidyn does.
	PastLast   bool
	AfterFirst bool
}

func (r readCapRequest) run(ctx context.Context, t *testing.T, client *dynamodb.Client) readCapDetail {
	t.Helper()

	cur := r

	if cur.PastLast || cur.AfterFirst {
		all := cur
		all.Projection, all.Filter, all.PastLast, all.AfterFirst = "", "", false, false
		items := all.page(ctx, t, client, dynamodbtypes.ReturnConsumedCapacityNone).items
		require.NotEmpty(t, items)

		last := items[len(items)-1]
		if cur.AfterFirst {
			last = items[0]
		}
		cur.Start = map[string]dynamodbtypes.AttributeValue{"pk": last["pk"], "sk": last["sk"]}

		switch {
		case strings.HasPrefix(cur.Index, "g-"):
			cur.Start["g"] = last["g"]
		case strings.HasPrefix(cur.Index, "l-"):
			cur.Start["l"] = last["l"]
		}

		cur.PastLast, cur.AfterFirst = false, false
	}

	var out readCapDetail

	for _, mode := range []dynamodbtypes.ReturnConsumedCapacity{
		dynamodbtypes.ReturnConsumedCapacityTotal, dynamodbtypes.ReturnConsumedCapacityIndexes,
	} {
		res := cur.page(ctx, t, client, mode)

		if mode == dynamodbtypes.ReturnConsumedCapacityTotal {
			out.Total = aws.ToFloat64(res.cc.CapacityUnits)
		} else {
			out.Indexes = detailWithLSI(res.cc)
		}
	}

	return out
}

type readCapPage struct {
	cc    *dynamodbtypes.ConsumedCapacity
	items []map[string]dynamodbtypes.AttributeValue
}

func (r readCapRequest) page(ctx context.Context, t *testing.T, client *dynamodb.Client, mode dynamodbtypes.ReturnConsumedCapacity) readCapPage {
	t.Helper()

	var out readCapPage

	{
		names := map[string]string{}
		values := map[string]dynamodbtypes.AttributeValue{}

		if r.Filter != "" {
			names["#a"] = "a"
			values[":a"] = capacityStrValue("a1")
		}

		if r.Projection == "#p" {
			names["#p"] = "a"
		}

		var (
			index      *string
			filter     *string
			projection *string
		)

		if r.Index != "" {
			index = aws.String(r.Index)
		}

		if r.Filter != "" {
			filter = aws.String(r.Filter)
		}

		if r.Projection != "" {
			projection = aws.String(r.Projection)
		}

		if r.Key != "" {
			keyAttr, rangeAttr := "pk", "sk"
			if strings.HasPrefix(r.Index, "g-") {
				keyAttr = "g"
			}

			if strings.HasPrefix(r.Index, "l-") {
				rangeAttr = "l"
			}

			names["#k"] = keyAttr
			values[":k"] = capacityStrValue(r.Key)

			cond := "#k = :k"

			if r.KeyRange != "" {
				names["#r"] = rangeAttr
				values[":r"] = capacityStrValue(r.KeyRange)
				cond += " AND #r >= :r"
			}

			in := &dynamodb.QueryInput{
				TableName: aws.String(readCapTable), IndexName: index,
				KeyConditionExpression: aws.String(cond), FilterExpression: filter, ProjectionExpression: projection,
				ExpressionAttributeNames: names, ExpressionAttributeValues: values,
				Select: r.Select, ConsistentRead: aws.Bool(r.Consistent), ScanIndexForward: aws.Bool(!r.Backward),
				ExclusiveStartKey: r.Start, ReturnConsumedCapacity: mode,
			}
			if r.Limit > 0 {
				in.Limit = aws.Int32(r.Limit)
			}

			res, err := client.Query(ctx, in)
			require.NoError(t, err)

			out.cc, out.items = res.ConsumedCapacity, res.Items
		} else {
			in := &dynamodb.ScanInput{
				TableName: aws.String(readCapTable), IndexName: index,
				FilterExpression: filter, ProjectionExpression: projection,
				Select: r.Select, ConsistentRead: aws.Bool(r.Consistent),
				ExclusiveStartKey: r.Start, ReturnConsumedCapacity: mode,
			}
			if len(names) > 0 {
				in.ExpressionAttributeNames = names
			}

			if len(values) > 0 {
				in.ExpressionAttributeValues = values
			}

			if r.Limit > 0 {
				in.Limit = aws.Int32(r.Limit)
			}

			if r.TotalSegments > 0 {
				in.TotalSegments = aws.Int32(r.TotalSegments)
				in.Segment = aws.Int32(r.Segment)
			}

			res, err := client.Scan(ctx, in)
			require.NoError(t, err)

			out.cc, out.items = res.ConsumedCapacity, res.Items
		}

	}

	return out
}

func TestE2E_ReadCapacityBillsItemsRead(t *testing.T) {
	startAfterS1 := map[string]dynamodbtypes.AttributeValue{"pk": capacityStrValue("p"), "sk": capacityStrValue("s1")}
	startAfterS1L := map[string]dynamodbtypes.AttributeValue{
		"pk": capacityStrValue("p"), "sk": capacityStrValue("s1"), "l": capacityStrValue("l1"),
	}

	const (
		keep1 = "#a = :a"
		// drops every item
		keepNone = "#a = :a AND #a <> :a"
		proj     = "#p"
	)

	cases := map[string]readCapRequest{
		// Base table, Query.
		"QueryAll":                {Key: "p"},
		"QueryFilter":             {Key: "p", Filter: keep1},
		"QueryProjection":         {Key: "p", Projection: proj},
		"QueryFilterProjection":   {Key: "p", Filter: keep1, Projection: proj},
		"QueryCountFilter":        {Key: "p", Filter: keep1, Select: dynamodbtypes.SelectCount},
		"QuerySpecificAttributes": {Key: "p", Select: dynamodbtypes.SelectSpecificAttributes, Projection: proj},
		"QueryConsistentFilter":   {Key: "p", Filter: keep1, Consistent: true},
		"QueryLimitFilter":        {Key: "p", Filter: keep1, Limit: 2},
		"QueryLimitNoFilter":      {Key: "p", Limit: 2},
		"QueryLimitBackward":      {Key: "p", Limit: 1, Backward: true, Filter: keep1},
		"QueryStartKeyFilter":     {Key: "p", Filter: keep1, Start: startAfterS1},
		"QueryRangeFilter":        {Key: "p", KeyRange: "s2", Filter: keep1},
		"QueryFilterDropsAll":     {Key: "p", Filter: keepNone, Start: startAfterS1},
		"QueryLimitStartKey":      {Key: "p", Limit: 1, Start: startAfterS1, Filter: keep1},
		"QueryProjectionOnly":     {Key: "p", Limit: 1, Projection: proj},
		// Base table, Scan.
		"ScanAll":              {},
		"ScanFilter":           {Filter: keep1},
		"ScanProjection":       {Projection: proj},
		"ScanFilterProjection": {Filter: keep1, Projection: proj},
		"ScanCountFilter":      {Filter: keep1, Select: dynamodbtypes.SelectCount},
		"ScanConsistentFilter": {Filter: keep1, Consistent: true},
		"ScanLimitFilter":      {Filter: keep1, Limit: 2},
		"ScanStartKeyFilter":   {Filter: keep1, AfterFirst: true},
		"ScanOneSegmentFilter": {Filter: keep1, TotalSegments: 1, Segment: 0},
		// GSI.
		"QueryGSIAllFilter":         {Index: "g-all", Key: "g", Filter: keep1},
		"QueryGSIAllProjection":     {Index: "g-all", Key: "g", Projection: proj},
		"QueryGSIKeysOnly":          {Index: "g-ko", Key: "g"},
		"QueryGSIKeysOnlyProj":      {Index: "g-ko", Key: "g", Projection: "#k"},
		"QueryGSIIncludeFilter":     {Index: "g-inc", Key: "g", Filter: keep1},
		"QueryGSIIncludeProjection": {Index: "g-inc", Key: "g", Projection: proj},
		"QueryGSIIncludeCount":      {Index: "g-inc", Key: "g", Filter: keep1, Select: dynamodbtypes.SelectCount},
		"QueryGSILimitFilter":       {Index: "g-all", Key: "g", Filter: keep1, Limit: 2},
		"QueryGSIStartKey":          {Index: "g-all", Key: "g", Filter: keep1, AfterFirst: true},
		"ScanGSIAllFilter":          {Index: "g-all", Filter: keep1},
		"ScanGSIAllLimit":           {Index: "g-all", Limit: 2, Filter: keep1},
		// LSI.
		"QueryLSIAll":                {Index: "l-all", Key: "p"},
		"QueryLSIAllFilter":          {Index: "l-all", Key: "p", Filter: keep1},
		"QueryLSIAllAttributes":      {Index: "l-all", Key: "p", Select: dynamodbtypes.SelectAllAttributes},
		"QueryLSIAllProjection":      {Index: "l-all", Key: "p", Projection: proj},
		"QueryLSIKeysOnly":           {Index: "l-ko", Key: "p"},
		"QueryLSIKeysOnlyAttributes": {Index: "l-ko", Key: "p", Select: dynamodbtypes.SelectAllAttributes},
		"QueryLSIKeysOnlyProjection": {Index: "l-ko", Key: "p", Projection: proj},
		"QueryLSIKeysOnlyCount":      {Index: "l-ko", Key: "p", Select: dynamodbtypes.SelectCount},
		"QueryLSIKeysOnlyProjected":  {Index: "l-ko", Key: "p", Select: dynamodbtypes.SelectAllProjectedAttributes},
		"QueryLSIIncludeFilter":      {Index: "l-inc", Key: "p", Filter: keep1},
		"QueryLSIIncludeFilterAll":   {Index: "l-inc", Key: "p", Filter: keep1, Select: dynamodbtypes.SelectAllAttributes},
		"QueryLSIIncludeFilterProj":  {Index: "l-inc", Key: "p", Filter: keep1, Projection: proj},
		"QueryLSIIncludeFilterCount": {Index: "l-inc", Key: "p", Filter: keep1, Select: dynamodbtypes.SelectCount},
		"QueryLSIIncludeProjection":  {Index: "l-inc", Key: "p", Projection: proj},
		"QueryLSIIncludeConsistent":  {Index: "l-inc", Key: "p", Projection: proj, Consistent: true},
		"QueryLSIIncludeLimit":       {Index: "l-inc", Key: "p", Projection: proj, Limit: 2},
		"QueryLSIIncludeStartKey":    {Index: "l-inc", Key: "p", Projection: proj, Start: startAfterS1L},
		"QueryLSIIncludeRange":       {Index: "l-inc", Key: "p", KeyRange: "l2", Projection: proj},
		"ScanLSIAllFilterProj":       {Index: "l-all", Filter: keep1, Projection: proj},
	}

	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) readCapDetail {
				t.Helper()

				ctx := context.Background()
				parityCreateReadCapTable(ctx, t, client, req.Empty)

				got := req.run(ctx, t, client)
				t.Logf("%s = %+v", name, got)

				return got
			})
		})
	}
}

// TestE2E_ReadCapacityOfAnEmptyRead pins an intentional divergence from DynamoDB Local (#464). A
// Query or Scan that reads no item costs the minimum read on minidyn, 0.5, or 1 with
// ConsistentRead, as on real DynamoDB (R2CapScanProvisioned). DynamoDB Local bills 0.
func TestE2E_ReadCapacityOfAnEmptyRead(t *testing.T) {
	const proj = "#p"

	cases := map[string]readCapRequest{
		"QueryNoMatch":             {Key: "zz"},
		"QueryNoMatchConsistent":   {Key: "zz", Consistent: true},
		"QueryEmptyTable":          {Key: "p", Empty: true},
		"ScanEmptyTable":           {Empty: true},
		"ScanEmptyGSI":             {Index: "g-all", Empty: true},
		"ScanEmptyLSI":             {Index: "l-inc", Empty: true},
		"QueryEmptyGSI":            {Index: "g-all", Key: "g", Empty: true},
		"QueryEmptyLSI":            {Index: "l-inc", Key: "p", Projection: proj, Empty: true},
		"QueryNoMatchGSI":          {Index: "g-all", Key: "zz"},
		"QueryNoMatchLSI":          {Index: "l-inc", Key: "zz", Projection: proj},
		"QueryStartKeyPastLast":    {Key: "p", PastLast: true},
		"ScanStartKeyPastLast":     {PastLast: true},
		"QueryGSIStartKeyPastLast": {Index: "g-all", Key: "g", PastLast: true},
		"QueryLSIStartKeyPastLast": {Index: "l-inc", Key: "p", Projection: proj, PastLast: true},
	}

	// want bills units to the table, or to the index that is read.
	want := func(req readCapRequest, units float64) readCapDetail {
		d := readCapDetail{Total: units, Indexes: capacityDetailWithLSI{Present: true, Total: units}}

		switch {
		case strings.HasPrefix(req.Index, "g-"):
			d.Indexes.GSI = map[string]float64{req.Index: units}
		case strings.HasPrefix(req.Index, "l-"):
			d.Indexes.LSI = map[string]float64{req.Index: units}
		default:
			d.Indexes.Table = units
		}

		return d
	}

	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			minimum := 0.5
			if req.Consistent {
				minimum = 1
			}

			runPerEngine(t, want(req, minimum), want(req, 0), func(t *testing.T, client *dynamodb.Client) readCapDetail {
				t.Helper()

				ctx := context.Background()
				parityCreateReadCapTable(ctx, t, client, req.Empty)

				return req.run(ctx, t, client)
			})
		})
	}
}

// TestE2E_ScanOnProjectingIndexBillsIndexEntry pins a divergence from DynamoDB Local (#211).
// The GSI guide sizes an index read by the index entries ("the sum of all projected
// attributes"), and a Query on a KEYS_ONLY or INCLUDE index is billed that way on both
// engines. DynamoDB Local bills a Scan of the same index by the full table items: four items of
// about 5 KB give 2.5 units although the entries are a few bytes each. minidyn follows the docs
// and bills the entries (0.5), so each engine is asserted on its own.
func TestE2E_ScanOnProjectingIndexBillsIndexEntry(t *testing.T) {
	cases := map[string]readCapRequest{
		"GSIKeysOnly":      {Index: "g-ko"},
		"GSIIncludeProj":   {Index: "g-inc", Projection: "#p"},
		"LSIKeysOnly":      {Index: "l-ko"},
		"LSIIncludeFilter": {Index: "l-inc", Filter: "#a = :a"},
	}

	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			t.Run("minidyn", func(t *testing.T) {
				ctx := context.Background()
				client := newTracedSDKClient(t, setupMinidynEndpoint(t), &traceRecorder{})
				parityCreateReadCapTable(ctx, t, client, false)

				require.Equal(t, 0.5, req.run(ctx, t, client).Total, "the index entries are a few bytes each")
			})

			t.Run("dynamodb-local", func(t *testing.T) {
				ctx := context.Background()
				client := newTracedSDKClient(t, setupDynamoDBLocalEndpoint(t), &traceRecorder{})
				parityCreateReadCapTable(ctx, t, client, false)

				require.Equal(t, 2.5, req.run(ctx, t, client).Total, "Local bills the 4 table items of about 5 KB")
			})
		})
	}
}
