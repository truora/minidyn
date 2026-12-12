package server

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/truora/minidyn/aws-v2/client"
)

// dfAPI is the part of the SDK client the differential test drives. *client.Client implements it
// as it is; dfServer implements it on Client, converting the SDK request to the wire shape and
// the response back to the SDK's, so that one request goes through both front ends and their
// answers can be compared.
type dfAPI interface {
	CreateTable(context.Context, *dynamodb.CreateTableInput, ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error)
	UpdateTable(context.Context, *dynamodb.UpdateTableInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateTableOutput, error)
	DescribeTable(context.Context, *dynamodb.DescribeTableInput, ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error)
	DeleteTable(context.Context, *dynamodb.DeleteTableInput, ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error)
	ListTables(context.Context, *dynamodb.ListTablesInput, ...func(*dynamodb.Options)) (*dynamodb.ListTablesOutput, error)
	PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	DeleteItem(context.Context, *dynamodb.DeleteItemInput, ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error)
	Query(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	Scan(context.Context, *dynamodb.ScanInput, ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)
	BatchGetItem(context.Context, *dynamodb.BatchGetItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error)
	BatchWriteItem(context.Context, *dynamodb.BatchWriteItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error)
	TransactGetItems(context.Context, *dynamodb.TransactGetItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error)
	TransactWriteItems(context.Context, *dynamodb.TransactWriteItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
}

// dfKnobs are the test knobs of a front end, in the one form both can take: each front end has
// its own exported shape for them (client.EmulateFailure(c, ...), Server.EmulateFailure(...)).
type dfKnobs interface {
	// failure arms (or clears) the global emulated failure.
	failure(on bool)
	// tableFailure arms (or clears) the failure scoped to a table, or to one of its indexes.
	tableFailure(table, index string, on bool)
	// leaveUnprocessed leaves the sub-requests of a table that match unprocessed in a batch; a
	// nil match clears the table.
	leaveUnprocessed(table string, match func(n int) bool)
	// leaveUnprocessedWhere is the same, with a matcher that decides on the item of the
	// sub-request (the key of a delete) as well as on its position.
	leaveUnprocessedWhere(table string, match func(n int, item map[string]ddbtypes.AttributeValue) bool)
	clearUnprocessed()
	indexDelay(d time.Duration)
	tokenClock(now func() time.Time)
	clearTable(table string) error
}

type dfFront interface {
	dfAPI
	dfKnobs
}

// dfAWS is the aws-v2 client; the SDK methods are the client's own.
type dfAWS struct{ *client.Client }

func (a dfAWS) failure(on bool) {
	cond := client.FailureConditionNone
	if on {
		cond = client.FailureConditionInternalServerError
	}

	client.EmulateFailure(a.Client, cond)
}

func (a dfAWS) tableFailure(table, index string, on bool) {
	cond := client.FailureConditionNone
	if on {
		cond = client.FailureConditionInternalServerError
	}

	if index == "" {
		client.EmulateFailureForTable(a.Client, table, cond)

		return
	}

	client.EmulateFailureForTable(a.Client, table, cond, index)
}

func (a dfAWS) leaveUnprocessed(table string, match func(n int) bool) {
	if match == nil {
		client.EmulateUnprocessedItems(a.Client, table, nil)

		return
	}

	client.EmulateUnprocessedItems(a.Client, table, func(n int, _ map[string]ddbtypes.AttributeValue) bool { return match(n) })
}

func (a dfAWS) leaveUnprocessedWhere(table string, match func(n int, item map[string]ddbtypes.AttributeValue) bool) {
	client.EmulateUnprocessedItems(a.Client, table, match)
}

func (a dfAWS) clearUnprocessed()               { client.ClearUnprocessedItems(a.Client) }
func (a dfAWS) indexDelay(d time.Duration)      { client.SetIndexActivationDelay(a.Client, d) }
func (a dfAWS) tokenClock(now func() time.Time) { client.SetClientRequestTokenClock(a.Client, now) }
func (a dfAWS) clearTable(table string) error   { return client.ClearTable(a.Client, table) }

// dfServer is Client behind the SDK shapes.
type dfServer struct{ c *Client }

func (s dfServer) failure(on bool) {
	cond := FailureConditionNone
	if on {
		cond = FailureConditionInternalServerError
	}

	s.c.setFailureCondition(emulatingErrors[cond])
}

func (s dfServer) tableFailure(table, index string, on bool) {
	cond := FailureConditionNone
	if on {
		cond = FailureConditionInternalServerError
	}

	s.c.setTableFailureCondition(table, index, emulatingErrors[cond])
}

func (s dfServer) leaveUnprocessed(table string, match func(n int) bool) {
	if match == nil {
		s.c.setUnprocessedMatcher(table, nil)

		return
	}

	s.c.setUnprocessedMatcher(table, func(n int, _ map[string]*AttributeValue) bool { return match(n) })
}

func (s dfServer) leaveUnprocessedWhere(table string, match func(n int, item map[string]ddbtypes.AttributeValue) bool) {
	if match == nil {
		s.c.setUnprocessedMatcher(table, nil)

		return
	}

	s.c.setUnprocessedMatcher(table, func(n int, item map[string]*AttributeValue) bool { return match(n, fromSrvMap(item)) })
}

func (s dfServer) clearUnprocessed()               { s.c.clearUnprocessedMatchers() }
func (s dfServer) indexDelay(d time.Duration)      { s.c.setIndexActivationDelay(d) }
func (s dfServer) tokenClock(now func() time.Time) { s.c.setClientRequestTokenClock(now) }
func (s dfServer) clearTable(table string) error   { return s.c.ClearTable(table) }

// toSrv converts an SDK attribute value to the server's. A nil stays nil. The members follow the
// SDK's wire encoding, which writes a nil set, list, map or binary as an empty one: each becomes an
// empty, non-nil value of its own type. A member this function does not know is a mistake of the
// test, and panics rather than becoming nil.
func toSrv(v ddbtypes.AttributeValue) *AttributeValue {
	switch t := v.(type) {
	case nil:
		return nil
	case *ddbtypes.AttributeValueMemberS:
		return &AttributeValue{S: &t.Value}
	case *ddbtypes.AttributeValueMemberN:
		return &AttributeValue{N: &t.Value}
	case *ddbtypes.AttributeValueMemberB:
		b := t.Value
		if b == nil {
			b = []byte{}
		}

		return &AttributeValue{B: b}
	case *ddbtypes.AttributeValueMemberBOOL:
		return &AttributeValue{BOOL: &t.Value}
	case *ddbtypes.AttributeValueMemberNULL:
		return &AttributeValue{NULL: &t.Value}
	case *ddbtypes.AttributeValueMemberSS:
		return &AttributeValue{SS: ptrs(t.Value)}
	case *ddbtypes.AttributeValueMemberNS:
		return &AttributeValue{NS: ptrs(t.Value)}
	case *ddbtypes.AttributeValueMemberBS:
		bs := t.Value
		if bs == nil {
			bs = [][]byte{}
		}

		return &AttributeValue{BS: bs}
	case *ddbtypes.AttributeValueMemberL:
		l := make([]*AttributeValue, len(t.Value))
		for i, e := range t.Value {
			l[i] = toSrv(e)
		}

		return &AttributeValue{L: l}
	case *ddbtypes.AttributeValueMemberM:
		m := make(map[string]*AttributeValue, len(t.Value))
		for k, e := range t.Value {
			m[k] = toSrv(e)
		}

		return &AttributeValue{M: m}
	}

	panic(fmt.Sprintf("toSrv: unknown attribute value member %T", v))
}

// ptrs is never nil, so that a set member keeps its type.
func ptrs(in []string) []*string {
	out := make([]*string, len(in))
	for i := range in {
		out[i] = &in[i]
	}

	return out
}

func toSrvMap(m map[string]ddbtypes.AttributeValue) map[string]*AttributeValue {
	if m == nil {
		return nil
	}

	out := make(map[string]*AttributeValue, len(m))
	for k, v := range m {
		out[k] = toSrv(v)
	}

	return out
}

func toSrvList(l []ddbtypes.AttributeValue) []*AttributeValue {
	if l == nil {
		return nil
	}

	out := make([]*AttributeValue, len(l))
	for i, v := range l {
		out[i] = toSrv(v)
	}

	return out
}

func toSrvMaps(ms []map[string]ddbtypes.AttributeValue) []map[string]*AttributeValue {
	if ms == nil {
		return nil
	}

	out := make([]map[string]*AttributeValue, len(ms))
	for i, m := range ms {
		out[i] = toSrvMap(m)
	}

	return out
}

func toSrvExpected(m map[string]ddbtypes.ExpectedAttributeValue) map[string]ExpectedAttributeValue {
	if m == nil {
		return nil
	}

	out := make(map[string]ExpectedAttributeValue, len(m))
	for k, e := range m {
		out[k] = ExpectedAttributeValue{
			AttributeValueList: toSrvList(e.AttributeValueList),
			ComparisonOperator: e.ComparisonOperator,
			Exists:             e.Exists,
			Value:              toSrv(e.Value),
		}
	}

	return out
}

func toSrvConditions(m map[string]ddbtypes.Condition) map[string]Condition {
	if m == nil {
		return nil
	}

	out := make(map[string]Condition, len(m))
	for k, c := range m {
		out[k] = Condition{ComparisonOperator: c.ComparisonOperator, AttributeValueList: toSrvList(c.AttributeValueList)}
	}

	return out
}

func toSrvAttributeUpdates(m map[string]ddbtypes.AttributeValueUpdate) map[string]AttributeValueUpdate {
	if m == nil {
		return nil
	}

	out := make(map[string]AttributeValueUpdate, len(m))
	for k, u := range m {
		out[k] = AttributeValueUpdate{Action: u.Action, Value: toSrv(u.Value)}
	}

	return out
}

func fromSrv(v *AttributeValue) ddbtypes.AttributeValue {
	switch {
	case v == nil:
		return nil
	case v.S != nil:
		return &ddbtypes.AttributeValueMemberS{Value: *v.S}
	case v.N != nil:
		return &ddbtypes.AttributeValueMemberN{Value: *v.N}
	case v.B != nil:
		return &ddbtypes.AttributeValueMemberB{Value: v.B}
	case v.BOOL != nil:
		return &ddbtypes.AttributeValueMemberBOOL{Value: *v.BOOL}
	case v.NULL != nil:
		return &ddbtypes.AttributeValueMemberNULL{Value: *v.NULL}
	case v.SS != nil:
		return &ddbtypes.AttributeValueMemberSS{Value: derefs(v.SS)}
	case v.NS != nil:
		return &ddbtypes.AttributeValueMemberNS{Value: derefs(v.NS)}
	case v.BS != nil:
		return &ddbtypes.AttributeValueMemberBS{Value: v.BS}
	case v.L != nil:
		l := make([]ddbtypes.AttributeValue, len(v.L))
		for i, e := range v.L {
			l[i] = fromSrv(e)
		}

		return &ddbtypes.AttributeValueMemberL{Value: l}
	case v.M != nil:
		return &ddbtypes.AttributeValueMemberM{Value: fromSrvMap(v.M)}
	}

	panic(fmt.Sprintf("fromSrv: an attribute value with no member: %+v", *v))
}

func derefs(in []*string) []string {
	out := make([]string, len(in))
	for i, p := range in {
		out[i] = *p
	}

	return out
}

// fromSrvMap converts a server item to an SDK one, keeping a nil map nil and an empty one empty.
func fromSrvMap(m map[string]*AttributeValue) map[string]ddbtypes.AttributeValue {
	if m == nil {
		return nil
	}

	out := make(map[string]ddbtypes.AttributeValue, len(m))
	for k, v := range m {
		out[k] = fromSrv(v)
	}

	return out
}

func fromSrvMaps(ms []map[string]*AttributeValue) []map[string]ddbtypes.AttributeValue {
	if ms == nil {
		return nil
	}

	out := make([]map[string]ddbtypes.AttributeValue, len(ms))
	for i, m := range ms {
		out[i] = fromSrvMap(m)
	}

	return out
}

func fromSrvCapacity(c Capacity) ddbtypes.Capacity {
	return ddbtypes.Capacity{CapacityUnits: c.CapacityUnits, ReadCapacityUnits: c.ReadCapacityUnits, WriteCapacityUnits: c.WriteCapacityUnits}
}

func fromSrvCapacities(m map[string]Capacity) map[string]ddbtypes.Capacity {
	if m == nil {
		return nil
	}

	out := make(map[string]ddbtypes.Capacity, len(m))
	for k, v := range m {
		out[k] = fromSrvCapacity(v)
	}

	return out
}

func fromSrvConsumed(c *ConsumedCapacity) *ddbtypes.ConsumedCapacity {
	if c == nil {
		return nil
	}

	out := &ddbtypes.ConsumedCapacity{
		CapacityUnits:          c.CapacityUnits,
		ReadCapacityUnits:      c.ReadCapacityUnits,
		WriteCapacityUnits:     c.WriteCapacityUnits,
		GlobalSecondaryIndexes: fromSrvCapacities(c.GlobalSecondaryIndexes),
		LocalSecondaryIndexes:  fromSrvCapacities(c.LocalSecondaryIndexes),
	}

	if c.TableName != "" {
		name := c.TableName
		out.TableName = &name
	}

	if c.Table != nil {
		t := fromSrvCapacity(*c.Table)
		out.Table = &t
	}

	return out
}

func fromSrvConsumedList(cs []ConsumedCapacity) []ddbtypes.ConsumedCapacity {
	if cs == nil {
		return nil
	}

	out := make([]ddbtypes.ConsumedCapacity, len(cs))
	for i := range cs {
		out[i] = *fromSrvConsumed(&cs[i])
	}

	return out
}

func toSrvWrite(w ddbtypes.WriteRequest) WriteRequest {
	var out WriteRequest

	if w.PutRequest != nil {
		out.PutRequest = &PutRequest{Item: toSrvMap(w.PutRequest.Item)}
	}

	if w.DeleteRequest != nil {
		out.DeleteRequest = &DeleteRequest{Key: toSrvMap(w.DeleteRequest.Key)}
	}

	return out
}

func fromSrvWrite(w WriteRequest) ddbtypes.WriteRequest {
	var out ddbtypes.WriteRequest

	if w.PutRequest != nil {
		out.PutRequest = &ddbtypes.PutRequest{Item: fromSrvMap(w.PutRequest.Item)}
	}

	if w.DeleteRequest != nil {
		out.DeleteRequest = &ddbtypes.DeleteRequest{Key: fromSrvMap(w.DeleteRequest.Key)}
	}

	return out
}

func toSrvKeys(k ddbtypes.KeysAndAttributes) KeysAndAttributes {
	return KeysAndAttributes{
		Keys:                     toSrvMaps(k.Keys),
		AttributesToGet:          k.AttributesToGet,
		ConsistentRead:           k.ConsistentRead,
		ExpressionAttributeNames: k.ExpressionAttributeNames,
		ProjectionExpression:     k.ProjectionExpression,
	}
}

func fromSrvKeys(k KeysAndAttributes) ddbtypes.KeysAndAttributes {
	return ddbtypes.KeysAndAttributes{
		Keys:                     fromSrvMaps(k.Keys),
		AttributesToGet:          k.AttributesToGet,
		ConsistentRead:           k.ConsistentRead,
		ExpressionAttributeNames: k.ExpressionAttributeNames,
		ProjectionExpression:     k.ProjectionExpression,
	}
}

// copyByName sets each exported field of dst from the field of src with the same name and the
// same type. The table requests share the SDK's own types for all their fields, so the
// conversion is the copy of the fields the server models; TestAdapterMapsEveryField is what
// finds a field the server request does not have.
func copyByName(dst, src any) {
	d, s := reflect.ValueOf(dst).Elem(), reflect.ValueOf(src).Elem()

	for i := range d.NumField() {
		field := d.Type().Field(i)
		if !field.IsExported() {
			continue
		}

		from := s.FieldByName(field.Name)
		if from.IsValid() && from.Type() == field.Type {
			d.Field(i).Set(from)
		}
	}
}

func toSrvCreateTable(in *dynamodb.CreateTableInput) *CreateTableInput {
	out := &CreateTableInput{}
	copyByName(out, in)

	return out
}

func toSrvUpdateTable(in *dynamodb.UpdateTableInput) *UpdateTableInput {
	out := &UpdateTableInput{}
	copyByName(out, in)

	return out
}

func toSrvPut(in *dynamodb.PutItemInput) *PutItemInput {
	return &PutItemInput{
		Item:                                toSrvMap(in.Item),
		TableName:                           in.TableName,
		ConditionExpression:                 in.ConditionExpression,
		ConditionalOperator:                 in.ConditionalOperator,
		Expected:                            toSrvExpected(in.Expected),
		ExpressionAttributeNames:            in.ExpressionAttributeNames,
		ExpressionAttributeValues:           toSrvMap(in.ExpressionAttributeValues),
		ReturnConsumedCapacity:              in.ReturnConsumedCapacity,
		ReturnItemCollectionMetrics:         in.ReturnItemCollectionMetrics,
		ReturnValues:                        in.ReturnValues,
		ReturnValuesOnConditionCheckFailure: in.ReturnValuesOnConditionCheckFailure,
	}
}

func toSrvGet(in *dynamodb.GetItemInput) *GetItemInput {
	return &GetItemInput{
		Key:                      toSrvMap(in.Key),
		TableName:                in.TableName,
		AttributesToGet:          in.AttributesToGet,
		ConsistentRead:           in.ConsistentRead,
		ExpressionAttributeNames: in.ExpressionAttributeNames,
		ProjectionExpression:     in.ProjectionExpression,
		ReturnConsumedCapacity:   in.ReturnConsumedCapacity,
	}
}

func toSrvUpdate(in *dynamodb.UpdateItemInput) *UpdateItemInput {
	return &UpdateItemInput{
		Key:                                 toSrvMap(in.Key),
		TableName:                           in.TableName,
		AttributeUpdates:                    toSrvAttributeUpdates(in.AttributeUpdates),
		ConditionExpression:                 in.ConditionExpression,
		ConditionalOperator:                 in.ConditionalOperator,
		Expected:                            toSrvExpected(in.Expected),
		ExpressionAttributeNames:            in.ExpressionAttributeNames,
		ExpressionAttributeValues:           toSrvMap(in.ExpressionAttributeValues),
		ReturnConsumedCapacity:              in.ReturnConsumedCapacity,
		ReturnItemCollectionMetrics:         in.ReturnItemCollectionMetrics,
		ReturnValues:                        in.ReturnValues,
		ReturnValuesOnConditionCheckFailure: in.ReturnValuesOnConditionCheckFailure,
		UpdateExpression:                    in.UpdateExpression,
	}
}

func toSrvDelete(in *dynamodb.DeleteItemInput) *DeleteItemInput {
	return &DeleteItemInput{
		Key:                                 toSrvMap(in.Key),
		TableName:                           in.TableName,
		ConditionExpression:                 in.ConditionExpression,
		ConditionalOperator:                 in.ConditionalOperator,
		Expected:                            toSrvExpected(in.Expected),
		ExpressionAttributeNames:            in.ExpressionAttributeNames,
		ExpressionAttributeValues:           toSrvMap(in.ExpressionAttributeValues),
		ReturnConsumedCapacity:              in.ReturnConsumedCapacity,
		ReturnItemCollectionMetrics:         in.ReturnItemCollectionMetrics,
		ReturnValues:                        in.ReturnValues,
		ReturnValuesOnConditionCheckFailure: in.ReturnValuesOnConditionCheckFailure,
	}
}

func toSrvQuery(in *dynamodb.QueryInput) *QueryInput {
	return &QueryInput{
		TableName:                 in.TableName,
		AttributesToGet:           in.AttributesToGet,
		ConditionalOperator:       in.ConditionalOperator,
		ConsistentRead:            in.ConsistentRead,
		ExclusiveStartKey:         toSrvMap(in.ExclusiveStartKey),
		ExpressionAttributeNames:  in.ExpressionAttributeNames,
		ExpressionAttributeValues: toSrvMap(in.ExpressionAttributeValues),
		FilterExpression:          in.FilterExpression,
		IndexName:                 in.IndexName,
		KeyConditionExpression:    in.KeyConditionExpression,
		KeyConditions:             toSrvConditions(in.KeyConditions),
		Limit:                     in.Limit,
		ProjectionExpression:      in.ProjectionExpression,
		QueryFilter:               toSrvConditions(in.QueryFilter),
		ReturnConsumedCapacity:    in.ReturnConsumedCapacity,
		ScanIndexForward:          in.ScanIndexForward,
		Select:                    in.Select,
	}
}

func toSrvScan(in *dynamodb.ScanInput) *ScanInput {
	return &ScanInput{
		TableName:                 in.TableName,
		AttributesToGet:           in.AttributesToGet,
		ConditionalOperator:       in.ConditionalOperator,
		ConsistentRead:            in.ConsistentRead,
		ExclusiveStartKey:         toSrvMap(in.ExclusiveStartKey),
		ExpressionAttributeNames:  in.ExpressionAttributeNames,
		ExpressionAttributeValues: toSrvMap(in.ExpressionAttributeValues),
		FilterExpression:          in.FilterExpression,
		IndexName:                 in.IndexName,
		Limit:                     in.Limit,
		ProjectionExpression:      in.ProjectionExpression,
		ReturnConsumedCapacity:    in.ReturnConsumedCapacity,
		ScanFilter:                toSrvConditions(in.ScanFilter),
		Segment:                   in.Segment,
		Select:                    in.Select,
		TotalSegments:             in.TotalSegments,
	}
}

func toSrvBatchGet(in *dynamodb.BatchGetItemInput) *BatchGetItemInput {
	out := &BatchGetItemInput{ReturnConsumedCapacity: in.ReturnConsumedCapacity}

	if in.RequestItems != nil {
		out.RequestItems = map[string]KeysAndAttributes{}
		for table, k := range in.RequestItems {
			out.RequestItems[table] = toSrvKeys(k)
		}
	}

	return out
}

func toSrvBatchWrite(in *dynamodb.BatchWriteItemInput) *BatchWriteItemInput {
	out := &BatchWriteItemInput{
		ReturnConsumedCapacity:      in.ReturnConsumedCapacity,
		ReturnItemCollectionMetrics: in.ReturnItemCollectionMetrics,
	}

	if in.RequestItems != nil {
		out.RequestItems = map[string][]WriteRequest{}

		for table, writes := range in.RequestItems {
			// A nil list of writes becomes empty, as on the wire: the same rule as toSrv.
			ws := make([]WriteRequest, len(writes))
			for i, w := range writes {
				ws[i] = toSrvWrite(w)
			}

			out.RequestItems[table] = ws
		}
	}

	return out
}

func toSrvTransactGet(in *dynamodb.TransactGetItemsInput) *TransactGetItemsInput {
	out := &TransactGetItemsInput{ReturnConsumedCapacity: in.ReturnConsumedCapacity}

	if in.TransactItems != nil {
		out.TransactItems = make([]TransactGetItem, len(in.TransactItems))
	}

	for i, it := range in.TransactItems {
		var item TransactGetItem

		if g := it.Get; g != nil {
			item.Get = &Get{
				Key:                      toSrvMap(g.Key),
				TableName:                g.TableName,
				ExpressionAttributeNames: g.ExpressionAttributeNames,
				ProjectionExpression:     g.ProjectionExpression,
			}
		}

		out.TransactItems[i] = item
	}

	return out
}

func toSrvTransactWrite(in *dynamodb.TransactWriteItemsInput) *TransactWriteItemsInput {
	out := &TransactWriteItemsInput{
		ClientRequestToken:          in.ClientRequestToken,
		ReturnConsumedCapacity:      in.ReturnConsumedCapacity,
		ReturnItemCollectionMetrics: in.ReturnItemCollectionMetrics,
	}

	if in.TransactItems != nil {
		out.TransactItems = make([]TransactWriteItem, len(in.TransactItems))
	}

	for i, it := range in.TransactItems {
		var item TransactWriteItem

		if p := it.Put; p != nil {
			item.Put = &Put{
				Item:                                toSrvMap(p.Item),
				TableName:                           p.TableName,
				ConditionExpression:                 p.ConditionExpression,
				ExpressionAttributeNames:            p.ExpressionAttributeNames,
				ExpressionAttributeValues:           toSrvMap(p.ExpressionAttributeValues),
				ReturnValuesOnConditionCheckFailure: p.ReturnValuesOnConditionCheckFailure,
			}
		}

		if u := it.Update; u != nil {
			item.Update = &Update{
				Key:                                 toSrvMap(u.Key),
				TableName:                           u.TableName,
				UpdateExpression:                    u.UpdateExpression,
				ConditionExpression:                 u.ConditionExpression,
				ExpressionAttributeNames:            u.ExpressionAttributeNames,
				ExpressionAttributeValues:           toSrvMap(u.ExpressionAttributeValues),
				ReturnValuesOnConditionCheckFailure: u.ReturnValuesOnConditionCheckFailure,
			}
		}

		if d := it.Delete; d != nil {
			item.Delete = &Delete{
				Key:                                 toSrvMap(d.Key),
				TableName:                           d.TableName,
				ConditionExpression:                 d.ConditionExpression,
				ExpressionAttributeNames:            d.ExpressionAttributeNames,
				ExpressionAttributeValues:           toSrvMap(d.ExpressionAttributeValues),
				ReturnValuesOnConditionCheckFailure: d.ReturnValuesOnConditionCheckFailure,
			}
		}

		if cc := it.ConditionCheck; cc != nil {
			item.ConditionCheck = &ConditionCheck{
				Key:                                 toSrvMap(cc.Key),
				TableName:                           cc.TableName,
				ConditionExpression:                 cc.ConditionExpression,
				ExpressionAttributeNames:            cc.ExpressionAttributeNames,
				ExpressionAttributeValues:           toSrvMap(cc.ExpressionAttributeValues),
				ReturnValuesOnConditionCheckFailure: cc.ReturnValuesOnConditionCheckFailure,
			}
		}

		out.TransactItems[i] = item
	}

	return out
}

// srvDescription reads the table description out of the response, where the server keeps it for
// the JSON encoder: no round trip through JSON.
func srvDescription(v any) *ddbtypes.TableDescription {
	if v == nil {
		return nil
	}

	return v.(unsetFieldsOmitted).v.(*ddbtypes.TableDescription)
}

func (s dfServer) CreateTable(ctx context.Context, in *dynamodb.CreateTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	out, err := s.c.CreateTable(ctx, toSrvCreateTable(in))
	if out == nil {
		return nil, err
	}

	return &dynamodb.CreateTableOutput{TableDescription: srvDescription(out.TableDescription)}, err
}

func (s dfServer) UpdateTable(ctx context.Context, in *dynamodb.UpdateTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateTableOutput, error) {
	out, err := s.c.UpdateTable(ctx, toSrvUpdateTable(in))
	if out == nil {
		return nil, err
	}

	return &dynamodb.UpdateTableOutput{TableDescription: srvDescription(out.TableDescription)}, err
}

func toSrvDescribeTable(in *dynamodb.DescribeTableInput) *DescribeTableInput {
	return &DescribeTableInput{TableName: in.TableName}
}

func (s dfServer) DescribeTable(ctx context.Context, in *dynamodb.DescribeTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	out, err := s.c.DescribeTable(ctx, toSrvDescribeTable(in))
	if out == nil {
		return nil, err
	}

	return &dynamodb.DescribeTableOutput{Table: srvDescription(out.Table)}, err
}

func toSrvDeleteTable(in *dynamodb.DeleteTableInput) *DeleteTableInput {
	return &DeleteTableInput{TableName: in.TableName}
}

func (s dfServer) DeleteTable(ctx context.Context, in *dynamodb.DeleteTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error) {
	out, err := s.c.DeleteTable(ctx, toSrvDeleteTable(in))
	if out == nil {
		return nil, err
	}

	return &dynamodb.DeleteTableOutput{TableDescription: srvDescription(out.TableDescription)}, err
}

func toSrvListTables(in *dynamodb.ListTablesInput) *ListTablesInput {
	return &ListTablesInput{ExclusiveStartTableName: in.ExclusiveStartTableName, Limit: in.Limit}
}

func fromSrvListTables(out *ListTablesOutput) *dynamodb.ListTablesOutput {
	return &dynamodb.ListTablesOutput{TableNames: out.TableNames, LastEvaluatedTableName: out.LastEvaluatedTableName}
}

func (s dfServer) ListTables(ctx context.Context, in *dynamodb.ListTablesInput, _ ...func(*dynamodb.Options)) (*dynamodb.ListTablesOutput, error) {
	out, err := s.c.ListTables(ctx, toSrvListTables(in))
	if out == nil {
		return nil, err
	}

	return fromSrvListTables(out), err
}

func fromSrvPut(out *PutItemOutput) *dynamodb.PutItemOutput {
	return &dynamodb.PutItemOutput{Attributes: fromSrvMap(out.Attributes), ConsumedCapacity: fromSrvConsumed(out.ConsumedCapacity)}
}

func (s dfServer) PutItem(ctx context.Context, in *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	out, err := s.c.PutItem(ctx, toSrvPut(in))
	if out == nil {
		return nil, err
	}

	return fromSrvPut(out), err
}

func fromSrvGet(out *GetItemOutput) *dynamodb.GetItemOutput {
	return &dynamodb.GetItemOutput{Item: fromSrvMap(out.Item), ConsumedCapacity: fromSrvConsumed(out.ConsumedCapacity)}
}

func (s dfServer) GetItem(ctx context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	out, err := s.c.GetItem(ctx, toSrvGet(in))
	if out == nil {
		return nil, err
	}

	return fromSrvGet(out), err
}

func fromSrvUpdate(out *UpdateItemOutput) *dynamodb.UpdateItemOutput {
	return &dynamodb.UpdateItemOutput{Attributes: fromSrvMap(out.Attributes), ConsumedCapacity: fromSrvConsumed(out.ConsumedCapacity)}
}

func (s dfServer) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	out, err := s.c.UpdateItem(ctx, toSrvUpdate(in))
	if out == nil {
		return nil, err
	}

	return fromSrvUpdate(out), err
}

func fromSrvDelete(out *DeleteItemOutput) *dynamodb.DeleteItemOutput {
	return &dynamodb.DeleteItemOutput{Attributes: fromSrvMap(out.Attributes), ConsumedCapacity: fromSrvConsumed(out.ConsumedCapacity)}
}

func (s dfServer) DeleteItem(ctx context.Context, in *dynamodb.DeleteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	out, err := s.c.DeleteItem(ctx, toSrvDelete(in))
	if out == nil {
		return nil, err
	}

	return fromSrvDelete(out), err
}

func fromSrvQuery(out *QueryOutput) *dynamodb.QueryOutput {
	return &dynamodb.QueryOutput{
		Items:            fromSrvMaps(out.Items),
		Count:            out.Count,
		ScannedCount:     out.ScannedCount,
		LastEvaluatedKey: fromSrvMap(out.LastEvaluatedKey),
		ConsumedCapacity: fromSrvConsumed(out.ConsumedCapacity),
	}
}

func (s dfServer) Query(ctx context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	out, err := s.c.Query(ctx, toSrvQuery(in))
	if out == nil {
		return nil, err
	}

	return fromSrvQuery(out), err
}

func fromSrvScan(out *ScanOutput) *dynamodb.ScanOutput {
	return &dynamodb.ScanOutput{
		Items:            fromSrvMaps(out.Items),
		Count:            out.Count,
		ScannedCount:     out.ScannedCount,
		LastEvaluatedKey: fromSrvMap(out.LastEvaluatedKey),
		ConsumedCapacity: fromSrvConsumed(out.ConsumedCapacity),
	}
}

func (s dfServer) Scan(ctx context.Context, in *dynamodb.ScanInput, _ ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	out, err := s.c.Scan(ctx, toSrvScan(in))
	if out == nil {
		return nil, err
	}

	return fromSrvScan(out), err
}

func (s dfServer) BatchGetItem(ctx context.Context, in *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	out, err := s.c.BatchGetItem(ctx, toSrvBatchGet(in))
	if out == nil {
		return nil, err
	}

	return fromSrvBatchGet(out), err
}

func fromSrvBatchGet(out *BatchGetItemOutput) *dynamodb.BatchGetItemOutput {
	res := &dynamodb.BatchGetItemOutput{ConsumedCapacity: fromSrvConsumedList(out.ConsumedCapacity)}

	if out.Responses != nil {
		res.Responses = map[string][]map[string]ddbtypes.AttributeValue{}
		for table, items := range out.Responses {
			res.Responses[table] = fromSrvMaps(items)
		}
	}

	if out.UnprocessedKeys != nil {
		res.UnprocessedKeys = map[string]ddbtypes.KeysAndAttributes{}
		for table, k := range out.UnprocessedKeys {
			res.UnprocessedKeys[table] = fromSrvKeys(k)
		}
	}

	return res
}

func (s dfServer) BatchWriteItem(ctx context.Context, in *dynamodb.BatchWriteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error) {
	out, err := s.c.BatchWriteItem(ctx, toSrvBatchWrite(in))
	if out == nil {
		return nil, err
	}

	return fromSrvBatchWrite(out), err
}

func fromSrvBatchWrite(out *BatchWriteItemOutput) *dynamodb.BatchWriteItemOutput {
	res := &dynamodb.BatchWriteItemOutput{ConsumedCapacity: fromSrvConsumedList(out.ConsumedCapacity)}

	if out.UnprocessedItems != nil {
		res.UnprocessedItems = map[string][]ddbtypes.WriteRequest{}

		for table, writes := range out.UnprocessedItems {
			// A nil list of writes becomes empty, as on the wire: the same rule as toSrv.
			ws := make([]ddbtypes.WriteRequest, len(writes))
			for i, w := range writes {
				ws[i] = fromSrvWrite(w)
			}

			res.UnprocessedItems[table] = ws
		}
	}

	return res
}

func (s dfServer) TransactGetItems(ctx context.Context, in *dynamodb.TransactGetItemsInput, _ ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error) {
	out, err := s.c.TransactGetItems(ctx, toSrvTransactGet(in))
	if out == nil {
		return nil, err
	}

	return fromSrvTransactGet(out), err
}

func fromSrvTransactGet(out *TransactGetItemsOutput) *dynamodb.TransactGetItemsOutput {
	res := &dynamodb.TransactGetItemsOutput{ConsumedCapacity: fromSrvConsumedList(out.ConsumedCapacity)}

	if out.Responses != nil {
		res.Responses = make([]ddbtypes.ItemResponse, len(out.Responses))
		for i, r := range out.Responses {
			res.Responses[i] = ddbtypes.ItemResponse{Item: fromSrvMap(r.Item)}
		}
	}

	return res
}

func fromSrvTransactWrite(out *TransactWriteItemsOutput) *dynamodb.TransactWriteItemsOutput {
	return &dynamodb.TransactWriteItemsOutput{ConsumedCapacity: fromSrvConsumedList(out.ConsumedCapacity)}
}

func (s dfServer) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, _ ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	out, err := s.c.TransactWriteItems(ctx, toSrvTransactWrite(in))
	if out == nil {
		return nil, err
	}

	return fromSrvTransactWrite(out), err
}
