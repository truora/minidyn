// Package types contains general types to use in core and interpreter
package types

import (
	"fmt"
	"reflect"
	"slices"
)

// Item describes the DynamoDB item structure
type Item struct {
	_ struct{} `type:"structure"`

	// An attribute of type Binary. For example:
	//
	// "B": "dGhpcyB0ZXh0IGlzIGJhc2U2NC1lbmNvZGVk"
	// B is automatically base64 encoded/decoded by the SDK.
	B []byte `type:"blob"`

	// An attribute of type Boolean. For example:
	//
	// "BOOL": true
	BOOL *bool `type:"boolean"`

	// An attribute of type Binary Set. For example:
	//
	// "BS": ["U3Vubnk=", "UmFpbnk=", "U25vd3k="]
	BS [][]byte `type:"list"`

	// An attribute of type List. For example:
	//
	// "L": [ {"S": "Cookies"} , {"S": "Coffee"}, {"N": "3.14159"}]
	L []*Item `type:"list"`

	// An attribute of type Map. For example:
	//
	// "M": {"Name": {"S": "Joe"}, "Age": {"N": "35"}}
	M map[string]*Item `type:"map"`

	// An attribute of type Number. For example:
	//
	// "N": "123.45"
	//
	// Numbers are sent across the network to DynamoDB as strings, to maximize compatibility
	// across languages and libraries. However, DynamoDB treats them as number type
	// attributes for mathematical operations.
	N *string `type:"string"`

	// An attribute of type Number Set. For example:
	//
	// "NS": ["42.2", "-19", "7.5", "3.14"]
	//
	// Numbers are sent across the network to DynamoDB as strings, to maximize compatibility
	// across languages and libraries. However, DynamoDB treats them as number type
	// attributes for mathematical operations.
	NS []*string `type:"list"`

	// An attribute of type Null. For example:
	//
	// "NULL": true
	NULL *bool `type:"boolean"`

	// An attribute of type String. For example:
	//
	// "S": "Hello"
	S *string `type:"string"`

	// An attribute of type String Set. For example:
	//
	// "SS": ["Giraffe", "Hippo" ,"Zebra"]
	SS []*string `type:"list"`
}

// AttributeDefinition represents an attribute for describing the key schema for the table and indexes.
type AttributeDefinition struct {
	_             struct{} `type:"structure"`
	AttributeName *string  `min:"1" type:"string" required:"true"`
	AttributeType *string  `type:"string" required:"true" enum:"ScalarAttributeType"`
}

// KeySchemaElement represents a single element of a key schema
//
// An empty AttributeName or KeyType means the member is missing, which is all the SDK can send.
// Raw JSON can send an empty string too, and DynamoDB Local answers it differently (#417): the
// server front end sets AttributeNameEmpty or KeyTypeEmpty when it read one, so core can tell.
type KeySchemaElement struct {
	_             struct{} `type:"structure"`
	AttributeName string   `min:"1" type:"string" required:"true"`
	KeyType       string   `type:"string" required:"true" enum:"KeyType"`

	// AttributeNameEmpty reports that AttributeName was sent as "", not left out.
	AttributeNameEmpty bool
	// KeyTypeEmpty reports that KeyType was sent as "", not left out.
	KeyTypeEmpty bool
}

// ProvisionedThroughput represents the provisioned throughput settings for a specified table or index.
type ProvisionedThroughput struct {
	_                  struct{} `type:"structure"`
	ReadCapacityUnits  int64    `min:"1" type:"long" required:"true"`
	WriteCapacityUnits int64    `min:"1" type:"long" required:"true"`
}

// OnDemandThroughput represents the maximum read and write request units of an on-demand
// table or index. -1 means no limit.
type OnDemandThroughput struct {
	_                    struct{} `type:"structure"`
	MaxReadRequestUnits  *int64   `type:"long"`
	MaxWriteRequestUnits *int64   `type:"long"`
}

// BillingModeSummary represents the billing mode of a table.
type BillingModeSummary struct {
	_           struct{} `type:"structure"`
	BillingMode string   `type:"string" enum:"BillingMode"`
}

// CreateTableInput input to create a table
type CreateTableInput struct {
	ProvisionedThroughput     *ProvisionedThroughput `type:"structure"`
	KeySchema                 []*KeySchemaElement    `min:"1" type:"list" required:"true"`
	DeletionProtectionEnabled *bool                  `type:"boolean"`
	OnDemandThroughput        *OnDemandThroughput    `type:"structure"`
}

// UpdateTableInput is the part of an UpdateTable request that minidyn models. A nil field is not
// part of the request.
type UpdateTableInput struct {
	AttributeDefinitions        []*AttributeDefinition
	BillingMode                 *string
	DeletionProtectionEnabled   *bool
	GlobalSecondaryIndexUpdates []*GlobalSecondaryIndexUpdate
	OnDemandThroughput          *OnDemandThroughput
	ProvisionedThroughput       *ProvisionedThroughput
	// UnsupportedChanges is set by a front end when the request carries a setting minidyn
	// accepts and ignores (for example TableClass), so that it is not "Nothing to update".
	UnsupportedChanges bool
}

// modelledUpdateTableFields lists the fields of a front end's UpdateTable request type that
// UpdateTableInput models, TableName included. Add a field here when UpdateTableInput gains it.
var modelledUpdateTableFields = []string{
	"TableName", "AttributeDefinitions", "BillingMode", "DeletionProtectionEnabled",
	"GlobalSecondaryIndexUpdates", "OnDemandThroughput", "ProvisionedThroughput",
}

// HasUnsupportedUpdateTableChanges reports whether a front end's UpdateTable request (a pointer to
// a struct) carries a setting minidyn accepts and ignores (TableClass, StreamSpecification and so
// on), which keeps a request with only those from being "Nothing to update". It is any exported
// field that the modelled fields do not cover and that is set, so a setting that is added to the
// request type later counts too. A list or a map counts when it has entries: an SDK sends an empty
// one as a request that changes nothing.
func HasUnsupportedUpdateTableChanges(request any) bool {
	v := reflect.ValueOf(request)
	if v.Kind() != reflect.Pointer || v.IsNil() || v.Elem().Kind() != reflect.Struct {
		return false
	}

	v = v.Elem()

	for i := range v.NumField() {
		field := v.Type().Field(i)
		if !field.IsExported() || slices.Contains(modelledUpdateTableFields, field.Name) {
			continue
		}

		if isSet(v.Field(i)) {
			return true
		}
	}

	return false
}

// isSet reports whether a request field carries a value: a list or a map needs an entry.
func isSet(field reflect.Value) bool {
	switch field.Kind() {
	case reflect.Slice, reflect.Map:
		return field.Len() > 0
	default:
		return !field.IsZero()
	}
}

// Projection represents attributes that are copied (projected) from the table into an index
type Projection struct {
	_                struct{}  `type:"structure"`
	NonKeyAttributes []*string `min:"1" type:"list"`
	ProjectionType   *string   `type:"string" enum:"ProjectionType"`
}

// GlobalSecondaryIndex represents the properties of a global secondary index.
type GlobalSecondaryIndex struct {
	_                     struct{}               `type:"structure"`
	IndexName             *string                `min:"3" type:"string" required:"true"`
	KeySchema             []*KeySchemaElement    `min:"1" type:"list" required:"true"`
	Projection            *Projection            `type:"structure" required:"true"`
	ProvisionedThroughput *ProvisionedThroughput `type:"structure"`
}

// GlobalSecondaryIndexUpdate represents the properties of a global secondary index update
type GlobalSecondaryIndexUpdate struct {
	_      struct{}                          `type:"structure"`
	Create *CreateGlobalSecondaryIndexAction `type:"structure"`
	Delete *DeleteGlobalSecondaryIndexAction `type:"structure"`
	Update *UpdateGlobalSecondaryIndexAction `type:"structure"`
}

// UpdateGlobalSecondaryIndexAction struct to handle updates in index
type UpdateGlobalSecondaryIndexAction struct {
	_                     struct{}               `type:"structure"`
	IndexName             *string                `min:"3" type:"string" required:"true"`
	ProvisionedThroughput *ProvisionedThroughput `type:"structure" required:"true"`
}

// DeleteGlobalSecondaryIndexAction struct to handle the deletion of a index
type DeleteGlobalSecondaryIndexAction struct {
	_         struct{} `type:"structure"`
	IndexName *string  `min:"3" type:"string" required:"true"`
}

// CreateGlobalSecondaryIndexAction represents a new global secondary index to be added to an existing table.
type CreateGlobalSecondaryIndexAction struct {
	_                     struct{}               `type:"structure"`
	IndexName             *string                `min:"3" type:"string" required:"true"`
	KeySchema             []*KeySchemaElement    `min:"1" type:"list" required:"true"`
	Projection            *Projection            `type:"structure" required:"true"`
	ProvisionedThroughput *ProvisionedThroughput `type:"structure"`
}

// LocalSecondaryIndex represents the properties of a local secondary index.
type LocalSecondaryIndex struct {
	_          struct{}            `type:"structure"`
	IndexName  *string             `min:"3" type:"string" required:"true"`
	KeySchema  []*KeySchemaElement `min:"1" type:"list" required:"true"`
	Projection *Projection         `type:"structure" required:"true"`
}

// GlobalSecondaryIndexDescription represents the properties of a global secondary index.
type GlobalSecondaryIndexDescription struct {
	_                     struct{}               `type:"structure"`
	Backfilling           *bool                  `type:"boolean"`
	IndexArn              *string                `type:"string"`
	IndexName             *string                `min:"3" type:"string"`
	IndexSizeBytes        *int64                 `type:"long"`
	IndexStatus           *string                `type:"string" enum:"IndexStatus"`
	ItemCount             int64                  `type:"long"`
	KeySchema             []KeySchemaElement     `min:"1" type:"list"`
	OnDemandThroughput    *OnDemandThroughput    `type:"structure"`
	ProvisionedThroughput *ProvisionedThroughput `type:"structure"`
	Projection            *Projection            `type:"structure"`
}

// LocalSecondaryIndexDescription represents the properties of a local secondary index.
type LocalSecondaryIndexDescription struct {
	_              struct{}           `type:"structure"`
	IndexArn       *string            `type:"string"`
	IndexName      *string            `min:"3" type:"string"`
	IndexSizeBytes *int64             `type:"long"`
	ItemCount      int64              `type:"long"`
	KeySchema      []KeySchemaElement `min:"1" type:"list"`
	Projection     *Projection        `type:"structure"`
}

// ResponseMetadata holds HTTP response metadata for modeled API errors.
type ResponseMetadata struct {
	StatusCode int
	RequestID  string
}

// ConditionalCheckFailedException a condition specified in the operation could not be evaluated.
type ConditionalCheckFailedException struct {
	_            struct{}         `type:"structure"`
	RespMetadata ResponseMetadata `json:"-" xml:"-"`
	MessageText  string           `locationName:"message" type:"string"`
	Item         map[string]*Item `type:"map"`
}

// String returns the string representation
func (s ConditionalCheckFailedException) String() string {
	return fmt.Sprintf(
		"ConditionalCheckFailedException{RespMetadata:{StatusCode:%d RequestID:%s} MessageText:%q Item:%+v}",
		s.RespMetadata.StatusCode,
		s.RespMetadata.RequestID,
		s.MessageText,
		s.Item,
	)
}

// GoString returns the string representation
func (s ConditionalCheckFailedException) GoString() string {
	return s.String()
}

// Code returns the exception type name.
func (s *ConditionalCheckFailedException) Code() string {
	return "ConditionalCheckFailedException"
}

// Message returns the exception's message.
func (s *ConditionalCheckFailedException) Message() string {
	if s.MessageText != "" {
		return s.MessageText
	}

	return ""
}

// OrigErr always returns nil, satisfies awserr.Error interface.
func (s *ConditionalCheckFailedException) OrigErr() error {
	return nil
}

func (s *ConditionalCheckFailedException) Error() string {
	return fmt.Sprintf("%s: %s", s.Code(), s.Message())
}

// StatusCode returns the HTTP status code for the request's response error.
func (s *ConditionalCheckFailedException) StatusCode() int {
	return s.RespMetadata.StatusCode
}

// RequestID returns the service's response RequestID for request.
func (s *ConditionalCheckFailedException) RequestID() string {
	return s.RespMetadata.RequestID
}

// LegacyParameters says which of the legacy, non-expression parameters a request carries. minidyn
// does not support them and rejects the request (core.ValidateLegacyParameters, #156). A front
// end sets a field when its parameter is present and not empty: DynamoDB reads an empty map or
// list as none.
type LegacyParameters struct {
	Expected            bool
	ConditionalOperator bool
	AttributeUpdates    bool
	KeyConditions       bool
	QueryFilter         bool
	ScanFilter          bool
	AttributesToGet     bool
	// Search says the request is a Query or a Scan, which have no ConditionExpression: the error
	// for a ConditionalOperator names FilterExpression there. The core sets it.
	Search bool
}

// PutItemInput represents the input of a PutItem operation.
type PutItemInput struct {
	_                                   struct{}          `type:"structure"`
	ConditionExpression                 *string           `type:"string"`
	ConditionalOperator                 *string           `type:"string" enum:"ConditionalOperator"`
	ExpressionAttributeNames            map[string]string `type:"map"`
	ExpressionAttributeValues           map[string]*Item  `type:"map"`
	Item                                map[string]*Item  `type:"map" required:"true"`
	ReturnConsumedCapacity              *string           `type:"string" enum:"ReturnConsumedCapacity"`
	ReturnItemCollectionMetrics         *string           `type:"string" enum:"ReturnItemCollectionMetrics"`
	ReturnValues                        *string           `type:"string" enum:"ReturnValue"`
	TableName                           *string           `min:"3" type:"string" required:"true"`
	ReturnValuesOnConditionCheckFailure *string           `type:"string" enum:"ReturnValuesOnConditionCheckFailure"`
	// Legacy is the legacy parameters of the request, which the table rejects (#156).
	Legacy LegacyParameters
}

// UpdateItemInput represents the input of an UpdateItem operation.
type UpdateItemInput struct {
	_                                   struct{}                           `type:"structure"`
	AttributeUpdates                    map[string]*AttributeValueUpdate   `type:"map"`
	ConditionExpression                 *string                            `type:"string"`
	ConditionalOperator                 *string                            `type:"string" enum:"ConditionalOperator"`
	Expected                            map[string]*ExpectedAttributeValue `type:"map"`
	ExpressionAttributeNames            map[string]string                  `type:"map"`
	ExpressionAttributeValues           map[string]*Item                   `type:"map"`
	Key                                 map[string]*Item                   `type:"map" required:"true"`
	ReturnConsumedCapacity              *string                            `type:"string" enum:"ReturnConsumedCapacity"`
	ReturnItemCollectionMetrics         *string                            `type:"string" enum:"ReturnItemCollectionMetrics"`
	ReturnValues                        *string                            `type:"string" enum:"ReturnValue"`
	TableName                           *string                            `min:"3" type:"string" required:"true"`
	UpdateExpression                    string                             `type:"string"`
	ReturnValuesOnConditionCheckFailure *string                            `type:"string"`
	// Legacy is the legacy parameters of the request, which the table rejects (#156).
	Legacy LegacyParameters
	// EmptyExpressions holds UpdateExpr when the request sent the UpdateExpression as "", which
	// the string cannot tell from one not sent. A ConditionExpression is a pointer and says it
	// itself (#336).
	EmptyExpressions ExpressionSet
}

// DeleteItemInput represents the input of a DeleteItem operation.
type DeleteItemInput struct {
	_                                   struct{}                           `type:"structure"`
	ConditionExpression                 *string                            `type:"string"`
	ConditionalOperator                 *string                            `type:"string" enum:"ConditionalOperator"`
	Expected                            map[string]*ExpectedAttributeValue `type:"map"`
	ExpressionAttributeNames            map[string]*string                 `type:"map"`
	ExpressionAttributeValues           map[string]*Item                   `type:"map"`
	Key                                 map[string]*Item                   `type:"map" required:"true"`
	ReturnConsumedCapacity              *string                            `type:"string" enum:"ReturnConsumedCapacity"`
	ReturnItemCollectionMetrics         *string                            `type:"string" enum:"ReturnItemCollectionMetrics"`
	ReturnValues                        *string                            `type:"string" enum:"ReturnValue"`
	TableName                           *string                            `min:"3" type:"string" required:"true"`
	ReturnValuesOnConditionCheckFailure *string                            `type:"string" enum:"ReturnValuesOnConditionCheckFailure"`
	// Legacy is the legacy parameters of the request, which the table rejects (#156).
	Legacy LegacyParameters
}

// ExpectedAttributeValue represents a condition to be compared with an attribute value
type ExpectedAttributeValue struct {
	_                  struct{} `type:"structure"`
	AttributeValueList []*Item  `type:"list"`
	ComparisonOperator *string  `type:"string" enum:"ComparisonOperator"`
	Exists             *bool    `type:"boolean"`
	Value              *Item    `type:"structure"`
}

// AttributeValueUpdate represents the attributes to be modified, the
// action to perform on each, and the new value for each.
type AttributeValueUpdate struct {
	_      struct{} `type:"structure"`
	Action *string  `type:"string" enum:"AttributeAction"`
	Value  Item     `type:"structure"`
}

// TableDescription represents the properties of a table.
type TableDescription struct {
	_                         struct{}                          `type:"structure"`
	AttributeDefinitions      []AttributeDefinition             `type:"list"`
	BillingModeSummary        *BillingModeSummary               `type:"structure"`
	DeletionProtectionEnabled *bool                             `type:"boolean"`
	OnDemandThroughput        *OnDemandThroughput               `type:"structure"`
	ProvisionedThroughput     *ProvisionedThroughput            `type:"structure"`
	GlobalSecondaryIndexes    []GlobalSecondaryIndexDescription `type:"list"`
	GlobalTableVersion        string                            `type:"string"`
	ItemCount                 int64                             `type:"long"`
	KeySchema                 []KeySchemaElement                `min:"1" type:"list"`
	LatestStreamArn           string                            `min:"37" type:"string"`
	LatestStreamLabel         string                            `type:"string"`
	LocalSecondaryIndexes     []LocalSecondaryIndexDescription  `type:"list"`
	TableArn                  string                            `type:"string"`
	TableID                   string                            `type:"string"`
	TableName                 string                            `min:"3" type:"string"`
	TableSizeBytes            int64                             `type:"long"`
	TableStatus               string                            `type:"string" enum:"TableStatus"`
}

// StringValue returns the string value of a string pointer
func StringValue(str *string) string {
	if str == nil {
		return ""
	}

	return *str
}
