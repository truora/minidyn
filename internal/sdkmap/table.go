package sdkmap

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/truora/minidyn/types"
)

// SDK element types -> types

// FromSDKAttributeDefinitions maps attribute definitions. An empty list is nil. A definition
// without a type gets a pointer to "", which core reports as it reports any other unknown type.
func FromSDKAttributeDefinitions(input []ddbtypes.AttributeDefinition) []*types.AttributeDefinition {
	if len(input) == 0 {
		return nil
	}

	out := make([]*types.AttributeDefinition, len(input))
	for i, a := range input {
		out[i] = &types.AttributeDefinition{
			AttributeName: a.AttributeName,
			AttributeType: aws.String(string(a.AttributeType)),
		}
	}

	return out
}

// FromSDKKeySchema maps a key schema. An empty one is nil.
func FromSDKKeySchema(input []ddbtypes.KeySchemaElement) []*types.KeySchemaElement {
	if len(input) == 0 {
		return nil
	}

	out := make([]*types.KeySchemaElement, len(input))
	for i, ks := range input {
		out[i] = &types.KeySchemaElement{
			AttributeName: aws.ToString(ks.AttributeName),
			KeyType:       string(ks.KeyType),
		}
	}

	return out
}

// fromSDKProjection maps a projection.
func fromSDKProjection(input *ddbtypes.Projection) *types.Projection {
	if input == nil {
		return nil
	}

	return &types.Projection{
		NonKeyAttributes: fromSDKStringSlice(input.NonKeyAttributes),
		ProjectionType:   nonEmpty(string(input.ProjectionType)),
	}
}

// FromSDKProvisionedThroughput maps provisioned throughput.
func FromSDKProvisionedThroughput(input *ddbtypes.ProvisionedThroughput) *types.ProvisionedThroughput {
	if input == nil {
		return nil
	}

	return &types.ProvisionedThroughput{
		ReadCapacityUnits:  aws.ToInt64(input.ReadCapacityUnits),
		WriteCapacityUnits: aws.ToInt64(input.WriteCapacityUnits),
	}
}

// FromSDKOnDemandThroughput maps on-demand throughput.
func FromSDKOnDemandThroughput(input *ddbtypes.OnDemandThroughput) *types.OnDemandThroughput {
	if input == nil {
		return nil
	}

	return &types.OnDemandThroughput{
		MaxReadRequestUnits:  input.MaxReadRequestUnits,
		MaxWriteRequestUnits: input.MaxWriteRequestUnits,
	}
}

// FromSDKGlobalSecondaryIndexes keeps an empty list apart from a missing one: CreateTable rejects
// the first.
func FromSDKGlobalSecondaryIndexes(input []ddbtypes.GlobalSecondaryIndex) []*types.GlobalSecondaryIndex {
	if input == nil {
		return nil
	}

	out := make([]*types.GlobalSecondaryIndex, len(input))
	for i, g := range input {
		out[i] = &types.GlobalSecondaryIndex{
			IndexName:             g.IndexName,
			KeySchema:             FromSDKKeySchema(g.KeySchema),
			Projection:            fromSDKProjection(g.Projection),
			ProvisionedThroughput: FromSDKProvisionedThroughput(g.ProvisionedThroughput),
		}
	}

	return out
}

// FromSDKLocalSecondaryIndexes keeps an empty list apart from a missing one, as the global ones.
func FromSDKLocalSecondaryIndexes(input []ddbtypes.LocalSecondaryIndex) []*types.LocalSecondaryIndex {
	if input == nil {
		return nil
	}

	out := make([]*types.LocalSecondaryIndex, len(input))
	for i, l := range input {
		out[i] = &types.LocalSecondaryIndex{
			IndexName:  l.IndexName,
			KeySchema:  FromSDKKeySchema(l.KeySchema),
			Projection: fromSDKProjection(l.Projection),
		}
	}

	return out
}

// FromSDKGlobalSecondaryIndexUpdates maps the updates of an UpdateTable. An empty list is nil.
func FromSDKGlobalSecondaryIndexUpdates(input []ddbtypes.GlobalSecondaryIndexUpdate) []*types.GlobalSecondaryIndexUpdate {
	if len(input) == 0 {
		return nil
	}

	out := make([]*types.GlobalSecondaryIndexUpdate, len(input))
	for i, u := range input {
		out[i] = &types.GlobalSecondaryIndexUpdate{
			Create: fromSDKCreateGSI(u.Create),
			Delete: fromSDKDeleteGSI(u.Delete),
			Update: fromSDKUpdateGSI(u.Update),
		}
	}

	return out
}

// fromSDKCreateGSI maps the Create action of a global secondary index update.
func fromSDKCreateGSI(input *ddbtypes.CreateGlobalSecondaryIndexAction) *types.CreateGlobalSecondaryIndexAction {
	if input == nil {
		return nil
	}

	return &types.CreateGlobalSecondaryIndexAction{
		IndexName:             input.IndexName,
		KeySchema:             FromSDKKeySchema(input.KeySchema),
		Projection:            fromSDKProjection(input.Projection),
		ProvisionedThroughput: FromSDKProvisionedThroughput(input.ProvisionedThroughput),
	}
}

// fromSDKDeleteGSI maps the Delete action of a global secondary index update.
func fromSDKDeleteGSI(input *ddbtypes.DeleteGlobalSecondaryIndexAction) *types.DeleteGlobalSecondaryIndexAction {
	if input == nil {
		return nil
	}

	return &types.DeleteGlobalSecondaryIndexAction{
		IndexName: input.IndexName,
	}
}

// fromSDKUpdateGSI maps the Update action of a global secondary index update.
func fromSDKUpdateGSI(input *ddbtypes.UpdateGlobalSecondaryIndexAction) *types.UpdateGlobalSecondaryIndexAction {
	if input == nil {
		return nil
	}

	return &types.UpdateGlobalSecondaryIndexAction{
		IndexName:             input.IndexName,
		ProvisionedThroughput: FromSDKProvisionedThroughput(input.ProvisionedThroughput),
	}
}

func nonEmpty(s string) *string {
	if s == "" {
		return nil
	}

	return aws.String(s)
}

// fromSDKStringSlice keeps every entry, an empty one too: DynamoDB rejects an empty name an index
// projects (#369), which a nil entry would turn into another error. Raw JSON "NonKeyAttributes":
// [null] decodes to "" in the SDK's []string; server's raw shape of the request turns it back into
// a nil entry (applyProjection, #417). An empty list is nil.
func fromSDKStringSlice(in []string) []*string {
	if len(in) == 0 {
		return nil
	}

	out := make([]*string, len(in))

	for i, v := range in {
		out[i] = aws.String(v)
	}

	return out
}

// types -> SDK element types

// ToSDKTableDescription maps a table's description for a response. The result shares the storage
// of the key attribute names with td, which is safe because core builds a fresh description for
// every call (see describe in core/key_schema.go).
func ToSDKTableDescription(td *types.TableDescription) *ddbtypes.TableDescription {
	if td == nil {
		return nil
	}

	return &ddbtypes.TableDescription{
		TableName:                 aws.String(td.TableName),
		TableStatus:               ddbtypes.TableStatus(td.TableStatus),
		AttributeDefinitions:      toSDKAttributeDefinitions(td.AttributeDefinitions),
		BillingModeSummary:        toSDKBillingModeSummary(td.BillingModeSummary),
		ProvisionedThroughput:     toSDKTableThroughput(td.ProvisionedThroughput),
		DeletionProtectionEnabled: td.DeletionProtectionEnabled,
		OnDemandThroughput:        toSDKOnDemandThroughput(td.OnDemandThroughput),
		ItemCount:                 aws.Int64(td.ItemCount),
		KeySchema:                 toSDKKeySchema(td.KeySchema),
		GlobalSecondaryIndexes:    toSDKGSIs(td.GlobalSecondaryIndexes),
		LocalSecondaryIndexes:     toSDKLSIs(td.LocalSecondaryIndexes),
	}
}

// toSDKAttributeDefinitions maps attribute definitions. An empty list is nil.
func toSDKAttributeDefinitions(in []types.AttributeDefinition) []ddbtypes.AttributeDefinition {
	if len(in) == 0 {
		return nil
	}

	out := make([]ddbtypes.AttributeDefinition, len(in))
	for i, a := range in {
		out[i] = ddbtypes.AttributeDefinition{
			AttributeName: a.AttributeName,
			AttributeType: ddbtypes.ScalarAttributeType(aws.ToString(a.AttributeType)),
		}
	}

	return out
}

// toSDKBillingModeSummary maps a billing mode summary.
func toSDKBillingModeSummary(in *types.BillingModeSummary) *ddbtypes.BillingModeSummary {
	if in == nil {
		return nil
	}

	return &ddbtypes.BillingModeSummary{BillingMode: ddbtypes.BillingMode(in.BillingMode)}
}

// toSDKTableThroughput maps the table-level capacity, which DynamoDB reports with the
// number of decreases made today (always 0: minidyn does not count capacity decreases).
func toSDKTableThroughput(in *types.ProvisionedThroughput) *ddbtypes.ProvisionedThroughputDescription {
	out := toSDKProvisionedThroughput(in)
	if out != nil {
		out.NumberOfDecreasesToday = aws.Int64(0)
	}

	return out
}

// toSDKProvisionedThroughput maps provisioned throughput, as an index reports it.
func toSDKProvisionedThroughput(in *types.ProvisionedThroughput) *ddbtypes.ProvisionedThroughputDescription {
	if in == nil {
		return nil
	}

	return &ddbtypes.ProvisionedThroughputDescription{
		ReadCapacityUnits:  aws.Int64(in.ReadCapacityUnits),
		WriteCapacityUnits: aws.Int64(in.WriteCapacityUnits),
	}
}

// toSDKOnDemandThroughput maps on-demand throughput.
func toSDKOnDemandThroughput(in *types.OnDemandThroughput) *ddbtypes.OnDemandThroughput {
	if in == nil {
		return nil
	}

	return &ddbtypes.OnDemandThroughput{
		MaxReadRequestUnits:  in.MaxReadRequestUnits,
		MaxWriteRequestUnits: in.MaxWriteRequestUnits,
	}
}

// toSDKProjection maps a projection.
func toSDKProjection(in *types.Projection) *ddbtypes.Projection {
	if in == nil {
		return nil
	}

	return &ddbtypes.Projection{
		NonKeyAttributes: toSDKStringSlice(in.NonKeyAttributes),
		ProjectionType:   ddbtypes.ProjectionType(aws.ToString(in.ProjectionType)),
	}
}

func toSDKKeySchema(in []types.KeySchemaElement) []ddbtypes.KeySchemaElement {
	if len(in) == 0 {
		return nil
	}

	out := make([]ddbtypes.KeySchemaElement, len(in))
	for i := range in {
		out[i] = ddbtypes.KeySchemaElement{
			AttributeName: &in[i].AttributeName,
			KeyType:       ddbtypes.KeyType(in[i].KeyType),
		}
	}

	return out
}

func toSDKGSIs(in []types.GlobalSecondaryIndexDescription) []ddbtypes.GlobalSecondaryIndexDescription {
	if len(in) == 0 {
		return nil
	}

	out := make([]ddbtypes.GlobalSecondaryIndexDescription, len(in))

	for i := range in {
		g := &in[i]
		out[i] = ddbtypes.GlobalSecondaryIndexDescription{
			IndexName:             g.IndexName,
			ItemCount:             aws.Int64(g.ItemCount),
			KeySchema:             toSDKKeySchema(g.KeySchema),
			IndexStatus:           ddbtypes.IndexStatus(aws.ToString(g.IndexStatus)),
			Backfilling:           g.Backfilling,
			OnDemandThroughput:    toSDKOnDemandThroughput(g.OnDemandThroughput),
			ProvisionedThroughput: toSDKProvisionedThroughput(g.ProvisionedThroughput),
			Projection:            toSDKProjection(g.Projection),
		}
	}

	return out
}

func toSDKLSIs(in []types.LocalSecondaryIndexDescription) []ddbtypes.LocalSecondaryIndexDescription {
	if len(in) == 0 {
		return nil
	}

	out := make([]ddbtypes.LocalSecondaryIndexDescription, len(in))

	for i := range in {
		l := &in[i]
		out[i] = ddbtypes.LocalSecondaryIndexDescription{
			IndexName:  l.IndexName,
			ItemCount:  aws.Int64(l.ItemCount),
			KeySchema:  toSDKKeySchema(l.KeySchema),
			Projection: toSDKProjection(l.Projection),
		}
	}

	return out
}
