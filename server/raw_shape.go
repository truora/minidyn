package server

import (
	"encoding/json"

	"github.com/truora/minidyn/types"
)

// The SDK types the requests are decoded into lose what only raw JSON can say (#417): a KeyType
// left out and one sent as "" are both "", and a null NonKeyAttributes entry reads as "". DynamoDB
// Local answers each differently, so CreateTable and UpdateTable decode their JSON a second time
// into the shapes below, which keep the difference as pointers, and the server hands it to core:
// key schema elements get their Empty flags and a null projected name stays a nil entry.
//
// The second decode only happens for these two requests, once per call; requests built in Go
// leave the shape nil and read as before.

type (
	// rawKey is a key schema element as sent.
	rawKey struct {
		AttributeName *string
		KeyType       *string
	}

	// rawProjection is the projection of an index as sent.
	rawProjection struct {
		NonKeyAttributes []*string
	}

	// rawIndex is what an index carries that the shape reads.
	rawIndex struct {
		KeySchema  []*rawKey
		Projection *rawProjection
	}

	// rawTableShape is the CreateTable request as sent.
	rawTableShape struct {
		KeySchema              []*rawKey
		GlobalSecondaryIndexes []rawIndex
		LocalSecondaryIndexes  []rawIndex
	}

	// rawUpdateShape is the UpdateTable request as sent.
	rawUpdateShape struct {
		GlobalSecondaryIndexUpdates []struct{ Create *rawIndex }
	}
)

// UnmarshalJSON decodes the request and keeps its raw shape.
func (in *CreateTableInput) UnmarshalJSON(data []byte) error {
	type plain CreateTableInput

	if err := json.Unmarshal(data, (*plain)(in)); err != nil {
		return err
	}

	in.raw = new(rawTableShape)

	return json.Unmarshal(data, in.raw)
}

// UnmarshalJSON decodes the request and keeps its raw shape.
func (in *UpdateTableInput) UnmarshalJSON(data []byte) error {
	type plain UpdateTableInput

	if err := json.Unmarshal(data, (*plain)(in)); err != nil {
		return err
	}

	in.raw = new(rawUpdateShape)

	return json.Unmarshal(data, in.raw)
}

// applyKeys flags the elements of a mapped key schema that were sent empty.
func applyKeys(schema []*types.KeySchemaElement, raw []*rawKey) {
	for i, element := range schema {
		if i >= len(raw) || raw[i] == nil {
			continue
		}

		element.AttributeNameEmpty = raw[i].AttributeName != nil && *raw[i].AttributeName == ""
		element.KeyTypeEmpty = raw[i].KeyType != nil && *raw[i].KeyType == ""
	}
}

// applyProjection turns the names of a mapped projection that were sent null into nil entries.
func applyProjection(projection *types.Projection, raw *rawProjection) {
	if projection == nil || raw == nil || len(raw.NonKeyAttributes) != len(projection.NonKeyAttributes) {
		return
	}

	for i, name := range raw.NonKeyAttributes {
		if name == nil {
			projection.NonKeyAttributes[i] = nil
		}
	}
}

func (r *rawIndex) apply(schema []*types.KeySchemaElement, projection *types.Projection) {
	applyKeys(schema, r.KeySchema)
	applyProjection(projection, r.Projection)
}

// apply puts the raw shape on the key schema and the indexes of a CreateTable request, mapped. A
// nil shape (a request built in Go) changes nothing.
func (r *rawTableShape) apply(
	primary []*types.KeySchemaElement, gsis []*types.GlobalSecondaryIndex, lsis []*types.LocalSecondaryIndex,
) {
	if r == nil {
		return
	}

	applyKeys(primary, r.KeySchema)

	for i, g := range gsis {
		if i < len(r.GlobalSecondaryIndexes) {
			r.GlobalSecondaryIndexes[i].apply(g.KeySchema, g.Projection)
		}
	}

	for i, l := range lsis {
		if i < len(r.LocalSecondaryIndexes) {
			r.LocalSecondaryIndexes[i].apply(l.KeySchema, l.Projection)
		}
	}
}

// apply puts the raw shape on the indexes an UpdateTable request creates, mapped.
func (r *rawUpdateShape) apply(updates []*types.GlobalSecondaryIndexUpdate) {
	if r == nil {
		return
	}

	for i, u := range updates {
		if u.Create != nil && i < len(r.GlobalSecondaryIndexUpdates) && r.GlobalSecondaryIndexUpdates[i].Create != nil {
			r.GlobalSecondaryIndexUpdates[i].Create.apply(u.Create.KeySchema, u.Create.Projection)
		}
	}
}
