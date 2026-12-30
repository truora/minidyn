package server

import (
	"bytes"
	"encoding/json"
)

// A null entry of TransactItems and an empty one decode to the same value, and DynamoDB answers
// each with its own text (#472). So the body the server keeps of a transaction (keptBody) is read again
// when an entry turns out to have no operation, and only then.

// nullWriteEntries marks the null entries of a TransactWriteItems request, or returns nil.
func nullWriteEntries(items []TransactWriteItem, body *keptBody) []bool {
	for _, item := range items {
		if item.Put == nil && item.Update == nil && item.Delete == nil && item.ConditionCheck == nil {
			return nullEntries(body.data.Bytes(), len(items))
		}
	}

	return nil
}

// nullGetEntries is nullWriteEntries for a TransactGetItems request.
func nullGetEntries(items []TransactGetItem, body *keptBody) []bool {
	for _, item := range items {
		if item.Get == nil {
			return nullEntries(body.data.Bytes(), len(items))
		}
	}

	return nil
}

// nullEntries marks the null ones of the count entries of TransactItems in a request body that
// has already been decoded once.
func nullEntries(body []byte, count int) []bool {
	var raw struct{ TransactItems []*struct{} }

	if err := json.NewDecoder(bytes.NewReader(body)).Decode(&raw); err != nil || len(raw.TransactItems) != count {
		return nil
	}

	nulls := make([]bool, count)
	for i, item := range raw.TransactItems {
		nulls[i] = item == nil
	}

	return nulls
}
