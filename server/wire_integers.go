package server

import (
	"math"
	"strconv"

	"github.com/aws/smithy-go"
	"github.com/truora/minidyn/types"
)

// wireInteger is an integer parameter as real DynamoDB reads it from JSON (#466, record
// R4IntegerValues): a number loses its fraction and is held to 32 bits, and any other value is a
// SerializationException, which comes ahead of every check of the request because decoding does.
type wireInteger int32

// The requests with an integer parameter, for the server to decode: their wireInteger fields hide
// the *int32 ones of the request. request puts them back.
type (
	wireQuery struct {
		QueryInput

		Limit *wireInteger
	}

	wireScan struct {
		ScanInput

		Limit         *wireInteger
		Segment       *wireInteger
		TotalSegments *wireInteger
	}

	wireListTables struct {
		ListTablesInput

		Limit *wireInteger
	}
)

func (w *wireQuery) request() *QueryInput {
	w.QueryInput.Limit = (*int32)(w.Limit)

	return &w.QueryInput
}

func (w *wireScan) request() *ScanInput {
	w.ScanInput.Limit = (*int32)(w.Limit)
	w.ScanInput.Segment = (*int32)(w.Segment)
	w.ScanInput.TotalSegments = (*int32)(w.TotalSegments)

	return &w.ScanInput
}

func (w *wireListTables) request() *ListTablesInput {
	w.ListTablesInput.Limit = (*int32)(w.Limit)

	return &w.ListTablesInput
}

// UnmarshalJSON reads any JSON value but null, which leaves the parameter out.
func (i *wireInteger) UnmarshalJSON(data []byte) error {
	switch data[0] {
	case '"':
		return serializationError("STRING_VALUE cannot be converted to Integer", data)
	case 't':
		return serializationError("TRUE_VALUE cannot be converted to Integer", data)
	case 'f':
		return serializationError("FALSE_VALUE cannot be converted to Integer", data)
	case '{':
		return serializationError("Start of structure or map found where not expected", data)
	case '[':
		// Real DynamoDB's message is empty.
		return serializationError("", data)
	}

	// A number out of range is an infinity of its sign, with an error that says so.
	n, _ := strconv.ParseFloat(string(data), 64)
	*i = wireInteger(max(math.MinInt32, min(math.MaxInt32, n)))

	return nil
}

func serializationError(msg string, value []byte) error {
	const longest = 40

	text := string(value)
	if len(text) > longest {
		text = text[:longest] + "..."
	}

	return &smithy.GenericAPIError{Code: "SerializationException", Message: types.WithDetail(msg, "value", text)}
}
