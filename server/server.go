package server

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"math/rand/v2"
	"net/http"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"

	"github.com/truora/minidyn/types"
)

// Server implements http.Handler for DynamoDB JSON API subset.
type Server struct {
	client *Client
}

// NewServer creates an HTTP handler exposing the DynamoDB-compatible API.
func NewServer() *Server {
	return &Server{client: NewClient()}
}

// targetPrefix is the service prefix of every X-Amz-Target DynamoDB accepts: the service name and
// the API version.
const targetPrefix = "DynamoDB_20120810"

// unknownOperationError is DynamoDB's answer to an operation it does not know, and so to a target
// that is not a known DynamoDB_20120810.<Operation> (#400, #408). prefix is the part of the target
// before its last dot, if any.
//
// A wrong service prefix or version gets the same answer, following the AWS Common Errors page, which
// names UnknownOperationException for an action that is not recognized or not supported by the API
// version. DynamoDB Local answers 400 InvalidAction instead (the AWS Query protocol's error, not the
// JSON protocol's) and a 500 InternalFailure for a target with no dot; those are recorded as Local
// divergences. ScyllaDB Alternator's test_unknown_operation, run against AWS, expects the 400
// UnknownOperationException. Real DynamoDB probably serves the 2011 API for DynamoDB_20111205, which
// minidyn does not emulate; checking it against real DynamoDB is tracked in #224. Any other
// DynamoDB_ prefix (for example an old version) gets a reason detail (D4), since the text was not
// written for it.
func unknownOperationError(prefix string) error {
	// Real DynamoDB sends no message (#472).
	msg := ""

	if prefix != targetPrefix && strings.HasPrefix(prefix, "DynamoDB_") {
		msg = types.WithDetail(msg, "reason", "minidyn serves only "+targetPrefix)
	}

	return &smithy.GenericAPIError{Code: "UnknownOperationException", Message: msg}
}

const hexDigits = "0123456789abcdef"

// newRequestID returns a random version 4 UUID, the shape of the x-amzn-RequestId DynamoDB sends. It
// allocates only the string.
func newRequestID() string {
	hi, lo := rand.Uint64(), rand.Uint64() //nolint:gosec // an id must be unique, not unguessable
	hi = hi&^(0xf<<12) | 4<<12             // version 4
	lo = lo&^(3<<62) | 2<<62               // variant 10

	var b [36]byte

	for i, j := 0, 0; i < 36; i++ {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			b[i] = '-'
			continue
		}

		var v uint64
		if j < 16 {
			v = hi >> (60 - 4*uint(j))
		} else {
			v = lo >> (60 - 4*uint(j-16))
		}

		b[i] = hexDigits[v&0xf]
		j++
	}

	return string(b[:])
}

// ServeHTTP dispatches DynamoDB JSON API requests based on X-Amz-Target.
//
//gocyclo:ignore
//gocognit:ignore
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Assigned, not Set, so the name keeps Local's spelling (Set would canonicalize it).
	w.Header()["x-amzn-RequestId"] = []string{newRequestID()}

	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	defer func() {
		err := r.Body.Close()
		if err != nil {
			log.Printf("error closing body: %v", err)
		}
	}()

	op := ""

	target := r.Header.Get("X-Amz-Target")
	prefix := ""
	// DynamoDB keys on the whole target: another service or version, or no operation, is an
	// unknown operation (#400, #408).
	if i := strings.LastIndexByte(target, '.'); i >= 0 {
		prefix, op = target[:i], target[i+1:]
		if prefix != targetPrefix {
			writeError(w, unknownOperationError(prefix))
			return
		}
	}

	body := keepBody(r.Body, r.ContentLength)
	defer body.release()

	decoder := json.NewDecoder(body)
	encoder := json.NewEncoder(w)
	encoder.SetEscapeHTML(false)

	var (
		resp any
		err  error
	)

	switch op {
	case "CreateTable":
		var input CreateTableInput
		if err = decoder.Decode(&input); err == nil {
			resp, err = s.client.CreateTable(context.Background(), &input)
		}
	case "UpdateTable":
		var input UpdateTableInput
		if err = decoder.Decode(&input); err == nil {
			resp, err = s.client.UpdateTable(context.Background(), &input)
		}
	case "DeleteTable":
		var input DeleteTableInput
		if err = decoder.Decode(&input); err == nil {
			resp, err = s.client.DeleteTable(context.Background(), &input)
		}
	case "DescribeTable":
		var input DescribeTableInput
		if err = decoder.Decode(&input); err == nil {
			resp, err = s.client.DescribeTable(context.Background(), &input)
		}
	case "ListTables":
		var input wireListTables
		if err = decoder.Decode(&input); err == nil {
			resp, err = s.client.ListTables(context.Background(), input.request())
		}
	case "PutItem":
		var input PutItemInput
		if err = body.decode(decoder, &input); err == nil {
			resp, err = s.client.PutItem(context.Background(), &input)
		}
	case "DeleteItem":
		var input DeleteItemInput
		if err = body.decode(decoder, &input); err == nil {
			resp, err = s.client.DeleteItem(context.Background(), &input)
		}
	case "UpdateItem":
		var input UpdateItemInput
		if err = body.decode(decoder, &input); err == nil {
			resp, err = s.client.UpdateItem(context.Background(), &input)
		}
	case "GetItem":
		var input GetItemInput
		if err = body.decode(decoder, &input); err == nil {
			resp, err = s.client.GetItem(context.Background(), &input)
		}
	case "Query":
		var input wireQuery
		if err = body.decode(decoder, &input); err == nil {
			resp, err = s.client.Query(context.Background(), input.request())
		}
	case "Scan":
		var input wireScan
		if err = body.decode(decoder, &input); err == nil {
			resp, err = s.client.Scan(context.Background(), input.request())
		}
	case "BatchWriteItem":
		var input BatchWriteItemInput
		if err = body.decode(decoder, &input); err == nil {
			resp, err = s.client.BatchWriteItem(context.Background(), &input)
		}
	case "BatchGetItem":
		var input BatchGetItemInput
		if err = body.decode(decoder, &input); err == nil {
			resp, err = s.client.BatchGetItem(context.Background(), &input)
		}
	case "TransactWriteItems":
		var input TransactWriteItemsInput
		if err = body.decode(decoder, &input); err == nil {
			input.nullEntries = nullWriteEntries(input.TransactItems, body)
			resp, err = s.client.TransactWriteItems(context.Background(), &input)
		}
	case "TransactGetItems":
		var input TransactGetItemsInput
		if err = body.decode(decoder, &input); err == nil {
			input.nullEntries = nullGetEntries(input.TransactItems, body)
			resp, err = s.client.TransactGetItems(context.Background(), &input)
		}
	default:
		writeError(w, unknownOperationError(prefix))
		return
	}

	if err != nil {
		writeError(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/x-amz-json-1.0")

	if err := encoder.Encode(resp); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func writeError(w http.ResponseWriter, err error) {
	if tce, ok := errors.AsType[*ddbtypes.TransactionCanceledException](err); ok {
		type cancellationReasonWire struct {
			Code    string                     `json:"Code"`
			Message string                     `json:"Message,omitempty"`
			Item    map[string]*AttributeValue `json:"Item,omitempty"`
		}

		type tceBody struct {
			Type                string                   `json:"__type"`
			Message             string                   `json:"message"`
			CancellationReasons []cancellationReasonWire `json:"CancellationReasons,omitempty"`
		}

		// A cancellation with no reasons (a TransactGetItems key of the wrong type, #367) leaves
		// the field out, as DynamoDB does.
		var wireReasons []cancellationReasonWire

		if len(tce.CancellationReasons) > 0 {
			wireReasons = make([]cancellationReasonWire, len(tce.CancellationReasons))
		}

		for i, r := range tce.CancellationReasons {
			wireReasons[i] = cancellationReasonWire{
				Code:    aws.ToString(r.Code),
				Message: aws.ToString(r.Message),
			}

			if len(r.Item) > 0 {
				wireReasons[i].Item = mapDDBAttributeMapToWire(r.Item)
			}
		}

		body := tceBody{
			Type:                "TransactionCanceledException",
			Message:             aws.ToString(tce.Message),
			CancellationReasons: wireReasons,
		}

		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(body)

		return
	}

	if ccf, ok := errors.AsType[*ddbtypes.ConditionalCheckFailedException](err); ok {
		type ccfBody struct {
			Type    string                     `json:"__type"`
			Message string                     `json:"message"`
			Item    map[string]*AttributeValue `json:"Item,omitempty"`
		}

		body := ccfBody{
			Type:    "ConditionalCheckFailedException",
			Message: aws.ToString(ccf.Message),
		}

		if len(ccf.Item) > 0 {
			body.Item = mapDDBAttributeMapToWire(ccf.Item)
		}

		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(body)

		return
	}

	type errorBody struct {
		Type    string `json:"__type"`
		Message string `json:"message"`
	}

	code := http.StatusBadRequest
	msg := err.Error()
	typ := "InternalFailure"

	if apiErr, ok := err.(interface {
		ErrorCode() string
		ErrorMessage() string
	}); ok {
		typ = apiErr.ErrorCode()
		msg = apiErr.ErrorMessage()
	}

	if typ == "InternalServerError" {
		code = http.StatusInternalServerError
	}

	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(errorBody{Type: typ, Message: msg})
}
