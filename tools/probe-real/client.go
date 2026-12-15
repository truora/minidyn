package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/truora/minidyn/server"
)

// client signs and sends raw DynamoDB JSON requests, so a probe can send what the SDK
// cannot: null entries, invalid enum values, a chosen key order, odd X-Amz-Target values.
type client struct {
	creds    aws.CredentialsProvider
	region   string
	endpoint string
	signer   *v4.Signer
	http     *http.Client
}

// The engines a probe can run against.
const (
	engineReal    = "real"
	engineMinidyn = "minidyn"
	engineLocal   = "local"
)

// newEngineClient returns a client for engine: real DynamoDB through profile and region,
// an in-process minidyn server, or DynamoDB Local at endpoint. The same raw requests then
// run against each, so their records can be compared request by request.
func newEngineClient(ctx context.Context, engine, profile, region, endpoint string) (*client, func(), error) {
	switch engine {
	case engineReal:
		cl, err := newClient(ctx, profile, region)

		return cl, func() {}, err
	case engineMinidyn:
		srv := server.NewServer()
		srv.SetIndexActivationDelay(5 * time.Millisecond)
		ts := httptest.NewServer(srv)

		return newFakeClient(ts.URL+"/", region), ts.Close, nil
	case engineLocal:
		if endpoint == "" {
			endpoint = "http://localhost:8000/"
		}

		return newFakeClient(endpoint, region), func() {}, nil
	default:
		return nil, nil, fmt.Errorf("unknown engine %q (real, minidyn or local)", engine)
	}
}

// newFakeClient signs with dummy credentials, which minidyn and DynamoDB Local accept.
func newFakeClient(endpoint, region string) *client {
	return &client{
		creds:    credentials.NewStaticCredentialsProvider("probe", "probe", ""),
		region:   region,
		endpoint: endpoint,
		signer:   v4.NewSigner(),
		http:     &http.Client{Timeout: 2 * time.Minute},
	}
}

func newClient(ctx context.Context, profile, region string) (*client, error) {
	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithSharedConfigProfile(profile),
		config.WithRegion(region),
	)
	if err != nil {
		return nil, err
	}

	return &client{
		creds:    cfg.Credentials,
		region:   region,
		endpoint: fmt.Sprintf("https://dynamodb.%s.amazonaws.com/", region),
		signer:   v4.NewSigner(),
		http:     &http.Client{Timeout: 2 * time.Minute},
	}, nil
}

// response is what DynamoDB answered.
type response struct {
	Status    int
	RequestID string
	Body      []byte
}

// send posts body with the given X-Amz-Target header; an empty target sends no header at
// all when omitTarget is true.
func (c *client) send(ctx context.Context, target string, omitTarget bool, body []byte) (response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return response{}, err
	}

	req.Header.Set("Content-Type", "application/x-amz-json-1.0")

	if !omitTarget {
		req.Header.Set("X-Amz-Target", target)
	}

	creds, err := c.creds.Retrieve(ctx)
	if err != nil {
		return response{}, err
	}

	sum := sha256.Sum256(body)

	err = c.signer.SignHTTP(ctx, creds, req, hex.EncodeToString(sum[:]), "dynamodb", c.region, time.Now())
	if err != nil {
		return response{}, err
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return response{}, err
	}
	defer func() { _ = resp.Body.Close() }()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return response{}, err
	}

	return response{Status: resp.StatusCode, RequestID: resp.Header.Get("x-amzn-RequestId"), Body: data}, nil
}

// encodeBody turns a probe's body into bytes: a string or []byte is sent as is (so the
// probe controls key order and can send null), anything else is marshaled.
func encodeBody(body any) ([]byte, error) {
	switch b := body.(type) {
	case nil:
		return []byte("{}"), nil
	case string:
		return []byte(b), nil
	case Raw:
		return []byte(b), nil
	case []byte:
		return b, nil
	default:
		return json.Marshal(b)
	}
}
