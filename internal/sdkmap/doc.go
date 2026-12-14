// Package sdkmap holds the mapping code that the two front ends, server and
// aws-v2/client, share: the code that turns minidyn's own types (package types)
// into the AWS SDK for Go v2 element types and back, the SDK errors they return,
// the helpers that read a table reference out of a request, and the helpers that
// map consumed capacity (ConsumedList, Breakdown).
//
// From the SDK's dynamodb module the package imports only
// github.com/aws/aws-sdk-go-v2/service/dynamodb/types, never the client package
// service/dynamodb, so that server (and with it the wasm build) does not depend on the SDK
// client. That is why the mappers of whole requests (CreateTable, UpdateTable, which take
// *dynamodb.X) stay in aws-v2/client.
//
// Only ToSDKItemMap takes an Empty, because aws-v2/client keeps an empty map on its success paths,
// where a caller sees it; the error mappers give nil for both front ends. Where the two front ends
// differed only internally, the package uses the form server had. See
// docs/adr/2026-12-10-share-front-end-logic-in-internal-packages.md.
package sdkmap
