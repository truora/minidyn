// Package sdkmap is a fixture for the tests of parity-surface: it sets one field of an SDK type,
// as internal/sdkmap sets the fields of a table description for server.
package sdkmap

import ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

// Description sets TableDescription.KeySchema and nothing else.
func Description() *ddbtypes.TableDescription {
	return &ddbtypes.TableDescription{KeySchema: []ddbtypes.KeySchemaElement{}}
}
