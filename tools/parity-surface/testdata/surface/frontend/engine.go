// Package frontend is a fixture for the tests of parity-surface: it sets one field of an SDK type,
// as internal/frontend does for the engine's errors and descriptions for server.
package frontend

import ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

// Description sets TableDescription.TableStatus and nothing else.
func Description() *ddbtypes.TableDescription {
	return &ddbtypes.TableDescription{TableStatus: ddbtypes.TableStatusActive}
}
