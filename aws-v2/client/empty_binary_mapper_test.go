package client

import (
	"testing"

	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

func TestMapEmptyBinaryBothWays(t *testing.T) {
	dynamo := &dynamodbtypes.AttributeValueMemberB{Value: []byte{}}
	typed := &types.Item{B: []byte{}}

	require.Equal(t, typed, mapDynamoToTypesItem(dynamo))
	require.Equal(t, dynamo, sdkmap.ToSDKItem(typed))
}
