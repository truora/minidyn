package server

import (
	"encoding/json"
	"testing"

	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

func TestEmptyBinaryKeepsItsTypeOnTheWire(t *testing.T) {
	t.Parallel()

	require.Equal(t, &ddbtypes.AttributeValueMemberB{Value: []byte{}},
		sdkmap.ToSDKItemMap(map[string]*types.Item{"b": {B: []byte{}}}, sdkmap.EmptyAsNil)["b"])

	raw, err := json.Marshal(mapTypesToAttributeValue(&types.Item{B: []byte{}}))
	require.NoError(t, err)
	require.JSONEq(t, `{"B":""}`, string(raw))

	var av AttributeValue

	require.NoError(t, json.Unmarshal([]byte(`{"B":""}`), &av))
	require.Equal(t, &types.Item{B: []byte{}}, mapAttributeValueToTypes(&av))
}
