package sdkmap

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/truora/minidyn/types"
)

// Empty says what an empty, non-nil map of items becomes in the SDK's shape. aws-v2/client keeps
// it on its success paths, where a caller can see it; the error mappers make it nil.
type Empty int

const (
	// EmptyAsNil maps an empty map to nil, as the error mappers of this package do.
	EmptyAsNil Empty = iota
	// EmptyAsMap maps an empty, non-nil map to an empty, non-nil map, as aws-v2/client does. A nil
	// map is nil in both.
	EmptyAsMap
)

// toSDKItem maps a types.Item to an SDK attribute value. A nil item is nil.
//
//nolint:gocyclo // mapping all shapes in a single switch for readability
func toSDKItem(it *types.Item) ddbtypes.AttributeValue {
	if it == nil {
		return nil
	}

	switch {
	case it.B != nil:
		return &ddbtypes.AttributeValueMemberB{Value: CloneBinary(it.B)}
	case it.BOOL != nil:
		return &ddbtypes.AttributeValueMemberBOOL{Value: *it.BOOL}
	case len(it.BS) != 0:
		return &ddbtypes.AttributeValueMemberBS{Value: CloneBinarySet(it.BS)}
	case it.N != nil:
		return &ddbtypes.AttributeValueMemberN{Value: aws.ToString(it.N)}
	case len(it.NS) != 0:
		return &ddbtypes.AttributeValueMemberNS{Value: toSDKStringSlice(it.NS)}
	case it.S != nil:
		return &ddbtypes.AttributeValueMemberS{Value: aws.ToString(it.S)}
	case len(it.SS) != 0:
		return &ddbtypes.AttributeValueMemberSS{Value: toSDKStringSlice(it.SS)}
	case it.L != nil:
		lv := make([]ddbtypes.AttributeValue, len(it.L))
		for i, v := range it.L {
			lv[i] = toSDKItem(v)
		}

		return &ddbtypes.AttributeValueMemberL{Value: lv}
	case it.M != nil:
		mv := make(map[string]ddbtypes.AttributeValue, len(it.M))
		for k, v := range it.M {
			mv[k] = toSDKItem(v)
		}

		return &ddbtypes.AttributeValueMemberM{Value: mv}
	default:
		return &ddbtypes.AttributeValueMemberNULL{Value: true}
	}
}

// ToSDKItemMap maps a map of items to SDK attribute values. A nil map is nil; an empty one is nil
// or empty as empty says.
func ToSDKItemMap(m map[string]*types.Item, empty Empty) map[string]ddbtypes.AttributeValue {
	if len(m) == 0 {
		if m != nil && empty == EmptyAsMap {
			return map[string]ddbtypes.AttributeValue{}
		}

		return nil
	}

	out := make(map[string]ddbtypes.AttributeValue, len(m))
	for k, v := range m {
		out[k] = toSDKItem(v)
	}

	return out
}

// toSDKStringSlice maps a list of string pointers to strings: a nil entry is "". An empty list is
// nil.
func toSDKStringSlice(in []*string) []string {
	if len(in) == 0 {
		return nil
	}

	out := make([]string, len(in))
	for i, v := range in {
		out[i] = aws.ToString(v)
	}

	return out
}
