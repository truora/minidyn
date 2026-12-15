package sdkmap

import (
	"maps"
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/truora/minidyn/core"
)

// WithTableARN returns input with the name of the table an ARN stands for in place of the ARN: a
// table is named by its ARN wherever DynamoDB takes a table name (#348). Everything after it, the
// failures armed for the table, the lookup, the capacity and the names in the answer, goes by the
// name of the table, as DynamoDB Local answers. What is not the ARN of a table is left as it is, for
// the check of the name to report. input is not changed: a request that names its table by ARN is
// copied. input must not be nil, which every caller guarantees: both front ends pass it through
// OrEmpty first.
func WithTableARN[T any](input *T, table func(*T) **string) *T {
	name := aws.ToString(*table(input))

	resolved := core.TableNameOf(name)
	if resolved == name {
		return input
	}

	out := *input
	*table(&out) = &resolved

	return &out
}

// ListLengths is the length of the list of each entry of a batch.
func ListLengths[V any](requestItems map[string][]V) map[string]int {
	lengths := make(map[string]int, len(requestItems))
	for ref, list := range requestItems {
		lengths[ref] = len(list)
	}

	return lengths
}

// NamesATableARN reports whether a key of a batch is the ARN of a table.
func NamesATableARN[V any](requestItems map[string]V) bool {
	for ref := range requestItems {
		if core.TableNameOf(ref) != ref {
			return true
		}
	}

	return false
}

// TableNames lists the references of a batch, as the request wrote them, sorted.
func TableNames[V any](requestItems map[string]V) []string {
	return slices.Sorted(maps.Keys(requestItems))
}

// BatchGetKey is the i-th key of the entries of a batch read that name table, by its name or by its
// ARN, when the keys of the entries are counted one after the other by the order of their
// references, as a table named twice is read. arn says the batch names a table by its ARN
// (NamesATableARN); without one, the entry of the table is the only one.
func BatchGetKey[V, K any](requestItems map[string]V, arn bool, table string, i int, keys func(V) []K) K {
	if !arn {
		return keys(requestItems[table])[i]
	}

	for _, ref := range TableNames(requestItems) {
		if core.TableNameOf(ref) != table {
			continue
		}

		list := keys(requestItems[ref])
		if i < len(list) {
			return list[i]
		}

		i -= len(list)
	}

	var none K

	return none
}

// OrEmpty returns the empty request for a nil one, as every operation of the client of the SDK
// does, so that both front ends answer a nil request as the empty one.
func OrEmpty[T any](input *T) *T {
	if input == nil {
		return new(T)
	}

	return input
}
