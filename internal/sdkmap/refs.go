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
// copied. input must not be nil, which every caller guarantees: aws-v2/client passes it through
// orEmpty, and server passes the request it decoded.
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

// BatchTableNames lists the table of each entry of a batch, by name, once each.
func BatchTableNames[V any](requestItems map[string]V) []string {
	names := make([]string, 0, len(requestItems))
	for ref := range requestItems {
		names = append(names, core.TableNameOf(ref))
	}

	slices.Sort(names)

	return slices.Compact(names)
}
