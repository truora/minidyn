package server

import (
	"github.com/truora/minidyn/core"
)

// validateEmptyMaps is core.ValidateEmptyAttributeMaps: a names or values map sent as {} next to
// an expression, whatever its text (#336). The request's *string fields tell "" from absent here;
// core's inputs hold the text only. values is nil for an operation without them.
func validateEmptyMaps(names map[string]string, values map[string]*AttributeValue, exprs ...*string) error {
	return mapKnownError(core.ValidateEmptyAttributeMaps(core.EmptyMap(names), core.EmptyMap(values), core.AnySent(exprs...)))
}
