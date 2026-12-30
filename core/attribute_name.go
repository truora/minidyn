package core

import (
	"strconv"

	"github.com/truora/minidyn/interpreter/language"
	"github.com/truora/minidyn/types"
)

// DynamoDB limits the length of an attribute name (#344): the developer guide's "Service, account,
// and table quotas" give at least 1 character and at most 64 KB, and the names of the attributes of
// a key or an index, and of those an index projects, at most 255 bytes. The texts and the 65536
// bound are DynamoDB Local's: a name of 65535 bytes is stored and one of 65536 is rejected.
//
// Local cannot be probed with an attribute name of an item over 50000 bytes: its JSON parser stops
// there with a 500 (Jackson's maximum field name length), so the rule for those follows the
// documentation (D1). See "Intentional divergences" in e2e/README.md.
const (
	attributeNameLimit = 65536
	keyNameLimit       = 255

	msgEmptyName    = "Empty attribute name"
	msgNameTooLarge = "Attribute name is too large, must be less than 65536 bytes"

	msgExpressionNameInvalid  = "ExpressionAttributeNames contains invalid value: "
	msgExpressionValueInvalid = "ExpressionAttributeValues contains invalid value: "
)

func emptyName(name string) bool { return name == "" }

func largeName(name string) bool { return len(name) >= attributeNameLimit }

// ValidateExpressionNames rejects an ExpressionAttributeNames entry whose value is empty or has
// 65536 bytes or more, whether or not an expression uses it. Local reports every empty value before
// any one that is too long, and not by a stable order among several of a kind: minidyn reports the
// lowest key of the kind.
func ValidateExpressionNames(names map[string]string) error {
	if len(names) == 0 {
		return nil
	}

	for _, bad := range [...]struct {
		is   func(string) bool
		text string
	}{{emptyName, msgEmptyName}, {largeName, msgNameTooLarge}} {
		key, found := "", false

		for k, v := range names {
			if bad.is(v) && (!found || k < key) {
				key, found = k, true
			}
		}

		if found {
			size := strconv.Itoa(len(names[key]))
			err := validationError(msgExpressionNameInvalid+bad.text+" for key "+key, "bytes", size)

			if bad.text != msgNameTooLarge {
				return err
			}

			// A standalone UpdateItem answers the text without the wrapper (#472).
			return &standaloneError{typesError: err, update: detectedPrefix + types.WithDetail(bad.text+" for key "+key, "bytes", size)}
		}
	}

	return nil
}

// hasName reports whether m holds an attribute name for which bad is true, at any depth: the keys
// of m and the keys of the maps inside its values, lists included.
func hasName(m map[string]*types.Item, bad func(string) bool) bool {
	for name, v := range m {
		if bad(name) || valueHasName(v, bad) {
			return true
		}
	}

	return false
}

func valueHasName(v *types.Item, bad func(string) bool) bool {
	if v == nil {
		return false
	}

	if v.M != nil && hasName(v.M, bad) {
		return true
	}

	for _, element := range v.L {
		if valueHasName(element, bad) {
			return true
		}
	}

	return false
}

// validateUpdatedNameLengths rejects an attribute name of 65536 bytes or more in a path an update
// stores (#344): the SET and ADD targets. A REMOVE or DELETE target stores no name, so it is not
// checked. A literal name over 4096 bytes is stopped earlier by the size limit of the expression
// (#140), so this is a guard. The names of the values it set were checked with the placeholders and the aliases
// with ExpressionAttributeNames, so only the names spelled in the expression remain; checking the
// stored paths avoids walking the whole item on every update.
func validateUpdatedNameLengths(paths [][]language.PathElement) error {
	for _, path := range paths {
		for _, element := range path {
			if element.Kind == language.PathKindMapKey && largeName(element.Key) {
				return validationError(msgNameTooLarge, "limit", strconv.Itoa(attributeNameLimit-1))
			}
		}
	}

	return nil
}

// validateItemNames rejects an empty attribute name in an item, a key or a start key: Local reads
// it while it parses the request, ahead of the keys. Against an invalid number or the size of the
// same item Local's order is not stable (they are found as the attributes are read, in the order of
// the request, #341); minidyn reports the name.
func validateItemNames(m map[string]*types.Item) error {
	if hasName(m, emptyName) {
		return validationError(msgEmptyName)
	}

	return nil
}

// validateItemNameLengths rejects an attribute name of an item of 65536 bytes or more. It follows
// the size of the item, so an item that is over 400 KB because of its names is reported as that.
func validateItemNameLengths(m map[string]*types.Item) error {
	if !hasName(m, largeName) {
		return nil
	}

	err := validationError(msgNameTooLarge, "limit", strconv.Itoa(attributeNameLimit-1))

	return &standaloneError{typesError: err, put: detectedPrefix + err.Message()}
}

// validateValueNames rejects an empty or too long attribute name inside the value bound to an
// expression placeholder; the placeholder itself is not an attribute name. Several placeholders:
// the lowest one.
func validateValueNames(m map[string]*types.Item) error {
	for _, bad := range [...]struct {
		is   func(string) bool
		text string
	}{{emptyName, msgEmptyName}, {largeName, msgNameTooLarge}} {
		key, found := "", false

		for k, v := range m {
			if (!found || k < key) && valueHasName(v, bad.is) {
				key, found = k, true
			}
		}

		if found {
			return validationError(msgExpressionValueInvalid + bad.text + " for key " + key)
		}
	}

	return nil
}
