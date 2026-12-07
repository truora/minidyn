package client

import "github.com/truora/minidyn/core"

// The texts of the expression attribute checks live in the core (D2, D10); the tests of the front
// end refer to them by these names.
const (
	unusedExpressionAttributeNamesMsg              = core.MsgUnusedNames
	unusedExpressionAttributeValuesMsg             = core.MsgUnusedValues
	expressionAttributeNamesOnlyWithExpressionsMsg = core.MsgNamesOnlyWithExpressions
	invalidExpressionAttributeName                 = core.MsgInvalidNameKey
	invalidExpressionAttributeValue                = core.MsgInvalidValueKey
)
