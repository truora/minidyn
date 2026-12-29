package core

import (
	"iter"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// DynamoDB's texts for the request checks of a Query or Scan that need no item, probed against
// DynamoDB Local (#242).
const (
	msgSearchLimit            = "Limit must be greater than or equal to 1"
	msgNamesWithoutExpression = MsgNamesOnlyWithExpressions
	msgValuesWithoutExpr      = MsgValuesOnlyWithExpressions
	msgInvalidNameKey         = MsgInvalidNameKey + ": "
	msgInvalidValueKey        = MsgInvalidValueKey + ": "
	msgUnusedNames            = MsgUnusedNames + ": keys: "
	msgUnusedValues           = MsgUnusedValues + ": keys: "
	msgNoKeyCondition         = "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request."
)

// searchKeyCondition is the KeyConditionExpression a request has: a Scan has none, whatever a
// caller left in the field.
func (in QueryInput) searchKeyCondition() string {
	if in.Scan {
		return ""
	}

	return in.KeyConditionExpression
}

// ValidateBounds checks what DynamoDB reports ahead of an invalid ReturnConsumedCapacity (#463):
// the Limit and the ranges of the Segment and TotalSegments of a Scan. A Segment that is not under
// TotalSegments, or has none, comes after it (record R4RequestEnumOrder). Not recorded, and taken from
// those: a TotalSegments without a Segment comes after it, and one over its limit before it.
func (in QueryInput) ValidateBounds() error {
	if err := validateSearchLimit(in); err != nil || !in.Scan {
		return err
	}

	if in.TotalSegments != nil && *in.TotalSegments > maxTotalSegments {
		return segmentConstraintError("totalSegments", int64(*in.TotalSegments), maxTotalSegments)
	}

	if in.Segment == nil || in.TotalSegments == nil || (*in.TotalSegments > 0 && *in.Segment >= *in.TotalSegments) {
		return nil
	}

	_, err := in.segmentRange()

	return err
}

// validateSearchLimit rejects a Limit below 1. A Limit of 0 is the same as none for a caller that
// does not set LimitSet, which is how a request that sent Limit: 0 differs from one without it.
func validateSearchLimit(input QueryInput) error {
	if input.Limit > 0 || (input.Limit == 0 && !input.LimitSet) {
		return nil
	}

	return validationError(msgSearchLimit, "limit", strconv.FormatInt(input.Limit, 10))
}

// validateSearchPlaceholdersPresent rejects the names and the values of a request that has no
// expression to use them, names first. ExpressionAttributeNames needs one of the filter, key
// condition or projection; ExpressionAttributeValues needs the filter or the key condition (a
// projection cannot use a value). Local words the values error by the expressions the operation
// has.
func validateSearchPlaceholdersPresent(input QueryInput) error {
	keyCondition := input.searchKeyCondition()

	// An expression sent as "" is an expression here: Local reads it later, at its syntax step.
	hasFilter := input.FilterExpression != "" || input.EmptyExpressions.Has(types.FilterExpr)
	hasKeyCondition := keyCondition != "" || (!input.Scan && input.EmptyExpressions.Has(types.KeyConditionExpr))

	if len(input.Aliases) > 0 && !hasFilter && !hasKeyCondition && input.ProjectionExpression == "" && !input.EmptyExpressions.Has(types.ProjectionExpr) {
		return validationError(msgNamesWithoutExpression, "keys", strings.Join(slices.Sorted(maps.Keys(input.Aliases)), ", "))
	}

	if len(input.ExpressionAttributeValues) > 0 && !hasFilter && !hasKeyCondition {
		msg := msgValuesWithoutExpr
		if !input.Scan {
			msg = msgValuesWithoutExpr + ": FilterExpression and KeyConditionExpression are null"
		}

		return validationError(msg, "keys", strings.Join(slices.Sorted(maps.Keys(input.ExpressionAttributeValues)), ", "))
	}

	return nil
}

// validateSearchPlaceholderKeys rejects a key of ExpressionAttributeNames that is not # and a
// name, then one of ExpressionAttributeValues that is not : and a name. Local reports the lowest
// key; minidyn goes by the sorted keys (D1 level 3: Local's order is its hash order).
func validateSearchPlaceholderKeys(input QueryInput) error {
	if name, ok := lowestBadKey(maps.Keys(input.Aliases), true); ok {
		return placeholderKeyError(true, name)
	}

	if name, ok := lowestBadKey(maps.Keys(input.ExpressionAttributeValues), false); ok {
		return placeholderKeyError(false, name)
	}

	return nil
}

// placeholderKeyError is DynamoDB's error for a key of ExpressionAttributeNames (isName) or
// ExpressionAttributeValues that interpreter.PlaceholderKeyProblem rejects. The key goes in the
// detail, which the text of the empty key cannot show (#362), in the shape of every front end
// (interpreter.PlaceholderKeyDetail).
func placeholderKeyError(isName bool, key string) error {
	msg := msgInvalidValueKey
	if isName {
		msg = msgInvalidNameKey
	}

	problem := interpreter.PlaceholderKeyProblem(isName, key)

	return types.NewError("ValidationException", msg+problem+interpreter.PlaceholderKeyDetail(key), nil)
}

// lowestBadKey is the lowest of keys that interpreter.PlaceholderKeyProblem rejects. It does not
// sort the keys: a valid request, the usual one, allocates nothing.
func lowestBadKey(keys iter.Seq[string], isName bool) (string, bool) {
	lowest, found := "", false

	for name := range keys {
		if interpreter.PlaceholderKeyProblem(isName, name) != "" && (!found || name < lowest) {
			lowest, found = name, true
		}
	}

	return lowest, found
}

// validateSearchExpressions checks the expressions of a Query or Scan one at a time, each in full,
// in Local's order: the filter, then the projection (whose parse it keeps in input), then the key
// condition of a Query. See interpreter.ValidateSearchExpression.
func (t *Table) validateSearchExpressions(input *QueryInput) error {
	if err := t.validateSearchExpression(interpreter.ExpressionTypeFilter, "FilterExpression", input); err != nil {
		return err
	}

	if err := input.checkProjection(); err != nil {
		return err
	}

	if !input.Scan {
		if err := t.validateSearchExpression(interpreter.ExpressionTypeKey, "KeyConditionExpression", input); err != nil {
			return err
		}
	}

	return nil
}

// validateSearchExpression checks the filter or key condition of a search in full. An expression
// that a native matcher handles is not DynamoDB syntax, so only its placeholders are checked.
func (t *Table) validateSearchExpression(kind interpreter.ExpressionType, label string, input *QueryInput) error {
	expression, empty := input.FilterExpression, input.EmptyExpressions.Has(types.FilterExpr)
	if kind == interpreter.ExpressionTypeKey {
		expression, empty = input.KeyConditionExpression, input.EmptyExpressions.Has(types.KeyConditionExpr)
	}

	// An expression sent as "" is an error at its own step, ahead of its size and its syntax (#336).
	if empty {
		return validationException(interpreter.EmptyExpressionError(label))
	}

	check := interpreter.ValidateSearchExpression
	if t.nativeHasMatcher(expression, kind) {
		check = interpreter.ValidateSearchPlaceholders
	}

	if err := check(label, expression, input.Aliases, input.ExpressionAttributeValues); err != nil {
		msg := err.Error()

		// The walk reports a BETWEEN out of order with the attribute; a Query on an index adds
		// the index, as the key condition check did before the walk (D4).
		if kind == interpreter.ExpressionTypeKey && input.Index != PrimaryIndexName && strings.HasPrefix(msg, "Invalid "+label+": "+betweenOrderText) {
			msg += "; " + strings.TrimPrefix(types.Detail("index", input.Index), types.DetailSeparator)
		}

		return types.NewError("ValidationException", msg, nil)
	}

	return nil
}

// betweenOrderText is the start of DynamoDB's error for a BETWEEN whose lower bound is above the
// upper one.
const betweenOrderText = "The BETWEEN operator requires upper bound to be greater than or equal to lower bound"

// validateSearchUnusedPlaceholders rejects the names, then the values, that no expression of a
// valid request uses.
func validateSearchUnusedPlaceholders(input QueryInput) error {
	if len(input.Aliases) == 0 && len(input.ExpressionAttributeValues) == 0 {
		return nil
	}

	// The projection can use a name but not a value, so it comes last, outside the first two.
	exprs := [3]string{input.FilterExpression, input.searchKeyCondition(), input.ProjectionExpression}
	names, values := interpreter.UnusedPlaceholders(input.Aliases, input.ExpressionAttributeValues, exprs[:], exprs[:2])

	return unusedPlaceholdersError(names, values)
}

// validateSearchKeyConditionPresent rejects a Query without a KeyConditionExpression.
func validateSearchKeyConditionPresent(input QueryInput) error {
	if input.Scan || input.KeyConditionExpression != "" {
		return nil
	}

	return validationError(msgNoKeyCondition)
}

// validateSearchRequest runs the checks DynamoDB makes of a Query or Scan before anything that
// depends on the key schema or the start key, in Local's order (#242):
//
//   - a Query's Limit, then the index; a Scan's index, then ConsistentRead on a GSI;
//   - the legacy parameters (#156), right after those and ahead of everything below, a Scan's
//     Limit included;
//   - names and values with no expression to use them, then, for a Scan, Limit;
//   - the keys of the names and of the values, then the number values;
//   - the filter, the projection and a Query's key condition, each in full before the next;
//   - the operands of the key condition its operators do not take (#188, #367);
//   - the names, then the values, no expression uses;
//   - a Query's missing key condition, the nested key paths (#316), the shape of the key
//     condition, then ConsistentRead on a GSI.
//
// A request fails the same way on an empty table as on a full one.
func (t *Table) validateSearchRequest(input *QueryInput) error {
	if input.Scan {
		return t.validateScanRequest(input)
	}

	return t.validateQueryRequest(input)
}

// validateSearchLegacy is ValidateLegacyParameters for a Query or Scan, whose ConditionalOperator is
// replaced by FilterExpression.
func validateSearchLegacy(legacy types.LegacyParameters) error {
	legacy.Search = true

	return ValidateLegacyParameters(legacy)
}

// validateQueryRequest is validateSearchRequest for a Query.
func (t *Table) validateQueryRequest(input *QueryInput) error {
	if err := validateSearchLimit(*input); err != nil {
		return err
	}

	if err := t.ValidateSearchIndex(input.Index); err != nil {
		return err
	}

	// DynamoDB reports the legacy parameters of a Query right after the index (#156).
	if err := validateSearchLegacy(input.Legacy); err != nil {
		return err
	}

	if err := validateSearchPlaceholdersPresent(*input); err != nil {
		return err
	}

	if err := validateSearchPlaceholderKeys(*input); err != nil {
		return err
	}

	if err := validateExpressionValues(input.ExpressionAttributeValues); err != nil {
		return err
	}

	// The values of ExpressionAttributeNames come after the numbers of the values (#344).
	if err := ValidateExpressionNames(input.Aliases); err != nil {
		return err
	}

	if err := validateExpressionAttributesSize(input.Aliases, input.ExpressionAttributeValues); err != nil {
		return err
	}

	if err := t.validateSearchExpressions(input); err != nil {
		return err
	}

	if err := validateSearchUnusedPlaceholders(*input); err != nil {
		return err
	}

	if err := validateSearchKeyConditionPresent(*input); err != nil {
		return err
	}

	// A nested key path comes after the expressions' own errors and before everything that reads
	// the key condition against the key schema (#316), ConsistentRead on a GSI among them.
	if err := t.validateNestedKeyPaths(*input); err != nil {
		return err
	}

	// The shape of the key condition comes ahead of ConsistentRead on a GSI. Anywhere else it is
	// checked, with the key schema, by validateKeyCondition, so it is looked at only when there
	// is a ConsistentRead error to put it before.
	err := t.ValidateConsistentRead(input.Index, input.ConsistentRead)
	if err == nil {
		return nil
	}

	if shapeErr := t.validateKeyConditionShape(*input); shapeErr != nil {
		return shapeErr
	}

	return err
}

// validateScanRequest is validateSearchRequest for a Scan. A Scan has no key condition: its
// KeyConditionExpression is ignored in every check.
func (t *Table) validateScanRequest(input *QueryInput) error {
	if err := t.ValidateSearchIndex(input.Index); err != nil {
		return err
	}

	if err := t.ValidateConsistentRead(input.Index, input.ConsistentRead); err != nil {
		return err
	}

	// DynamoDB reports the legacy parameters of a Scan after ConsistentRead on a GSI and before
	// everything else, Limit included (#156).
	if err := validateSearchLegacy(input.Legacy); err != nil {
		return err
	}

	if err := validateSearchPlaceholdersPresent(*input); err != nil {
		return err
	}

	if err := validateSearchLimit(*input); err != nil {
		return err
	}

	if err := validateSearchPlaceholderKeys(*input); err != nil {
		return err
	}

	if err := validateExpressionValues(input.ExpressionAttributeValues); err != nil {
		return err
	}

	// The values of ExpressionAttributeNames come after the numbers of the values (#344).
	if err := ValidateExpressionNames(input.Aliases); err != nil {
		return err
	}

	if err := validateExpressionAttributesSize(input.Aliases, input.ExpressionAttributeValues); err != nil {
		return err
	}

	if err := t.validateSearchExpressions(input); err != nil {
		return err
	}

	return validateSearchUnusedPlaceholders(*input)
}
