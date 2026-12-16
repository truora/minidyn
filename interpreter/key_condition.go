package interpreter

import (
	"slices"
	"strings"

	"github.com/truora/minidyn/interpreter/language"
	"github.com/truora/minidyn/types"
)

// KeyConditionEquality returns the expression attribute value placeholder (":v") that a key
// condition compares the key attribute attr to, as in "pk = :v AND sk > :s" for pk. Aliases
// resolve "#name" references.
//
// It reports ok only when the equality is required for the whole condition (it is the
// condition, or a top-level AND operand), so callers may restrict a search to the keys that
// start with the value. Any other shape, including invalid conditions, returns ok=false:
// callers then evaluate the condition on every item and report errors as before.
func KeyConditionEquality(expr string, aliases map[string]string, attr string) (string, bool) {
	parsed := parseCondition(expr)
	if len(parsed.errs) != 0 || parsed.conditional == nil || parsed.conditional.Expression == nil {
		return "", false
	}

	return keyEquality(parsed.conditional.Expression, aliases, attr)
}

// KeyConditionEnd returns the placeholder of the inclusive value a key condition on attr ends
// at, in the direction of the walk: "<=" (or the upper bound of BETWEEN) going forward, ">="
// (or the lower bound) going backward, with the operands in either order. It reports false
// for any other condition on attr, and for an invalid key condition. Only a top-level AND
// operand counts.
func KeyConditionEnd(expr string, aliases map[string]string, attr string, forward bool) (string, bool) {
	parsed := parseCondition(expr)
	if len(parsed.errs) != 0 || parsed.conditional == nil || parsed.conditional.Expression == nil {
		return "", false
	}

	return keyEnd(parsed.conditional.Expression, aliases, attr, forward)
}

func keyEnd(e language.Expression, aliases map[string]string, attr string, forward bool) (string, bool) {
	if between, ok := e.(*language.BetweenExpression); ok {
		if attributeName(between.Left, aliases) != attr {
			return "", false
		}

		if forward {
			return placeholder(between.Range[1])
		}

		return placeholder(between.Range[0])
	}

	infix, ok := e.(*language.InfixExpression)
	if !ok {
		return "", false
	}

	op := strings.ToUpper(infix.Operator)
	if op == "AND" {
		if v, ok := keyEnd(infix.Left, aliases, attr, forward); ok {
			return v, true
		}

		return keyEnd(infix.Right, aliases, attr, forward)
	}

	// "sk <= :a" and ":a >= sk" end a forward walk; "sk >= :a" and ":a <= sk" a backward one.
	end := "<="
	if !forward {
		end = ">="
	}

	if op == end && attributeName(infix.Left, aliases) == attr {
		return placeholder(infix.Right)
	}

	if (op == "<=" || op == ">=") && op != end && attributeName(infix.Right, aliases) == attr {
		return placeholder(infix.Left)
	}

	return "", false
}

func keyEquality(e language.Expression, aliases map[string]string, attr string) (string, bool) {
	infix, ok := e.(*language.InfixExpression)
	if !ok {
		return "", false
	}

	switch strings.ToUpper(infix.Operator) {
	case "AND":
		if v, ok := keyEquality(infix.Left, aliases, attr); ok {
			return v, true
		}

		return keyEquality(infix.Right, aliases, attr)
	case "=":
		if attributeName(infix.Left, aliases) == attr {
			return placeholder(infix.Right)
		}

		if attributeName(infix.Right, aliases) == attr {
			return placeholder(infix.Left)
		}
	}

	return "", false
}

// attributeName returns the attribute a bare identifier or #alias refers to, or "".
func attributeName(e language.Expression, aliases map[string]string) string {
	id, ok := e.(*language.Identifier)
	if !ok || strings.HasPrefix(id.Value, ":") {
		return ""
	}

	if strings.HasPrefix(id.Value, "#") {
		return aliases[id.Value]
	}

	return id.Value
}

func placeholder(e language.Expression) (string, bool) {
	id, ok := e.(*language.Identifier)
	if !ok || !strings.HasPrefix(id.Value, ":") {
		return "", false
	}

	return id.Value, true
}

// KeyConditionError is a key condition DynamoDB rejects for the key schema it is queried with.
// Message is DynamoDB Local's text; Detail is minidyn-only debug detail.
type KeyConditionError struct {
	Message string
	Detail  []string
}

func (e *KeyConditionError) Error() string { return types.WithDetail(e.Message, e.Detail...) }

const (
	keyConditionMissedKeySchema = "Query condition missed key schema element"
	keyConditionNotSupported    = "Query key condition not supported"
	keyConditionOnePerKey       = "KeyConditionExpressions must only contain one condition per key"
	keyConditionTooLong         = "Conditions can be of length 1 or 2 only"
	keyConditionInvalidOperator = "Invalid operator used in KeyConditionExpression: "
)

// keyCondition is one top-level AND operand of a key condition.
type keyCondition struct {
	attribute string
	operator  string   // "=" for equality, anything else for a range comparison
	values    []string // value placeholders (":v") the attribute is compared to
}

// ValidateKeyCondition checks a Query key condition against the key schema of the table or
// index being queried, whose partition key attributes are hash and sort key attributes rng, in
// schema order. A schema with one of each, or one attribute, wants an equality condition on the
// hash attribute, plus optionally one condition (=, <, <=, >, >=, BETWEEN, begins_with) on the
// range attribute. A global index with several attributes in a part wants an equality on every
// hash attribute and, on the range attributes, equalities on a leading run of them and one
// condition of any of those kinds on the next. Aliases resolve "#name" references. The first
// violation is returned as a *KeyConditionError; syntax errors return nil, as evaluating the
// condition reports them.
func ValidateKeyCondition(expr string, aliases map[string]string, hash, rng []string) error {
	conds, err := validateKeyConditionShape(expr, aliases, hash, rng)
	if err != nil || conds == nil {
		return err
	}

	if isMultiAttribute(hash, rng) {
		return checkMultiAttributeKeySchema(conds, hash, rng)
	}

	return checkKeySchema(conds, firstOrEmpty(hash), firstOrEmpty(rng))
}

// ValidateKeyConditionShape checks what ValidateKeyCondition does of a key condition without
// the key schema: its operators, operands and the conditions per attribute (the schema only
// says how many conditions are too many). DynamoDB reports these before ConsistentRead on a
// global index, and the key schema after it (#316).
func ValidateKeyConditionShape(expr string, aliases map[string]string, hash, rng []string) error {
	_, err := validateKeyConditionShape(expr, aliases, hash, rng)

	return err
}

// isMultiAttribute reports whether a part of the key has more than one attribute: DynamoDB words
// the errors of such a schema differently.
func isMultiAttribute(hash, rng []string) bool { return len(hash) > 1 || len(rng) > 1 }

func firstOrEmpty(names []string) string {
	if len(names) == 0 {
		return ""
	}

	return names[0]
}

// validateKeyConditionShape returns the conditions of expr, nil for one that is empty or does
// not parse.
func validateKeyConditionShape(expr string, aliases map[string]string, hash, rng []string) ([]keyCondition, error) {
	parsed := parseCondition(expr)
	if len(parsed.errs) != 0 || parsed.conditional == nil || parsed.conditional.Expression == nil {
		return nil, nil
	}

	conds, err := collectKeyConditions(parsed.conditional.Expression, aliases, nil, true)
	if err != nil {
		return nil, err
	}

	seen := make(map[string]bool, len(conds))

	for _, c := range conds {
		if seen[c.attribute] {
			return nil, &KeyConditionError{Message: keyConditionOnePerKey, Detail: []string{"attribute", c.attribute}}
		}

		seen[c.attribute] = true
	}

	// A schema with several attributes in a part has as many conditions as key attributes at
	// most, and says so as an unsupported condition.
	switch multi := isMultiAttribute(hash, rng); {
	case multi && len(conds) > len(hash)+len(rng):
		return nil, &KeyConditionError{Message: keyConditionNotSupported}
	case !multi && len(conds) > 2:
		return nil, &KeyConditionError{Message: keyConditionTooLong}
	}

	return conds, nil
}

// checkMultiAttributeKeySchema is checkKeySchema for a key with several attributes in a part. It
// reports, in this order: the hash attributes with no condition, then the ones whose condition
// is not an equality, the first run of range attributes with no condition that a later one
// follows, the range attributes before the last one with a condition that are not equalities,
// and a condition on an attribute that is not a key attribute.
func checkMultiAttributeKeySchema(conds []keyCondition, hash, rng []string) error {
	var missing, unequal []string

	for _, attr := range hash {
		switch c := conditionOn(conds, attr); {
		case c == nil:
			missing = append(missing, attr)
		case c.operator != "=":
			unequal = append(unequal, attr)
		}
	}

	if len(missing) > 0 {
		return hashEqualityError(missing)
	}

	if len(unequal) > 0 {
		return hashEqualityError(unequal)
	}

	if err := checkRangeConditions(conds, rng); err != nil {
		return err
	}

	for _, c := range conds {
		if !slices.Contains(hash, c.attribute) && !slices.Contains(rng, c.attribute) {
			return &KeyConditionError{Message: keyConditionMissedKeySchema, Detail: []string{
				"attribute", c.attribute, "schema", strings.Join(slices.Concat(hash, rng), ", "),
			}}
		}
	}

	return nil
}

// checkRangeConditions checks the conditions on the range attributes rng: a run of them without
// one before an attribute that has one, then an attribute that is not an equality before the last
// one that has a condition.
func checkRangeConditions(conds []keyCondition, rng []string) error {
	var run []string

	last := -1

	for i, attr := range rng {
		if conditionOn(conds, attr) == nil {
			run = append(run, attr)

			continue
		}

		if len(run) > 0 {
			return rangeEqualityError(run, attr)
		}

		last = i
	}

	var unequal []string

	for _, attr := range rng[:max(last, 0)] {
		if c := conditionOn(conds, attr); c != nil && c.operator != "=" {
			unequal = append(unequal, attr)
		}
	}

	if len(unequal) > 0 {
		return rangeEqualityError(unequal, rng[last])
	}

	return nil
}

// conditionOn is the condition of conds on attr, nil when there is none (a valid key condition
// has one per attribute).
func conditionOn(conds []keyCondition, attr string) *keyCondition {
	for i := range conds {
		if conds[i].attribute == attr {
			return &conds[i]
		}
	}

	return nil
}

func hashEqualityError(attrs []string) error {
	return &KeyConditionError{
		Message: "HASH key attributes " + strings.Join(attrs, ", ") + " must have equality conditions specified in the query",
		Detail:  []string{"attributes", strings.Join(attrs, ", ")},
	}
}

func rangeEqualityError(attrs []string, present string) error {
	return &KeyConditionError{
		Message: "RANGE key attributes " + strings.Join(attrs, ", ") + " must have equality conditions specified in the query" +
			" because a condition is present on key attribute " + present,
		Detail: []string{"attributes", strings.Join(attrs, ", "), "present", present},
	}
}

func checkKeySchema(conds []keyCondition, hashKey, rangeKey string) error {
	hashFound := false

	for _, c := range conds {
		if c.attribute != hashKey {
			continue
		}

		hashFound = true

		if c.operator != "=" {
			return &KeyConditionError{Message: keyConditionNotSupported, Detail: []string{"attribute", hashKey}}
		}
	}

	if !hashFound {
		return &KeyConditionError{Message: keyConditionMissedKeySchema, Detail: []string{"missing", hashKey}}
	}

	for _, c := range conds {
		if c.attribute != hashKey && c.attribute != rangeKey {
			return &KeyConditionError{Message: keyConditionMissedKeySchema, Detail: []string{"attribute", c.attribute, "schema", keySchemaDetail(hashKey, rangeKey)}}
		}
	}

	return nil
}

func keySchemaDetail(hashKey, rangeKey string) string {
	if rangeKey == "" {
		return hashKey
	}

	return hashKey + ", " + rangeKey
}

// collectKeyConditions flattens the top-level AND operands of e into conds, rejecting any
// operand that is not a key condition operator.
//
// With failOnDuplicate a second condition on one attribute is rejected as soon as it is
// reached, as DynamoDB does, ahead of whatever is wrong with the conditions after it (#316).
func collectKeyConditions(e language.Expression, aliases map[string]string, conds []keyCondition, failOnDuplicate bool) ([]keyCondition, error) {
	if n, ok := e.(*language.InfixExpression); ok && strings.EqualFold(n.Operator, "AND") {
		left, err := collectKeyConditions(n.Left, aliases, conds, failOnDuplicate)
		if err != nil {
			return nil, err
		}

		return collectKeyConditions(n.Right, aliases, left, failOnDuplicate)
	}

	c, err := keyConditionOf(e, aliases)
	if err != nil {
		return nil, err
	}

	if failOnDuplicate {
		for _, prev := range conds {
			if prev.attribute == c.attribute {
				return nil, &KeyConditionError{Message: keyConditionOnePerKey, Detail: []string{"attribute", c.attribute}}
			}
		}
	}

	return append(conds, c), nil
}

// keyConditionOf analyzes one operand of a key condition's top-level AND.
func keyConditionOf(e language.Expression, aliases map[string]string) (keyCondition, error) {
	switch n := e.(type) {
	case *language.InfixExpression:
		switch op := strings.ToUpper(n.Operator); op {
		case "=", "<", "<=", ">", ">=":
			return comparisonCondition(op, n, aliases)
		}

		return keyCondition{}, invalidKeyOperator(n.Operator)
	case *language.BetweenExpression:
		return firstOperandCondition("BETWEEN", n.Left, n.Range[:], aliases)
	case *language.CallExpression:
		// "sk BETWEEN :a AND size(sk)" parses as a call of the BETWEEN expression.
		if _, ok := n.Function.(*language.Identifier); !ok {
			return keyCondition{}, &KeyConditionError{Message: keyConditionNested}
		}

		if strings.EqualFold(n.Function.String(), "begins_with") && len(n.Arguments) > 0 {
			return firstOperandCondition("begins_with", n.Arguments[0], n.Arguments[1:], aliases)
		}

		return keyCondition{}, invalidKeyOperator(n.Function.String())
	case *language.PrefixExpression:
		return keyCondition{}, invalidKeyOperator(n.Operator)
	case *language.InExpression:
		return keyCondition{}, invalidKeyOperator("IN")
	}

	return keyCondition{}, invalidKeyOperator(e.String())
}

func invalidKeyOperator(op string) error {
	return &KeyConditionError{Message: keyConditionInvalidOperator + strings.TrimSpace(op)}
}

// placeholders returns the value placeholders (":v") among the operands.
func placeholders(operands ...language.Expression) []string {
	var out []string

	for _, o := range operands {
		if ph, ok := placeholder(o); ok {
			out = append(out, ph)
		}
	}

	return out
}

// KeyConditionPlaceholders returns, by attribute, the value placeholders (":v") a key condition
// compares that attribute to, as in "pk = :p AND sk BETWEEN :a AND :b". Aliases resolve
// "#name" references. Invalid conditions return nil: ValidateKeyCondition reports them.
func KeyConditionPlaceholders(expr string, aliases map[string]string) map[string][]string {
	parsed := parseCondition(expr)
	if len(parsed.errs) != 0 || parsed.conditional == nil || parsed.conditional.Expression == nil {
		return nil
	}

	conds, err := collectKeyConditions(parsed.conditional.Expression, aliases, nil, false)
	if err != nil {
		return nil
	}

	out := make(map[string][]string, len(conds))
	for _, c := range conds {
		out[c.attribute] = append(out[c.attribute], c.values...)
	}

	return out
}

const (
	keyConditionNested      = "KeyConditionExpressions cannot contain nested operations"
	keyConditionNestedAttr  = "KeyConditionExpressions cannot have conditions on nested attributes"
	keyConditionNoAttribute = "Invalid condition in KeyConditionExpression: No key attribute specified"
	keyConditionManyNames   = "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition"
	// keyConditionBeginsWithSize is the error of a size() operand of begins_with: DynamoDB reads
	// it as the number it evaluates to, which begins_with does not take.
	keyConditionBeginsWithSize = operandTypeMessage + "begins_with, operand type: N"
	// operandTypeMessage starts the error of an operand an operator or function does not take.
	operandTypeMessage = "Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: "
)

// comparisonCondition builds the condition of "a op b", where the attribute may be on either
// side: exactly one operand must be an attribute name and the other a value placeholder.
func comparisonCondition(op string, n *language.InfixExpression, aliases map[string]string) (keyCondition, error) {
	operands := []language.Expression{n.Left, n.Right}
	left, right := attributeName(n.Left, aliases), attributeName(n.Right, aliases)

	// DynamoDB reads the operands left to right. A path with a step, such as a.b or l[1], is an
	// attribute that cannot be a key: a nested attribute where it comes first or after a value,
	// a second attribute name after another name (#188).
	if err := rejectNested(operands[:1]); err != nil {
		return keyCondition{}, err
	}

	if isPath(n.Right) && left != "" {
		return keyCondition{}, &KeyConditionError{Message: keyConditionManyNames}
	}

	if err := rejectNested(operands[1:]); err != nil {
		return keyCondition{}, err
	}

	switch {
	case left == "" && right == "":
		return keyCondition{}, &KeyConditionError{Message: keyConditionNoAttribute}
	case left != "" && right != "":
		return keyCondition{}, &KeyConditionError{Message: keyConditionManyNames}
	case left == "":
		left = right
	}

	return keyCondition{attribute: left, operator: op, values: placeholders(operands...)}, nil
}

// firstOperandCondition builds the condition of a function or BETWEEN whose first operand
// is the attribute and whose remaining operands must be value placeholders.
func firstOperandCondition(op string, first language.Expression, rest []language.Expression, aliases map[string]string) (keyCondition, error) {
	if op == "begins_with" && slices.ContainsFunc(append([]language.Expression{first}, rest...), isSizeCall) {
		return keyCondition{}, &KeyConditionError{Message: keyConditionBeginsWithSize}
	}

	if err := rejectNested([]language.Expression{first}); err != nil {
		return keyCondition{}, err
	}

	if isPath(first) {
		return keyCondition{}, &KeyConditionError{Message: keyConditionNestedAttr}
	}

	attr := attributeName(first, aliases)
	if attr == "" {
		return keyCondition{}, &KeyConditionError{Message: "Invalid condition in KeyConditionExpression: " + op + " operator must have the key attribute as its first operand"}
	}

	// A map lookup or list index among the other operands is one more attribute name, not a
	// nested path, to DynamoDB (#316).
	for _, o := range rest {
		if !isPath(o) {
			if err := rejectNested([]language.Expression{o}); err != nil {
				return keyCondition{}, err
			}
		}
	}

	for _, o := range rest {
		if isPath(o) || attributeName(o, aliases) != "" {
			return keyCondition{}, &KeyConditionError{Message: keyConditionManyNames}
		}
	}

	return keyCondition{attribute: attr, operator: op, values: placeholders(rest...)}, nil
}

// rejectNested reports an operand that is neither an attribute name nor a value placeholder:
// a map lookup or list index (a.x, a[0], #316) or an operation such as size(sk).
func rejectNested(operands []language.Expression) error {
	for _, o := range operands {
		switch o.(type) {
		case *language.Identifier:
		case *language.IndexExpression:
			return &KeyConditionError{Message: keyConditionNestedAttr}
		default:
			return &KeyConditionError{Message: keyConditionNested}
		}
	}

	return nil
}

// isPath reports whether e is a document path with a step: a.b or l[1].
func isPath(e language.Expression) bool {
	_, ok := e.(*language.IndexExpression)

	return ok
}

// isSizeCall reports whether e is a call of size().
func isSizeCall(e language.Expression) bool {
	call, ok := e.(*language.CallExpression)
	if !ok {
		return false
	}

	id, ok := call.Function.(*language.Identifier)

	return ok && strings.EqualFold(id.Value, "size")
}
