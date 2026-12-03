package interpreter

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/truora/minidyn/types"
)

// UpdaterFunc function used emule to UpdateItem expressions
type UpdaterFunc func(map[string]*types.Item, map[string]*types.Item)

// MatcherFunc function used to filter data
type MatcherFunc func(map[string]*types.Item, map[string]*types.Item) bool

// Native simple interpreter using pure go functions. A Native is shared by pointer with
// every table of a client, and its maps are guarded by its own mutex, so registering
// expressions is safe while operations run. Matchers and updaters run outside that mutex.
// A registration lives as long as its table: deleting the table, or resetting the client,
// drops it (ForgetTable). Clearing the data of a table keeps it.
type Native struct {
	mu                   sync.RWMutex
	filterExpressions    map[string]MatcherFunc
	keyExpressions       map[string]MatcherFunc
	writeCondExpressions map[string]MatcherFunc
	updateExpressions    map[string]UpdaterFunc
}

// NewNativeInterpreter returns a new native interpreter
func NewNativeInterpreter() *Native {
	return &Native{
		filterExpressions:    map[string]MatcherFunc{},
		keyExpressions:       map[string]MatcherFunc{},
		writeCondExpressions: map[string]MatcherFunc{},
		updateExpressions:    map[string]UpdaterFunc{},
	}
}

// Match evalute the item with given expression and attributes
func (ni *Native) Match(input MatchInput) (bool, error) {
	matcher, err := ni.getMatcher(input.TableName, input.Expression, input.ExpressionType)
	if err != nil {
		return false, err
	}

	return matcher(input.Item, input.Attributes), nil
}

// HasUpdater reports whether an updater is registered for the expression, which is then the text
// of a Go function, not of a DynamoDB expression.
func (ni *Native) HasUpdater(tablename, expression string) bool {
	ni.mu.RLock()
	defer ni.mu.RUnlock()

	_, found := ni.updateExpressions[tablename+"|"+hashExpressionKey(expression)]

	return found
}

// HasMatcher reports whether a matcher is registered for the expression, which is then the text of
// a Go function, not of a DynamoDB expression.
func (ni *Native) HasMatcher(tablename, expression string, kind ExpressionType) bool {
	_, err := ni.getMatcher(tablename, expression, kind)

	return err == nil
}

// Update change the item with given expression and attributes
func (ni *Native) Update(input UpdateInput) error {
	ni.mu.RLock()
	updater, found := ni.updateExpressions[input.TableName+"|"+hashExpressionKey(input.Expression)]
	ni.mu.RUnlock()

	if !found {
		return fmt.Errorf(
			"%w: updater not found for %q expression in table %q",
			ErrUnsupportedFeature,
			input.Expression,
			input.TableName,
		)
	}

	updater(input.Item, input.Attributes)

	return nil
}

func (ni *Native) getMatcher(tablename, expression string, kind ExpressionType) (MatcherFunc, error) {
	var (
		matcher MatcherFunc
		found   bool
	)

	ni.mu.RLock()
	defer ni.mu.RUnlock()

	switch kind {
	case ExpressionTypeKey:
		matcher, found = ni.keyExpressions[tablename+"|"+hashExpressionKey(expression)]
	case ExpressionTypeFilter:
		matcher, found = ni.filterExpressions[tablename+"|"+hashExpressionKey(expression)]
	case ExpressionTypeConditional:
		matcher, found = ni.writeCondExpressions[tablename+"|"+hashExpressionKey(expression)]
	}

	if !found {
		return matcher, fmt.Errorf(
			"%w: matcher %q not found for %q expression in table %q",
			ErrUnsupportedFeature,
			string(kind),
			expression,
			tablename,
		)
	}

	return matcher, nil
}

func hashExpressionKey(s string) string {
	out := strings.Split(strings.TrimSpace(s), "")
	sort.Strings(out)

	return strings.Join(out, "")
}

// AddUpdater add expression updater to use on key or filter queries
func (ni *Native) AddUpdater(tablename string, expr string, updater UpdaterFunc) {
	ni.mu.Lock()
	defer ni.mu.Unlock()

	ni.updateExpressions[tablename+"|"+hashExpressionKey(expr)] = updater
}

// AddMatcher add expression matcher to use on key or filter queries
func (ni *Native) AddMatcher(tablename string, t ExpressionType, expr string, matcher MatcherFunc) {
	// TODO validate the expresion(expr)
	key := hashExpressionKey(expr)

	ni.mu.Lock()
	defer ni.mu.Unlock()

	switch t {
	case ExpressionTypeKey:
		ni.keyExpressions[tablename+"|"+key] = matcher
	case ExpressionTypeFilter:
		ni.filterExpressions[tablename+"|"+key] = matcher
	case ExpressionTypeConditional:
		ni.writeCondExpressions[tablename+"|"+key] = matcher
	default:
		panic("NativeInterpreter: unsupported expression type")
	}
}

// ForgetTable drops every matcher and updater registered for the table. The front ends call it
// when the table is deleted, so a table created again with the same name does not inherit them.
func (ni *Native) ForgetTable(tablename string) {
	prefix := tablename + "|"

	ni.mu.Lock()
	defer ni.mu.Unlock()

	dropPrefix(ni.filterExpressions, prefix)
	dropPrefix(ni.keyExpressions, prefix)
	dropPrefix(ni.writeCondExpressions, prefix)
	dropPrefix(ni.updateExpressions, prefix)
}

func dropPrefix[V any](m map[string]V, prefix string) {
	for key := range m {
		if strings.HasPrefix(key, prefix) {
			delete(m, key)
		}
	}
}
