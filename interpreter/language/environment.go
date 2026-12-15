package language

import (
	"sort"
	"strings"

	"github.com/truora/minidyn/types"
)

// Environment represents the execution enviroment
type Environment struct {
	store     map[string]Object
	Aliases   map[string]string
	toCompact []Object
	// removed holds the top-level names deleted with Remove, so Apply can
	// delete them from the item as well. Allocated lazily by Remove.
	removed map[string]bool
	// sources are the attribute maps added with AddSource, converted to objects only when an
	// expression reads a name of theirs; a later source hides the names of an earlier one. They
	// are only read.
	sources []map[string]*types.Item
	// loadErr is the first error converting a source attribute that an expression read.
	loadErr error
}

// NewEnvironment creates a new enviroment
func NewEnvironment() *Environment {
	return &Environment{
		store:     map[string]Object{},
		Aliases:   map[string]string{},
		toCompact: []Object{},
	}
}

// AddAttributes adds the types attributes to the environment
func (e *Environment) AddAttributes(attributes map[string]*types.Item) error {
	for name, value := range attributes {
		obj, err := MapToObject(value)
		if err != nil {
			return err
		}

		e.Set(name, obj)
	}

	return nil
}

// AddSource adds attributes to the environment without converting them: each is converted the
// first time an expression reads it, and the others cost nothing. The map is only read, and it
// hides the names of the sources and attributes added or removed before it, as AddAttributes
// does. An empty map adds nothing.
func (e *Environment) AddSource(attributes map[string]*types.Item) {
	if len(attributes) == 0 {
		return
	}

	// A fresh environment has nothing to hide, so the names of the source are not walked.
	if len(e.store) > 0 || len(e.removed) > 0 {
		for name := range attributes {
			delete(e.store, name)
			delete(e.removed, name)
		}
	}

	e.sources = append(e.sources, attributes)
}

// LoadError is the first error converting an attribute of a source that an expression read, or
// nil: an expression evaluated with one read UNDEFINED in its place.
func (e *Environment) LoadError() error {
	return e.loadErr
}

// lookup is the object of the top-level name n: one set or already read, or else the attribute
// of the last source that has it, converted now and kept. A removed name has none.
func (e *Environment) lookup(n string) (Object, bool) {
	if obj, ok := e.store[n]; ok {
		return obj, true
	}

	if e.removed[n] {
		return nil, false
	}

	for i := len(e.sources) - 1; i >= 0; i-- {
		attr, ok := e.sources[i][n]
		if !ok {
			continue
		}

		obj, err := MapToObject(attr)
		if err != nil {
			if e.loadErr == nil {
				e.loadErr = err
			}

			return nil, false
		}

		if e.store == nil {
			e.store = map[string]Object{}
		}

		e.store[n] = obj

		return obj, true
	}

	return nil, false
}

// has is whether the top-level name n has a value, without converting it.
func (e *Environment) has(n string) bool {
	if _, ok := e.store[n]; ok {
		return true
	}

	if e.removed[n] {
		return false
	}

	for _, source := range e.sources {
		if _, ok := source[n]; ok {
			return true
		}
	}

	return false
}

// Get gets the value of the variable in the environment
func (e *Environment) Get(name string) Object {
	n := name

	if alias, ok := e.Aliases[n]; ok {
		n = alias
	}

	obj, ok := e.lookup(n)
	if ok {
		return obj
	}

	// support index notation
	names := e.evalNameWithIndex(n)

	size := len(names)
	if size == 0 {
		return UNDEFINED
	}

	return e.getFromIndexes(names, size)
}

func (e *Environment) evalNameWithIndex(name string) []string {
	names := strings.Split(name, ".")
	for _, n := range names {
		if alias, ok := e.Aliases[n]; ok {
			names = append(names, e.evalNameWithIndex(alias)...)
		}
	}

	return names
}

func (e *Environment) getFromIndexes(names []string, size int) Object {
	var obj Object

	ok := false

	obj, ok = e.lookup(names[0])
	if !ok {
		return UNDEFINED
	}

	for i, n := range names[1:] {
		if alias, ok := e.Aliases[n]; ok {
			n = alias
		}

		obj = getFromMap(obj, n)

		if i+2 == size {
			break
		}

		if isError(obj) {
			return obj
		}
	}

	return obj
}

func getFromMap(obj Object, key string) Object {
	m, ok := obj.(*Map)
	if !ok {
		return UNDEFINED
	}

	return m.Get(key)
}

// Set assigns the value of the variable in the environment
func (e *Environment) Set(name string, val Object) Object {
	n := name

	if alias, ok := e.Aliases[n]; ok {
		n = alias
	}

	e.store[n] = val

	return val
}

// Remove remove name from the environment
func (e *Environment) Remove(name string) {
	n := name

	if alias, ok := e.Aliases[name]; ok {
		n = alias
	}

	if e.has(n) {
		delete(e.store, n)

		if e.removed == nil {
			e.removed = map[string]bool{}
		}

		e.removed[n] = true
	}
}

// MarkToCompact adds the modified object to the list of objects that must be compact
func (e *Environment) MarkToCompact(obj Object) {
	e.toCompact = append(e.toCompact, obj)
}

// Compact removes extra information from the modified objects
func (e *Environment) Compact() {
	for _, obj := range e.toCompact {
		list, ok := obj.(*List)
		if !ok {
			continue
		}

		list.Compact()
	}
}

// Apply assigns the environment field to the item and deletes from it the
// attributes removed from the environment. Of the attributes of a source, only those an
// expression read are assigned: the others are left in the item as they are.
func (e *Environment) Apply(item map[string]*types.Item, aliases map[string]string, exclude map[string]bool) {
	for k := range e.removed {
		if _, ok := e.store[k]; !ok {
			delete(item, k)
		}
	}

	for k, v := range e.store {
		if _, ok := exclude[k]; ok {
			continue
		}

		if alias, ok := aliases[k]; ok {
			k = alias
		}

		vItem := v.ToDynamoDB()
		item[k] = &vItem
	}
}

// String returns a string representation of the environment
func (e *Environment) String() string {
	out := []string{}

	for n, v := range e.store {
		out = append(out, n+" => "+v.Inspect())
	}

	sort.Strings(out)

	return "{" + strings.Join(out, ",") + "}"
}
