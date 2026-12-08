package core

import (
	"slices"
	"sort"

	"github.com/truora/minidyn/types"
)

// Undo puts the tables of a TransactWriteItems back to the state before the transaction without
// copying them: while a table is watched, the first write to each item records the item as it
// was (or that it was absent) and the index entries it held, so the cost of a rewind depends on
// the items the transaction wrote, not on the size of the tables. Everything runs under the
// client's mutex, as the writes do.
type Undo struct {
	tables []*Table
}

// NewUndo returns an Undo that watches no table.
func NewUndo() *Undo { return &Undo{} }

// Watch starts recording the writes to t. A table already watched is left as it is. A table
// belongs to one Undo at a time, which is the case under the client's mutex.
func (u *Undo) Watch(t *Table) {
	if t.undo != nil {
		if slices.Contains(u.tables, t) {
			return
		}

		panic("core: table already watched by another transaction")
	}

	t.undo = &tableUndo{seen: map[string]struct{}{}}
	u.tables = append(u.tables, t)
}

// Rewind puts every watched table back to the state it had when it was watched. The tables stay
// watched, so the transaction can write them and rewind them once more (#181, #414).
func (u *Undo) Rewind() {
	for _, t := range u.tables {
		t.rewind()
	}
}

// Release stops watching the tables and drops what was recorded. It runs when the transaction
// ends, whether it applied or not.
func (u *Undo) Release() {
	for _, t := range u.tables {
		t.undo = nil
	}

	u.tables = nil
}

// tableUndo is what one table recorded: the first prior state of each key it wrote.
type tableUndo struct {
	seen    map[string]struct{}
	entries []undoEntry
}

// undoEntry is the state of one primary key before the first write of the transaction.
type undoEntry struct {
	key     string
	existed bool
	// item is the stored item, nil when the key was absent.
	item map[string]*types.Item
	// refs is the index key of the item in each index, "" for an index that did not hold it.
	refs map[string]string
}

// recordUndo notes the state of key before it is written. It does nothing outside a watched
// transaction, nor for a key already noted: only the state before the transaction matters.
// inPlace says the write changes the stored item itself, so the record needs its own copy.
func (t *Table) recordUndo(key string, inPlace bool) {
	if t.undo == nil {
		return
	}

	if _, done := t.undo.seen[key]; done {
		return
	}

	t.undo.seen[key] = struct{}{}

	entry := undoEntry{key: key}

	if item, ok := t.Data[key]; ok {
		entry.existed = true
		entry.item = item

		if inPlace {
			entry.item = deepCopyItemMap(item)
		}
	}

	// a key that was absent held no index entry; a nil map reads ""
	if entry.existed && len(t.Indexes) > 0 {
		entry.refs = make(map[string]string, len(t.Indexes))

		for name, idx := range t.Indexes {
			entry.refs[name] = idx.refs[key]
		}
	}

	t.undo.entries = append(t.undo.entries, entry)
}

// rewind puts back every key the transaction wrote, last to first, and forgets them: what the
// table does next is recorded again against the restored state.
func (t *Table) rewind() {
	if t.undo == nil {
		return
	}

	for i := len(t.undo.entries) - 1; i >= 0; i-- {
		t.restoreEntry(t.undo.entries[i])
	}

	t.undo.entries = nil
	clear(t.undo.seen)
}

func (t *Table) restoreEntry(e undoEntry) {
	_, present := t.Data[e.key]

	switch {
	case e.existed:
		t.Data[e.key] = e.item

		if !present {
			pos := sort.SearchStrings(t.SortedKeys, e.key)
			t.SortedKeys = append(t.SortedKeys, "")
			copy(t.SortedKeys[pos+1:], t.SortedKeys[pos:])
			t.SortedKeys[pos] = e.key
		}
	case present:
		delete(t.Data, e.key)

		pos := sort.SearchStrings(t.SortedKeys, e.key)
		if pos < len(t.SortedKeys) && t.SortedKeys[pos] == e.key {
			t.SortedKeys = append(t.SortedKeys[:pos], t.SortedKeys[pos+1:]...)
		}
	}

	// setRef moves or drops the entry and keeps the ordered cache in step
	for name, idx := range t.Indexes {
		idx.setRef(e.key, e.refs[name])
	}
}
