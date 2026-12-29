package core

import (
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"sort"
	"time"

	"github.com/truora/minidyn/types"
)

// ClientRequestTokenWindow is how long a TransactWriteItems ClientRequestToken stays valid: the
// API reference says a token is valid for 10 minutes after the call that used it.
const ClientRequestTokenWindow = 10 * time.Minute

// msgIdempotentParameterMismatch is the message of the IdempotentParameterMismatchException.
// It is real DynamoDB's (#470); DynamoDB Local answers it with an empty message. minidyn's context
// goes after the separator (D4).
const msgIdempotentParameterMismatch = "Specified idempotent token was used with different request parameters within the idempotency window"

// Fingerprint identifies the parameters of a TransactWriteItems request that a ClientRequestToken
// is bound to.
type Fingerprint [sha256.Size]byte

// TransactWriteOp is one operation of a TransactWriteItems member: every field the request carries
// for it. The call-level ReturnConsumedCapacity is compared apart (TransactTokens.CheckCall), and
// ReturnItemCollectionMetrics is not compared, as DynamoDB Local does. A front end maps its request
// once into a list of them, one per operation a member sets, and the engine runs the request over
// that list.
//
// The idempotency fingerprint hashes every field but Index, which only says where the operation
// goes in the request.
type TransactWriteOp struct {
	// Index is the position of the member of TransactItems that sets the operation. A member that
	// sets no operation has none in the list, and one that sets several has one each. Every Index is
	// less than the number of members, and the list is grouped by ascending Index.
	Index int
	Kind  TransactItemKind
	// Table is the table as the request wrote it, a name or an ARN. The engine names it by its name
	// before it takes the fingerprint, so both are the same parameter (#470).
	Table string
	// Item is the item of a Put and the key of the other operations.
	Item                                map[string]*types.Item
	UpdateExpression                    *string
	ConditionExpression                 *string
	Names                               map[string]string
	Values                              map[string]*types.Item
	ReturnValuesOnConditionCheckFailure string
}

// tokenEntry is what a live token remembers.
type tokenEntry struct {
	fingerprint Fingerprint
	// mode is the ReturnConsumedCapacity of the call, "" when it is not compared.
	mode    string
	expires time.Time
}

// tokenExpiry queues an entry in the order the tokens were used, so the expired ones are dropped
// from the front.
type tokenExpiry struct {
	token   string
	expires time.Time
}

// TransactTokens remembers the ClientRequestToken of every successful TransactWriteItems for
// ClientRequestTokenWindow, to replay it or reject a reuse with other parameters (#345). Like the
// rest of core it does no locking: the client lock covers it (D7). The zero value is ready to use
// and reads the wall clock.
//
// Memory is bounded by the number of calls of the last window: an entry holds the token (at most
// 36 characters), a 32 byte fingerprint and a constant mode, and every call drops the entries that
// have expired.
type TransactTokens struct {
	now     func() time.Time
	entries map[string]tokenEntry
	queue   []tokenExpiry
	head    int
}

// SetClock sets the clock the window is measured with. A nil clock restores the wall clock.
func (t *TransactTokens) SetClock(now func() time.Time) {
	t.now = now
}

func (t *TransactTokens) clock() time.Time {
	if t.now == nil {
		return time.Now()
	}

	return t.now()
}

// Len is the number of tokens it remembers, expired ones that were not dropped yet included.
func (t *TransactTokens) Len() int { return len(t.entries) }

// Reset forgets every token.
func (t *TransactTokens) Reset() {
	t.entries = nil
	t.queue = nil
	t.head = 0
}

// dropExpired forgets the tokens whose window has passed.
func (t *TransactTokens) dropExpired(now time.Time) {
	for t.head < len(t.queue) && !t.queue[t.head].expires.After(now) {
		front := t.queue[t.head]

		// A token reused after it expired has a newer entry that this one must not remove.
		if e, ok := t.entries[front.token]; ok && e.expires.Equal(front.expires) {
			delete(t.entries, front.token)
		}

		t.queue[t.head] = tokenExpiry{}
		t.head++
	}

	if t.head == len(t.queue) {
		t.queue, t.head = nil, 0

		return
	}

	// Compact the queue once the dropped half outweighs what is left.
	if t.head > 0 && t.head*2 >= len(t.queue) {
		t.queue = slices.Delete(t.queue, 0, t.head)
		t.head = 0
	}
}

// Check looks the token up. It reports replay when the token is live and was used with the same
// parameters, in which case the caller must not apply the writes again. It fails with an
// IdempotentParameterMismatchException when the token is live and was used with other parameters.
// A nil token is no token. It does not compare the ReturnConsumedCapacity (CheckCall).
func (t *TransactTokens) Check(token *string, fp Fingerprint) (replay bool, err error) {
	return t.CheckCall(token, fp, "")
}

// CheckCall is Check for a call with a ReturnConsumedCapacity, which is a parameter the token is
// bound to (#470): "NONE" (which an absent one is too), "TOTAL" or "INDEXES". "" is not compared,
// for a value outside those, which fails the call for itself.
func (t *TransactTokens) CheckCall(token *string, fp Fingerprint, mode string) (replay bool, err error) {
	if token == nil {
		return false, nil
	}

	now := t.clock()
	t.dropExpired(now)

	// The clock may have moved back since the entry was made, leaving it behind a later head.
	entry, ok := t.entries[*token]
	if ok && !entry.expires.After(now) {
		delete(t.entries, *token)

		ok = false
	}

	if !ok {
		return false, nil
	}

	if entry.fingerprint != fp || (mode != "" && entry.mode != "" && entry.mode != mode) {
		return false, types.NewError("IdempotentParameterMismatchException",
			types.WithDetail(msgIdempotentParameterMismatch,
				"reason", "ClientRequestToken was used by an earlier call with other parameters",
				"expires", entry.expires.UTC().Format(time.RFC3339)), nil)
	}

	return true, nil
}

// Remember binds the token to the parameters of a call that succeeded, from now for
// ClientRequestTokenWindow. A failed call must not be remembered: DynamoDB lets a token be reused
// after a call that did not apply (a cancelled transaction or a rejected request).
func (t *TransactTokens) Remember(token *string, fp Fingerprint) {
	t.RememberCall(token, fp, "")
}

// RememberCall is Remember for a call with a ReturnConsumedCapacity, as CheckCall takes it.
func (t *TransactTokens) RememberCall(token *string, fp Fingerprint, mode string) {
	if token == nil {
		return
	}

	now := t.clock()
	t.dropExpired(now)

	if t.entries == nil {
		t.entries = map[string]tokenEntry{}
	}

	expires := now.Add(ClientRequestTokenWindow)
	t.entries[*token] = tokenEntry{fingerprint: fp, mode: mode, expires: expires}
	t.queue = append(t.queue, tokenExpiry{token: *token, expires: expires})
}

// FingerprintTransactWrite hashes a request whose every item sets exactly one operation.
func FingerprintTransactWrite(ops []TransactWriteOp) Fingerprint {
	items := make([][]TransactWriteOp, len(ops))
	for i := range ops {
		items[i] = ops[i : i+1]
	}

	return FingerprintTransactWriteItems(items)
}

// FingerprintTransactWriteItems hashes the parameters of a TransactWriteItems request, in the
// order of its items: the number of items, then the operations each one sets, so an empty item or
// an item with several operations never matches another shape. Numbers are compared as the text
// the caller sent ("1" and "1.0" differ) and sets as lists, as DynamoDB Local does.
func FingerprintTransactWriteItems(items [][]TransactWriteOp) Fingerprint {
	h := fingerprintWriter{h: sha256.New()}

	h.count(len(items))

	for _, ops := range items {
		h.count(len(ops))

		for i := range ops {
			h.op(&ops[i])
		}
	}

	var fp Fingerprint

	h.h.Sum(fp[:0])

	return fp
}

// fingerprintWriter feeds length-prefixed fields to a hash so that no two different requests
// write the same bytes.
type fingerprintWriter struct {
	h interface {
		Write(p []byte) (int, error)
		Sum(b []byte) []byte
	}
	buf [8]byte
}

func (w *fingerprintWriter) count(n int) {
	binary.BigEndian.PutUint64(w.buf[:], uint64(n)) //nolint:gosec // a length, never negative
	_, _ = w.h.Write(w.buf[:])
}

func (w *fingerprintWriter) str(s string) {
	w.count(len(s))
	_, _ = w.h.Write([]byte(s))
}

func (w *fingerprintWriter) bytes(b []byte) {
	w.count(len(b))
	_, _ = w.h.Write(b)
}

func (w *fingerprintWriter) op(op *TransactWriteOp) {
	w.count(int(op.Kind))
	w.str(op.Table)
	w.items(op.Item)
	w.optional(op.UpdateExpression)
	w.optional(op.ConditionExpression)

	names := make([]string, 0, len(op.Names))
	for k := range op.Names {
		names = append(names, k)
	}

	sort.Strings(names)
	w.count(len(names))

	for _, k := range names {
		w.str(k)
		w.str(op.Names[k])
	}

	w.items(op.Values)
	w.str(op.ReturnValuesOnConditionCheckFailure)
}

// optional writes a string that may be absent: an absent one differs from an empty one.
func (w *fingerprintWriter) optional(s *string) {
	if s == nil {
		w.count(0)

		return
	}

	w.count(1)
	w.str(*s)
}

func (w *fingerprintWriter) items(m map[string]*types.Item) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}

	sort.Strings(keys)
	w.count(len(keys))

	for _, k := range keys {
		w.str(k)
		w.item(m[k])
	}
}

func (w *fingerprintWriter) strings(list []*string) {
	w.present(list != nil)
	w.count(len(list))

	for _, s := range list {
		w.optional(s)
	}
}

func (w *fingerprintWriter) item(it *types.Item) {
	if it == nil {
		w.count(0)

		return
	}

	w.count(1)
	w.optional(it.S)
	w.optional(it.N)
	w.bytes(it.B)

	// An empty binary value differs from an absent one.
	w.present(it.B != nil)

	w.boolean(it.BOOL)
	w.boolean(it.NULL)
	w.strings(it.SS)
	w.strings(it.NS)

	// An empty collection differs from an absent one, and each kind from the others.
	w.present(it.BS != nil)
	w.count(len(it.BS))

	for _, b := range it.BS {
		w.present(b != nil)
		w.bytes(b)
	}

	w.present(it.L != nil)
	w.count(len(it.L))

	for _, e := range it.L {
		w.item(e)
	}

	w.present(it.M != nil)
	w.items(it.M)
}

// present writes whether a value that can be nil is there.
func (w *fingerprintWriter) present(there bool) {
	if there {
		w.count(1)
	} else {
		w.count(0)
	}
}

func (w *fingerprintWriter) boolean(b *bool) {
	switch {
	case b == nil:
		w.count(0)
	case *b:
		w.count(2)
	default:
		w.count(1)
	}
}
