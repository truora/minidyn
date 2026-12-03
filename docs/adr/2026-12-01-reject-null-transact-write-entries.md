# Reject a null TransactWriteItems entry with a ValidationException

**Status:** Accepted

## Context

Issue #319, found while fixing #291. A `TransactWriteItems` request whose
`TransactItems` list holds a `null` entry (`[null]`, `[{Put...}, null]`) makes
DynamoDB Local answer `500 InternalFailure` ("The request processing has failed
because of an unknown error, exception or failure"), in any position, and apply
nothing. `e2e/parity_transact_request_shape_test.go` probes it. A 500 is the
wrong class of answer for a request that can never succeed, and the
[TransactWriteItems reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)
requires each item to set exactly one of `ConditionCheck`, `Put`, `Update` and
`Delete`. The AWS documentation does not say what real DynamoDB answers for a
null entry (#224 tracks verifying it).

By D1 the order is AWS docs, then DynamoDB Local, then minidyn's choice; Local's
answer is an internal failure rather than a behavior to copy, so this is level
3.

A null entry in `TransactGetItems` is not affected: Local rejects it with a
`ValidationException`, and minidyn copies that text.

## Decision

minidyn decodes a null entry as an item that sets no operation and answers what
Local answers for one: a `ValidationException`, "Invalid Request:
TransactWriteRequest should contain Delete or Put or Update request", in the
position of the entry among the per-item checks (#291).

The alternatives were considered and rejected:

- **Answer `InternalFailure` like Local.** It tells the caller nothing and
  invites a retry of a request that cannot work.
- **A new text.** The no-operation text already says what is wrong.

## Consequences

**Positive.** A test that sends a null entry gets an error it can act on.

**Negative.** A caller that depends on Local's 500 sees a 400. The text of real
DynamoDB for this request is unverified (#224).

**Neutral.** The decoding of a null entry as an empty one is the Go JSON
decoder's, so the server needs no special case.

## References

- `e2e/README.md` (Intentional divergences), `TestE2E_TransactWriteNullEntry`
- `docs/architecture.md` (D1, D13)
- #291, #319, #224
