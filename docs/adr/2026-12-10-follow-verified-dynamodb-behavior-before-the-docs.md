# Follow behavior verified on real DynamoDB before the documentation and DynamoDB Local

**Status:** Proposed

## Context

[`2026-11-07-follow-the-aws-docs-before-dynamodb-local.md`](2026-11-07-follow-the-aws-docs-before-dynamodb-local.md)
(D1) makes the AWS documentation the first reference and DynamoDB Local the
second. Where they disagree, minidyn follows the documentation and records an
intentional divergence. That ADR noted that none of the divergences had been
verified against real DynamoDB (#224).

On 2026-12-10 every open case of #224 was sent to real DynamoDB in us-east-2 with
`tools/probe-real`. The results are in
[`docs/verification/real-dynamodb-2026-12-10.md`](../verification/real-dynamodb-2026-12-10.md).
They show that the documentation is not a reliable tiebreaker:

- **#153, the case that settled D1, has no single answer.** When a table Query
  page ends on an inclusive bound, real DynamoDB omits `LastEvaluatedKey`, as
  Local does, and rejects that key as an `ExclusiveStartKey`. At the end of a
  partition it returns the key only sometimes.
- **`CONVERT` (#338) is on the reserved-word list but not reserved.** Real
  DynamoDB accepts it everywhere, as Local does.
- **The 1 MiB expression limit (#386) is enforced.** The Constraints page does
  not list it; real DynamoDB applies it as Local does.
- **Several documented-but-silent choices match neither engine.** Examples:
  nested `UPDATED_NEW` returns only the written paths, and a transactional
  `ConditionCheck` bills the write units of the item's size.
- **Others confirm minidyn.** Examples: trimmed trailing zeros, batch and
  transaction billing, token expiry, enum rejections.

A choice made "because the documentation says so" can therefore be wrong in a
way neither the documentation nor Local reveals. A user who tests against minidyn
then fails in production, which is the outcome D1 meant to prevent.

The first pass sent most requests once. A second pass repeated them, and it
corrected four of the first pass's conclusions:

- **Scan billing:** a Scan bills per partition, not per item.
- **`LastEvaluatedKey`:** with `ConsistentRead`, it is not always returned at
  the end of a partition.
- **BatchGetItem:** when one table is named by name and by ARN, which entry it
  keeps is random.
- **Validation order:** which of two invalid key attributes is reported is
  random.

A single request is not a record of behavior.

## Decision

minidyn copies DynamoDB, in this order of authority:

0. **Behavior observed on real DynamoDB and recorded.** A record is a
   `tools/probe-real` case kept under `docs/verification/`. It holds every
   request and response with its date, and it must meet three conditions:
   - each claim is repeated: at least 3 times, 10 for an order between errors,
     20 for anything that could be random, and 3 times a minute apart for a 5xx;
   - a control fails alone wherever a probe pits one error against another;
   - the data separates the rules in question, for example item sizes that
     per-item and per-partition billing price differently.
1. The AWS documentation (API reference and developer guide), where no record
   exists.
2. DynamoDB Local, where the documentation is silent.
3. minidyn's own choice, only when none of these decides. The choice is
   commented at the site and covered by a unit test.

The new level is numbered 0 so that the existing references to "D1 level 3"
(minidyn's own choice) in code, tests and documents keep their meaning.

A divergence from Local still goes under "Intentional divergences" in
`e2e/README.md`, with a parity test that asserts each engine. It now cites the
real-DynamoDB record when one exists, and the documentation otherwise. A new
divergence that rests only on the documentation gets a probe case when the
cost of being wrong is high: data loss, silent wrong results, or a request
production accepts but minidyn rejects.

When the recorded behavior is non-deterministic, minidyn keeps a fixed choice of
its own (level 3). Examples are the order of a key's invalid attributes
(#305, #396) and the entry BatchGetItem keeps for a table named twice (#348).
Where one of real DynamoDB's answers is always legal, minidyn picks that one.
For example, a `LastEvaluatedKey` only when another item follows (#153).

A deliberate, documented limitation stays a minidyn choice even when real
DynamoDB differs. The rejection of the legacy parameters
([`2026-12-05-reject-legacy-request-parameters.md`](2026-12-05-reject-legacy-request-parameters.md))
is such a choice, and its error says so.

The alternatives were considered and rejected:

- **Keep the documentation first.** The records show cases where following the
  documentation makes minidyn reject or answer what production does not.
- **Run the parity suite against real DynamoDB instead of Local.** It needs
  credentials, costs money, and takes minutes per index operation. It cannot
  run in CI on every pull request. Local stays the per-run reference, and real
  DynamoDB is checked case by case.
- **Follow real DynamoDB only for outcomes and keep minidyn's texts.** Error
  texts are part of what users assert on (D4). A recorded text is a better
  reference than a borrowed one.

## Consequences

**Positive.**

- minidyn's divergences from Local are backed by evidence, not by a reading of
  the documentation.
- The verification page doubles as a list of follow-up fixes.

**Negative.**

- Records age: DynamoDB can change. A record states its date, and an old one
  should be re-run (`go run ./tools/probe-real -case ...`) before a fix relies
  on it.
- Probing needs an AWS account. The tool works with any profile and region; the
  2026-12-10 run used the maintainer's account.
- Several entries under "Intentional divergences" now contradict their record.
  Each is tracked as a follow-up issue until it is fixed.

**Neutral.**

- `tools/probe-real` is a new package. It is a developer tool, not part of the
  library, and nothing imports it.
- DynamoDB Local remains the reference that the e2e suite compares against on
  every run.

## References

- `tools/probe-real`: the probe tool and its cases
- `docs/verification/real-dynamodb-2026-12-10.md`: the results, one row per case
- `docs/verification/real-dynamodb-2026-12-10/`: the records
- `docs/architecture.md`: the decision this changes (D1)
- [`2026-11-07-follow-the-aws-docs-before-dynamodb-local.md`](2026-11-07-follow-the-aws-docs-before-dynamodb-local.md)
- #153, #211, #224, #305, #338, #348, #386, #396
