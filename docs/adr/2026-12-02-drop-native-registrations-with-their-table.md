# Drop native registrations with their table, and let SetInterpreter take any Interpreter

**Status:** Accepted

## Context

Two bugs in the native interpreter, both found while reviewing #250
(`2026-11-22-share-interpreter-settings-by-pointer-and-lock-native-registration.md`):

- **#297.** `aws-v2/client` `SetInterpreter(i interpreter.Interpreter)` asserted `i` to
  `*interpreter.Native` and panicked on any other implementation, because
  `core.Table.NativeInterpreter` was the concrete type. The signature promised an interface
  that only one type satisfied, against D5. #299 kept the assertion
  (`git show origin/main:aws-v2/client/client.go`, `SetInterpreter`) and added a nil check.
- **#298.** `Native` keys its matchers and updaters by table name. `DeleteTable` and `Reset`
  removed the table but not its entries, so a table created again under the same name
  inherited them, and a test that registered an override leaked it into the next test.

This ADR replaces only the field-type part of
`2026-11-22-share-interpreter-settings-by-pointer-and-lock-native-registration.md`; that
ADR's sharing by pointer and its registration lock still hold.

`core` is not supported API (`2026-11-23-treat-core-and-internal-packages-as-unsupported-api.md`).
The front ends are.

## Decision

1. `core.Table.NativeInterpreter` is an `interpreter.Interpreter`. `core` reaches the other
   methods of `*Native` through optional interfaces declared in `interpreter`:
   `MatcherLookup` (`HasMatcher`), `UpdaterLookup` (`HasUpdater`) and `TableForgetter`
   (`ForgetTable`). An interpreter without them gets the normal syntax checks and keeps its
   state when a table goes. `SetInterpreter` accepts any `Interpreter`; a nil interface or a
   nil `*Native` still panics at the call, not later inside `Match`. `GetNativeInterpreter`
   keeps returning `*Native`, and returns `nil` when the interpreter that was set is not one.
2. A registration lives as long as its table. `DeleteTable` (both front ends) and `Reset`
   (server) call `Table.ForgetNativeRegistrations`, which calls `ForgetTable`. A failed
   `DeleteTable` changes nothing. `ClearTable` and `ClearAllTables` keep the registrations:
   the table stays, and tests clear data between cases without registering again.

The alternatives were considered and rejected:

- **Per client, until cleared.** Keeps the leak: the registration would outlive the table it
  was written for.
- **Document the current behavior.** The issue offers it. It leaves a silent source of
  order-dependent tests.
- **Drop them in `ClearTable` too.** The issue says "possibly". Clearing leaves the table in
  place, and the common test setup registers once and clears between cases; dropping would
  break it with no leak to fix.
- **Make `GetNativeInterpreter` return the interface.** It would break the README flow
  `GetNativeInterpreter().AddUpdater(...)`.
- **Add `HasMatcher`, `HasUpdater` and `ForgetTable` to `Interpreter`.** It would force every
  implementation to carry them, and break existing ones.

## Consequences

**Positive.** `SetInterpreter` has no hidden type requirement. A table created again starts
without the old overrides.

**Negative.** A behavior break for callers of the front ends: a test that registered matchers
or updaters, then deleted or reset and created the table again, and still expected them, must
register again after creating the table. `GetNativeInterpreter` can return `nil`. The exported
type of `core.Table.NativeInterpreter` changed (unsupported API).

**Neutral.** A `Native` shared by two clients forgets a table name for both when either
deletes its table of that name.

## References

- `interpreter/native.go` — `ForgetTable`
- `interpreter/interpreter.go` — the optional interfaces
- `core/table.go` — `NativeInterpreter`, `ForgetNativeRegistrations`
- `docs/architecture.md` — D13
- #297, #298, #250, #299
