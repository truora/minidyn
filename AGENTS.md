# Minidyn — Agent Guidelines

Minidyn is an in-memory Amazon DynamoDB testing library written in Go (`github.com/truora/minidyn`).

## Canonical configuration

All agent configuration lives in **`.agents/`** (editor-agnostic). Editor-specific entry points symlink or reference this directory:

| Editor | Entry point |
|--------|-------------|
| Any | `AGENTS.md` (this file) |
| Cursor | `.cursor/` → `.agents/` |
| Claude Code | `CLAUDE.md`, `.claude/` → `.agents/` |
| GitHub Copilot | `.github/copilot-instructions.md` |

| Path | Purpose |
|------|---------|
| `.agents/rules/workflow.mdc` | Mandatory workflow: TDD, verification, project structure |
| `.agents/skills/` | Task-specific skills (TDD, commits, E2E parity, releases) |
| `.agents/agents/qa-engineer.md` | QA sub-agent: tests, lint, coverage gate |

**Read `.agents/rules/workflow.mdc` first** — it defines the implementation flow, debugging rules, and when to invoke skills and sub-agents.

**Then read [`docs/architecture.md`](docs/architecture.md)** before implementing a feature or fix — it describes the layers, the design decisions (parity reference, validation order, error format, interpreter object model, caching, locking, atomicity, key encoding) and a checklist to review a change against.

## Skills

Discover skills progressively — only read a skill when it is directly relevant:

- `defining-minidyn-tdd` — TDD workflow for features, bugs, refactors
- `writing-minidyn-e2e-parity-tests` — DynamoDB Local vs minidyn parity tests
- `writing-minidyn-commits` — commit message format
- `releasing` — cut a release (Keep a Changelog, tags, draft GitHub release)
- `reviewing-minidyn-pr-comments` — go through PR review comments one at a time, decide each with the maintainer, then implement and ask before pushing or replying

## Verification

After implementation, invoke the **qa-engineer** sub-agent (see `.agents/agents/qa-engineer.md`) before treating work as merge-ready.

## Key constraints

- Go 1.27; no external services required for unit tests
- **Never** modify `e2e/` tests to make them pass — they are parity references only
- `server/requests.go` is generated — run `go run ./tools/generate_requests` when input shapes change
- Every package must contain a `doc.go` file
- **Architectural changes require an ADR** in the same pull request: a new or changed decision in `docs/architecture.md`, a new package, layer or front end, a new runtime dependency, a breaking API change, or a deliberate divergence from DynamoDB. Name it `docs/adr/YYYY-MM-DD-short-title.md` using the creation date (no sequence numbers). Sections: Title, Status, Context, Decision, Consequences. See [`docs/adr/README.md`](docs/adr/README.md).
- The full parity suite takes tens of minutes; `go run ./tools/run-e2e -shards auto -count=1` runs it in parallel shards, each with its own DynamoDB Local (see [`e2e/README.md`](e2e/README.md)). CI runs it as the `e2e` job, one `-shard i/N` per matrix entry
- Error messages start with DynamoDB's exact text; minidyn-only detail goes after ` | ` via `types.WithDetail` / `types.Detail` (see D4 in [`docs/architecture.md`](docs/architecture.md)). The parity normalizer strips from the last ` | `.
