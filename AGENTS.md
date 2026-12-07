# Agents

**Before doing any task, pull and sync your tree to upstream `main`: run `git fetch origin`, then rebase your branch onto `origin/main` (or create your worktree from freshly fetched `origin/main`). Never read, audit or change a stale checkout.**

NOTE to humans: keep this file to instructions for AI agents; put human-facing developer material in `dev/README.adoc` or `dev/CODING.adoc`.

Interpret MUST, MUST NOT, SHOULD, SHOULD NOT, MAY, etc. per RFC 2119.

## Workspace and Cargo workflow

RTDB is a Rust workspace built with Cargo.

* Keep Rust verification targeted to the crate and behaviour you changed:
  `cargo test --locked -p <crate> <filter>`
* Do not run `--workspace` builds or tests, long simulation sweeps, or benchmarks unless explicitly requested for the current task.
* Do not re-run a test that already passed on unchanged code, and do not build or test for documentation, spec or comment-only changes.
* Still write the regression tests a change needs, in the same commit as the change.
  Report anything you did not run as unverified; never describe unexecuted tests as passing.
* Check crate layering against `dev/doc/crate-graph-target.md` before adding any dependency edge.
* Run `dev/lint-vocabulary.sh` before every push.

See developer documentation in `dev/`: `dev/CODING.adoc` carries the conventions code is held to, `dev/README.adoc` covers setup and tooling, and `dev/doc/` carries architecture and design documents.

We develop using tidy-first methodology — separate equivalence changes (moves, renames, extractions) from behaviour changes in distinct commits.
Make illegal states unrepresentable: prefer sealed enums, narrow port traits, and explicit construction over runtime flags or fallback arms.

## Commit conventions

* Use conventional commits: `feat:`, `fix:`, `refactor:`, `tidy:`, `build:`, `test:`, `docs:`, `dev:`.
* Use scopes in parentheses where relevant, e.g. `fix(writer):`, `refactor(value):`, `feat(sql):`.
* Use `feat:` only for user-visible functionality; internal seams and restructurings are `refactor:` or `tidy:`.
* Use `!` only for breaking changes on a shipped user-facing surface.
* Include tests and doc/spec updates in the same commit as the change they cover.

## Stakes

RTDB is deployed as critical infrastructure.

* When you change an interface, grep for every consumer across the entire workspace, not just the crate you edited.
* Make hard cutovers: leave no shims, compatibility aliases, or dead fallback branches.

## Allium specs

`.allium` files are behavioural specifications of RTDB's subsystems — entities, rules, invariants, contracts and surfaces.
Before making an architectural claim or changing behaviour covered by a spec, read the corresponding spec and update it in the same commit when behaviour changes.

A spec states the aim, and what it does not state, it excludes.
Put rationale comparing against rejected alternatives in commit messages, not specs.

| Spec | Covers |
| --- | --- |
| `allium/live-index.allium` | In-memory staging of transactions before block flush, transaction lifecycle, snapshot visibility, and the apply pipeline. |
| `allium/database-lifecycle.allium` | Per-database lifecycle on a node — attachment, detachment, and name resolution. |
| `allium/log-processor-lifecycle.allium` | Log replication leadership, promotion steps, term fencing, and log obligations. |
| `allium/memory-hash-trie.allium` | Immutable in-memory hash trie indexing rows by IID within a live table. |
| `allium/rtdb-multi.allium` | Cell control plane — `Standing` in the head annex, `LifecycleDesk`/`LifecycleActs`, `Residency`/`Tenancy`, `DueRunner` (X7 lease releases, X12 source wakes, row deadlines), per-process `Membership`/`PoolMembership`, `PoolFeed` over keeper advances, and class-based `RegisterFamily` layout. |
| `dev/doc/db.allium` | End-to-end database processing model, log records, catalogs, and compaction flow. |
| `dev/doc/tx.allium` | Connection-level transaction lifecycle, access modes, read basis, and pgwire/Flight SQL semantics. |
| `dev/doc/trie-cat.allium` | Per-table trie catalog state machine and supersession by compaction. |
| `dev/doc/compaction.allium` | Coordination-free compaction job selection and merge algorithm. |
| `dev/doc/gc.allium` | Trie garbage collection and deletion publication. |
| `dev/doc/ordered-index.allium` | Ordered secondary indexes, checkpoint chains, and tail replay. |
| `dev/doc/fts.allium` | Full-text search derived artefacts and bitemporal candidate narrowing. |
| `dev/doc/source.allium` | External source ingestion contract (generic core and PostgreSQL specialization). |

## Style

* Use sentence-per-line in documentation and `.allium` files so diffs stay clean.
* In tests, let the test name and assertions carry intent instead of redundant prose comments.
* For errors, use RTDB's typed anomaly and refusal kinds, never ad-hoc string codes.

## Object roles and boundaries

Consult `.claude/skills/rtdb-object-boundaries/SKILL.md` whenever deciding where state belongs, splitting or merging types, introducing a loop or watch channel, or changing module boundaries.

Every object is an Active Object (owns a `tokio::select!`), a Passive Object (completes on the caller's task), or a Monitor Object (passive state that callers wait on).
One object holds one role.

## Running tests

Consult `.claude/skills/rtdb-testing/SKILL.md` for Cargo test commands, whole-system simulation seed replay, and black-box `rtdb-acceptance` runs.

## Landing changes

* Push completed work directly to `origin/main` after the required checks pass; do not create pull requests.
* Isolate work in a branch or worktree, rebase onto freshly fetched `origin/main`, preserve concurrent commits, and push without `--force`.
* Consult `.claude/skills/rtdb-git/SKILL.md` before resolving rebase conflicts.
