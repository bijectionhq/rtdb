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
* Check crate layering against `dev/architecture/README.md` before adding any dependency edge.
* `dev/lint-vocabulary.sh` is available for additional advisory vocabulary, crate-graph and verification shell checks.

## When disk space runs low

When local free disk space drops below 10 GB, do not stop or wait: launch a subagent whose only job is to make space aggressively on the local disk, then continue.
It deletes regenerable output first (build `target/` directories, `.lake` builds, caches, `node_modules`, stale logs), then clean worktrees whose commits are already on `origin/main`.
It never deletes source, unpushed commits, uncommitted work, or another session's running worktree.

See developer documentation in `dev/`: `dev/CODING.adoc` carries the conventions code is held to, `dev/README.adoc` covers setup and tooling, and `dev/architecture/` carries the crate taxonomy and subsystem architecture records.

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
* No workarounds, no hacks, no quick wins.
  Always aim for the endgame: the best design in the abstract, even when it carries higher complexity.

## Allium specs

Every RTDB subsystem has one behavioural specification at `spec/<subsystem>.allium` (with system guarantees and `RTDB.Env` premises in `spec/rtdb.allium`), whose file stem names both the Lean namespace `RTDB.<Subsystem>` and the architecture record `dev/architecture/<subsystem>.md`; read and update the owning `spec/<subsystem>.allium` in the same commit when behaviour changes.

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

* Push completed work directly to `origin/main`. Do not create pull requests.
* Every agent session MUST ensure the pre-push hook is installed by running `git config core.hooksPath dev/hooks` once per clone. Agents MUST NOT bypass the hook, including with `--no-verify`. If the static check fails, fix the failure or stop and report it.
* Isolate work in a branch or worktree, rebase onto freshly fetched `origin/main`, preserve concurrent commits, and push without `--force`.
* Consult `.claude/skills/rtdb-git/SKILL.md` before resolving rebase conflicts.
