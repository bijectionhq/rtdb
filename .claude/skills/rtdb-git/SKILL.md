---
name: rtdb-git
description: RTDB's branch-level git practices — why history stays linear, what a rebase conflict risks and how to resolve one safely, and how completed work lands on main. Read this before rebasing a branch, resolving a conflict, or landing work on main.
---

# Git practices in RTDB

Read this before you rebase a branch, resolve a conflict, or land changes on `main`.

Interpret MUST, MUST NOT, SHOULD, SHOULD NOT, MAY per RFC 2119.

## Prefer a linear history

Linear history is easier to reason about and to bisect, so **rebase worktree branches onto freshly fetched `origin/main` rather than merging `main` into the branch**.

## A rebase conflict is where a fix gets silently reverted

**The real risk in a conflict is not textual overlap — it is reverting a fix that landed on `main` after the branch forked.**

For each conflicting file:

1. Run `git log <merge-base>..origin/main -- <file>` to inspect intervening commits.
2. Preserve the intent of every landed fix on `main` alongside your branch's change.
3. Trace the affected code path end to end after resolving markers.

## Landing work

* Push completed commits directly to `origin/main` with a non-force push after rebasing onto fresh `origin/main`.
* Every agent session MUST ensure the pre-push hook is installed by running `git config core.hooksPath dev/hooks` once per clone.
* Push from a clean checkout of the commit being sent. If the hook reports a static check failure, fix it or stop and report it.
* Never use `--force`, `--no-verify` or any other hook bypass.
* Keep commits small, conventional, and one logical move or behaviour change each.
