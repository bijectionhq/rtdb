#!/usr/bin/env bash
set -euo pipefail

# Regression tests for dev/worktree-slot.sh and repo sccache hygiene.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

# 1. Build a tiny local bare origin + clone to test slot acquire/release/reuse/safety.
ORIGIN="$TMP_DIR/origin.git"
CLONE="$TMP_DIR/repo"
SLOTS="$TMP_DIR/slots"
git init --bare -b main "$ORIGIN" >/dev/null 2>&1
git clone "$ORIGIN" "$CLONE" >/dev/null 2>&1
git -C "$CLONE" config user.email test@example.com
git -C "$CLONE" config user.name Test
mkdir -p "$CLONE/dev"
cp "$SCRIPT_DIR/worktree-slot.sh" "$CLONE/dev/worktree-slot.sh"
chmod +x "$CLONE/dev/worktree-slot.sh"
echo "hello" > "$CLONE/README.md"
git -C "$CLONE" add README.md dev/worktree-slot.sh
git -C "$CLONE" commit -m "init" >/dev/null 2>&1
git -C "$CLONE" push -u origin main >/dev/null 2>&1

export WORKTREE_SLOT_ROOT="$SLOTS"
export WORKTREE_SLOT_REPO="probe"
export WORKTREE_SLOT_COUNT=4
export WORKTREE_SLOT_NO_FETCH=1
export WORKTREE_SLOT_OWNER_PID="$$"

# Acquire slot 1 and slot 2 concurrently without collision.
WT1="$("$CLONE/dev/worktree-slot.sh" acquire feat/one origin/main)"
WT2="$("$CLONE/dev/worktree-slot.sh" acquire feat/two origin/main)"
[[ "$WT1" == *"/wt-probe-1" ]] || { echo "expected slot 1, got $WT1" >&2; exit 1; }
[[ "$WT2" == *"/wt-probe-2" ]] || { echo "expected slot 2, got $WT2" >&2; exit 1; }
[[ "$WT1" != "$WT2" ]] || { echo "slots collided" >&2; exit 1; }

# Release slot 1 and verify next acquire reuses the exact canonical slot 1 path.
"$CLONE/dev/worktree-slot.sh" release "$WT1"
WT1_AGAIN="$("$CLONE/dev/worktree-slot.sh" acquire feat/three origin/main)"
[[ "$WT1_AGAIN" == "$WT1" ]] || { echo "expected reuse of $WT1, got $WT1_AGAIN" >&2; exit 1; }

# Simulate a crashed session with uncommitted work in slot 1: must NOT be wiped!
echo "dirty" >> "$WT1_AGAIN/README.md"
sed -i.bak 's/^owner_pid=.*/owner_pid=999999/' "${WT1_AGAIN}.lock/meta"
rm -f "${WT1_AGAIN}.lock/meta.bak"
WT3="$("$CLONE/dev/worktree-slot.sh" acquire feat/four origin/main)"
[[ "$WT3" == *"/wt-probe-3" ]] || { echo "expected dirty slot 1 to be skipped -> slot 3, got $WT3" >&2; exit 1; }
grep -q "dirty" "$WT1_AGAIN/README.md" || { echo "dirty slot 1 was unexpectedly modified!" >&2; exit 1; }

# Clean slot 1 and verify dead-PID lock is automatically reclaimed.
git -C "$WT1_AGAIN" checkout -- README.md
WT1_RECLAIMED="$("$CLONE/dev/worktree-slot.sh" acquire feat/five origin/main)"
[[ "$WT1_RECLAIMED" == "$WT1" ]] || { echo "expected dead clean slot 1 reclaimed, got $WT1_RECLAIMED" >&2; exit 1; }

"$CLONE/dev/worktree-slot.sh" release "$WT1_RECLAIMED"
"$CLONE/dev/worktree-slot.sh" release "$WT2"
"$CLONE/dev/worktree-slot.sh" release "$WT3"

# 2. Verify repo sccache hygiene: no `relative = true` [env] entries in .cargo/config.toml.
if [[ -f "$REPO_ROOT/.cargo/config.toml" ]]; then
  if grep -Eq 'relative[[:space:]]*=[[:space:]]*true' "$REPO_ROOT/.cargo/config.toml"; then
    echo "FAIL: .cargo/config.toml contains a relative = true env entry, which poisons sccache Rust keys across worktrees" >&2
    exit 1
  fi
fi

# 3. Verify DST runner does not inject an absolute CARGO_TARGET_DIR.
for runner in "$REPO_ROOT/verification/simulation/run.py" "$REPO_ROOT/dev/run-dst-fleet.py" "$REPO_ROOT/verification/dst/run.py"; do
  if [[ -f "$runner" ]]; then
    if grep -Eq 'CARGO_TARGET_DIR=str\(' "$runner"; then
      echo "FAIL: $runner sets an absolute CARGO_TARGET_DIR, which breaks cross-worktree sccache hits" >&2
      exit 1
    fi
  fi
done

echo "worktree-slot & sccache hygiene tests: OK"
