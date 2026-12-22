#!/usr/bin/env bash
set -euo pipefail

# Manage reusable canonical worktree slots (/tmp/wt-<repo>-{1..N}) so parallel
# agents never collide and Cargo/sccache reuse identical CARGO_MANIFEST_DIR paths.

usage() {
  cat >&2 <<'EOF'
Usage:
  dev/worktree-slot.sh acquire <branch> [base-ref]
  dev/worktree-slot.sh release <slot-path>
  dev/worktree-slot.sh list

Environment overrides:
  WORKTREE_SLOT_ROOT          Base directory for slots (default: /tmp)
  WORKTREE_SLOT_COUNT         Number of slots (default: 8)
  WORKTREE_SLOT_REPO          Override repo slug (default: main repo basename)
  WORKTREE_SLOT_OWNER_PID     PID recorded in lock metadata (default: $PPID)
  WORKTREE_SLOT_NO_FETCH      Set to 1 to skip `git fetch origin`
  WORKTREE_SLOT_MIN_FREE_GIB  Prune slot target/ on release below this free GiB (default: 15)
EOF
  exit 2
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_TOP="$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel)"
COMMON_GIT_DIR="$(cd "$REPO_TOP" && cd "$(git rev-parse --git-common-dir)" && pwd -P)"
MAIN_REPO="$(dirname "$COMMON_GIT_DIR")"
REPO_SLUG="${WORKTREE_SLOT_REPO:-$(basename "$MAIN_REPO")}"
SLOT_ROOT_RAW="${WORKTREE_SLOT_ROOT:-/tmp}"
mkdir -p "$SLOT_ROOT_RAW"
SLOT_ROOT="$(cd "$SLOT_ROOT_RAW" && pwd -P)"
SLOT_COUNT="${WORKTREE_SLOT_COUNT:-8}"
MIN_FREE_GIB="${WORKTREE_SLOT_MIN_FREE_GIB:-15}"

slot_dir_for() {
  printf '%s/wt-%s-%s\n' "$SLOT_ROOT" "$REPO_SLUG" "$1"
}

lock_dir_for() {
  printf '%s/wt-%s-%s.lock\n' "$SLOT_ROOT" "$REPO_SLUG" "$1"
}

is_worktree_safe_to_reuse() {
  local wt="$1"
  [[ -d "$wt" ]] || return 0
  git -C "$wt" rev-parse --is-inside-work-tree >/dev/null 2>&1 || return 1
  if [[ -n "$(git -C "$wt" status --porcelain --untracked-files=normal 2>/dev/null)" ]]; then
    return 1
  fi
  if git -C "$wt" rev-parse --verify -q origin/main >/dev/null 2>&1; then
    git -C "$wt" merge-base --is-ancestor HEAD origin/main >/dev/null 2>&1 || return 1
  fi
  return 0
}

read_meta_field() {
  local meta="$1" key="$2"
  [[ -f "$meta" ]] || return 0
  awk -F= -v k="$key" '$1 == k { print substr($0, length(k) + 2); exit }' "$meta"
}

pid_alive() {
  local p="$1"
  [[ -n "$p" && "$p" =~ ^[0-9]+$ ]] && kill -0 "$p" 2>/dev/null
}

free_gib_at() {
  local path="$1"
  df -Pk "$path" | awk 'NR==2 { printf "%d\n", int($4 / 1048576) }'
}

cmd_acquire() {
  local branch="${1:-}"
  local base_ref="${2:-origin/main}"
  [[ -n "$branch" ]] || usage

  if [[ "${WORKTREE_SLOT_NO_FETCH:-0}" != "1" ]]; then
    git -C "$MAIN_REPO" fetch origin --quiet
  fi
  git -C "$MAIN_REPO" worktree prune

  local owner_pid="${WORKTREE_SLOT_OWNER_PID:-$PPID}"
  local i wt lock meta lock_owner
  for ((i = 1; i <= SLOT_COUNT; i++)); do
    wt="$(slot_dir_for "$i")"
    lock="$(lock_dir_for "$i")"
    meta="$lock/meta"

    if ! mkdir "$lock" 2>/dev/null; then
      lock_owner="$(read_meta_field "$meta" owner_pid)"
      if [[ -n "$lock_owner" ]] && ! pid_alive "$lock_owner"; then
        if is_worktree_safe_to_reuse "$wt"; then
          rm -rf "$lock"
          mkdir "$lock" 2>/dev/null || continue
        else
          continue
        fi
      else
        continue
      fi
    fi

    # Write lock metadata immediately so concurrent readers see an active owner.
    {
      printf 'owner_pid=%s\n' "$owner_pid"
      printf 'branch=%s\n' "$branch"
      printf 'slot_path=%s\n' "$wt"
      printf 'acquired_at=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    } > "$meta"

    if [[ -d "$wt" ]]; then
      if ! is_worktree_safe_to_reuse "$wt"; then
        rm -rf "$lock"
        continue
      fi
      git -C "$wt" checkout --detach "$base_ref" >/dev/null 2>&1
    else
      git -C "$MAIN_REPO" worktree add --detach "$wt" "$base_ref" >/dev/null 2>&1
    fi

    if ! git -C "$wt" checkout -B "$branch" "$base_ref" >/dev/null 2>&1; then
      rm -rf "$lock"
      echo "worktree-slot: failed to check out branch '$branch' in $wt (already checked out elsewhere?)" >&2
      exit 1
    fi

    if [[ -d "$wt/dev/hooks" ]]; then
      git -C "$wt" config core.hooksPath dev/hooks
    fi

    printf '%s\n' "$wt"
    return 0
  done

  echo "worktree-slot: all $SLOT_COUNT slots under $SLOT_ROOT/wt-$REPO_SLUG-* are busy or hold unpushed work" >&2
  exit 1
}

cmd_release() {
  local raw="${1:-}"
  [[ -n "$raw" ]] || usage
  local wt
  if [[ -d "$raw" ]]; then
    wt="$(cd "$raw" && pwd -P)"
  else
    wt="$raw"
  fi

  local lock="${wt}.lock"
  if [[ -d "$wt" ]] && is_worktree_safe_to_reuse "$wt"; then
    if git -C "$wt" rev-parse --verify -q origin/main >/dev/null 2>&1; then
      git -C "$wt" checkout --detach origin/main >/dev/null 2>&1 || true
    fi
    local avail_gib
    avail_gib="$(free_gib_at "$wt")"
    if [[ -d "$wt/target" && "$avail_gib" -lt "$MIN_FREE_GIB" ]]; then
      rm -rf "$wt/target"
    fi
  fi
  rm -rf "$lock"
}

cmd_list() {
  local i wt lock meta owner branch state
  for ((i = 1; i <= SLOT_COUNT; i++)); do
    wt="$(slot_dir_for "$i")"
    lock="$(lock_dir_for "$i")"
    meta="$lock/meta"
    if [[ -d "$lock" ]]; then
      owner="$(read_meta_field "$meta" owner_pid)"
      branch="$(read_meta_field "$meta" branch)"
      if pid_alive "$owner"; then
        state="LOCKED(pid=$owner,branch=$branch)"
      elif is_worktree_safe_to_reuse "$wt"; then
        state="STALE-CLEAN(pid=$owner,branch=$branch)"
      else
        state="STALE-DIRTY(pid=$owner,branch=$branch)"
      fi
    elif [[ -d "$wt" ]]; then
      if is_worktree_safe_to_reuse "$wt"; then
        state="FREE-WARM"
      else
        state="UNMANAGED-DIRTY"
      fi
    else
      state="FREE-EMPTY"
    fi
    printf '%s\t%s\n' "$wt" "$state"
  done
}

case "${1:-}" in
  acquire) shift; cmd_acquire "$@" ;;
  release) shift; cmd_release "$@" ;;
  list)    shift; cmd_list "$@" ;;
  *)       usage ;;
esac
