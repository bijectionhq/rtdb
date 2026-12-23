#!/usr/bin/env python3
"""Plan what a commit still has to build, test and prove, in dependency order, and split it between machines.

A check is a crate, a Lean module, a Verus unit or area, a TLA+ suite, a Link area or a gate over the whole estate.
`--since REV` keeps the checks that read a file which changed after REV, the last commit that was verified. Without it
every check of the estate is in the queue. The gates always are.

First comes the preflight: the few quick checks without which no check of a kind can pass, such as a lock file that fits
the manifests. Every shard runs them, and when one fails, the kind that it guards is blocked.

The order is bottom-up. The stages follow one another, and inside a stage a check comes after everything that it needs,
the one that blocks the most first. So the first failure is a cause and not a consequence.

`--shard k/N` keeps the part of machine k of N. Each stage is split by itself, by weight: the functions of a crate, the
declarations of a Lean module, the functions of a Verus unit times its baseline and controls, the mirrors and controls of
a Link area. The split depends on nothing but the commit, REV and N. N machines that name the same three therefore own
every other check once and exchange nothing. The plan ID covers all three, so compare it when in doubt.

`--emit-commands` prints a Bash script that runs the queue. A failure does not stop it. A check whose need did not build
is marked as blocked and is not run. A crate that builds and fails a test blocks nothing. The marks are files under
`$VERIFY_QUEUE_STATE` (default: `target/verify-queue`), so a second start of the script runs only what did not pass.
Machines that share that directory also see the failures of each other.

A proof that a proof cache record of any machine shows as passed leaves the queue after the split, so an old record can
not move a check from one shard to another. Crates, gates and the preflight leave no record.

This tool runs no build, test or proof. It is the same file in Bijection, RTDB and Logkeeper, like
`verify_queue_selftest.py`. `queue_estate.py`, beside `debt.py`, is each repository's own.

What it can not see: a crate that reads a file outside its folder through a path made at run time, and a Cargo workspace
other than the one at the root.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, dataclass, field
from graphlib import TopologicalSorter
import hashlib
from itertools import groupby
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
from typing import Any

HERE = Path(__file__).resolve().parent
TOOLS = next(path for path in (HERE / "gate", HERE / "rtdb", HERE) if (path / "debt.py").is_file())
sys.path.insert(0, str(TOOLS))
from debt import all_passed, cargo_needs, cargo_packages, read_entries, read_owed  # noqa: E402
from proof_cache import mirror_records  # noqa: E402

STAGES = ("preflight", "leaf crates", "core crates", "Lean", "leaf Verus", "composite Verus", "TLA+", "Link", "gates")
# These kinds are single commands of `queue_estate.py`. They weigh 1 and leave no record.
SINGLE = ("preflight", "gate")
EVERY_SHARD = 0
# How many proofs one command names. When it fails, each of them runs alone.
BATCH = 48
CARGO_PINS = {"Cargo.toml", "Cargo.lock", "rust-toolchain", "rust-toolchain.toml", ".cargo/config.toml"}

FUNCTION_RE = re.compile(r"\bfn\s+\w")
DECLARATION_RE = re.compile(
    r"^\s*(?:@\[[^\]]*\]\s*)?(?:(?:private|protected|public|noncomputable|unsafe|partial|local|scoped)\s+)*"
    r"(?:theorem|lemma|def|abbrev|instance|example|structure|inductive|class|opaque|axiom)\b", re.MULTILINE,
)
OUTSIDE_RE = re.compile(
    r'(?:\binclude(?:_str|_bytes)?!\s*\(\s*|#\[\s*path\s*=\s*)'
    r'(?:concat!\s*\(\s*env!\s*\(\s*"CARGO_MANIFEST_DIR"\s*\)\s*,\s*"/?(?P<crate>[^"]+)"|"(?P<file>[^"]+)")',
)
# A build script names what it reads from its crate's folder.
PARENT_PATH_RE = re.compile(r'"(\.\./[^"]+)"')


@dataclass
class Row:
    check: str
    stage: int
    level: int
    weight: int
    blocks: int
    needs: list[str]
    lines: list[int] = field(default_factory=list)
    shard: int = 1

    @property
    def kind(self) -> str:
        return self.check.partition("/")[0]


@dataclass(frozen=True)
class Crate:
    """The number of functions of a crate, and what it reads outside its own folder."""

    functions: int
    outside: frozenset[str]


def count_functions(text: str) -> int:
    return len(FUNCTION_RE.findall(text))


def count_declarations(text: str) -> int:
    return len(DECLARATION_RE.findall(text))


def git(root: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True, text=True).stdout


def git_paths(root: Path, command: str, *args: str) -> set[str]:
    return {path for path in git(root, command, "-z", *args).split("\0") if path}


def changed_since(root: Path, base: str) -> set[str]:
    """The files that differ between a commit and this checkout, with uncommitted and untracked ones."""
    return (git_paths(root, "diff", "--no-renames", "--name-only", base, "--")
            | git_paths(root, "ls-files", "--others", "--exclude-standard"))


def owner(path: str, folders: Mapping[str, str]) -> str | None:
    """The package whose folder holds the path most closely. `folders` maps a folder to its package."""
    parts = path.split("/")
    return next((folders[folder] for end in range(len(parts) - 1, -1, -1)
                 if (folder := "/".join(parts[:end])) in folders), None)


def package_folders(root: Path, packages: Mapping[str, Path]) -> dict[str, str]:
    return {"" if folder == root else folder.relative_to(root).as_posix(): name for name, folder in packages.items()}


def outside_reads(path: str, text: str, folder: str) -> set[str]:
    """The paths of the repository, outside the crate's folder, that one Rust source names."""
    found = set()
    for match in OUTSIDE_RE.finditer(text):
        base = folder if match["crate"] else os.path.dirname(path)
        found.add(os.path.normpath(os.path.join(base, match["crate"] or match["file"])))
    if path == os.path.join(folder, "build.rs"):
        found.update(os.path.normpath(os.path.join(folder, named)) for named in PARENT_PATH_RE.findall(text))
    return {read for read in found if folder and not read.startswith("..") and not f"{read}/".startswith(f"{folder}/")}


def read_crates(root: Path, packages: Mapping[str, Path]) -> dict[str, Crate]:
    folders = package_folders(root, packages)
    where = {name: folder for folder, name in folders.items()}
    functions = dict.fromkeys(packages, 0)
    outside: dict[str, set[str]] = {name: set() for name in packages}
    for path in sorted(git_paths(root, "ls-files", "--cached", "--others", "--exclude-standard", "--", "*.rs")):
        name = owner(path, folders)
        if name is None or not (root / path).is_file():
            continue
        text = (root / path).read_text(encoding="utf-8", errors="replace")
        functions[name] += count_functions(text)
        outside[name] |= outside_reads(path, text, where[name])
    return {name: Crate(functions[name], frozenset(outside[name])) for name in packages}


def reversed_needs(needs: Mapping[str, Iterable[str]]) -> dict[str, set[str]]:
    readers: dict[str, set[str]] = {}
    for check, needed in needs.items():
        for need in needed:
            readers.setdefault(need, set()).add(check)
    return readers


def affected_crates(
    changed: set[str], folders: Mapping[str, str], crates: Mapping[str, Crate],
    needs: Mapping[str, set[str]], test_needs: Mapping[str, set[str]],
) -> set[str]:
    """The crates that changed, that need a changed one to compile, or whose tests need one of those."""
    if changed & CARGO_PINS:
        return {f"crate/{name}" for name in crates}
    touched = {f"crate/{name}" for path in changed if (name := owner(path, folders))}
    touched |= {
        f"crate/{name}" for name, crate in crates.items()
        if any(path == read or path.startswith(f"{read}/") for read in crate.outside for path in changed)
    }
    readers = reversed_needs(needs)
    pending = list(touched)
    while pending:
        new = readers.get(pending.pop(), set()) - touched
        touched |= new
        pending.extend(new)
    # A crate does not change because its tests do, so nothing follows from a test alone.
    return touched | {check for check, needed in test_needs.items() if needed & touched}


def own_stage(check: str, needs: Mapping[str, set[str]]) -> int:
    kind = check.partition("/")[0]
    composite = any(need.startswith(f"{kind}/") for need in needs.get(check, ()))
    return STAGES.index({
        "preflight": "preflight",
        "crate": "core crates" if composite else "leaf crates",
        "lean": "Lean",
        "verus": "composite Verus" if composite else "leaf Verus",
        "tla": "TLA+",
        "link": "Link",
        "gate": "gates",
    }[kind])


def order(selected: set[str], needs: Mapping[str, set[str]], weight: Callable[[str], int]) -> list[Row]:
    """The selected checks, each after everything that it needs. A cycle raises `graphlib.CycleError`."""
    # A need that is not selected stands for what it needs itself.
    nearest: dict[str, set[str]] = {}
    rows: dict[str, Row] = {}
    for check in TopologicalSorter({**dict.fromkeys(selected, ()), **needs}).static_order():
        needed = {
            near for need in needs.get(check, ()) for near in ((need,) if need in selected else nearest[need])
        }
        nearest[check] = needed
        if check in selected:
            rows[check] = Row(
                check,
                stage=max([own_stage(check, needs), *(rows[need].stage for need in needed)]),
                level=max((rows[need].level + 1 for need in needed), default=0),
                weight=max(1, weight(check)),
                blocks=0,
                needs=sorted(needed),
            )
    readers = reversed_needs({check: row.needs for check, row in rows.items()})
    for check, row in rows.items():
        blocked: set[str] = set()
        pending = [check]
        while pending:
            new = readers.get(pending.pop(), set()) - blocked
            blocked |= new
            pending.extend(new)
        row.blocks = len(blocked)
    return sorted(rows.values(), key=lambda row: (row.stage, row.level, -row.blocks, row.check))


def assign(rows: list[Row], count: int) -> None:
    """Give each row a shard from 1 to `count`, stage by stage, because weights of two kinds do not compare.

    The preflight goes to every shard.

    The heaviest goes first. It goes to the shard that has the most of what it needs or blocks and still has room below
    the even share, otherwise to the lightest shard. So no shard gets more than the even share and one check, and related
    checks stay together.
    """
    placed: dict[str, int] = {}
    readers = reversed_needs({row.check: row.needs for row in rows})
    earlier = [0.0] * count
    for _, group in groupby(rows, key=lambda row: row.stage):
        stage = list(group)
        if stage[0].kind == "preflight":
            for row in stage:
                row.shard = EVERY_SHARD
            continue
        total = sum(row.weight for row in stage)
        loads = [0] * count
        for row in sorted(stage, key=lambda row: (-row.weight, row.check)):
            related = [0] * count
            for other in (*row.needs, *readers.get(row.check, ())):
                if other in placed:
                    related[placed[other]] += 1
            room = [shard for shard in range(count) if (loads[shard] + row.weight) * count <= total]
            chosen = min(room or range(count), key=lambda shard: (
                -related[shard] if room else 0, loads[shard], earlier[shard], shard,
            ))
            loads[chosen] += row.weight
            placed[row.check] = chosen
            row.shard = chosen + 1
        for shard, load in enumerate(loads):
            earlier[shard] += load / total


def plan_id(commit: str, since: str | None, count: int, rows: list[Row]) -> str:
    text = json.dumps([commit, since, count, [[row.check, row.shard, row.weight, row.needs] for row in rows]])
    return hashlib.sha256(text.encode()).hexdigest()[:16]


SCRIPT = r'''
set -u
cd "$(git rev-parse --show-toplevel)" || exit 2
if [ "$(git rev-parse HEAD)" != "$commit" ] || ! git diff --quiet HEAD --; then
  echo "this script is for a clean checkout of $commit" >&2
  exit 2
fi
state="${VERIFY_QUEUE_STATE:-$PWD/target/verify-queue}/$plan"
passed=0 failed=0 blocked=0

mark() {  # VERDICT CHECK
  mkdir -p "$(dirname "$state/$2")"
  echo "$1" > "$state/$2.mark"
  case $1 in pass) passed=$((passed + 1)) ;; blocked) blocked=$((blocked + 1)) ;; *) failed=$((failed + 1)) ;; esac
  echo "[verify-queue] $1 $2"
}

verdict() {  # CHECK
  if [ -e "$state/$1.mark" ]; then cat "$state/$1.mark"; fi
}

ready() {  # CHECK NEED...
  local check=$1 need
  shift
  if [ "$(verdict "$check")" = pass ]; then return 1; fi
  for need in "$@"; do
    case $(verdict "$need") in fail|blocked) mark blocked "$check"; return 1 ;; esac
  done
}

retry() {  # on standard input the checks of this script, whose failures in an earlier run count no more
  local check
  while read -r check; do
    case $(verdict "$check") in fail|red|blocked) echo retry > "$state/$check.mark" ;; esac
  done
}

crate() {  # CHECK BUILD TEST NEED...
  local check=$1 build=$2 test=$3
  shift 3
  ready "$check" "$@" || return 0
  if ! eval "$build" < /dev/null; then mark fail "$check"
  elif ! eval "$test" < /dev/null; then mark red "$check"
  else mark pass "$check"; fi
}

gate() {  # CHECK COMMAND
  ready "$1" || return 0
  if eval "$2" < /dev/null; then mark pass "$1"; else mark fail "$1"; fi
}

proofs() {  # COMMAND, and on standard input a line "CHECK|ARGUMENT|NEED..." for each proof
  local command=$1 check argument needs index=0 joined=""
  local checks=() arguments=() wants=()
  while IFS='|' read -r check argument needs; do
    ready "$check" $needs || continue
    checks+=("$check") arguments+=("$argument") wants+=("$needs")
    joined="$joined $argument"
  done
  if [ ${#checks[@]} -eq 0 ]; then return 0; fi
  if eval "$command$joined" < /dev/null; then
    for check in "${checks[@]}"; do mark pass "$check"; done
    return 0
  fi
  if [ ${#checks[@]} -eq 1 ]; then mark fail "${checks[0]}"; return 0; fi
  while [ "$index" -lt ${#checks[@]} ]; do
    check=${checks[$index]}
    if ready "$check" ${wants[$index]}; then
      if eval "$command ${arguments[$index]}" < /dev/null; then mark pass "$check"; else mark fail "$check"; fi
    fi
    index=$((index + 1))
  done
}
'''


def batches(rows: list[Row], run_parts: Callable[[str], tuple[str, str]]) -> Iterable[tuple[str, list[Row]]]:
    """The proofs that one command can name. Lake orders the modules of one build itself, no other tool does."""
    # Only a need of the same kind keeps two proofs apart. The other needs ran in an earlier stage.
    depth: dict[str, int] = {}
    for row in rows:
        inside = [depth[need] + 1 for need in row.needs if need in depth and need.startswith(f"{row.kind}/")]
        depth[row.check] = 0 if row.kind == "lean" else max(inside, default=0)

    def key(row: Row) -> tuple[int, str]:
        return depth[row.check], run_parts(row.check)[0]

    for (_, command), group in groupby(sorted(rows, key=key), key=key):
        members = list(group)
        for start in range(0, len(members), BATCH):
            yield command, members[start:start + BATCH]


def script(
    rows: list[Row], commit: str, plan: str, title: str, crate_command: Callable[[str], str],
    run_parts: Callable[[str], tuple[str, str]], singles: Mapping[str, str],
) -> str:
    lines = ["#!/usr/bin/env bash", f"# {title}", f"commit={commit}", f"plan={plan}", SCRIPT.strip("\n"), "",
             "retry << 'END'", *(row.check for row in rows), "END", ""]
    for stage, group in groupby(rows, key=lambda row: row.stage):
        members = list(group)
        lines.append(f"# {STAGES[stage]}: {len(members)}")
        for row in members:
            if row.kind == "crate":
                test = crate_command(row.check)
                build = test.replace("cargo test", "cargo build", 1)
                lines.append(shlex.join(["crate", row.check, build, test, *row.needs]))
            elif row.kind in SINGLE:
                lines.append(shlex.join(["gate", row.check, singles[row.check]]))
        for command, batch in batches([row for row in members if row.kind not in ("crate", *SINGLE)], run_parts):
            lines.append(f"proofs {shlex.quote(command)} << 'END'")
            lines.extend(f"{row.check}|{run_parts(row.check)[1]}|{' '.join(row.needs)}" for row in batch)
            lines.append("END")
        lines.append("")
    lines += [
        'echo "[verify-queue] $passed passed, $failed failed, $blocked blocked. Marks: $state"',
        '[ $((failed + blocked)) -eq 0 ]',
    ]
    return "\n".join(lines) + "\n"


def ledger_lines(estate: Any) -> dict[str, list[int]]:
    """The lines of VERIFY-DEBT.md whose entries owe each check. What owes a whole owes its parts."""
    names, parts = estate.names(), estate.parts()
    found: dict[str, list[int]] = {}
    for entry in read_entries(estate.LEDGER.read_text(encoding="utf-8").split("\n")):
        owed = read_owed(entry.text, names, estate).checks
        for check in {*owed, *(part for whole in owed for part in parts.get(whole, ()))}:
            found.setdefault(check, []).append(entry.start + 1)
    return found


def recorded_passes(estate: Any, checks: set[str], offline: bool) -> set[str]:
    proofs = {check for check in checks if check.partition("/")[0] not in ("crate", *SINGLE)}
    if not proofs:
        return set()
    if not offline:
        for prefix, *patterns in estate.RECORDS:
            if not mirror_records(prefix, *patterns):
                print(f"{prefix}: S3 was not read, so only results on this machine count", file=sys.stderr)
    return all_passed(proofs, estate.parts(), estate.passed(proofs))


def summary(rows: list[Row], count: int) -> Iterable[str]:
    yield f"{'stage':<16}{'checks':>7}{'weight':>9}" + "".join(f"{f'{shard}/{count}':>9}" for shard in range(1, count + 1))
    for stage, group in groupby(rows, key=lambda row: row.stage):
        members = list(group)
        loads = [sum(row.weight for row in members if row.shard in (EVERY_SHARD, shard)) for shard in range(1, count + 1)]
        yield f"{STAGES[stage]:<16}{len(members):>7}{sum(row.weight for row in members):>9}" + "".join(f"{load:>9}" for load in loads)


def shard_option(text: str) -> tuple[int, int]:
    match = re.fullmatch(r"([1-9]\d*)/([1-9]\d*)", text)
    if match is None or int(match[1]) > int(match[2]):
        raise argparse.ArgumentTypeError("expected k/N with 1 <= k <= N")
    return int(match[1]), int(match[2])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--since", metavar="REV", help="the last verified commit (default: queue the whole estate)")
    parser.add_argument("--shard", type=shard_option, metavar="k/N", help="keep the part of machine k of N")
    output = parser.add_mutually_exclusive_group()
    output.add_argument("--plan", action="store_true", help="print the stages and the first checks (default)")
    output.add_argument("--json", action="store_true", help="print the queue as JSON")
    output.add_argument("--emit-commands", action="store_true", help="print a Bash script that runs the queue")
    parser.add_argument("--limit", type=int, default=25, help="how many checks --plan shows, 0 for all (default: 25)")
    parser.add_argument("--all", action="store_true", help="keep the proofs that have a recorded pass")
    parser.add_argument("--offline", action="store_true", help="read the results on this machine and ask S3 nothing")
    args = parser.parse_args(argv)

    import debt_estate as estate
    import queue_estate

    root = estate.LEDGER.parent
    commit = git(root, "rev-parse", "HEAD").strip()
    if (args.shard or args.emit_commands) and git(root, "status", "--porcelain").strip():
        parser.error("a shard and a script need a clean checkout, because the other machines see only the commit")
    since = None
    if args.since:
        try:
            since = git(root, "rev-parse", "--verify", "--end-of-options", f"{args.since}^{{commit}}").strip()
        except subprocess.CalledProcessError:
            parser.error(f"{args.since} is no commit of this repository")
    shard, count = args.shard or (1, 1)

    packages = cargo_packages(root)
    crates = read_crates(root, packages)
    if since:
        changed = changed_since(root, since)
        selected = queue_estate.affected(since, changed) | affected_crates(
            changed, package_folders(root, packages), crates, cargo_needs(root, packages),
            cargo_needs(root, packages, ("dependencies", "build-dependencies", "dev-dependencies")),
        )
    else:
        selected = queue_estate.proofs() | {f"crate/{name}" for name in packages}
    singles = {f"gate/{name}": command for name, command in queue_estate.GATES.items()}
    needs = estate.needs()
    for name, (command, kinds) in queue_estate.PREFLIGHT.items():
        guarded = {check for check in selected if check.partition("/")[0] in kinds}
        if guarded:
            singles[f"preflight/{name}"] = command
            needs.update({check: needs.get(check, set()) | {f"preflight/{name}"} for check in guarded})

    def weight(check: str) -> int:
        kind, _, name = check.partition("/")
        return crates[name].functions if kind == "crate" else 1 if kind in SINGLE else queue_estate.weight(check)

    rows = order(selected | singles.keys(), needs, weight)
    assign(rows, count)
    plan = plan_id(commit, since, count, rows)
    kept = [row for row in rows if row.shard in (EVERY_SHARD, shard)]
    passed = set() if args.all else recorded_passes(estate, {row.check for row in kept}, args.offline)
    queue = [row for row in kept if row.check not in passed]

    title = (f"{f'shard {shard}/{count} of ' if args.shard else ''}plan {plan} at {commit[:12]} since "
             f"{since[:12] if since else 'the beginning'}: {len(queue)} to run, {len(passed)} already passed")
    if args.emit_commands:
        print(script(queue, commit, plan, title, estate.command, queue_estate.run_parts, singles), end="")
        return 0
    owed = ledger_lines(estate)
    for row in queue:
        row.lines = owed.get(row.check, [])
    if args.json:
        def command_of(row: Row) -> str:
            if row.kind in SINGLE:
                return singles[row.check]
            return estate.command(row.check) if row.kind == "crate" else " ".join(queue_estate.run_parts(row.check))

        print(json.dumps({
            "plan": plan, "commit": commit, "since": since, "shard": shard, "shards": count, "passed": sorted(passed),
            "queue": [{**asdict(row), "stage": STAGES[row.stage], "command": command_of(row)} for row in queue],
        }, indent=2))
        return 0
    print(title)
    print("\n".join(summary(rows, count)))
    for row in queue[:args.limit or None]:
        found = f"  L{','.join(map(str, row.lines[:3]))}{',...' if len(row.lines) > 3 else ''}" if row.lines else ""
        print(f"{STAGES[row.stage]:<16}{row.level:>3} blocks {row.blocks:>4}  weight {row.weight:>6}  {row.check}{found}")
    if args.limit and len(queue) > args.limit:
        print(f"{len(queue) - args.limit} more. --limit 0 shows all of them.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
