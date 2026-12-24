#!/usr/bin/env python3
"""Score every reviewed shell, rank the fat ones, and refuse one that grows.

A shell is a function that `census-classified.tsv` lists as reviewed: it is in scope, no proof
covers it, and the review says that it leaves its decisions to proved code. This script measures
how far the source agrees. It reads the review register and the files that it names, uses the
lexer of `census.py`, and runs no compiler, prover or test.

  loc        lines of the body that hold code
  branches   1 for each `if`, `while`, `for`, `let .. else`, `&&`, `||` and `matches!`, for each
             library call that takes its condition as an argument (`filter`, `then_some`, `map_or`
             and the like), and one less than the arms of each `match` and `select!`, at least 1
  swallowed  places that may drop an error or put a default in its place: `unwrap_or*`, `.ok()`,
             `let _ =`, `_ =` and `Err(_)`. Taking the value of a poisoned lock is none
  waits      loops that retry or wait (a word such as `retry`, `backoff`, `sleep` or `deadline` in
             the loop), and timed waits outside such a loop

  score = branches + 2 * swallowed + 3 * waits + loc // 10

The score ranks work, and proves nothing: it reads text, so `.filter` of a type of this repository
counts like that of an iterator, and a decision in arithmetic does not count. A function declared in
another one has its own row in the census and does not count in the outer one.

  shell_audit.py [PATH]       the shells to carve first (optionally under PATH)
    --top N                   how many (default 20, 0 for all)
    --by-crate                one line for each crate instead
    --json                    the same as JSON
  shell_audit.py --check      refuse a shell above CEILING without a row in `shell-budget.tsv`, one
                              above the budget of its row, and a row that no shell needs. With a
                              `shell_gate.py` beside this script, also refuse a rule of the shells
                              that the source no longer meets and a planted error whose text is gone
  shell_audit.py --tighten    lower each budget to the present score and drop the rows not needed

`shell-budget.tsv` holds the shells that were above the ceiling when the gate came, and is burned
down. Nothing here adds a row to it. To add one by hand, state in its reason why the function
cannot leave its decisions to a proved rule. Functions of one address share one row, and the worst
of them counts. This script is the same in Bijection, RTDB and Logkeeper, and each has its own budgets.

A row whose budget is at or below the ceiling is a cap: its shell may not grow even to the ceiling.
A cap leaves the lines out of the score, so that no shorter text makes room for a branch. It stays until it is taken out by hand, and is refused when its shell is gone.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from collections import defaultdict
from dataclasses import asdict, dataclass
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import census  # noqa: E402  (same directory)

BUDGETS = HERE / "shell-budget.tsv"
COLUMNS = ("path", "item", "budget", "reason")
CEILING = 8

WORD_BRANCH = re.compile(r"\b(?:if|while)\b|\bfor\b(?!\s*<)|\bmatches!|(?<=[^\s}])\s*\belse\s*\{")
ARMED = re.compile(r"\bmatch\b|\bselect(?:_biased)?!\s*(?=\{)")
CHOICE = re.compile(
    r"\.\s*(?:then|then_some|filter|filter_map|is_some_and|is_none_or|is_ok_and|is_err_and|map_or|map_or_else"
    r"|take_while|skip_while|map_while|retain|find|find_map|position|any|all|partition)\s*(?:::\s*<[^()]*>\s*)?\(")
LAZY = re.compile(r"&&|\|\|")
# A word before `&&` or `||` after which these are a reference and a closure, not an operator.
NOT_OPERANDS = {"return", "move", "in", "if", "while", "match", "else", "break", "async", "static", "mut", "let", "as"}
SWALLOWED = re.compile(
    r"\.\s*unwrap_or(?:_else|_default)?\s*\((?!\s*(?:\w+\s*::\s*)*PoisonError\s*::\s*into_inner\b)"
    r"|\.\s*ok\s*\(\s*\)|\blet\s+_\s*[:=]"
    r"|(?<=[;{}])\s*_\s*=(?![=>])(?:(?!=>)[^;{}])*;|\bErr\s*\(\s*(?:_|\.\.)\s*\)")
LOOP = re.compile(r"\b(?:loop|while)\b|\bfor\b(?!\s*<)")
RETRIES = re.compile(r"(?i)retry|retries|backoff|attempt|sleep|timeout|deadline|elapsed")
TIMED = re.compile(r"\b(?:timeout|timeout_at|sleep|sleep_until)\s*\(")
# Ghost code and code of another build, which a release does not run.
UNSHIPPED = re.compile(r"\bproof!?\s*(?=\{)"
                       r"|#\s*\[\s*cfg\s*\(\s*(?:test|verus_keep_ghost)\s*\)\s*\]\s*(?:\w+!?\s*)?(?=\{)")
# A bug that a test build can switch on. Only this exact condition without an `else` is skipped: `planted_is_false` checks
# that the macro is the literal `false` in every other build.
PLANTED = re.compile(r'\bif\s+logkeeper_contract::planted!\(\s*"[^"]*"\s*\)\s*(?=\{)')
PLANTED_HOME = "contract/src/buggify.rs"
PLANTED_FALSE = re.compile(r'#\[cfg\(not\(feature = "buggify"\)\)\]\s*#\[macro_export\]\s*macro_rules! planted \{'
                           r'\s*\(\$name:literal\) => \{\s*false\s*\};\s*\}')
PLANTED_LIVE = re.compile(r'#\[cfg\(feature = "buggify"\)\]\s*#\[macro_export\]\s*macro_rules! planted \{')
IMPL_HEAD = re.compile(r"\bimpl\b[^{};]*\{")
HOLDER = re.compile(r"\b(impl|trait)\b")


@dataclass(frozen=True)
class Shell:
    path: str
    line: int
    item: str
    crate: str
    score: int
    branches: int
    swallowed: int
    waits: int
    loc: int
    review: str

    @property
    def decides(self) -> int:
        """The score without its lines, which is what a cap holds."""
        return self.score - self.loc // 10


# ---------------------------------------------------------------- measures

def spaces(text: str) -> str:
    return re.sub(r"[^\n]", " ", text)


def shipped(body: str) -> str:
    """The blanked body (its braces included) without nested functions, ghost blocks and heads of nested impls."""
    for at in [m.start() for m in census.FN.finditer(body)]:
        end = census.item_end(body, at)[1]
        body = body[:at] + spaces(body[at:end + 1]) + body[end + 1:]
    for m in UNSHIPPED.finditer(body):
        end = census.matching(body, m.end())
        body = body[:m.start()] + spaces(body[m.start():end + 1]) + body[end + 1:]
    for m in PLANTED.finditer(body):
        end = census.matching(body, m.end())
        if not re.search(r"\belse\s*$", body[:m.start()]) and not re.match(r"\s*else\b", body[end + 1:]):
            body = body[:m.start()] + spaces(body[m.start():end + 1]) + body[end + 1:]
    return IMPL_HEAD.sub(lambda m: spaces(m[0][:-1]) + "{", body)


def arms(body: str, at: int) -> int:
    """The arms in the braces that follow `at`: each `=>` at their own depth."""
    brace, end = census.item_end(body, at)
    if brace < 0:
        return 0
    depth = count = 0
    for j in range(brace, end):
        c = body[j]
        if c in "{([":
            depth += 1
        elif c in "})]":
            depth -= 1
        elif depth == 1 and body.startswith("=>", j):
            count += 1
    return count


def operator(body: str, at: int) -> bool:
    """`&&` or `||` at `at` joins two conditions: what stands before it is an operand."""
    before = body[:at].rstrip()
    word = re.search(r"\w+$", before[-60:])
    return word[0] not in NOT_OPERANDS if word else before[-1:] in tuple(")]}?\"'")


def branches(body: str) -> int:
    return (len(WORD_BRANCH.findall(body)) + len(CHOICE.findall(body))
            + sum(operator(body, m.start()) for m in LAZY.finditer(body))
            + sum(max(arms(body, m.end()) - 1, 1) for m in ARMED.finditer(body)))


def waits(body: str) -> int:
    count, done, rest = 0, 0, body
    for m in LOOP.finditer(body):
        if m.start() < done:
            continue
        brace, end = census.item_end(body, m.end())
        if brace >= 0 and RETRIES.search(body, m.start(), end):
            count, done = count + 1, end
            rest = rest[:m.start()] + spaces(rest[m.start():end]) + rest[end:]
    return count + len(TIMED.findall(rest))


def measure(body: str) -> dict:
    """The measures of a body, blanked by `census.blank`, from its opening to its closing brace."""
    body = shipped(body)
    out = {"branches": branches(body), "swallowed": len(SWALLOWED.findall(body)), "waits": waits(body),
           "loc": sum(1 for line in body[1:-1].splitlines() if line.strip())}
    out["score"] = out["branches"] + 2 * out["swallowed"] + 3 * out["waits"] + out["loc"] // 10
    return out


# ---------------------------------------------------------------- the reviewed shells

def holder_name(kind: str, head: str) -> str:
    """The type that an `impl` head is for, or the trait that a `trait` head declares."""
    head = head.replace("->", "  ")
    while (less := re.sub(r"<[^<>]*>", "", head)) != head:
        head = less
    head = re.split(r"\bwhere\b", head)[0]
    if kind == "trait":
        head = head.split(":")[0]
    names = re.findall(r"[A-Za-z_]\w*", re.split(r"\bfor\b", head)[-1].split("+")[0])
    return names[0] if kind == "trait" and names else names[-1] if names else "?"


def holders(code: str) -> list[tuple[int, int, str]]:
    """The impls and traits of a file as (open brace, close brace, name)."""
    out = []
    for m in HOLDER.finditer(code):
        before = code[:census.attributes_before(code, m.start())[0]].rstrip()
        # An `impl` after anything else is a type in a signature.
        if before[-1:] in ("", "}", "{", ";", "]"):
            brace, end = census.item_end(code, m.end())
            if brace >= 0:
                out.append((brace, end, holder_name(m[1], code[m.end():brace])))
    return out


def file_shells(path: str, text: str, reviews: dict[str, str], crate: str, impl_contracts=None) -> list[Shell]:
    """The shells of one file. `reviews` maps a function name, or `*`, to what its review says."""
    code, found = census.blank(text), []
    starts = [0] + [m.end() for m in re.finditer("\n", code)]
    around = holders(code)
    for item in census.scan(text, impl_contracts)["items"]:
        review = reviews.get(item["name"], reviews.get("*"))
        # A function with a contract, or a trusted one, may share the name of a shell. Glue may too, and scores 0.
        if review is None or item["kind"] != "fn" or item["test"] or item["contract"] \
                or item["trusted"] or item["unchecked"]:
            continue
        at = re.compile(rf"\bfn\s+{item['name']}\b").search(code, starts[item["line"] - 1])
        brace, end = census.item_end(code, at.end())
        inner = max((h for h in around if h[0] < at.start() < h[1]), default=None)
        found.append(Shell(path=path, line=item["line"], crate=crate, review=review,
                           item=f"{inner[2]}::{item['name']}" if inner else item["name"],
                           **measure(code[brace:end + 1])))
    return found


def shells() -> list[Shell]:
    scope_path = HERE / "census-scope.json"
    scope = json.loads(scope_path.read_text())
    repo = census.Repo((HERE / scope["root"]).resolve(), scope_path)
    reviews: dict[str, dict[str, str]] = defaultdict(dict)
    for (path, item), (status, reason) in repo.manual().items():
        if status == "shell":
            reviews[path][item] = reason
    found = []
    for path in sorted(reviews):
        source = repo.root / path
        if source.is_file():  # census.py refuses a review whose file is gone
            found += file_shells(path, source.read_text(errors="replace"), reviews[path], repo.crate_of(path),
                                 scope.get("impl_contracts"))
    return sorted(found, key=lambda s: (-s.score, -s.branches, -s.loc, s.path, s.line))


# ---------------------------------------------------------------- budgets

def read_budgets(path: Path = BUDGETS) -> dict[tuple[str, str], tuple[int, str]]:
    out: dict[tuple[str, str], tuple[int, str]] = {}
    with path.open(newline="") as f:
        reader = csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        if tuple(reader.fieldnames or ()) != COLUMNS:
            raise SystemExit(f"{path.name}: the columns are {', '.join(COLUMNS)}")
        for row in reader:
            key = (row["path"], row["item"])
            if key in out or not (row["budget"] or "").isdigit() or not (row["reason"] or "").strip():
                raise SystemExit(f"{path.name}: {row['path']} {row['item']}: one row for each address, "
                                 "with a number as its budget and a reason")
            out[key] = (int(row["budget"]), row["reason"])
    return out


def write_budgets(budgets: dict[tuple[str, str], tuple[int, str]], path: Path = BUDGETS) -> None:
    lines = ["\t".join(COLUMNS)] + [f"{p}\t{i}\t{n}\t{reason}" for (p, i), (n, reason) in sorted(budgets.items())]
    path.write_text("\n".join(lines) + "\n")


def worst(found: list[Shell]) -> dict[tuple[str, str], Shell]:
    out: dict[tuple[str, str], Shell] = {}
    for shell in found:
        key = (shell.path, shell.item)
        if key not in out or shell.score > out[key].score:
            out[key] = shell
    return out


def refusals(found: list[Shell], budgets: dict[tuple[str, str], tuple[int, str]]) -> list[str]:
    out, present = [], worst(found)
    for key, shell in sorted(present.items()):
        where = f"{shell.path}:{shell.line} {shell.item}: score {shell.score} ({parts(shell)})"
        cap = budgets[key][0] if key in budgets and budgets[key][0] <= CEILING else None
        if cap is not None and (most := max(s.decides for s in found if (s.path, s.item) == key)) > cap:
            out.append(f"{where} has {most} without its lines, above its cap of {cap}. Move the new decision to a proved rule")
            continue
        if shell.score <= CEILING:
            continue
        if key not in budgets:
            out.append(f"{where} is above the ceiling of {CEILING}. Move its decisions to a proved rule")
        elif shell.score > budgets[key][0]:
            out.append(f"{where} grew above its budget of {budgets[key][0]}. Move the new decision to a proved rule")
    for path, item in sorted(budgets):
        shell = present.get((path, item))
        cap = budgets[path, item][0] <= CEILING
        if shell is None and cap:
            out.append(f"{BUDGETS.name}: {path} {item}: no reviewed shell has this address, and the row caps one. "
                       "Move the cap with its function, or take it out by hand")
        elif shell is None or shell.score <= CEILING and not cap:
            why = "no reviewed shell has this address" if shell is None else f"its score is {shell.score}"
            out.append(f"{BUDGETS.name}: {path} {item}: {why}, so the row goes. Run --tighten")
    return out


def tightened(found: list[Shell], budgets: dict[tuple[str, str], tuple[int, str]]):
    """The budgets at the present scores. A cap stays, also when its shell is gone: `refusals` says so."""
    present = worst(found)
    out = {}
    for key, (budget, reason) in budgets.items():
        if budget <= CEILING:
            out[key] = (min(budget, max((s.decides for s in found if (s.path, s.item) == key), default=budget)), reason)
        elif key in present and present[key].score > CEILING:
            out[key] = (min(budget, present[key].score), reason)
    return out


def planted_is_false(source: str) -> bool:
    """Whether the macro has its two definitions, and the one of a build without `buggify` is the literal `false`."""
    return (source.count("macro_rules! planted") == 2 and len(PLANTED_FALSE.findall(source)) == 1
            and len(PLANTED_LIVE.findall(source)) == 1)


def live_planted(root: Path, paths) -> list[str]:
    """The refusal of every skipped condition, where the macro behind it is not known to be `false`."""
    home = root / PLANTED_HOME
    if home.is_file() and planted_is_false(home.read_text()):
        return []
    return [f"{path}: `planted!` is skipped here, and {PLANTED_HOME} does not define it as `false` without `buggify`"
            for path in sorted(set(paths)) if PLANTED.search(census.blank((root / path).read_text(errors="replace")))]


def broken_rules(folder: Path = HERE) -> list[str]:
    """What the rules of the shells say against the source. Only a repository with such rules has the script."""
    if not (folder / "shell_gate.py").is_file():
        return []
    import shell_gate
    return shell_gate.broken()[0]


# ---------------------------------------------------------------- reports

def parts(shell: Shell) -> str:
    return f"branches {shell.branches}, swallowed {shell.swallowed}, waits {shell.waits}, loc {shell.loc}"


def by_crate(found: list[Shell]) -> list[dict]:
    groups: dict[str, list[Shell]] = defaultdict(list)
    for shell in found:
        groups[shell.crate].append(shell)
    rows = [{"crate": crate, "shells": len(group), "above_ceiling": sum(s.score > CEILING for s in group),
             **{key: sum(getattr(s, key) for s in group) for key in ("score", "branches", "swallowed", "waits", "loc")}}
            for crate, group in groups.items()]
    return sorted(rows, key=lambda r: (-r["above_ceiling"], -r["score"], r["crate"]))


def table(rows: list[dict], right: set[str]) -> str:
    names = list(rows[0])
    widths = {n: max(len(n), *(len(str(r[n])) for r in rows)) for n in names}

    def line(cells):
        return "  ".join(str(cells[n]).rjust(widths[n]) if n in right else str(cells[n]).ljust(widths[n])
                         for n in names).rstrip()

    return "\n".join([line({n: n for n in names}), *map(line, rows)])


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("path", nargs="?", default="")
    parser.add_argument("--top", type=int, default=20, metavar="N")
    parser.add_argument("--by-crate", action="store_true")
    parser.add_argument("--json", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--tighten", action="store_true")
    args = parser.parse_args(argv)
    if args.path and (args.check or args.tighten):
        parser.error("--check and --tighten read every shell")
    found = [s for s in shells() if s.path.startswith(args.path)]
    above = sum(s.score > CEILING for s in found)
    total = f"{len(found)} reviewed shells, {above} above the ceiling of {CEILING}, score {sum(s.score for s in found)}"
    if args.check:
        root = (HERE / json.loads((HERE / "census-scope.json").read_text())["root"]).resolve()
        refused = refusals(found, read_budgets()) + live_planted(root, (s.path for s in found)) + broken_rules()
        print("\n".join([*refused, f"shell_audit: {total}; {len(refused)} refused"]))
        return 1 if refused else 0
    if args.tighten:
        budgets = read_budgets()
        less = tightened(found, budgets)
        write_budgets(less)
        print(f"shell_audit: {len(budgets)} rows with {sum(b for b, _ in budgets.values())} before, "
              f"{len(less)} with {sum(b for b, _ in less.values())} now")
        return 0
    if args.by_crate:
        rows = by_crate(found)
    else:
        rows = [asdict(s) for s in found]
    rows = rows[:args.top] if args.top > 0 else rows
    if args.json:
        print(json.dumps(rows, indent=1))
        return 0
    if rows and not args.by_crate:
        rows = [{**{k: r[k] for k in ("score", "branches", "swallowed", "waits", "loc")},
                 "shell": f"{r['path']}:{r['line']} {r['item']}", "review": r["review"]} for r in rows]
    if rows:
        print(table(rows, {"score", "branches", "swallowed", "waits", "loc", "shells", "above_ceiling"}))
    print(f"# {total}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except BrokenPipeError:
        sys.exit(0)
