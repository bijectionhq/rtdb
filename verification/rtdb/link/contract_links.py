"""Mechanical Verus-contract and proof-bridge link resolver for RTDB.

Derives `(shipped_rust_path, exec_fn_name) -> lean_ref` bindings from already
kernel-linked specifications (`// lean-link: <area> = <LeanRef>`) when one of
three strictly checked mechanical chains holds:

1. `same_file_contract`: a shipped exec function's Verus `ensures` clause
   directly equates, projects, matches, or relationally applies a linked
   `spec fn` declared in the same file.
2. `cross_file_contract`: a shipped exec function's Verus `ensures` clause
   directly equates, projects, matches, or relationally applies a linked
   `pub open spec fn` explicitly imported or module-qualified from another
   shipped Rust file.
3. `projection_bridge`: a Verus proof-bridge function in
   `verification/verus/<area>/*.rs` (such as `link_projection.rs`) calls a
   mounted shipped exec function (`#[path = "..."] mod <alias>;`) and proves
   via Verus `assert(...)` that its return value (or ghost projection) equals
   a linked `spec fn` in that projection module.

Every derived link is gated on:
- a `sorry`-free `theorem link_<spec>` in `verification/rtdb/link/areas/<area>/Equivalences.lean`,
- transitive non-link theorem reachability of `<LeanRef>` in `verification/rtdb/RTDB/**/*.lean`
  (or a pinned `Logkeeper.*` / Lean core reference),
- a real non-test shipped exec `fn` with a Verus `ensures` contract, and
- unambiguous bare-name resolution within the target Rust file (if a file
  declares multiple non-test exec functions with the same bare name, all must
  bind to the same Lean reference).
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
import json
from pathlib import Path
import re
import sys

LINK = Path(__file__).resolve().parent
ROOT = LINK.parents[2]
VERIFICATION = ROOT / "verification"
if str(VERIFICATION) not in sys.path:
    sys.path.insert(0, str(VERIFICATION))
if str(LINK) not in sys.path:
    sys.path.insert(0, str(LINK))

import scaffold_link as core  # noqa: E402
from lean_reach import LeanReachIndex  # noqa: E402

ENSURES_START = re.compile(r"\bensures\b")
ENSURES_STOP = re.compile(
    r"\b(?:decreases|recommends|opens_invariants|no_unwind|default_ensures)\b"
)
PATH_MOD_RE = re.compile(
    r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z_0-9]*)\s*;'
)
USE_SINGLE_RE = re.compile(
    r"\buse\s+([A-Za-z_][A-Za-z_0-9:]*(?:::[A-Za-z_][A-Za-z_0-9]*)*)::([a-z_][a-z_0-9]*)(?:\s+as\s+([a-z_][a-z_0-9]*))?\s*;"
)
USE_GROUP_RE = re.compile(
    r"\buse\s+([A-Za-z_][A-Za-z_0-9:]*(?:::[A-Za-z_][A-Za-z_0-9]*)*)::\{([^}]+)\}\s*;",
    re.S,
)
QUAL_CALL_RE = re.compile(r"\b([a-z_][a-z_0-9]*)::([a-z_][a-z_0-9]*)\s*\(")
LET_BIND_RE = re.compile(
    r"\blet\s+(?:ghost\s+|mut\s+)*(\([^;=)]+\)|[A-Za-z_][A-Za-z_0-9]*)\s*(?::[^=]+)?=\s*([^;]+);",
    re.S,
)
IDENT_RE = re.compile(r"\b[A-Za-z_][A-Za-z_0-9]*\b")


@dataclass(frozen=True)
class DerivedLink:
    path: str
    function: str
    lean: str
    kind: str       # same_file_eq | same_file_rel | cross_file_eq | cross_file_rel | projection_bridge
    area: str
    via_spec: str
    evidence: str


def strip_rust_comments(text: str) -> str:
    """Strip Rust `//` and nested `/* ... */` comments, preserving string literals."""
    out: list[str] = []
    i, n, depth = 0, len(text), 0
    in_str = False
    while i < n:
        c = text[i]
        if depth == 0 and in_str:
            out.append(c)
            if c == "\\" and i + 1 < n:
                out.append(text[i + 1])
                i += 2
                continue
            if c == '"':
                in_str = False
            i += 1
        elif depth == 0 and c == '"':
            in_str = True
            out.append(c)
            i += 1
        elif depth == 0 and text[i : i + 2] == "//":
            j = text.find("\n", i)
            i = n if j == -1 else j
        elif text[i : i + 2] == "/*":
            depth += 1
            i += 2
        elif depth > 0 and text[i : i + 2] == "*/":
            depth -= 1
            i += 2
        elif depth == 0:
            out.append(c)
            i += 1
        else:
            if c == "\n":
                out.append("\n")
            i += 1
    return "".join(out)


def extract_ensures(contract: str | None) -> str:
    """Extract the `ensures` section of a Verus contract, excluding `requires` and trailing clauses."""
    if not contract:
        return ""
    cleaned = strip_rust_comments(contract)
    m = ENSURES_START.search(cleaned)
    if not m:
        return ""
    rest = cleaned[m.end() :]
    stop = ENSURES_STOP.search(rest)
    return rest[: stop.start()].strip() if stop else rest.strip()


def split_top_level_clauses(ensures: str) -> list[str]:
    """Split an `ensures` body on top-level `,` and `&&&` respecting balanced delimiters."""
    clauses: list[str] = []
    cur: list[str] = []
    depth = 0
    i, n = 0, len(ensures)
    while i < n:
        c = ensures[i]
        if c in "([{":
            depth += 1
            cur.append(c)
            i += 1
        elif c in ")]}":
            depth = max(0, depth - 1)
            cur.append(c)
            i += 1
        elif depth == 0 and c == ",":
            piece = "".join(cur).strip()
            if piece:
                clauses.append(piece)
            cur = []
            i += 1
        elif depth == 0 and ensures[i : i + 3] == "&&&":
            piece = "".join(cur).strip()
            if piece:
                clauses.append(piece)
            cur = []
            i += 3
        else:
            cur.append(c)
            i += 1
    piece = "".join(cur).strip()
    if piece:
        clauses.append(piece)
    return clauses


def split_top_level_op(expr: str, ops: tuple[str, ...]) -> tuple[str, str, str] | None:
    """Find the first top-level binary operator in `ops` (respecting brackets and `|...|`)."""
    depth = 0
    i, n = 0, len(expr)
    # Match longest operators first so `<==>` beats `==` and `==>`.
    ordered = sorted(ops, key=len, reverse=True)
    while i < n:
        c = expr[i]
        if c in "([{":
            depth += 1
            i += 1
            continue
        if c in ")]}":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0:
            for op in ordered:
                if expr.startswith(op, i):
                    # Avoid matching `==` inside `==>` or `<==>` or `!=` or `<=` or `>=`.
                    if op == "==":
                        prev = expr[i - 1] if i > 0 else ""
                        nxt = expr[i + 2] if i + 2 < n else ""
                        if prev in ("<", "!", "=", ">") or nxt in (">", "="):
                            continue
                    if op == "==>":
                        prev = expr[i - 1] if i > 0 else ""
                        if prev == "<":
                            continue
                    return expr[:i].strip(), op, expr[i + len(op) :].strip()
        i += 1
    return None


def strip_outer_parens(expr: str) -> str:
    expr = expr.strip()
    while expr.startswith("(") and expr.endswith(")"):
        depth = 0
        balanced = True
        for i, c in enumerate(expr):
            if c == "(":
                depth += 1
            elif c == ")":
                depth -= 1
                if depth == 0 and i < len(expr) - 1:
                    balanced = False
                    break
        if balanced:
            expr = expr[1:-1].strip()
        else:
            break
    return expr


def has_spec_call(
    expr: str, spec_name: str, qualifiers: tuple[str, ...] = (), allow_unqualified: bool = True
) -> bool:
    """Return True if `expr` calls `spec_name(...)` (unqualified when permitted, or with one of `qualifiers`)."""
    for qual in qualifiers:
        if re.search(rf"\b{re.escape(qual)}::{re.escape(spec_name)}\s*\(", expr):
            return True
    if allow_unqualified:
        return bool(re.search(rf"(?<![:\.\w]){re.escape(spec_name)}\s*\(", expr))
    return False


def is_direct_spec_expr(
    expr: str, spec_name: str, qualifiers: tuple[str, ...] = (), allow_unqualified: bool = True
) -> bool:
    """Return True if `expr` is directly `[!] [qual::]spec_name(...)`, or `old(...) + [qual::]spec_name(...)`,
    or `[qual::]spec_name(...) is Variant`."""
    e = strip_outer_parens(expr)
    if e.startswith("!"):
        e = strip_outer_parens(e[1:])
    patterns: list[str] = [rf"{re.escape(q)}::{re.escape(spec_name)}\s*\(" for q in qualifiers]
    if allow_unqualified:
        patterns.append(rf"{re.escape(spec_name)}\s*\(")
    for pat in patterns:
        if re.match(rf"^{pat}", e):
            return True
    # Allow `old(buf)@ + spec_name(...)` or `old(buf)@ + (seq![...] + spec_name(...))`
    if re.match(r"^old\s*\(", e) and "+" in e and has_spec_call(e, spec_name, qualifiers, allow_unqualified):
        return True
    return False


def is_ret_expr(expr: str, ret: str | None) -> bool:
    """Return True if `expr` is the return binding, a simple projection of it, or a `final(...)` output."""
    e = strip_outer_parens(expr)
    if re.search(r"\bfinal\s*\(", e):
        return True
    if not ret:
        return False
    # `ret`, `ret@`, `ret as Ty`, `ret.field`, `ret.0`, `ret@[i]`, `proj(ret)`, `(ret is Variant)`
    if re.match(rf"^{re.escape(ret)}\b", e):
        return True
    if re.match(rf"^[A-Za-z_][A-Za-z_0-9]*\s*\(\s*{re.escape(ret)}\b", e):
        return True
    return False


def mentions_output(expr: str, ret: str | None) -> bool:
    if re.search(r"\bfinal\s*\(", expr):
        return True
    if ret and re.search(rf"(?<!\.)\b{re.escape(ret)}\b", expr):
        return True
    return False


def match_ensures_clause(
    clause: str,
    ret: str | None,
    candidates: dict[str, tuple[str, str, tuple[str, ...], bool]],
) -> tuple[int, str, str, str, str] | None:
    """Evaluate one top-level `ensures` clause against candidate linked specs.

    `candidates` maps `local_spec_name -> (area, lean_ref, qualifiers, allow_unqualified)`.
    Returns `(priority, kind_suffix, spec_name, area, lean_ref)` with lower
    `priority` preferred, or `None` if the clause does not mechanically bind
    the output to any candidate spec.
    """
    cl = strip_outer_parens(clause)
    called = [
        (sn, info)
        for sn, info in candidates.items()
        if has_spec_call(cl, sn, info[2], info[3])
    ]
    if not called:
        return None

    best: tuple[int, str, str, str, str] | None = None

    def consider(prio: int, suffix: str, sn: str, area: str, lean: str) -> None:
        nonlocal best
        cand = (prio, suffix, sn, area, lean)
        if best is None or cand[0] < best[0]:
            best = cand

    # 1. Direct top-level equality / iff: `lhs == rhs` or `lhs <==> rhs`.
    eq = split_top_level_op(cl, ("==", "<==>"))
    if eq is not None:
        lhs, _, rhs = eq
        lhs_s, rhs_s = strip_outer_parens(lhs), strip_outer_parens(rhs)
        for sn, (area, lean, quals, unqual) in called:
            # Priority 1: `<ret_expr> == [!]spec(...)` or reversed.
            if is_ret_expr(lhs_s, ret) and is_direct_spec_expr(rhs_s, sn, quals, unqual):
                # Prefer full equality over `out is Variant == spec(...)`
                if re.search(r"\bis\b", lhs_s):
                    consider(3, "rel", sn, area, lean)
                else:
                    consider(1, "eq", sn, area, lean)
            elif is_ret_expr(rhs_s, ret) and is_direct_spec_expr(lhs_s, sn, quals, unqual):
                if re.search(r"\bis\b", rhs_s):
                    consider(3, "rel", sn, area, lean)
                else:
                    consider(1, "eq", sn, area, lean)
            # Priority 3: `ret == <compound expr calling spec(...)>` (return binding directly on LHS/RHS).
            elif ret and re.fullmatch(rf"{re.escape(ret)}(?:\s*@\s*|\s+as\s+\w+)?", lhs_s) and has_spec_call(
                rhs_s, sn, quals, unqual
            ):
                consider(3, "rel", sn, area, lean)
            elif ret and re.fullmatch(rf"{re.escape(ret)}(?:\s*@\s*|\s+as\s+\w+)?", rhs_s) and has_spec_call(
                lhs_s, sn, quals, unqual
            ):
                consider(3, "rel", sn, area, lean)
            elif re.search(r"\bfinal\s*\(", lhs_s) and has_spec_call(rhs_s, sn, quals, unqual):
                consider(2, "eq", sn, area, lean)
            elif re.search(r"\bfinal\s*\(", rhs_s) and has_spec_call(lhs_s, sn, quals, unqual):
                consider(2, "eq", sn, area, lean)
            # Variant check on LHS/RHS with compound spec condition, e.g. `out is Head <==> ...`
            elif ret and re.match(rf"^{re.escape(ret)}\s+is\b", lhs_s) and has_spec_call(rhs_s, sn, quals, unqual):
                consider(4, "rel", sn, area, lean)

    # 2. Pointwise quantified equality: `forall|...| <guard> ==> <eq>`.
    if cl.startswith("forall"):
        imp = split_top_level_op(cl, ("==>",))
        if imp is not None:
            _, _, body = imp
            sub_eq = split_top_level_op(strip_outer_parens(body), ("==", "<==>"))
            if sub_eq is not None:
                sl, _, sr = sub_eq
                for sn, (area, lean, quals, unqual) in called:
                    if mentions_output(sl, ret) and is_direct_spec_expr(sr, sn, quals, unqual):
                        consider(2, "eq", sn, area, lean)
                    elif mentions_output(sr, ret) and is_direct_spec_expr(sl, sn, quals, unqual):
                        consider(2, "eq", sn, area, lean)

    # 3. Direct relational postcondition: top-level `[!]spec(..., out_expr, ...)`.
    for sn, (area, lean, quals, unqual) in called:
        if is_direct_spec_expr(cl, sn, quals, unqual) and mentions_output(cl, ret):
            consider(4, "rel", sn, area, lean)

    # 4. Explicit output match: `match ret { ... }` or `ret matches Pat ==> ...` or `ret is Ok ==> ...`.
    if ret:
        is_match_ret = bool(re.match(rf"^match\s+{re.escape(ret)}\b", cl))
        is_ret_matches = bool(
            re.match(rf"^{re.escape(ret)}\s+(?:matches|is)\b", cl) and "==>" in cl
        )
        if is_match_ret or is_ret_matches:
            for sn, (area, lean, quals, unqual) in called:
                if has_spec_call(cl, sn, quals, unqual):
                    consider(5, "rel", sn, area, lean)

    return best


def test_ranges(text: str) -> list[tuple[int, int]]:
    """Return byte ranges of `#[cfg(test)] mod ... { ... }` blocks and `#[test]` functions."""
    ranges: list[tuple[int, int]] = []
    # Find `#[cfg(test)]` followed by `mod ... { ... }`
    for m in re.finditer(r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]\s*(?:pub\s+)?mod\s+\w+\s*\{", text):
        start = m.start()
        brace = m.end() - 1
        depth = 0
        i = brace
        while i < len(text):
            if text[i] == "{":
                depth += 1
            elif text[i] == "}":
                depth -= 1
                if depth == 0:
                    ranges.append((start, i + 1))
                    break
            i += 1
    return ranges


def in_test(offset: int, ranges: list[tuple[int, int]], text: str) -> bool:
    for lo, hi in ranges:
        if lo <= offset < hi:
            return True
    prefix = text[max(0, offset - 200) : offset]
    if re.search(r"#\s*\[\s*(?:cfg\s*\(\s*test\s*\)|test)\s*\]\s*$", prefix):
        return True
    return False


def parse_rust_safe(text: str) -> core.Rust | None:
    try:
        return core.read_rust(text)
    except Exception:
        return None


def resolve_verus_shipped_files(root: Path) -> set[str]:
    """Shipped Rust files referenced by `verification/verus/*/area.json`."""
    files: set[str] = set()
    verus_dir = root / "verification/verus"
    if not verus_dir.is_dir():
        return files
    for manifest in sorted(verus_dir.glob("*/area.json")):
        try:
            data = json.loads(manifest.read_text(encoding="utf-8"))
        except Exception:
            continue
        for rel in data.get("required_functions", {}).values():
            if isinstance(rel, str) and rel.startswith("rust/"):
                files.add(rel)
        for unit in data.get("units", []):
            for rel in unit.get("required_functions", {}).values():
                if isinstance(rel, str) and rel.startswith("rust/"):
                    files.add(rel)
    return files


def extract_assert_expressions(body: str) -> list[str]:
    """Extract every `assert(...)` call expression from a Rust function body."""
    cleaned = strip_rust_comments(body)
    exprs: list[str] = []
    for m in re.finditer(r"\bassert\s*\(", cleaned):
        start = m.end() - 1
        depth = 0
        i = start
        while i < len(cleaned):
            if cleaned[i] == "(":
                depth += 1
            elif cleaned[i] == ")":
                depth -= 1
                if depth == 0:
                    exprs.append(cleaned[start + 1 : i].strip())
                    break
            i += 1
    return exprs


def trace_derived_vars(body: str, seed_vars: set[str]) -> set[str]:
    """Compute the closure of local variables derived from `seed_vars` via `let` bindings."""
    cleaned = strip_rust_comments(body)
    bindings: list[tuple[set[str], set[str]]] = []
    for m in LET_BIND_RE.finditer(cleaned):
        lhs_vars = set(IDENT_RE.findall(m.group(1)))
        rhs_vars = set(IDENT_RE.findall(m.group(2)))
        bindings.append((lhs_vars, rhs_vars))
    reached = set(seed_vars)
    for _ in range(6):
        added = False
        for lhs, rhs in bindings:
            if rhs & reached:
                new = lhs - reached
                if new:
                    reached.update(new)
                    added = True
        if not added:
            break
    return reached


def find_projection_bridges(
    root: Path,
    verified_specs: dict[tuple[str, str], tuple[str, str]],
    rust_cache: dict[str, tuple[str, core.Rust | None]],
) -> list[DerivedLink]:
    """Mechanism 3: resolve Verus `link_projection.rs` proof bridges to shipped exec functions."""
    verif_files: dict[str, dict[str, tuple[str, str]]] = defaultdict(dict)
    for (path, spec_name), (area, lean) in verified_specs.items():
        if path.startswith("verification/verus/"):
            verif_files[path][spec_name] = (area, lean)

    derived: list[DerivedLink] = []
    for vf, linked_specs in sorted(verif_files.items()):
        vpath = root / vf
        if not vpath.is_file():
            continue
        src = vpath.read_text(encoding="utf-8")
        rust = parse_rust_safe(src)
        if rust is None:
            continue
        area_dir = vpath.parent
        # Map `#[path = "..."] mod <alias>;` across all .rs files in this Verus area.
        mod_to_file: dict[str, str] = {}
        for rs in sorted(area_dir.glob("*.rs")):
            rtxt = rs.read_text(encoding="utf-8", errors="replace")
            for m in PATH_MOD_RE.finditer(rtxt):
                target = (rs.parent / m.group(1)).resolve()
                try:
                    rel = target.relative_to(root.resolve()).as_posix()
                except ValueError:
                    continue
                if rel.startswith("rust/") and target.is_file():
                    mod_to_file[m.group(2)] = rel
        if not mod_to_file:
            continue

        # Resolve `use crate::<mod>::<fn> [as <alias>];` and `use crate::<mod>::{...};`
        cleaned_src = strip_rust_comments(src)
        imported: dict[str, tuple[str, str]] = {}  # local_name -> (shipped_file, real_fn_name)
        for m in USE_SINGLE_RE.finditer(cleaned_src):
            path_segs = m.group(1).split("::")
            if len(path_segs) >= 2 and path_segs[0] == "crate" and path_segs[1] in mod_to_file:
                real_name = m.group(2)
                local_name = m.group(3) or real_name
                imported[local_name] = (mod_to_file[path_segs[1]], real_name)
        for m in USE_GROUP_RE.finditer(cleaned_src):
            path_segs = m.group(1).split("::")
            if len(path_segs) >= 2 and path_segs[0] == "crate" and path_segs[1] in mod_to_file:
                shipped_file = mod_to_file[path_segs[1]]
                for item in m.group(2).split(","):
                    item = item.strip()
                    if not item:
                        continue
                    am = re.fullmatch(r"([a-z_][a-z_0-9]*)(?:\s+as\s+([a-z_][a-z_0-9]*))?", item)
                    if am:
                        real_name = am.group(1)
                        local_name = am.group(2) or real_name
                        imported[local_name] = (shipped_file, real_name)

        for fn in rust.functions:
            if fn.mode == "spec" or fn.body is None:
                continue
            body = src[fn.body[0] : fn.body[1]]
            asserts = extract_assert_expressions(body)
            if not asserts:
                continue

            # Find `let <pat> = <shipped_call>(...);` statements in this bridge function.
            cleaned_body = strip_rust_comments(body)
            call_bindings: list[tuple[set[str], str, str]] = []  # (bound_vars, shipped_file, shipped_fn)
            for lm in LET_BIND_RE.finditer(cleaned_body):
                pat_vars = set(IDENT_RE.findall(lm.group(1)))
                rhs = lm.group(2).strip()
                # Check `<mod>::<fn>(`
                qm = re.match(r"^([a-z_][a-z_0-9]*)::([a-z_][a-z_0-9]*)\s*\(", rhs)
                if qm and qm.group(1) in mod_to_file:
                    call_bindings.append((pat_vars, mod_to_file[qm.group(1)], qm.group(2)))
                    continue
                # Check imported `<local_fn>(`
                im = re.match(r"^([a-z_][a-z_0-9]*)\s*\(", rhs)
                if im and im.group(1) in imported:
                    sfile, sfn = imported[im.group(1)]
                    call_bindings.append((pat_vars, sfile, sfn))

            if not call_bindings:
                continue

            # Match each assert equating a variable derived from a shipped call to a linked spec!
            for assert_expr in asserts:
                eq = split_top_level_op(strip_outer_parens(assert_expr), ("==", "<==>"))
                if eq is None:
                    continue
                lhs, _, rhs = eq
                matched_spec = None
                other_side = None
                for sn, (area, lean) in linked_specs.items():
                    if is_direct_spec_expr(rhs, sn):
                        matched_spec = (sn, area, lean)
                        other_side = lhs
                        break
                    if is_direct_spec_expr(lhs, sn):
                        matched_spec = (sn, area, lean)
                        other_side = rhs
                        break
                if matched_spec is None or other_side is None:
                    continue
                sn, area, lean = matched_spec
                other_idents = set(IDENT_RE.findall(other_side))
                for bound_vars, shipped_file, shipped_fn in call_bindings:
                    flowed = trace_derived_vars(body, bound_vars)
                    if not (flowed & other_idents):
                        continue
                    # Verify the shipped file actually defines exec `fn shipped_fn` with a contract!
                    if shipped_file not in rust_cache:
                        stxt = (root / shipped_file).read_text(encoding="utf-8")
                        rust_cache[shipped_file] = (stxt, parse_rust_safe(stxt))
                    stxt, srust = rust_cache[shipped_file]
                    if srust is None:
                        continue
                    tranges = test_ranges(stxt)
                    matching_execs = [
                        ef
                        for ef in srust.of("exec")
                        if ef.name == shipped_fn and not in_test(ef.item_start, tranges, stxt)
                    ]
                    if not matching_execs or not all(ef.contract and "ensures" in ef.contract for ef in matching_execs):
                        continue
                    derived.append(
                        DerivedLink(
                            path=shipped_file,
                            function=shipped_fn,
                            lean=lean,
                            kind="projection_bridge",
                            area=area,
                            via_spec=f"{vf}::{sn} via {fn.name}",
                            evidence=assert_expr[:120],
                        )
                    )
    return derived


def derive_links(
    root: Path = ROOT,
    specs: dict | None = None,
    reach: LeanReachIndex | None = None,
) -> list[DerivedLink]:
    """Compute all mechanically verified derived Verus-to-Lean links for shipped Rust exec functions."""
    root = Path(root)
    if specs is None:
        import registry

        specs = registry.load_specs(root)
    if reach is None:
        reach = LeanReachIndex(root)

    # If the checkout has no RTDB Lean tree (e.g., synthetic unit-test fixture without Lean), return none.
    if not reach.decls:
        return []

    # Step 1: Filter registered markers to those backed by a sorry-free `theorem link_<spec>`
    # AND a theorem-reached Lean reference.
    verified_specs: dict[tuple[str, str], tuple[str, str]] = {}
    direct_keys: set[tuple[str, str]] = set()
    for area, files in specs.items():
        for path, names in files.items():
            if path == "types":
                continue
            for fn_name, lean in names.items():
                if not lean:
                    continue
                direct_keys.add((path, fn_name))
                if not reach.has_link_theorem(area, fn_name, lean):
                    continue
                if not reach.is_theorem_reached(lean):
                    continue
                verified_specs[(path, fn_name)] = (area, lean)

    rust_cache: dict[str, tuple[str, core.Rust | None]] = {}

    def get_rust(rel: str) -> tuple[str, core.Rust | None]:
        if rel not in rust_cache:
            full = root / rel
            if not full.is_file():
                rust_cache[rel] = ("", None)
            else:
                txt = full.read_text(encoding="utf-8")
                rust_cache[rel] = (txt, parse_rust_safe(txt))
        return rust_cache[rel]

    # Separate shipped spec_fns per file (and global map for cross-file lookup).
    same_file_specs: dict[str, dict[str, tuple[str, str, tuple[str, ...], bool]]] = defaultdict(dict)
    exportable_specs: dict[str, list[tuple[str, str, str]]] = defaultdict(list)  # spec_name -> [(path, area, lean)]
    for (path, name), (area, lean) in verified_specs.items():
        if not path.startswith("rust/"):
            continue
        txt, rust = get_rust(path)
        if rust is None:
            continue
        spec_objs = [f for f in rust.of("spec") if f.name == name]
        if not spec_objs:
            continue
        same_file_specs[path][name] = (area, lean, (), True)
        if any(f.opened for f in spec_objs):
            exportable_specs[name].append((path, area, lean))

    derived_by_key: dict[tuple[str, str], DerivedLink] = {}

    def evaluate_file(
        path: str,
        candidates_for_file: dict[str, tuple[str, str, tuple[str, ...], bool]],
        prefix_kind: str,
        forbid_local_shadow: bool = False,
    ) -> None:
        txt, rust = get_rust(path)
        if rust is None:
            return
        if forbid_local_shadow:
            local_names = {f.name for f in rust.functions}
            filtered: dict[str, tuple[str, str, tuple[str, ...], bool]] = {}
            for sn, (area, lean, quals, unqual) in candidates_for_file.items():
                allow_u = unqual and (sn not in local_names)
                if allow_u or quals:
                    filtered[sn] = (area, lean, quals, allow_u)
            candidates_for_file = filtered
            if not candidates_for_file:
                return
        tranges = test_ranges(txt)
        execs = [f for f in rust.of("exec") if not in_test(f.item_start, tranges, txt)]
        by_bare_name: dict[str, list[core.Function]] = defaultdict(list)
        for f in execs:
            by_bare_name[f.name].append(f)

        for bare_name, overloads in sorted(by_bare_name.items()):
            key = (path, bare_name)
            if key in direct_keys or (path, bare_name + "_spec") in direct_keys or key in derived_by_key:
                continue
            matched: list[tuple[int, str, str, str, str, str]] = []
            for f in overloads:
                ens = extract_ensures(f.contract)
                if not ens:
                    matched = []
                    break
                ret = f.ret.name if (f.ret and f.ret.name) else None
                best_for_fn: tuple[int, str, str, str, str, str] | None = None
                for cl in split_top_level_clauses(ens):
                    hit = match_ensures_clause(cl, ret, candidates_for_file)
                    if hit is not None:
                        if best_for_fn is None or hit[0] < best_for_fn[0]:
                            best_for_fn = (*hit, cl[:120])
                if best_for_fn is None:
                    matched = []
                    break
                matched.append(best_for_fn)
            # Require every non-test exec function with this bare name in `path` to match the SAME Lean ref.
            if not matched:
                continue
            leans = {m[4] for m in matched}
            if len(leans) != 1:
                continue
            _, suffix, sn, area, lean, ev = matched[0]
            derived_by_key[key] = DerivedLink(
                path=path,
                function=bare_name,
                lean=lean,
                kind=f"{prefix_kind}_{suffix}",
                area=area,
                via_spec=sn,
                evidence=ev,
            )

    # Mechanism 1: same-file contract bindings.
    for path, cands in sorted(same_file_specs.items()):
        evaluate_file(path, cands, "same_file")

    # Mechanism 2: cross-file contract bindings (explicitly imported or module-qualified).
    verus_files = resolve_verus_shipped_files(root)
    for path in sorted(verus_files):
        full = root / path
        if not full.is_file():
            continue
        txt = rust_cache[path][0] if path in rust_cache else full.read_text(encoding="utf-8")
        if "ensures" not in txt:
            continue
        cleaned = strip_rust_comments(txt)
        cross_cands: dict[str, tuple[str, str, tuple[str, ...], bool]] = {}
        # (a) Explicit `use ...::<mod>::<spec> [as <alias>];`
        for m in USE_SINGLE_RE.finditer(cleaned):
            mod = m.group(1).rsplit("::", 1)[-1]
            spec_name = m.group(2)
            local = m.group(3) or spec_name
            if spec_name not in exportable_specs:
                continue
            hits = [
                (sp, area, lean)
                for sp, area, lean in exportable_specs[spec_name]
                if sp != path and Path(sp).stem == mod
            ]
            if len(hits) == 1:
                _, area, lean = hits[0]
                cross_cands[local] = (area, lean, (), True)
        # (b) Explicit `use ...::<mod>::{..., <spec> [as <alias>], ...};`
        for m in USE_GROUP_RE.finditer(cleaned):
            mod = m.group(1).rsplit("::", 1)[-1]
            for item in m.group(2).split(","):
                item = item.strip()
                am = re.fullmatch(r"([a-z_][a-z_0-9]*)(?:\s+as\s+([a-z_][a-z_0-9]*))?", item)
                if not am:
                    continue
                spec_name = am.group(1)
                local = am.group(2) or spec_name
                if spec_name not in exportable_specs:
                    continue
                hits = [
                    (sp, area, lean)
                    for sp, area, lean in exportable_specs[spec_name]
                    if sp != path and Path(sp).stem == mod
                ]
                if len(hits) == 1:
                    _, area, lean = hits[0]
                    cross_cands[local] = (area, lean, (), True)
        # (c) Qualified `<mod>::<spec>(` calls in `ensures` (strictly requires qualifier unless also imported!)
        for cm in QUAL_CALL_RE.finditer(cleaned):
            mod, spec_name = cm.group(1), cm.group(2)
            if spec_name not in exportable_specs:
                continue
            hits = [
                (sp, area, lean)
                for sp, area, lean in exportable_specs[spec_name]
                if sp != path and Path(sp).stem == mod
            ]
            if len(hits) == 1:
                _, area, lean = hits[0]
                prev = cross_cands.get(spec_name)
                quals = tuple(sorted({*(prev[2] if prev else ()), mod}))
                allow_u = prev[3] if prev else False
                cross_cands[spec_name] = (area, lean, quals, allow_u)
        if cross_cands:
            evaluate_file(path, cross_cands, "cross_file", forbid_local_shadow=True)

    # Mechanism 3: Verus `link_projection.rs` proof bridges.
    for bridge in find_projection_bridges(root, verified_specs, rust_cache):
        key = (bridge.path, bridge.function)
        if key in direct_keys or (bridge.path, bridge.function + "_spec") in direct_keys or key in derived_by_key:
            continue
        derived_by_key[key] = bridge

    return sorted(derived_by_key.values(), key=lambda d: (d.path, d.function))


def derived_links_map(root: Path = ROOT, specs: dict | None = None) -> dict[tuple[str, str], str]:
    """Return `{(path, function): lean_ref}` for all mechanically derived links."""
    return {(d.path, d.function): d.lean for d in derive_links(root, specs)}
