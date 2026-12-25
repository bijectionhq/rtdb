"""Mechanical Verus-contract and proof-bridge link resolver for RTDB.

Derives `(shipped_rust_path, exec_fn_name) -> lean_ref` bindings from already
kernel-linked specifications (`// lean-link: <area> = <LeanRef>`) when one of
four strictly checked mechanical chains holds:

1. `same_file_contract` & `same_file_closure`: a shipped exec function's Verus
   `ensures` clause binds its output to a linked `spec fn` declared in the same
   file, or to a same-file wrapper/helper `spec fn` whose transitive spec-call
   closure resolves to a single unique Lean reference.
2. `cross_file_contract` & `cross_file_closure`: a shipped exec function's Verus
   `ensures` clause binds its output to a linked `pub open spec fn` explicitly
   imported (by strict crate/module path) or module-qualified from another
   shipped Rust file (or to a local wrapper spec built uniquely on it).
3. `projection_bridge` & `law_bridge`: a Verus proof/law function in
   `verification/verus/<area>/*.rs` (such as `link_projection.rs` or `laws.rs`)
   calls a mounted shipped exec function (`#[path = "..."] mod <alias>;`) and
   proves via Verus `assert(...)` that its return value (or ghost projection)
   equals a linked `spec fn` in that projection module or mounted shipped file.
4. `exec_delegation`: a verified shipped exec function (whose `ensures` clause
   constrains its output) directly delegates to one or more already-linked
   shipped exec functions (same-file or strictly imported cross-file) that all
   agree on a single unique Lean reference.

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

ENSURES_START = re.compile(r"(?<![.\w])ensures\b(?!\s*\()")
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
    kind: str       # same_file_eq | same_file_rel | same_file_closure_* | cross_file_* | projection_bridge | law_bridge | *_exec_delegation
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
    expr: str,
    spec_name: str,
    qualifiers: tuple[str, ...] = (),
    allow_unqualified: bool = True,
    allow_method: bool = False,
) -> bool:
    """Return True if `expr` calls `spec_name(...)` (unqualified when permitted,
    qualified with one of `qualifiers`, or as a receiver method when `allow_method`)."""
    for qual in qualifiers:
        if re.search(rf"\b{re.escape(qual)}::{re.escape(spec_name)}\s*\(", expr):
            return True
    if allow_unqualified and re.search(rf"(?<![:\.\w]){re.escape(spec_name)}\s*\(", expr):
        return True
    if allow_method and re.search(rf"\.{re.escape(spec_name)}\s*\(", expr):
        return True
    return False


def is_direct_spec_expr(
    expr: str,
    spec_name: str,
    qualifiers: tuple[str, ...] = (),
    allow_unqualified: bool = True,
    allow_method: bool = False,
) -> bool:
    """Return True if `expr` is directly `[!] [qual::]spec_name(...)`, `[!] recv.spec_name(...)`
    (when `allow_method`), or `old(...) + [qual::]spec_name(...)`."""
    e = strip_outer_parens(expr)
    if e.startswith("!"):
        e = strip_outer_parens(e[1:])
    patterns: list[str] = [rf"{re.escape(q)}::{re.escape(spec_name)}\s*\(" for q in qualifiers]
    if allow_unqualified:
        patterns.append(rf"{re.escape(spec_name)}\s*\(")
    if allow_method:
        patterns.append(rf"(?:[A-Za-z_][A-Za-z_0-9@.\*\(\)]*)\.{re.escape(spec_name)}\s*\(")
    for pat in patterns:
        if re.match(rf"^{pat}", e):
            return True
    # Allow `old(buf)@ + spec_name(...)` or `old(buf)@ + (seq![...] + spec_name(...))`
    if re.match(r"^old\s*\(", e) and "+" in e and has_spec_call(e, spec_name, qualifiers, allow_unqualified, allow_method):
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


def split_top_level_and(expr: str) -> list[str]:
    """Split an expression on top-level `&&` and `&&&` respecting balanced delimiters."""
    parts: list[str] = []
    cur: list[str] = []
    depth = 0
    i, n = 0, len(expr)
    while i < n:
        c = expr[i]
        if c in "([{":
            depth += 1
            cur.append(c)
            i += 1
        elif c in ")]}":
            depth = max(0, depth - 1)
            cur.append(c)
            i += 1
        elif depth == 0 and expr[i : i + 3] == "&&&":
            piece = "".join(cur).strip()
            if piece:
                parts.append(piece)
            cur = []
            i += 3
        elif depth == 0 and expr[i : i + 2] == "&&":
            piece = "".join(cur).strip()
            if piece:
                parts.append(piece)
            cur = []
            i += 2
        else:
            cur.append(c)
            i += 1
    piece = "".join(cur).strip()
    if piece:
        parts.append(piece)
    return parts


def strip_quantifier_head(expr: str, kw: str) -> str | None:
    """If `expr` starts with `<kw>|...| <body>`, return `<body>`, else None."""
    m = re.match(rf"^{kw}\s*\|", expr)
    if not m:
        return None
    i = m.end()
    depth = 0
    while i < len(expr):
        c = expr[i]
        if c in "([{<":
            depth += 1
        elif c in ")]}>":
            depth = max(0, depth - 1)
        elif c == "|" and depth == 0:
            return expr[i + 1 :].strip()
        i += 1
    return None


def unwrap_block_tail(expr: str) -> str | None:
    """If `expr` is `{ ...; <tail> }`, return `<tail>` (or None if not a block)."""
    e = strip_outer_parens(expr)
    if not (e.startswith("{") and e.endswith("}")):
        return None
    inner = e[1:-1].strip()
    if not inner:
        return None
    depth = 0
    last_semi = -1
    for i, c in enumerate(inner):
        if c in "([{":
            depth += 1
        elif c in ")]}":
            depth = max(0, depth - 1)
        elif c == ";" and depth == 0:
            last_semi = i
    if last_semi >= 0:
        tail = inner[last_semi + 1 :].strip()
        return tail or None
    return inner


def match_ensures_clause(
    clause: str,
    ret: str | None,
    candidates: dict[str, tuple[str, str, tuple[str, ...], bool] | tuple[str, str, tuple[str, ...], bool, bool]],
    _depth: int = 0,
) -> tuple[int, str, str, str, str] | None:
    """Evaluate one top-level `ensures` clause against candidate linked specs.

    `candidates` maps `local_spec_name -> (area, lean_ref, qualifiers, allow_unqualified[, allow_method])`.
    Returns `(priority, kind_suffix, spec_name, area, lean_ref)` with lower
    `priority` preferred, or `None` if the clause does not mechanically bind
    the output to any candidate spec.
    """
    cl = strip_outer_parens(clause)

    def unpack(info: tuple) -> tuple[str, str, tuple[str, ...], bool, bool]:
        if len(info) == 5:
            return info[0], info[1], info[2], info[3], info[4]
        return info[0], info[1], info[2], info[3], False

    called = [
        (sn, unpack(info))
        for sn, info in candidates.items()
        if has_spec_call(cl, sn, *unpack(info)[2:])
    ]
    if not called:
        return None

    best: tuple[int, str, str, str, str] | None = None

    def consider(prio: int, suffix: str, sn: str, area: str, lean: str) -> None:
        nonlocal best
        cand = (prio, suffix, sn, area, lean)
        if best is None or cand[0] < best[0]:
            best = cand

    # 0. Block expression `{ let ...; <tail> }`
    if _depth < 2 and cl.startswith("{") and cl.endswith("}"):
        tail = unwrap_block_tail(cl)
        if tail and tail != cl:
            for sub_cl in split_top_level_and(tail):
                sub = match_ensures_clause(sub_cl, ret, candidates, _depth + 1)
                if sub is not None:
                    consider(max(3, sub[0]), sub[1], sub[2], sub[3], sub[4])

    # 1. Direct top-level equality / iff: `lhs == rhs` or `lhs <==> rhs`.
    eq = split_top_level_op(cl, ("==", "<==>"))
    if eq is not None:
        lhs, _, rhs = eq
        lhs_s, rhs_s = strip_outer_parens(lhs), strip_outer_parens(rhs)
        for sn, (area, lean, quals, unqual, meth) in called:
            # Priority 1: `<ret_expr> == [!]spec(...)` or reversed.
            if is_ret_expr(lhs_s, ret) and is_direct_spec_expr(rhs_s, sn, quals, unqual, meth):
                # Prefer full equality over `out is Variant == spec(...)`
                if re.search(r"\bis\b", lhs_s):
                    consider(3, "rel", sn, area, lean)
                else:
                    consider(1, "eq", sn, area, lean)
            elif is_ret_expr(rhs_s, ret) and is_direct_spec_expr(lhs_s, sn, quals, unqual, meth):
                if re.search(r"\bis\b", rhs_s):
                    consider(3, "rel", sn, area, lean)
                else:
                    consider(1, "eq", sn, area, lean)
            # Priority 3: `ret == <compound expr calling spec(...)>` (return binding directly on LHS/RHS).
            elif ret and re.fullmatch(rf"{re.escape(ret)}(?:\s*@\s*|\s+as\s+\w+)?", lhs_s) and has_spec_call(
                rhs_s, sn, quals, unqual, meth
            ):
                consider(3, "rel", sn, area, lean)
            elif ret and re.fullmatch(rf"{re.escape(ret)}(?:\s*@\s*|\s+as\s+\w+)?", rhs_s) and has_spec_call(
                lhs_s, sn, quals, unqual, meth
            ):
                consider(3, "rel", sn, area, lean)
            elif re.search(r"\bfinal\s*\(", lhs_s) and has_spec_call(rhs_s, sn, quals, unqual, meth):
                consider(2, "eq", sn, area, lean)
            elif re.search(r"\bfinal\s*\(", rhs_s) and has_spec_call(lhs_s, sn, quals, unqual, meth):
                consider(2, "eq", sn, area, lean)
            # Variant check on LHS/RHS with compound spec condition, e.g. `out is Head <==> ...`
            elif ret and re.match(rf"^{re.escape(ret)}\s+(?:is|matches)\b", lhs_s) and has_spec_call(
                rhs_s, sn, quals, unqual, meth
            ):
                consider(4, "rel", sn, area, lean)
            elif ret and re.match(rf"^{re.escape(ret)}\s+(?:is|matches)\b", rhs_s) and has_spec_call(
                lhs_s, sn, quals, unqual, meth
            ):
                consider(4, "rel", sn, area, lean)

    # 2. Pointwise quantified equality / iff / conjunction block:
    # `forall|...| <guard> ==> <eq_or_block>` or `forall|...| <lhs> <==> <rhs>`.
    if cl.startswith("forall"):
        qbody = strip_quantifier_head(cl, "forall")
        if qbody is not None:
            qbody_s = strip_outer_parens(qbody)
            imp = split_top_level_op(qbody_s, ("==>",))
            if imp is not None:
                guard, _, body = imp
                body_s = strip_outer_parens(body)
                sub_eq = split_top_level_op(body_s, ("==", "<==>"))
                if sub_eq is not None:
                    sl, _, sr = sub_eq
                    for sn, (area, lean, quals, unqual, meth) in called:
                        if mentions_output(sl, ret) and is_direct_spec_expr(sr, sn, quals, unqual, meth):
                            consider(2, "eq", sn, area, lean)
                        elif mentions_output(sr, ret) and is_direct_spec_expr(sl, sn, quals, unqual, meth):
                            consider(2, "eq", sn, area, lean)
                        elif not mentions_output(guard, ret) and mentions_output(sl, ret) and has_spec_call(
                            sr, sn, quals, unqual, meth
                        ):
                            consider(3, "rel", sn, area, lean)
                        elif not mentions_output(guard, ret) and mentions_output(sr, ret) and has_spec_call(
                            sl, sn, quals, unqual, meth
                        ):
                            consider(3, "rel", sn, area, lean)
                elif _depth < 2 and not mentions_output(guard, ret) and mentions_output(body_s, ret):
                    inner = unwrap_block_tail(body_s) if (body_s.startswith("{") and body_s.endswith("}")) else body_s
                    if inner:
                        for sub_cl in split_top_level_and(strip_outer_parens(inner)):
                            sub = match_ensures_clause(sub_cl, ret, candidates, _depth + 1)
                            if sub is not None:
                                consider(max(3, sub[0] + 1), "rel", sub[2], sub[3], sub[4])
            else:
                sub_eq = split_top_level_op(qbody_s, ("<==>", "=="))
                if sub_eq is not None:
                    sl, _, sr = sub_eq
                    for sn, (area, lean, quals, unqual, meth) in called:
                        if mentions_output(sl, ret) and has_spec_call(sr, sn, quals, unqual, meth):
                            consider(3, "rel", sn, area, lean)
                        elif mentions_output(sr, ret) and has_spec_call(sl, sn, quals, unqual, meth):
                            consider(3, "rel", sn, area, lean)
                elif _depth < 2 and mentions_output(qbody_s, ret):
                    inner = unwrap_block_tail(qbody_s) if (qbody_s.startswith("{") and qbody_s.endswith("}")) else qbody_s
                    if inner and inner != qbody_s:
                        for sub_cl in split_top_level_and(strip_outer_parens(inner)):
                            sub = match_ensures_clause(sub_cl, ret, candidates, _depth + 1)
                            if sub is not None:
                                consider(max(3, sub[0] + 1), "rel", sub[2], sub[3], sub[4])

    # 2b. Non-output-guarded implication: `<input_guard> ==> <binding_on_out>`
    # Strictly rejects output-guarded implication-only clauses such as `out ==> ...`!
    if _depth < 2 and not cl.startswith("forall") and not cl.startswith("exists"):
        imp = split_top_level_op(cl, ("==>",))
        if imp is not None:
            guard, _, body = imp
            if not mentions_output(guard, ret) and mentions_output(body, ret):
                body_s = strip_outer_parens(body)
                inner = unwrap_block_tail(body_s) if (body_s.startswith("{") and body_s.endswith("}")) else body_s
                if inner:
                    for sub_cl in split_top_level_and(strip_outer_parens(inner)):
                        sub = match_ensures_clause(sub_cl, ret, candidates, _depth + 1)
                        if sub is not None:
                            consider(max(3, sub[0] + 1), "rel", sub[2], sub[3], sub[4])

    # 2c. Existential binding: `exists|...| ... && <binding_on_out>`
    if _depth < 2 and cl.startswith("exists"):
        ebody = strip_quantifier_head(cl, "exists")
        if ebody is not None:
            ebody_s = strip_outer_parens(ebody)
            inner = unwrap_block_tail(ebody_s) if (ebody_s.startswith("{") and ebody_s.endswith("}")) else ebody_s
            if inner:
                for sub_cl in split_top_level_and(strip_outer_parens(inner)):
                    sub = match_ensures_clause(sub_cl, ret, candidates, _depth + 1)
                    if sub is not None:
                        consider(max(4, sub[0] + 1), "rel", sub[2], sub[3], sub[4])

    # 2d. Input-guarded conditional: `if <cond> { <then> } else { <else> }`
    if _depth < 2 and cl.startswith("if "):
        brace = cl.find("{")
        if brace > 3:
            cond = cl[3:brace].strip()
            if not mentions_output(cond, ret):
                # Extract balanced `{ <then> }` and optional `else { <else> }`
                depth, end_then = 0, -1
                for idx in range(brace, len(cl)):
                    if cl[idx] == "{":
                        depth += 1
                    elif cl[idx] == "}":
                        depth -= 1
                        if depth == 0:
                            end_then = idx
                            break
                if end_then > brace:
                    branches = [cl[brace : end_then + 1]]
                    rest_if = cl[end_then + 1 :].strip()
                    if rest_if.startswith("else"):
                        eb = rest_if.find("{")
                        if eb > 0 and rest_if.endswith("}"):
                            branches.append(rest_if[eb:])
                    branch_hits: list[tuple[int, str, str, str, str]] = []
                    for br in branches:
                        tail = unwrap_block_tail(br)
                        if not tail:
                            continue
                        for sub_cl in split_top_level_and(strip_outer_parens(tail)):
                            sub = match_ensures_clause(sub_cl, ret, candidates, _depth + 1)
                            if sub is not None:
                                branch_hits.append(sub)
                    if branch_hits and len({h[4] for h in branch_hits}) == 1:
                        bh = min(branch_hits, key=lambda h: h[0])
                        consider(max(4, bh[0] + 1), "rel", bh[2], bh[3], bh[4])

    # 3. Direct relational postcondition: top-level `[!]spec(..., out_expr, ...)`.
    for sn, (area, lean, quals, unqual, meth) in called:
        if is_direct_spec_expr(cl, sn, quals, unqual, meth) and mentions_output(cl, ret):
            consider(4, "rel", sn, area, lean)

    # 4. Explicit output match: `match ret { ... }` or `ret matches Pat ==> ...` or `ret is Ok ==> ...`.
    if ret:
        is_match_ret = bool(re.match(rf"^match\s+{re.escape(ret)}\b", cl))
        is_ret_matches = bool(
            re.match(rf"^{re.escape(ret)}\s+(?:matches|is)\b", cl) and "==>" in cl
        )
        if is_match_ret or is_ret_matches:
            for sn, (area, lean, quals, unqual, meth) in called:
                if has_spec_call(cl, sn, quals, unqual, meth):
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
    """Shipped Rust files referenced by `verification/verus/*/area.json`,
    `verification/rtdb/dependencies/*/area.json`, or `verification/in_place.json`."""
    files: set[str] = set()
    for base in (root / "verification/verus", root / "verification/rtdb/dependencies"):
        if not base.is_dir():
            continue
        for manifest in sorted(base.glob("*/area.json")):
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
    in_place = root / "verification/in_place.json"
    if in_place.is_file():
        try:
            data = json.loads(in_place.read_text(encoding="utf-8"))
        except Exception:
            data = {}
        for entry in data.get("crates", {}).values():
            for rel in entry.get("required", {}).values():
                if isinstance(rel, str) and rel.startswith("rust/"):
                    files.add(rel)
    return files


def crate_key_of(rel: str) -> str | None:
    """Return `rtdb_<crate>` or `<crate>` package identifier for `rust/crates/<crate>/...`."""
    parts = Path(rel).parts
    if len(parts) >= 3 and parts[0] == "rust" and parts[1] == "crates":
        return parts[2].replace("-", "_")
    return None


def module_segments_of(rel: str) -> list[str]:
    """Return module path segments inside `src/` for a shipped Rust file."""
    parts = list(Path(rel).with_suffix("").parts)
    if "src" in parts:
        segs = parts[parts.index("src") + 1 :]
    else:
        segs = parts[-2:]
    if segs and segs[-1] in ("mod", "lib"):
        segs = segs[:-1]
    return segs


def match_imported_file(
    importer: str,
    prefix: str,
    candidates: list[tuple[str, str, str]],
) -> tuple[str, str, str] | None:
    """Resolve `use <prefix>::<item>` strictly against `candidates` `[(path, area, lean)]`.

    Requires strict crate/module alignment and unique Lean-reference agreement across
    all matching candidate files; returns `(path, area, lean)` or `None`.
    """
    segs = [s for s in prefix.split("::") if s]
    if not segs:
        return None
    imp_crate = crate_key_of(importer)
    hits: list[tuple[str, str, str]] = []
    if segs[0].startswith(("rtdb_", "logkeeper_")):
        want_crate = segs[0].removeprefix("rtdb_").removeprefix("logkeeper_")
        mod_segs = segs[1:]
        for sp, area, lean in candidates:
            if sp == importer:
                continue
            sp_crate = crate_key_of(sp)
            if sp_crate != want_crate:
                continue
            sp_mods = module_segments_of(sp)
            if not mod_segs:
                hits.append((sp, area, lean))
            elif sp_mods[: len(mod_segs)] == mod_segs or (sp_mods and sp_mods[-1] == mod_segs[-1]):
                hits.append((sp, area, lean))
    elif segs[0] in ("crate", "super", "self"):
        mod_segs = [s for s in segs if s not in ("crate", "super", "self")]
        imp_parent = Path(importer).parent
        for sp, area, lean in candidates:
            if sp == importer:
                continue
            if imp_crate is not None and crate_key_of(sp) != imp_crate:
                continue
            sp_mods = module_segments_of(sp)
            if not mod_segs:
                sp_path = Path(sp)
                if sp_path.parent == imp_parent or sp_path.with_suffix("") == imp_parent:
                    hits.append((sp, area, lean))
            elif sp_mods[: len(mod_segs)] == mod_segs or (sp_mods and sp_mods[-1] == mod_segs[-1]):
                hits.append((sp, area, lean))
    else:
        mod = segs[-1]
        for sp, area, lean in candidates:
            if sp != importer and Path(sp).stem == mod:
                hits.append((sp, area, lean))

    if not hits:
        return None
    leans = {lean for _, _, lean in hits}
    if len(leans) != 1:
        return None
    return hits[0]


def expand_same_file_specs(
    txt: str,
    rust: core.Rust,
    seed_specs: dict[str, tuple[str, str, tuple[str, ...], bool, bool]],
    *,
    allow_backward_helpers: bool = True,
) -> dict[str, tuple[str, str, tuple[str, ...], bool, bool]]:
    """Compute transitive same-file spec closure over `seed_specs`.

    - Forward (wrapper/composition specs): a same-file `spec fn W` whose body calls one or
      more grounded specs and all such called specs agree on a single unique `lean_ref`.
    - Backward (helper specs, when `allow_backward_helpers`): a same-file `spec fn H` called
      inside the body of grounded specs when all grounded callers agree on a single `lean_ref`.

    Returns ONLY newly derived closure specs (never overwriting `seed_specs`).
    """
    all_specs: dict[str, list[core.Function]] = defaultdict(list)
    for f in rust.of("spec"):
        all_specs[f.name].append(f)
    if not all_specs:
        return {}

    spec_bodies: dict[str, str] = {}
    spec_is_method: dict[str, bool] = {}
    for sn, funcs in all_specs.items():
        spec_bodies[sn] = "\n".join(
            strip_rust_comments(txt[f.body[0] : f.body[1]]) for f in funcs if f.body is not None
        )
        spec_is_method[sn] = any(bool(f.receiver) for f in funcs)

    # Pre-collect same-file `proof fn` equivalence clauses (`lhs == rhs` / `lhs <==> rhs`).
    proof_eq_pairs: list[tuple[str, str]] = []
    for pf in rust.of("proof"):
        pens = extract_ensures(pf.contract)
        if not pens:
            continue
        for cl in split_top_level_clauses(pens):
            work = [strip_outer_parens(cl)]
            while work:
                cur = work.pop()
                if cur.startswith("forall"):
                    qb = strip_quantifier_head(cur, "forall")
                    if qb:
                        cur = strip_outer_parens(qb)
                imp = split_top_level_op(cur, ("==>",))
                if imp is not None:
                    cur = strip_outer_parens(imp[2])
                if cur.startswith("{") and cur.endswith("}"):
                    tail = unwrap_block_tail(cur)
                    if tail:
                        work.extend(strip_outer_parens(p) for p in split_top_level_and(tail))
                    continue
                eq = split_top_level_op(cur, ("==", "<==>"))
                if eq is not None:
                    proof_eq_pairs.append((strip_outer_parens(eq[0]), strip_outer_parens(eq[2])))

    # grounded maps spec_name -> (area, lean, qualifiers, allow_unqualified, allow_method)
    grounded: dict[str, tuple[str, str, tuple[str, ...], bool, bool]] = dict(seed_specs)
    derived: dict[str, tuple[str, str, tuple[str, ...], bool, bool]] = {}

    for _ in range(8):
        changed = False
        # Forward: same-file wrapper spec calling grounded spec(s)
        for sn, body in spec_bodies.items():
            if sn in grounded or not body:
                continue
            hit_pairs: set[tuple[str, str]] = set()
            for gname, (area, lean, quals, unqual, meth) in grounded.items():
                if has_spec_call(body, gname, quals, unqual, meth):
                    hit_pairs.add((area, lean))
            if hit_pairs and len({l for _, l in hit_pairs}) == 1:
                area, lean = sorted(hit_pairs)[0]
                is_m = spec_is_method[sn]
                entry = (area, lean, (), not is_m, is_m)
                grounded[sn] = entry
                derived[sn] = entry
                changed = True

        # Proof-equivalence: same-file `proof fn` directly proves `A(...) == B(...)` or `<==>`
        # where `B` is grounded and all grounded specs equated to `A` agree on a single unique Lean ref.
        if proof_eq_pairs:
            eq_hits: dict[str, set[tuple[str, str]]] = defaultdict(set)
            for lhs, rhs in proof_eq_pairs:
                # Strip trailing `as nat` / `as int` casts on either side when matching spec calls.
                lhs_c = re.sub(r"\s+as\s+(?:nat|int|u\d+|i\d+|usize|isize)\s*$", "", lhs)
                rhs_c = re.sub(r"\s+as\s+(?:nat|int|u\d+|i\d+|usize|isize)\s*$", "", rhs)
                for gname, (area, lean, quals, unqual, meth) in grounded.items():
                    if is_direct_spec_expr(rhs_c, gname, quals, unqual, meth):
                        for cand in all_specs:
                            if cand not in grounded:
                                cm = spec_is_method[cand]
                                if is_direct_spec_expr(lhs_c, cand, (), not cm, cm):
                                    eq_hits[cand].add((area, lean))
                    if is_direct_spec_expr(lhs_c, gname, quals, unqual, meth):
                        for cand in all_specs:
                            if cand not in grounded:
                                cm = spec_is_method[cand]
                                if is_direct_spec_expr(rhs_c, cand, (), not cm, cm):
                                    eq_hits[cand].add((area, lean))
            for cand, pairs in eq_hits.items():
                if cand not in grounded and pairs and len({l for _, l in pairs}) == 1:
                    area, lean = sorted(pairs)[0]
                    is_m = spec_is_method[cand]
                    entry = (area, lean, (), not is_m, is_m)
                    grounded[cand] = entry
                    derived[cand] = entry
                    changed = True

        # Backward: same-file helper spec invoked by grounded same-file spec(s)
        if allow_backward_helpers:
            for cand in all_specs:
                if cand in grounded:
                    continue
                cand_m = spec_is_method[cand]
                caller_pairs: set[tuple[str, str]] = set()
                for gname, (area, lean, _, _, _) in grounded.items():
                    gbody = spec_bodies.get(gname, "")
                    if gbody and has_spec_call(gbody, cand, (), not cand_m, cand_m):
                        caller_pairs.add((area, lean))
                if caller_pairs and len({l for _, l in caller_pairs}) == 1:
                    area, lean = sorted(caller_pairs)[0]
                    entry = (area, lean, (), not cand_m, cand_m)
                    grounded[cand] = entry
                    derived[cand] = entry
                    changed = True

        if not changed:
            break

    return derived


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
    """Mechanism 3: resolve Verus proof/law bridges in `verification/verus/<area>/*.rs`
    to shipped exec functions (covering both `link_projection.rs` specs and mounted shipped specs)."""
    verif_files: dict[str, dict[str, tuple[str, str]]] = defaultdict(dict)
    shipped_specs_by_file: dict[str, dict[str, tuple[str, str]]] = defaultdict(dict)
    for (path, spec_name), (area, lean) in verified_specs.items():
        if path.startswith("verification/verus/"):
            verif_files[path][spec_name] = (area, lean)
        elif path.startswith("rust/"):
            shipped_specs_by_file[path][spec_name] = (area, lean)

    verus_roots = [d for d in (root / "verification/verus", root / "verification/rtdb/dependencies") if d.is_dir()]
    if not verus_roots:
        return []

    derived: list[DerivedLink] = []
    for verus_root in verus_roots:
        for area_dir in sorted(verus_root.iterdir()):
            if not area_dir.is_dir():
                continue
            rs_files = sorted(area_dir.glob("*.rs"))
            if not rs_files:
                continue
            # Map `#[path = "..."] mod <alias>;` across all .rs files in this Verus area.
            mod_to_file: dict[str, str] = {}
            for rs in rs_files:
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

            # Collect mounted shipped verified specs for this area (only unambiguous names).
            mounted_specs: dict[str, list[tuple[str, str, str]]] = defaultdict(list)  # spec_name -> [(mod, area, lean)]
            for mod, rel in mod_to_file.items():
                for sn, (area, lean) in shipped_specs_by_file.get(rel, {}).items():
                    mounted_specs[sn].append((mod, area, lean))

            for rs in rs_files:
                vf = rs.relative_to(root).as_posix()
                local_linked_specs = verif_files.get(vf, {})
                if not local_linked_specs and not mounted_specs:
                    continue
                src = rs.read_text(encoding="utf-8", errors="replace")
                if "assert" not in src:
                    continue
                rust = parse_rust_safe(src)
                if rust is None:
                    continue

                # Resolve `use crate::<mod>::<fn> [as <alias>];` and `use crate::<mod>::{...};`
                cleaned_src = strip_rust_comments(src)
                imported: dict[str, tuple[str, str]] = {}  # local_name -> (shipped_file, real_fn_name)
                for m in USE_SINGLE_RE.finditer(cleaned_src):
                    path_segs = m.group(1).split("::")
                    for seg in path_segs:
                        if seg in mod_to_file:
                            real_name = m.group(2)
                            local_name = m.group(3) or real_name
                            imported[local_name] = (mod_to_file[seg], real_name)
                            break
                for m in USE_GROUP_RE.finditer(cleaned_src):
                    path_segs = m.group(1).split("::")
                    for seg in path_segs:
                        if seg in mod_to_file:
                            shipped_file = mod_to_file[seg]
                            for item in m.group(2).split(","):
                                item = item.strip()
                                if not item:
                                    continue
                                am = re.fullmatch(r"([a-z_][a-z_0-9]*)(?:\s+as\s+([a-z_][a-z_0-9]*))?", item)
                                if am:
                                    real_name = am.group(1)
                                    local_name = am.group(2) or real_name
                                    imported[local_name] = (shipped_file, real_name)
                            break

                # Candidate specs usable in asserts of this file:
                # 1) Local linked specs declared in `vf` (`projection_bridge`)
                # 2) Mounted shipped linked specs imported or `mod::`-qualified (`law_bridge`)
                spec_candidates: list[tuple[str, str, str, tuple[str, ...], bool, str]] = []
                for sn, (area, lean) in local_linked_specs.items():
                    spec_candidates.append((sn, area, lean, (), True, "projection_bridge"))
                for sn, entries in mounted_specs.items():
                    if sn in local_linked_specs:
                        continue
                    if len({l for _, _, l in entries}) != 1:
                        continue
                    quals = tuple(sorted({mod for mod, _, _ in entries}))
                    _, area, lean = entries[0]
                    is_imported_spec = sn in imported and any(imported[sn][0] == mod_to_file[m] for m in quals)
                    has_glob = any(
                        re.search(rf"\buse\s+crate::(?:[\w:]+::)?{re.escape(m)}::\*\s*;", cleaned_src)
                        for m in quals
                    )
                    spec_candidates.append((sn, area, lean, quals, is_imported_spec or has_glob, "law_bridge"))

                if not spec_candidates:
                    continue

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
                        qm = re.match(r"^(?:crate::)?([a-z_][a-z_0-9]*)::([a-z_][a-z_0-9]*)\s*\(", rhs)
                        if qm and qm.group(1) in mod_to_file:
                            call_bindings.append((pat_vars, mod_to_file[qm.group(1)], qm.group(2)))
                            continue
                        im = re.match(r"^([a-z_][a-z_0-9]*)\s*\(", rhs)
                        if im and im.group(1) in imported:
                            sfile, sfn = imported[im.group(1)]
                            call_bindings.append((pat_vars, sfile, sfn))

                    # Match each assert equating a variable derived from a shipped call (or direct shipped call)
                    # to a linked spec!
                    for assert_expr in asserts:
                        eq = split_top_level_op(strip_outer_parens(assert_expr), ("==", "<==>"))
                        if eq is None:
                            continue
                        lhs, _, rhs = eq
                        matched_spec = None
                        other_side = None
                        for sn, area, lean, quals, unqual, bkind in spec_candidates:
                            if is_direct_spec_expr(rhs, sn, quals, unqual):
                                matched_spec = (sn, area, lean, bkind)
                                other_side = lhs
                                break
                            if is_direct_spec_expr(lhs, sn, quals, unqual):
                                matched_spec = (sn, area, lean, bkind)
                                other_side = rhs
                                break
                        if matched_spec is None or other_side is None:
                            continue
                        sn, area, lean, bkind = matched_spec
                        targets: list[tuple[str, str]] = []
                        other_s = strip_outer_parens(other_side)
                        # Direct call inside assert: `assert(mod::shipped_fn(...) == linked_spec(...))`
                        dqm = re.match(r"^(?:crate::)?([a-z_][a-z_0-9]*)::([a-z_][a-z_0-9]*)\s*\(", other_s)
                        if dqm and dqm.group(1) in mod_to_file:
                            targets.append((mod_to_file[dqm.group(1)], dqm.group(2)))
                        dim = re.match(r"^([a-z_][a-z_0-9]*)\s*\(", other_s)
                        if dim and dim.group(1) in imported:
                            targets.append(imported[dim.group(1)])
                        other_idents = set(IDENT_RE.findall(other_side))
                        for bound_vars, shipped_file, shipped_fn in call_bindings:
                            flowed = trace_derived_vars(body, bound_vars)
                            if flowed & other_idents:
                                targets.append((shipped_file, shipped_fn))

                        for shipped_file, shipped_fn in targets:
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
                            if not matching_execs or not all(
                                extract_ensures(ef.contract) for ef in matching_execs
                            ):
                                continue
                            derived.append(
                                DerivedLink(
                                    path=shipped_file,
                                    function=shipped_fn,
                                    lean=lean,
                                    kind=bkind,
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
    same_file_specs: dict[str, dict[str, tuple[str, str, tuple[str, ...], bool, bool]]] = defaultdict(dict)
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
        is_m = any(bool(f.receiver) for f in spec_objs)
        same_file_specs[path][name] = (area, lean, (), not is_m, is_m)
        if any(f.opened for f in spec_objs):
            exportable_specs[name].append((path, area, lean))

    derived_by_key: dict[tuple[str, str], DerivedLink] = {}

    def evaluate_file(
        path: str,
        candidates_for_file: dict[str, tuple[str, str, tuple[str, ...], bool, bool]],
        prefix_kind: str,
        forbid_local_shadow: bool = False,
    ) -> None:
        txt, rust = get_rust(path)
        if rust is None:
            return
        if forbid_local_shadow:
            local_names = {f.name for f in rust.functions}
            filtered: dict[str, tuple[str, str, tuple[str, ...], bool, bool]] = {}
            for sn, (area, lean, quals, unqual, meth) in candidates_for_file.items():
                allow_u = unqual and (sn not in local_names)
                if allow_u or quals or meth:
                    filtered[sn] = (area, lean, quals, allow_u, meth)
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

    # Mechanism 1a: direct same-file contract bindings.
    for path, cands in sorted(same_file_specs.items()):
        evaluate_file(path, cands, "same_file")

    # Mechanism 1b: transitive same-file spec closure (wrapper & helper specs with unique Lean ref).
    for path, cands in sorted(same_file_specs.items()):
        txt, rust = get_rust(path)
        if rust is None:
            continue
        closure = expand_same_file_specs(txt, rust, cands, allow_backward_helpers=True)
        if closure:
            evaluate_file(path, closure, "same_file_closure")
            # Export newly closed `open spec fn`s for cross-file imports too.
            for sn, (area, lean, _, _, _) in closure.items():
                spec_objs = [f for f in rust.of("spec") if f.name == sn]
                if any(f.opened for f in spec_objs):
                    exportable_specs[sn].append((path, area, lean))

    # Mechanism 2: cross-file contract bindings (explicitly imported or module-qualified) + multi-pass closure.
    verus_files = resolve_verus_shipped_files(root)
    exported_seen: set[tuple[str, str]] = {
        (sp, sn) for sn, entries in exportable_specs.items() for sp, _, _ in entries
    }
    for _m2_pass in range(3):
        new_exports = 0
        for path in sorted(verus_files):
            full = root / path
            if not full.is_file():
                continue
            txt = rust_cache[path][0] if path in rust_cache else full.read_text(encoding="utf-8")
            if "ensures" not in txt and "spec fn" not in txt:
                continue
            cleaned = strip_rust_comments(txt)
            cross_cands: dict[str, tuple[str, str, tuple[str, ...], bool, bool]] = {}
            # (a) Explicit `use <prefix>::<spec> [as <alias>];`
            for m in USE_SINGLE_RE.finditer(cleaned):
                spec_name = m.group(2)
                local = m.group(3) or spec_name
                if spec_name not in exportable_specs:
                    continue
                hit = match_imported_file(path, m.group(1), exportable_specs[spec_name])
                if hit is not None:
                    _, area, lean = hit
                    cross_cands[local] = (area, lean, (), True, False)
            # (b) Explicit `use <prefix>::{..., <spec> [as <alias>], ...};`
            for m in USE_GROUP_RE.finditer(cleaned):
                prefix = m.group(1)
                for item in m.group(2).split(","):
                    item = item.strip()
                    am = re.fullmatch(r"([a-z_][a-z_0-9]*)(?:\s+as\s+([a-z_][a-z_0-9]*))?", item)
                    if not am:
                        continue
                    spec_name = am.group(1)
                    local = am.group(2) or spec_name
                    if spec_name not in exportable_specs:
                        continue
                    hit = match_imported_file(path, prefix, exportable_specs[spec_name])
                    if hit is not None:
                        _, area, lean = hit
                        cross_cands[local] = (area, lean, (), True, False)
            # (c) Qualified `<mod>::<spec>(` calls (strictly requires qualifier unless also imported!)
            for cm in QUAL_CALL_RE.finditer(cleaned):
                mod, spec_name = cm.group(1), cm.group(2)
                if spec_name not in exportable_specs:
                    continue
                hits = [
                    (sp, area, lean)
                    for sp, area, lean in exportable_specs[spec_name]
                    if sp != path and Path(sp).stem == mod
                ]
                if hits and len({l for _, _, l in hits}) == 1:
                    _, area, lean = hits[0]
                    prev = cross_cands.get(spec_name)
                    quals = tuple(sorted({*(prev[2] if prev else ()), mod}))
                    allow_u = prev[3] if prev else False
                    cross_cands[spec_name] = (area, lean, quals, allow_u, False)
            if cross_cands:
                evaluate_file(path, cross_cands, "cross_file", forbid_local_shadow=True)
                # Also expand local wrapper specs defined in `path` over imported linked specs (no backward helpers).
                txt2, rust2 = get_rust(path)
                if rust2 is not None:
                    local_names = {f.name for f in rust2.functions}
                    non_shadowed = {
                        sn: (a, l, q, u and (sn not in local_names), m)
                        for sn, (a, l, q, u, m) in cross_cands.items()
                        if (u and (sn not in local_names)) or q
                    }
                    if non_shadowed:
                        cross_closure = expand_same_file_specs(
                            txt2, rust2, non_shadowed, allow_backward_helpers=False
                        )
                        if cross_closure:
                            evaluate_file(path, cross_closure, "cross_file_closure")
                            for sn, (area, lean, _, _, _) in cross_closure.items():
                                if (path, sn) not in exported_seen:
                                    spec_objs = [f for f in rust2.of("spec") if f.name == sn]
                                    if any(f.opened for f in spec_objs):
                                        exportable_specs[sn].append((path, area, lean))
                                        exported_seen.add((path, sn))
                                        new_exports += 1
        if not new_exports:
            break

    # Mechanism 3: Verus `link_projection.rs` and `laws.rs` proof bridges.
    for bridge in find_projection_bridges(root, verified_specs, rust_cache):
        key = (bridge.path, bridge.function)
        if key in direct_keys or (bridge.path, bridge.function + "_spec") in direct_keys or key in derived_by_key:
            continue
        derived_by_key[key] = bridge

    # Mechanism 4: Verified exec-to-exec contract delegation (same-file and strictly imported cross-file).
    # Build index of already-linked shipped exec functions (including `name + "_spec"` direct links!).
    linked_exec_map: dict[tuple[str, str], tuple[str, str, bool]] = {}  # (path, fn) -> (area, lean, is_method)
    for (p, fn), dl in derived_by_key.items():
        if p.startswith("rust/"):
            _, r = get_rust(p)
            is_m = bool(r and any(f.name == fn and f.receiver for f in r.of("exec")))
            linked_exec_map[(p, fn)] = (dl.area, dl.lean, is_m)
    for (p, sn), (area, lean) in verified_specs.items():
        if not p.startswith("rust/"):
            continue
        txt, r = get_rust(p)
        if r is None:
            continue
        exec_names = {f.name for f in r.of("exec")}
        cand_fn = sn.removesuffix("_spec") if sn.endswith("_spec") else sn
        if cand_fn in exec_names and (p, cand_fn) not in linked_exec_map:
            is_m = any(f.name == cand_fn and f.receiver for f in r.of("exec"))
            linked_exec_map[(p, cand_fn)] = (area, lean, is_m)

    candidate_files = sorted(verus_files | {p for p, _ in linked_exec_map})
    for _pass in range(5):
        # Index exportable linked exec functions by bare name for cross-file strict import matching.
        execs_by_name: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
        same_file_linked: dict[str, dict[str, tuple[str, str, bool]]] = defaultdict(dict)
        for (p, fn), (area, lean, is_m) in linked_exec_map.items():
            same_file_linked[p][fn] = (area, lean, is_m)
            if not is_m:
                execs_by_name[fn].append((p, area, lean))

        added_this_pass: list[DerivedLink] = []
        for path in candidate_files:
            txt, rust = get_rust(path)
            if rust is None or "ensures" not in txt:
                continue
            cleaned = strip_rust_comments(txt)
            local_linked = same_file_linked.get(path, {})
            local_fn_names = {f.name for f in rust.functions}

            # Strictly resolved cross-file imported linked execs (never shadowed locally).
            imported_execs: dict[str, tuple[str, str, str]] = {}  # local -> (area, lean, target_desc)
            for m in USE_SINGLE_RE.finditer(cleaned):
                real = m.group(2)
                local = m.group(3) or real
                if real not in execs_by_name or local in local_fn_names:
                    continue
                hit = match_imported_file(path, m.group(1), execs_by_name[real])
                if hit is not None:
                    sp, area, lean = hit
                    imported_execs[local] = (area, lean, f"{sp}::{real}")
            for m in USE_GROUP_RE.finditer(cleaned):
                prefix = m.group(1)
                for item in m.group(2).split(","):
                    item = item.strip()
                    am = re.fullmatch(r"([a-z_][a-z_0-9]*)(?:\s+as\s+([a-z_][a-z_0-9]*))?", item)
                    if not am:
                        continue
                    real = am.group(1)
                    local = am.group(2) or real
                    if real not in execs_by_name or local in local_fn_names:
                        continue
                    hit = match_imported_file(path, prefix, execs_by_name[real])
                    if hit is not None:
                        sp, area, lean = hit
                        imported_execs[local] = (area, lean, f"{sp}::{real}")

            # Module-qualified calls `<mod>::<fn>(` where `<mod>` uniquely resolves to a linked exec file.
            qual_execs: dict[tuple[str, str], tuple[str, str, str]] = {}  # (mod, fn) -> (area, lean, target_desc)
            for cm in QUAL_CALL_RE.finditer(cleaned):
                mod, real = cm.group(1), cm.group(2)
                if real not in execs_by_name:
                    continue
                hits = [
                    (sp, area, lean)
                    for sp, area, lean in execs_by_name[real]
                    if sp != path and Path(sp).stem == mod
                ]
                if hits and len({l for _, _, l in hits}) == 1:
                    sp, area, lean = hits[0]
                    qual_execs[(mod, real)] = (area, lean, f"{sp}::{real}")

            if not local_linked and not imported_execs and not qual_execs:
                continue

            tranges = test_ranges(txt)
            execs = [f for f in rust.of("exec") if not in_test(f.item_start, tranges, txt)]
            by_bare_name: dict[str, list[core.Function]] = defaultdict(list)
            for f in execs:
                by_bare_name[f.name].append(f)

            for bare_name, overloads in sorted(by_bare_name.items()):
                key = (path, bare_name)
                if key in direct_keys or (path, bare_name + "_spec") in direct_keys or key in derived_by_key:
                    continue
                matched_overloads: list[tuple[str, str, str, str]] = []  # (area, lean, kind, via)
                for f in overloads:
                    if f.body is None:
                        matched_overloads = []
                        break
                    ens = extract_ensures(f.contract)
                    ret = f.ret.name if (f.ret and f.ret.name) else None
                    if not ens or not mentions_output(ens, ret):
                        matched_overloads = []
                        break
                    body = strip_rust_comments(txt[f.body[0] : f.body[1]])
                    # Check same-file linked exec calls first, then strictly imported / qualified cross-file calls.
                    hits_local: set[tuple[str, str, str]] = set()
                    for ln, (area, lean, is_m) in local_linked.items():
                        if ln == bare_name:
                            continue
                        if has_spec_call(body, ln, (), not is_m, is_m):
                            hits_local.add((area, lean, ln))
                    hits_cross: set[tuple[str, str, str]] = set()
                    for ln, (area, lean, desc) in imported_execs.items():
                        if has_spec_call(body, ln, (), True, False):
                            hits_cross.add((area, lean, desc))
                    for (mod, real), (area, lean, desc) in qual_execs.items():
                        if has_spec_call(body, real, (mod,), False, False):
                            hits_cross.add((area, lean, desc))

                    all_leans = {l for _, l, _ in hits_local} | {l for _, l, _ in hits_cross}
                    if len(all_leans) != 1:
                        matched_overloads = []
                        break
                    if hits_local:
                        area, lean, via = sorted(hits_local)[0]
                        matched_overloads.append((area, lean, "same_file_exec_delegation", via))
                    else:
                        area, lean, via = sorted(hits_cross)[0]
                        matched_overloads.append((area, lean, "cross_file_exec_delegation", via))

                if not matched_overloads:
                    continue
                if len({m[1] for m in matched_overloads}) != 1:
                    continue
                area, lean, dkind, via = matched_overloads[0]
                dl = DerivedLink(
                    path=path,
                    function=bare_name,
                    lean=lean,
                    kind=dkind,
                    area=area,
                    via_spec=via,
                    evidence=f"verified exec calls linked `{via}`",
                )
                derived_by_key[key] = dl
                added_this_pass.append(dl)

        if not added_this_pass:
            break
        for dl in added_this_pass:
            _, r = get_rust(dl.path)
            is_m = bool(r and any(f.name == dl.function and f.receiver for f in r.of("exec")))
            linked_exec_map[(dl.path, dl.function)] = (dl.area, dl.lean, is_m)

    return sorted(derived_by_key.values(), key=lambda d: (d.path, d.function))


def derived_links_map(root: Path = ROOT, specs: dict | None = None) -> dict[tuple[str, str], str]:
    """Return `{(path, function): lean_ref}` for all mechanically derived links."""
    return {(d.path, d.function): d.lean for d in derive_links(root, specs)}
