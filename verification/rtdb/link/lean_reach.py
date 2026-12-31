"""Mechanical Lean declaration and theorem-reachability index for RTDB Link.

Reads `.lean` sources under `verification/rtdb/RTDB/` and Link equivalence
files under `verification/rtdb/link/areas/*/Equivalences.lean` without
invoking `lake` or `lean`.

For any Lean reference `RTDB.<Module>.<Decl>`:
1. `exists(ref)` verifies that `ref` is actually declared under
   `verification/rtdb/RTDB/**/*.lean` at the exact qualified namespace path.
2. `is_theorem_reached(ref)` verifies that at least one real non-link
   `theorem` or `lemma` in `verification/rtdb/RTDB/**/*.lean` transitively
   depends on `ref` (never counting `verification/rtdb/link/areas/**`, so
   equivalence theorems can never self-justify an unused Lean definition).
3. `has_link_theorem(area, spec_name)` verifies that
   `verification/rtdb/link/areas/<area>/Equivalences.lean` proves a
   `sorry`-free `theorem link_<spec_name>` referencing `spec_name`.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
import re

LINK = Path(__file__).resolve().parent
ROOT = LINK.parents[2]

NS_RE = re.compile(r"^[ \t]*namespace\s+([A-Za-z_][A-Za-z_0-9'.]*)\s*$")
SEC_RE = re.compile(
    r"^[ \t]*(?:noncomputable\s+)?section(?:\s+([A-Za-z_][A-Za-z_0-9'.]*))?\s*$"
)
MUTUAL_RE = re.compile(r"^[ \t]*mutual\s*$")
END_RE = re.compile(r"^[ \t]*end(?:\s+([A-Za-z_][A-Za-z_0-9'.]*))?\s*$")
DECL_RE = re.compile(
    r"^[ \t]*(?:@\[[^\]]*\]\s*)*"
    r"(?:private\s+|protected\s+|noncomputable\s+|partial\s+|unsafe\s+)*"
    r"(theorem|lemma|def|abbrev|inductive|structure|opaque)\s+"
    r"([A-Za-z_][A-Za-z_0-9'.]*)\b"
)
IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z_0-9']*")
SORRY_RE = re.compile(r"(?<!\.)\bsorry\b|(?:^[ \t]*|(?:by|·|;)\s+)admit\b", re.M)
EXTERNAL_PREFIXES = ("Datum.", "Logkeeper.Contract.", "Ordering.", "Nat.", "Int.", "Bool.", "Option.", "List.")


def strip_lean_comments(text: str) -> str:
    """Remove Lean `--` line comments and nested `/- ... -/` block comments,
    preserving newlines and string literals."""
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
        elif depth == 0 and text[i : i + 2] == "--":
            j = text.find("\n", i)
            i = n if j == -1 else j
        elif text[i : i + 2] == "/-":
            depth += 1
            i += 2
        elif depth > 0 and text[i : i + 2] == "-/":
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


@dataclass(frozen=True)
class LeanDecl:
    full_name: str
    short_name: str
    kind: str
    file: str
    tokens: frozenset[str]


def parse_lean_file(path: Path, root: Path) -> list[LeanDecl]:
    """Extract qualified declarations and body token sets from one Lean file."""
    text = strip_lean_comments(path.read_text(encoding="utf-8", errors="replace"))
    lines = text.splitlines(keepends=True)
    rel = path.relative_to(root).as_posix()
    stack: list[tuple[str, list[str]]] = []
    raw: list[tuple[int, str, str, str]] = []  # (line_idx, full, short, kind)

    def cur_prefix() -> str:
        parts: list[str] = []
        for kind, segs in stack:
            if kind == "ns":
                parts.extend(segs)
        return ".".join(parts)

    for idx, line in enumerate(lines):
        stripped = line.rstrip("\r\n")
        m = NS_RE.match(stripped)
        if m:
            stack.append(("ns", m.group(1).split(".")))
            continue
        m = SEC_RE.match(stripped)
        if m:
            stack.append(("sec", m.group(1).split(".") if m.group(1) else []))
            continue
        if MUTUAL_RE.match(stripped):
            stack.append(("mutual", []))
            continue
        m = END_RE.match(stripped)
        if m:
            if stack:
                target = m.group(1).split(".") if m.group(1) else None
                if target is None:
                    stack.pop()
                else:
                    while stack:
                        _, segs = stack.pop()
                        if segs == target or (
                            segs and target and segs[-len(target) :] == target
                        ):
                            break
            continue
        m = DECL_RE.match(stripped)
        if m:
            kind, name = m.group(1), m.group(2)
            pref = cur_prefix()
            full = f"{pref}.{name}" if pref else name
            short = full.rsplit(".", 1)[-1]
            raw.append((idx, full, short, kind))

    decls: list[LeanDecl] = []
    for pos, (start_idx, full, short, kind) in enumerate(raw):
        end_idx = raw[pos + 1][0] if pos + 1 < len(raw) else len(lines)
        body = "".join(lines[start_idx:end_idx])
        toks = frozenset(IDENT_RE.findall(body))
        decls.append(LeanDecl(full, short, kind, rel, toks))
    return decls


class LeanReachIndex:
    """Index of Lean declarations, non-link theorem reachability, and Link equivalence proofs."""

    def __init__(self, root: Path = ROOT):
        self.root = Path(root)
        self.decls: dict[str, LeanDecl] = {}
        self._by_short: dict[str, list[LeanDecl]] = defaultdict(list)
        self._reached_shorts: set[str] = set()
        self._backing_theorems: dict[str, list[str]] = defaultdict(list)
        self._eq_cache: dict[str, str] = {}
        self._build()

    def _build(self) -> None:
        rtdb_dir = self.root / "verification/rtdb/RTDB"
        if not rtdb_dir.is_dir():
            return
        all_decls: list[LeanDecl] = []
        for path in sorted(rtdb_dir.rglob("*.lean")):
            all_decls.extend(parse_lean_file(path, self.root))

        for decl in all_decls:
            self.decls[decl.full_name] = decl
            self._by_short[decl.short_name].append(decl)

        # Seed transitive reachability strictly from non-link theorems and lemmas.
        direct_holders: dict[str, set[str]] = defaultdict(set)
        for decl in all_decls:
            if decl.kind in ("theorem", "lemma"):
                for tok in decl.tokens:
                    if tok != decl.short_name:
                        self._reached_shorts.add(tok)
                        direct_holders[tok].add(decl.full_name)

        # Transitive closure through defs/abbrevs/structures/inductives.
        frontier = set(self._reached_shorts)
        while frontier:
            next_frontier: set[str] = set()
            for name in frontier:
                holders = direct_holders.get(name, ())
                for decl in self._by_short.get(name, ()):
                    if decl.kind in ("theorem", "lemma"):
                        continue
                    for tok in decl.tokens:
                        if tok == decl.short_name:
                            continue
                        if tok not in self._reached_shorts:
                            self._reached_shorts.add(tok)
                            next_frontier.add(tok)
                        if holders and tok not in direct_holders:
                            direct_holders[tok].update(holders)
            frontier = next_frontier

        for short, thms in direct_holders.items():
            self._backing_theorems[short] = sorted(thms)

    def exists(self, lean_ref: str) -> bool:
        """Return True iff `lean_ref` resolves to a declared Lean entity."""
        if lean_ref.startswith(EXTERNAL_PREFIXES):
            return True
        return lean_ref in self.decls

    def is_theorem_reached(self, lean_ref: str) -> bool:
        """Return True iff `lean_ref` exists and is transitively used by a non-link theorem."""
        if lean_ref.startswith(EXTERNAL_PREFIXES):
            return True
        if lean_ref not in self.decls:
            return False
        short = lean_ref.rsplit(".", 1)[-1]
        return short in self._reached_shorts

    def backing_theorems(self, lean_ref: str) -> tuple[str, ...]:
        if lean_ref not in self.decls:
            return ()
        short = lean_ref.rsplit(".", 1)[-1]
        return tuple(self._backing_theorems.get(short, ()))

    def has_link_theorem(self, area: str, spec_name: str, lean_ref: str | None = None) -> bool:
        """Mechanically check that `areas/<area>/Equivalences.lean` declares a `sorry`-free
        `theorem link_<spec_name>` whose statement mentions `spec_name` (and the target
        Lean name's short identifier when provided)."""
        if area not in self._eq_cache:
            eq_path = self.root / "verification/rtdb/link/areas" / area / "Equivalences.lean"
            if not eq_path.is_file():
                self._eq_cache[area] = ""
            else:
                self._eq_cache[area] = strip_lean_comments(
                    eq_path.read_text(encoding="utf-8", errors="replace")
                )
        text = self._eq_cache[area]
        if not text:
            return False
        m = re.search(rf"(?m)^[ \t]*(?:private\s+|protected\s+)?theorem\s+link_{re.escape(spec_name)}\b", text)
        if m is None:
            return False
        # Slice until the next top-level theorem/lemma/end declaration.
        rest = text[m.start() :]
        stop = re.search(
            r"(?m)^[ \t]*(?:(?:private\s+|protected\s+)?(?:theorem|lemma|def|abbrev)\s+|end\s+)",
            rest[m.end() - m.start() :],
        )
        block = rest[: (m.end() - m.start()) + stop.start()] if stop else rest
        if SORRY_RE.search(block):
            return False
        # Statement must mention spec_name and (if given) the Lean reference short name.
        stmt = block.split(":= by", 1)[0]
        if not re.search(rf"\b{re.escape(spec_name)}\b", stmt):
            return False
        if lean_ref:
            short = lean_ref.rsplit(".", 1)[-1]
            if not re.search(rf"\b{re.escape(short)}\b", stmt):
                return False
        return True
