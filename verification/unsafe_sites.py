#!/usr/bin/env python3
"""Refuse unsafe Rust that no register names, and a crate that does not close itself to more.

The proofs read safe Rust. Unsafe code can break any of them, so each shipped
site is trusted by name. `unsafe_sites.tsv` has one row for each shipped file
that holds some: its sites by kind, the premise it rests on (`PREMISES`) and
why it stands. The premises are stated in RTDB's
`verification/assumptions.md`. This check reads the sources, compiles nothing
and refuses

- a file whose sites differ from its row, a row whose file holds none, and a
  row whose premise has no statement,
- a site without its invariant: a `SAFETY:` comment on it, or a `# Safety`
  section on a function or a trait. Foreign functions may share one
  `//! # Safety` section at the head of their file. Their blocks still need
  local justification. Each marker needs an explanation in the comment
  or its continuation. Each site needs its own marker, even when sites
  nest or share a line. A comment above each export must justify the symbol
  or section independently of the caller's obligations,
- a crate root that does not refuse unsafe code. It says `forbid`, or `deny`
  when a file of its package has a row. A root that is itself a foreign table
  may say `allow`, and then each file without a row says `forbid`,
- an `allow`, `expect` or `warn` for `unsafe_code` in a file without a row,
  and a row whose file has no direct allowance attribute.

Verus writes `assume_specification` and `spec const` out as unsafe code. A crate
with one of them says so under `not(verus_keep_ghost)`, which is every build
that ships. A crate without one says it plainly.

Tests, benchmarks, examples, build scripts, `vendor/` and items that only Verus
compiles are not read. The check reads text: an `unsafe` that a macro of another
crate writes is not seen.

`--list` prints the sites, `--self-test` runs the controls.
"""

import argparse
import bisect
from collections import Counter
from pathlib import Path
import re
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[1]
REGISTER = Path(__file__).with_suffix(".tsv")
ASSUMPTIONS = ROOT / "verification" / "assumptions.md"

PREMISES = ("unsafe-os", "unsafe-engine", "unsafe-host-abi", "unsafe-caller", "unsafe-cpu", "unsafe-memory",
            "unsafe-marker")
KINDS = ("block", "fn", "impl", "trait", "extern", "export")

LITERAL = re.compile(
    r"//[^\n]*|/\*|\b(?:br|cr|r)(#*)\".*?\"\1|\"(?:\\.|[^\"\\])*\""
    r"|'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.)|[^\\'\n])'", re.S)
COMMENT_EDGE = re.compile(r"/\*|\*/")
UNSAFE = re.compile(
    r"\bunsafe\s*(?:(?P<block>\{|let\b)|(?P<extern>extern\s*(?:\"[^\"]*\"\s*)?\{)|(?P<impl>impl\b)|(?P<trait>(?:auto\s+)?trait\b)"
    r"|(?P<fn>(?:extern\s*(?:\"[^\"]*\"\s*)?)?fn\s+\w)|(?P<pointer>(?:extern\s*(?:\"[^\"]*\"\s*)?)?fn\s*\()"
    r"|(?P<export>\(\s*(?:no_mangle|export_name|link_section)\b))"
    r"|#!?\[\s*(?P<bare>no_mangle|export_name|link_section)\b|\bunsafe\b")
UNSHIPPED_ITEM = re.compile(r"#\[cfg\((?:(?:test|verus_keep_ghost)|all\(\s*(?:test|verus_keep_ghost)\b[^\]]*)\)\]\s*(?:#\[[^\]]*\]\s*)*")
ITEM_EDGE = re.compile(r"[\[\](){},;]")
DECLARATION = re.compile(
    r"(?:pub\b\s*(?:\([^)]*\)\s*)?)?(?:(?:async|unsafe|default)\b\s*)*"
    r"(?:(?:fn|union)\s+\w|(?:impl|trait|struct|enum|extern|const|static|type|let)\b)")
INNER = re.compile(r"\s*(#!\[)")
BRACKET = re.compile(r"\[|\]")
UNSHIPPED_FILE = re.compile(r"#!\[cfg\((?:test|verus_keep_ghost)\)\]")
GHOST = re.compile(r"\bassume_specification\b|\bspec(?:\s*\(\w+\))?\s+(?:const|static)\b")
SHIPPED_ONLY = r"cfg_attr\(\s*not\(\s*(?:verus_keep_ghost|all\(\s*verus_keep_ghost\s*,[^()]*\))\s*\)\s*,"
LINT = r"#!\[\s*(?:" + SHIPPED_ONLY + r"\s*)?"
# Match a whole lint argument, including its raw identifier spelling.
UNSAFE_LINT = r"\s*\((?:[^(),]*,)*\s*(?:r#)?unsafe_code\s*(?=[,)])"
FORBID = re.compile(LINT + "forbid" + UNSAFE_LINT)
SHIPPED = re.compile(r"#!\[\s*" + SHIPPED_ONLY + r"\s*(?:forbid|deny)" + UNSAFE_LINT)
DENY = re.compile(LINT + "deny" + UNSAFE_LINT)
# Even a target-specific deny requires explicit allowances where it applies.
ANY_DENY = re.compile(r"#!\[\s*(?:cfg_attr\([^\]]*)?\bdeny" + UNSAFE_LINT)
OPEN = re.compile(r"#!\[\s*allow" + UNSAFE_LINT)
ALLOW = re.compile(r"#!?\[\s*allow" + UNSAFE_LINT)
DOWNGRADE = re.compile(r"\b(?:allow|expect|warn)" + UNSAFE_LINT)
SAFETY = re.compile(r"\bSAFETY\b[^:\n]{0,40}:")
STATED = re.compile(SAFETY.pattern + r"|#\s*Safety\b")
SHARED = re.compile(r"(?m)^//! # Safety\b")
FOREIGN_FN = re.compile(r"\bunsafe\s+extern\s*(?:\"[^\"]*\"\s*)?fn\s+\w")


def code(text, *, comments=None):
    """Blank comments and literal contents, optionally collecting the original comment spans."""
    out, at = [], 0
    while found := LITERAL.search(text, at):
        out.append(text[at:found.start()])
        end = found.end()
        if found[0] == "/*":
            depth = 1
            while depth and (edge := COMMENT_EDGE.search(text, end)):
                depth, end = depth + (1 if edge[0] == "/*" else -1), edge.end()
            end = len(text) if depth else end
        word = text[found.start():end]
        if comments is not None and word.startswith("/"):
            comments.append((found.start(), end))
        blank = re.sub(r"[^\n]", " ", word)
        out.append('"' + blank[1:-1] + '"' if word[0] in '"brc' and len(word) > 1 else blank)
        at = end
    return "".join(out) + text[at:]


def closing(blanked, start):
    """The offset after the bracket that closes the one at `start`."""
    depth = 0
    for found in re.finditer(r"[{}]", blanked[start:]):
        depth += 1 if found[0] == "{" else -1
        if depth == 0:
            return start + found.end()
    return len(blanked)


def file_attributes(blanked):
    """Only leading inner attributes govern the file. A module can have its own."""
    at = 0
    while found := INNER.match(blanked, at):
        depth = 1
        for edge in BRACKET.finditer(blanked, found.end()):
            depth += 1 if edge[0] == "[" else -1
            if depth == 0:
                at = edge.end()
                yield blanked[found.start(1):at]
                break
        else:
            return


def unshipped_end(blanked, start):
    """A cfg may guard just one field, argument or arm, even the last one without a comma."""
    declaration = DECLARATION.match(blanked, start)
    depth = 0
    for edge in ITEM_EDGE.finditer(blanked, start):
        if edge[0] in "([":
            depth += 1
        elif edge[0] in ")]":
            if not depth:
                return edge.start()
            depth -= 1
        elif not depth:
            if edge[0] == "}":
                return edge.start()
            if edge[0] == "{":
                return closing(blanked, edge.start())
            # Commas in a declaration's generic parameters or where clause belong to it.
            if edge[0] == ";" or not declaration:
                return edge.end()
    return len(blanked)


def shipped(blanked):
    """The blanked source without the items that only a test build or Verus has."""
    if any(UNSHIPPED_FILE.fullmatch(attr) for attr in file_attributes(blanked)):
        return re.sub(r"[^\n]", " ", blanked)
    at = 0
    while found := UNSHIPPED_ITEM.search(blanked, at):
        end = unshipped_end(blanked, found.end())
        blanked = blanked[:found.start()] + re.sub(r"[^\n]", " ", blanked[found.start():end]) + blanked[end:]
        at = end
    return blanked


def explained(parts, offset, lines, line):
    """A heading alone cannot justify a site or borrow the next site's marker."""
    part = parts[offset]
    found = STATED.search(part)
    if not found:
        return False
    if re.search(r"\w", part[found.end():]):
        return True
    if parts[0].startswith("//"):
        prefix = part[:3] if part.startswith(("///", "//!")) else "//"
        following, first = lines, line + 1
    else:
        prefix = ""
        following, first = parts, offset + 1
    for index in range(first, len(following)):
        text = following[index].lstrip()
        if not text.startswith(prefix) or STATED.search(text):
            return False
        if re.search(r"\w", text):
            return True
    return False


def stated(lines, blanked, comments, claimed, line, kind, column, previous, following):
    """Whether the invariant stands on the site's statement or first in its block."""
    marker = STATED if kind in ("fn", "trait") else SAFETY

    def claim(at, first=0, stop=None):
        for start, part in comments[at]:
            if start < first or (stop is not None and start >= stop):
                continue
            if (at, start) not in claimed and marker.search(part):
                claimed.add((at, start))
                return True
        return False

    if kind != "export":
        # A leading comment belongs to the first site. A trailing comment
        # belongs to the last site before it, even on a line with several.
        if claim(line, column if previous else 0, following):
            return True

    # Prefer the enclosing site's own contract over a comment inside it
    # that could be the only justification for a nested operation.
    if not previous:
        for above in range(line - 1, -1, -1):
            rest = blanked[above].strip()
            if not rest:
                if not lines[above].lstrip().startswith(("//", "*", "/*")):
                    break
                if claim(above):
                    return True
            elif rest[-1] in ";{},":
                # A delimiter inside a continuing attribute belongs to its
                # arguments. After the attribute it bounds the statement.
                if not rest.startswith("#[") or rest.count("[") <= rest.count("]"):
                    break

    if kind != "export":
        _, opening, tail = blanked[line][column:].partition("{")
        if following is None and opening and not tail.strip():
            for below in range(line + 1, len(lines)):
                if not lines[below].lstrip().startswith("//"):
                    break
                if claim(below):
                    return True
    return False


def sites(text):
    """`(line, kind, stated)` of each shipped site."""
    spans = []
    source = code(text, comments=spans)
    blanked = shipped(source)
    lines, blanks = text.split("\n"), source.split("\n")
    starts = [0] + [found.end() for found in re.finditer("\n", text)]
    comments = [[] for _ in lines]
    shared = False
    for start, end in spans:
        comment = text[start:end]
        first = bisect.bisect_right(starts, start) - 1
        parts = comment.split("\n")
        for offset, part in enumerate(parts):
            line = first + offset
            column = 0 if offset else start - starts[first]
            if not explained(parts, offset, lines, line):
                continue
            if offset == 0 and SHARED.match(part):
                if start == starts[first] and not source[:start].strip():
                    shared = True
                continue
            comments[line].append((column, part))
    foreign, located = [], []
    for found in UNSAFE.finditer(blanked):
        kind = "export" if found["bare"] else next((name for name in ("pointer", *KINDS) if found.groupdict().get(name)), "other")
        if kind == "pointer" or any(first < found.start() < last for first, last in foreign):
            continue
        if kind == "extern":
            foreign.append((found.start(), closing(blanked, found.end() - 1)))
        line = bisect.bisect_right(starts, found.start()) - 1
        located.append((line, found.start() - starts[line], kind))
    out, claimed = [], set()
    for index, (line, column, kind) in enumerate(located):
        previous = index > 0 and located[index - 1][0] == line
        following = None
        if index + 1 < len(located) and located[index + 1][0] == line:
            following = located[index + 1][1]
        said = (kind == "fn" and shared and FOREIGN_FN.match(blanked, starts[line] + column) is not None
                or stated(lines, blanks, comments, claimed, line, kind, column, previous, following))
        out.append((line + 1, kind, said))
    return out


def tested(path):
    """Whether a path holds no shipped source."""
    parts = path.split("/")
    return bool({"vendor", "tests", "bench", "benches", "examples", "fixtures", "fuzz", "test_support"} & set(parts[:-1])
                or re.search(r"(?:^|_)tests?\.rs$", parts[-1]) or parts[-1] == "build.rs")


def package_roots(manifest, directory, files):
    """The crate roots of a package that ship: its library and its binaries."""
    data = tomllib.loads(manifest)
    if "package" not in data:
        return None
    base = "" if directory == "." else directory + "/"
    named = [data.get("lib", {}).get("path", "src/lib.rs"), "src/main.rs"]
    named += [target["path"] for target in data.get("bin", []) if "path" in target]
    roots = {str(Path(base + path)) for path in named}
    inner = re.compile(re.escape(base) + r"src/bin/(?:[^/]+\.rs|[^/]+/main\.rs)")
    return sorted(path for path in files if (path in roots or inner.fullmatch(path)) and not tested(path))


def register(text):
    rows = {}
    for number, line in enumerate(text.splitlines(), 1):
        if not line or line.startswith("#"):
            continue
        cells = line.split("\t")
        if len(cells) != 4 or not all(cells) or cells[0] in rows:
            raise SystemExit(f"{REGISTER.name}:{number}: a row is one path, its sites, its premise and the reason, stated once")
        rows[cells[0]] = cells[1:]
    return rows


def spelled(found):
    count = Counter(kind for _, kind, _ in found)
    return " ".join(f"{kind}={count[kind]}" for kind in (*KINDS, "other") if count[kind])


def refusals(texts, packages, rows, assumptions):
    """`texts` by path, `packages` as `(directory, roots)`, and the register's rows."""
    out = []
    held = {path: sites(text) for path, text in texts.items()
            if any(token in text for token in ("unsafe", "no_mangle", "export_name", "link_section"))}
    held = {path: found for path, found in held.items() if found}
    for path, found in sorted(held.items()):
        for line, kind, said in found:
            if kind == "other":
                out.append(f"{path}:{line}: this use of unsafe is not one that the check reads")
            elif not said:
                out.append(f"{path}:{line}: the {kind} does not state its invariant in a SAFETY comment")
        if path not in rows:
            out.append(f"{path}: {spelled(found)}: unsafe code without a row in {REGISTER.name}")
        elif rows[path][0] != spelled(found):
            out.append(f"{path}: holds {spelled(found)}, and its row says {rows[path][0]}")
    for path, (_, premise, _) in sorted(rows.items()):
        if path not in held:
            out.append(f"{REGISTER.name}: {path} holds no unsafe code")
        if premise not in PREMISES:
            out.append(f"{REGISTER.name}: {path}: {premise} is not a premise")
    for premise in PREMISES:
        if not re.search(rf"^\| `{premise}` \|[ \t]*[^\s|][^\n|]*\|[ \t]*$", assumptions, re.M):
            out.append(f"assumptions.md does not state {premise}")
    bases = sorted((directory for directory, _ in packages), key=len, reverse=True)
    members = {}
    for path in texts:
        owner = next((base for base in bases if base == "." or path.startswith(base + "/")), None)
        members.setdefault(owner, []).append(path)
    for path, text in sorted(texts.items()):
        if "unsafe_code" in text and path not in rows and DOWNGRADE.search(shipped(code(text))):
            out.append(f"{path}: lowers the unsafe_code lint and has no row in {REGISTER.name}")
    for directory, roots in packages:
        inside = members.get(directory, [])
        unsafe = [path for path in inside if path in rows]
        ghost = any(GHOST.search(texts[path]) and GHOST.search(code(texts[path])) for path in inside)
        requires_allow = False
        for root in roots:
            attrs = tuple(file_attributes(code(texts[root])))
            forbids = any(map(FORBID.match, attrs))
            denies = any(map(DENY.match, attrs))
            shipped_only = any(map(SHIPPED.match, attrs))
            has_deny = any(map(ANY_DENY.match, attrs))
            requires_allow |= has_deny
            if not forbids and not denies and root in rows and any(map(OPEN.match, attrs)):
                out += [f"{path}: does not refuse unsafe code, and its crate root allows it. Say #![forbid(unsafe_code)]"
                        for path in inside if path not in rows and not any(map(FORBID.match, file_attributes(code(texts[path]))))]
            elif not forbids and not denies:
                out.append(f"{root}: does not refuse unsafe code. Say #![forbid(unsafe_code)]")
            elif has_deny and not unsafe and not (forbids and ghost):
                out.append(f"{root}: denies unsafe code and its package holds none. Say #![forbid(unsafe_code)]")
            elif ghost and not shipped_only:
                out.append(f"{root}: Verus writes unsafe code here. Say it under not(verus_keep_ghost)")
            elif not ghost and shipped_only:
                out.append(f"{root}: refuses unsafe code only outside Verus, and Verus writes none here")
        if requires_allow:
            out += [f"{path}: has a row and does not say allow(unsafe_code)" for path in unsafe
                    if not ALLOW.search(shipped(code(texts[path])))]
    return out


def listed(*patterns):
    out = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", *patterns],
                         cwd=ROOT, check=True, capture_output=True).stdout.decode().split("\0")
    return sorted(path for path in set(out) if path and (ROOT / path).is_file())


def read_sources():
    texts = {path: (ROOT / path).read_text(encoding="utf-8") for path in listed("*.rs")
             if not tested(path) and not path.startswith("verification/")}
    packages = []
    for manifest in listed("Cargo.toml", "*/Cargo.toml"):
        directory = str(Path(manifest).parent)
        if tested(manifest) or directory.startswith("verification"):
            continue
        roots = package_roots((ROOT / manifest).read_text(encoding="utf-8"), directory, texts)
        if roots is not None:
            packages.append((directory, roots))
    return texts, packages


def self_test():
    forbid, deny, allow = "#![forbid(unsafe_code)]\n", "#![deny(unsafe_code)]\n", "#[allow(unsafe_code)]\n"
    said = "    // SAFETY: the pointer is live.\n"
    body = f"{allow}fn read(p: *const u8) -> u8 {{\n{said}    unsafe {{ *p }}\n}}\n"
    row = {"a/src/os.rs": ["block=1", "unsafe-os", "a call"]}
    pair = f"{allow}fn read(p: *const u8) {{\n    unsafe {{ *p }};\n{said}    unsafe {{ *p }};\n}}\n"
    pair_row = {"a/src/os.rs": ["block=2", "unsafe-os", "two reads"]}
    same_line = pair.replace(";\n" + said + "    ", "; ")
    nested = f"{allow}fn read(p: *const u8) {{\n    unsafe {{\n{said}        unsafe {{ *p }};\n    }}\n}}\n"
    foreign = (f"//! # Safety\n//! The caller keeps p live.\n{allow}"
               f'unsafe extern "C" fn read(p: *const u8) -> u8 {{\n\n{said}    unsafe {{ *p }}\n}}\n')
    foreign_row = {"a/src/os.rs": ["block=1 fn=1", "unsafe-caller", "a table"]}
    foreign_without_contract = foreign[foreign.index(allow):]
    symbol = "// SAFETY: this crate alone defines the C entry point f.\n"
    exported_fn = f'{symbol}#[unsafe(no_mangle)]\n{allow}pub unsafe extern "C" fn f() {{}}\n'
    exported_row = {"a/src/os.rs": ["fn=1 export=1", "unsafe-host-abi", "the exported function"]}
    export = f'#![allow(unsafe_code)]\n{symbol}#[unsafe(no_mangle)]\nextern "C" fn f() {{}}\n'
    export_row = {"a/src/lib.rs": ["export=1", "unsafe-host-abi", "the sole definition of f"]}

    assumptions = "\n".join(f"| `{name}` | A contract. |" for name in PREMISES)

    def judge(texts, rows=None):
        return refusals(texts, [("a", ["a/src/lib.rs"])], rows or {}, assumptions)

    admitted = {
        "a closed crate": ({"a/src/lib.rs": forbid}, None),
        "a file lint after nested attribute tokens": ({"a/src/lib.rs": "#![doc = include_str![\"intro.md\"]]\n" + forbid}, None),
        "a stricter platform lint beside deny": ({"a/src/lib.rs": deny + "#![cfg_attr(unix, forbid(unsafe_code))]\n",
                                                  "a/src/os.rs": body}, row),
        "a registered site": ({"a/src/lib.rs": deny + "mod os;\n", "a/src/os.rs": body}, row),
        "the built-in lint alongside other lints": ({"a/src/lib.rs": "#![deny(dead_code, unsafe_code)]\n",
            "a/src/os.rs": body.replace(allow, "#[allow(clippy::missing_safety_doc, unsafe_code,)]\n")}, row),
        "a continued invariant": ({"a/src/lib.rs": deny, "a/src/os.rs":
            body.replace(said, "    // SAFETY:\n    // The pointer is live.\n")}, row),
        "an invariant above a split attribute": ({"a/src/lib.rs": deny, "a/src/os.rs":
            body.replace(said, said + "    #[cfg_attr(unix,\n        allow(unused_unsafe))]\n")}, row),
        "a multiline block invariant": ({"a/src/lib.rs": deny, "a/src/os.rs":
            body.replace(said, "    /* SAFETY:\n     * The pointer is live. */\n")}, row),
        "a comment inside the block": ({"a/src/lib.rs": deny, "a/src/os.rs":
            body.replace(said, "").replace("unsafe { *p }", "unsafe {\n" + said + "        *p\n    }")}, row),
        "separate invariants on one line": ({"a/src/lib.rs": deny, "a/src/os.rs":
            same_line.replace("unsafe {", "unsafe { /* SAFETY: p is live. */")}, pair_row),
        "separate invariants on nested blocks": ({"a/src/lib.rs": deny, "a/src/os.rs":
            nested.replace("    unsafe {", "    // SAFETY: the caller lends p.\n    unsafe {", 1)}, pair_row),
        "separate export and caller contracts": ({"a/src/lib.rs": deny, "a/src/os.rs":
            "/// # Safety\n/// Only the host may call f.\n" + exported_fn}, exported_row),
        "an inline block comment": ({"a/src/lib.rs": deny, "a/src/os.rs": body.replace(said, "").replace(
            "unsafe {", "unsafe { /* SAFETY: the pointer is live. */")}, row),
        "a comment after a string": ({"a/src/lib.rs": deny, "a/src/os.rs": body.replace(said, "").replace(
            "*p }", 'let _ = "//"; *p } // SAFETY: the pointer is live.')}, row),
        "unsafe in a comment, a string and a test": ({"a/src/lib.rs": forbid + "// unsafe { x }\nconst A: &str = \"unsafe { x }\";\n"
                                                      "#[cfg(test)]\nmod tests {\n    fn t() { unsafe { x() } }\n}\n"}, None),
        "a test function with commas in its signature": ({"a/src/lib.rs": forbid +
            "#[cfg(test)] fn check<T, U>(a: T, b: U) where T: Copy, U: Copy { unsafe { g() } }"}, None),
        "a test argument with nested commas": ({"a/src/lib.rs": forbid +
            "fn f() { call(#[cfg(test)] pair(unsafe { g() }, unsafe { h() }), 2); }"}, None),
        "a contract that Verus writes out": ({"a/src/lib.rs": "#![cfg_attr(not(verus_keep_ghost), forbid(unsafe_code))]\n"
                                              "assume_specification [f](x: u8) -> u8;\n"}, None),
        "a shared contract with a local block invariant": ({"a/src/lib.rs": deny, "a/src/os.rs": foreign}, foreign_row),
        "a file that only Verus compiles": ({"a/src/lib.rs": forbid, "a/src/os.rs": "#![cfg(verus_keep_ghost)]\nunsafe trait T {}\n"}, None),
        "a crate that is one foreign table": ({"a/src/lib.rs": export, "a/src/safe.rs": forbid}, export_row),
        "a pointer type": ({"a/src/lib.rs": forbid + "type F = unsafe extern \"C\" fn(u8);\n"}, None),
    }
    refused = {
        "a bare export name": ({"a/src/lib.rs": forbid + 'mod os;', "a/src/os.rs": '#[export_name = "f"] fn f() {}'}, None),
        "a bare link section": ({"a/src/lib.rs": forbid + 'mod os;', "a/src/os.rs": '#[link_section = ".data"] static X: u8 = 0;'}, None),
        "an open crate": ({"a/src/lib.rs": "fn f() {}\n"}, None),
        "a tool path starting with the lint name": ({"a/src/lib.rs": "#![forbid(unsafe_code::other)]\n"}, None),
        "a nested module's lint": ({"a/src/lib.rs": "mod child {\n" + forbid + "}\n"}, None),
        "a lint in macro tokens": ({"a/src/lib.rs": "macro_rules! lint { () => { " + forbid + " } }"}, None),
        "a test-only lint": ({"a/src/lib.rs": "#![cfg_attr(test, forbid(unsafe_code))]\n"}, None),
        "a target-only deny": ({"a/src/lib.rs": "#![cfg_attr(unix, deny(unsafe_code))]\n", "a/src/os.rs": body}, row),
        "a nested test module hiding a shipped site": ({"a/src/lib.rs": forbid + "mod child {\n#![cfg(test)]\n}\n"
                                                        "fn f() { unsafe { g() } }\n"}, None),
        "a test field hiding the following impl": ({"a/src/lib.rs": forbid +
            "struct S { #[cfg(test)] trace: bool, }\nimpl S { fn f() { unsafe { g() } } }"}, None),
        "a final test field without a comma": ({"a/src/lib.rs": forbid +
            "struct S { #[cfg(test)] trace: bool }\nfn f() { unsafe { g() } }"}, None),
        "a final ghost parameter hiding the body": ({"a/src/lib.rs": forbid +
            "fn f(#[cfg(verus_keep_ghost)] trace: bool) { unsafe { g() } }"}, None),
        "a test field hiding a sibling's allowance": ({"a/src/lib.rs": forbid +
            "struct S { #[cfg(test)] trace: bool, #[allow(unsafe_code)] value: u8 }"}, None),
        "deny where nothing is unsafe": ({"a/src/lib.rs": deny}, None),
        "a site without a row": ({"a/src/lib.rs": deny, "a/src/os.rs": body}, None),
        "a site more than its row": ({"a/src/lib.rs": deny, "a/src/os.rs": body + body}, row),
        "a row without a site": ({"a/src/lib.rs": deny, "a/src/os.rs": allow}, row),
        "a site without its invariant": ({"a/src/lib.rs": deny, "a/src/os.rs": body.replace(said, "")}, row),
        "an empty safety comment": ({"a/src/lib.rs": deny, "a/src/os.rs":
            body.replace(said, "    // SAFETY:\n")}, row),
        "an empty block comment": ({"a/src/lib.rs": deny, "a/src/os.rs":
            body.replace(said, "    /* SAFETY: */\n")}, row),
        "an empty shared contract": ({"a/src/lib.rs": deny, "a/src/os.rs":
            foreign.replace("//! The caller keeps p live.\n", "")}, foreign_row),
        "a shared contract on a Rust function": ({"a/src/lib.rs": deny, "a/src/os.rs":
            foreign.replace('extern "C" ', '')}, foreign_row),
        "an empty caller contract before a symbol invariant": ({"a/src/lib.rs": deny, "a/src/os.rs":
            "/// # Safety\n" + exported_fn}, exported_row),
        "an empty symbol invariant": ({"a/src/lib.rs": export.replace(symbol, "// SAFETY:\n")}, export_row),
        "the next block's invariant": ({"a/src/lib.rs": deny, "a/src/os.rs": pair}, pair_row),
        "one invariant for nested blocks": ({"a/src/lib.rs": deny, "a/src/os.rs": nested}, pair_row),
        "an export invariant alone on an unsafe function": (
            {"a/src/lib.rs": deny, "a/src/os.rs": exported_fn}, exported_row),
        "a comment on a completed statement": ({"a/src/lib.rs": deny, "a/src/os.rs":
            body.replace(said, "    /* SAFETY: a different operation. */ one();\n")}, row),
        "a dereference with a trailing invariant": ({"a/src/lib.rs": deny, "a/src/os.rs":
            body.replace(said, "    *other = 1; // SAFETY: other is writable.\n")}, row),
        "one leading invariant for two blocks": ({"a/src/lib.rs": deny, "a/src/os.rs":
            same_line.replace("    unsafe", said + "    unsafe", 1)}, pair_row),
        "one trailing invariant for two blocks": ({"a/src/lib.rs": deny, "a/src/os.rs":
            same_line.replace(";\n", "; // SAFETY: p is live.\n")}, pair_row),
        "an invariant in a string": ({"a/src/lib.rs": deny, "a/src/os.rs": body.replace(said, "").replace(
            "*p }", 'let _ = "// SAFETY: the pointer is live."; *p }')}, row),
        "an invariant in a raw string": ({"a/src/lib.rs": deny, "a/src/os.rs": body.replace(said, "").replace(
            "*p }", 'let _ = r#"/* SAFETY: the pointer is live. */"#; *p }')}, row),
        "a shared contract in a literal": ({"a/src/lib.rs": deny, "a/src/os.rs":
            'const DOC: &str = r#"\n//! # Safety\n//! The caller keeps p live.\n"#;\n' + foreign_without_contract}, foreign_row),
        "a shared contract inside a block comment": ({"a/src/lib.rs": deny, "a/src/os.rs":
            '/*\n//! # Safety\n//! The caller keeps p live.\n*/\n' + foreign_without_contract}, foreign_row),
        "a different module's contract": ({"a/src/lib.rs": deny, "a/src/os.rs":
            'mod other {\n//! # Safety\n//! The caller keeps p live.\n}\n' + foreign_without_contract}, foreign_row),
        "the invariant of the statement before": ({"a/src/lib.rs": deny, "a/src/os.rs": body.replace(said, said + "    one();\n")}, row),
        "the invariant of an attributed statement before": ({"a/src/lib.rs": deny, "a/src/os.rs":
            body.replace(said, said + "    #[cfg(unix)] one();\n")}, row),
        "an invariant outside an attributed function": ({"a/src/lib.rs": deny, "a/src/os.rs":
            said + body.replace(said, "").replace(allow, allow.rstrip() + " ")}, row),
        "a row without its allowance": ({"a/src/lib.rs": deny, "a/src/os.rs": body.replace(allow, "")}, row),
        "a tool lint instead of the built-in allowance": ({"a/src/lib.rs": deny, "a/src/os.rs":
            body.replace(allow, "#[allow(dead_code, clippy::unsafe_code)]\n")}, row),
        "a conditional test allowance": ({"a/src/lib.rs": deny, "a/src/os.rs":
            body.replace(allow, "#[cfg_attr(test, allow(unsafe_code))]\n")}, row),
        "an allowance in macro arguments": ({"a/src/lib.rs": deny, "a/src/os.rs":
            body.replace(allow, "note!(allow(unsafe_code));\n")}, row),
        "an allowance only on a test": ({"a/src/lib.rs": deny, "a/src/os.rs": "#[cfg(test)]\n" + allow
                                         + "fn test() {}\n" + body.replace(allow, "")}, row),
        "an expectation without a row": ({"a/src/lib.rs": deny, "a/src/os.rs": body,
                                           "a/src/other.rs": "#[expect(unsafe_code)] fn f() {}"}, row),
        "a warning without a row": ({"a/src/lib.rs": deny, "a/src/os.rs": body,
                                      "a/src/other.rs": "#[cfg_attr(unix, warn(unsafe_code))] fn f() {}"}, row),
        "a spaced allowance without a row": ({"a/src/lib.rs": forbid, "a/src/os.rs": "#[allow (unsafe_code)] fn f() {}"}, None),
        "a raw lint name without a row": ({"a/src/lib.rs": forbid, "a/src/os.rs": "#[allow(r#unsafe_code)] fn f() {}"}, None),
        "an allowance without a row": ({"a/src/lib.rs": forbid, "a/src/os.rs": allow + "fn f() {}\n"}, None),
        "an open file beside a foreign table": ({"a/src/lib.rs": export, "a/src/safe.rs": "fn g() {}\n"}, export_row),
        "a sibling protected only in a child": ({"a/src/lib.rs": export, "a/src/safe.rs": "mod child {\n" + forbid + "}"}, export_row),
        "a registered export without a local invariant": ({"a/src/lib.rs": export.replace(symbol, "")}, export_row),
        "a caller contract alone on an export": ({"a/src/lib.rs": export.replace(symbol, "/// # Safety\n")}, export_row),
        "a shared contract alone on a foreign block": (
            {"a/src/lib.rs": deny, "a/src/os.rs": foreign.replace(said, "")}, foreign_row),
        "an unknown premise": ({"a/src/lib.rs": deny, "a/src/os.rs": body}, {"a/src/os.rs": ["block=1", "trust", "a call"]}),
        "a plain forbid that Verus breaks": ({"a/src/lib.rs": forbid + "pub spec const A: u8 = 1;\n"}, None),
        "a needless exception for Verus": ({"a/src/lib.rs": "#![cfg_attr(not(verus_keep_ghost), forbid(unsafe_code))]\n"}, None),
    }
    for name, (texts, rows) in admitted.items():
        if found := judge(texts, rows):
            raise SystemExit(f"unsafe sites self-test: {name} was refused: {found}")
    for name, (texts, rows) in refused.items():
        if not judge(texts, rows):
            raise SystemExit(f"unsafe sites self-test: {name} was admitted")
    for table in ("no table", assumptions.replace("A contract.", "", 1)):
        if not refusals({"a/src/lib.rs": forbid}, [("a", ["a/src/lib.rs"])], {}, table):
            raise SystemExit("unsafe sites self-test: a premise without a statement was admitted")
    print(f"unsafe sites self-test: PASS ({len(refused) + 2} refused, {len(admitted)} admitted)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--list", action="store_true", help="print the sites and refuse nothing")
    arguments = parser.parse_args()
    if arguments.self_test:
        return self_test()
    texts, packages = read_sources()
    if not texts or not packages:
        raise SystemExit("unsafe sites: no source was read")
    if arguments.list:
        for path, text in texts.items():
            for line, kind, said in sites(text):
                print(f"{path}:{line}\t{kind}\t{'stated' if said else 'NOT STATED'}")
        return None
    rows = register(REGISTER.read_text(encoding="utf-8"))
    if not ASSUMPTIONS.is_file():
        raise SystemExit(f"unsafe sites: missing {ASSUMPTIONS.name}")
    assumptions = ASSUMPTIONS.read_text(encoding="utf-8")
    refused = refusals(texts, packages, rows, assumptions)
    if refused:
        print(f"{len(refused)} refusals", *refused, sep="\n")
        raise SystemExit(1)
    count = sum(int(part.split("=")[1]) for row in rows.values() for part in row[0].split())
    print(f"{count} unsafe sites in {len(rows)} files are named, and {len(packages)} packages refuse any other")
    return None


if __name__ == "__main__":
    sys.exit(main())
