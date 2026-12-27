"""Hold `contracts/signing-domains.json` to the strings that keep RTDB's signatures apart.

A signature made for one statement must verify for no other one, in this repository or in one that shares a key with it.
The manifest is what a consumer outside this repository may read of those strings: Bijection and Logkeeper compare it with
their own. It names no source, because where a string lives may change with any commit. The sources are named here.

`SigningDomain` in `rtdb-crypto` has every statement, in a COSE envelope or signed as raw bytes, and its build refuses two
that collide. `tools/crate-graph/domain_tags.py` compares them with the tags of digests, codes and derived keys.

A context is the text of the literal in the source. A last NUL byte is therefore the two characters `\\0`.

This check reads text and builds nothing. It refuses

- a context that the sources sign under and the manifest leaves out, and the other way round,
- a context that is there twice, that begins another one, or that is outside RTDB's family,
- production code that checks a raw signature, or names a constant as a signing domain, and is not named here,
- a manifest of another form, or one that names a path.

It does not see a raw signature that RTDB makes and only another repository verifies, where the constant has another name.
"""

import argparse
import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools/crate-graph"))
from cg import blank, item_end, match_close

MANIFEST = "contracts/signing-domains.json"
SCHEMA = "signing-domains/v1"
ABOUT = ("Public cryptographic signing domain separation strings exported by RTDB. "
         "Held to source by dev/lint-signing-domains.py.")
KEYS = ["schema", "owner", "about", "contexts"]
FAMILY = "rtdb"

# The closed registry of the statements, those in a COSE envelope and those signed as raw bytes.
REGISTRY = "rust/crates/crypto/src/signing_domain.rs"
# Each file that checks a signature outside `Signed::verify`. The recovery certificate is under a context of Logkeeper.
RAW_CHECKS = (
    "rust/crates/cell-registers/src/records/founder_authority.rs",
    "rust/crates/typed-memory/src/memory/local_receipt.rs",
    "rust/crates/dr-recovery/src/family_head/recovery.rs",
)
# The primitives themselves.
PRIMITIVES = "rust/crates/crypto/src/"

TEST_ITEM = re.compile(r"#\[cfg\((?:test\)|all\(test\b[^\]]*\))\]")
TEST_FILE = re.compile(r"(?:^|/)(?:tests?|\w+_tests?)(?:\.rs$|/)")
INVOCATION = re.compile(r"(?ms)^signing_domains!\s*\{(.*?)^\}")
VARIANT = re.compile(r'((?:#\[[^\]]*\]\s*)*)(\w+)\s*=\s*"([^"]*)"\s*,')
GROUP = re.compile(r"\b(cose|raw)\s*\{")
NAMED = re.compile(r"\bconst\s+(\w*SIGN(?:ATURE|ING)_(?:DOMAIN|CONTEXT)\w*)\b")
RAW_CHECK = re.compile(r"\bverify_der_signature\s*\(|\bverify_in_context\s*\(|\bLocalKey\s*::\s*verify\b")


def production(text):
    """The text of a Rust source without its comments and its tests, with every string kept."""
    text = blank(text, keep_strings=True)
    code = blank(text)
    kept, at = [], 0
    for test in TEST_ITEM.finditer(code):
        if test.start() >= at:
            kept.append(text[at:test.start()])
            at = item_end(code, test.end()) + 1
    return "".join(kept) + text[at:]


def registered(text):
    """`(variant, context, raw)` of each production row of the registry. A row this does not read is a ValueError."""
    invocation = INVOCATION.search(blank(text, keep_strings=True))
    if invocation is None:
        raise ValueError("it does not invoke `signing_domains!`")
    found, at = [], 0
    for kind in ("cose", "raw"):
        group = GROUP.match(invocation[1], at + len(invocation[1][at:]) - len(invocation[1][at:].lstrip()))
        if group is None or group[1] != kind:
            raise ValueError(f"`signing_domains!` has no `{kind}` where it belongs")
        at = match_close(invocation[1], group.end() - 1)
        body = invocation[1][group.end():at]
        at += 1
        # A row of a macro ends at its comma, which ends no item, so the attribute of a row is read here and not by `production`.
        rows, rest = VARIANT.findall(body), VARIANT.sub("", body).strip()
        if rest:
            raise ValueError(f"a row of `signing_domains!` is not understood: {rest.splitlines()[0]}")
        found += [(variant, context, kind == "raw") for attributes, variant, context in rows if not TEST_ITEM.search(attributes)]
    if invocation[1][at:].strip():
        raise ValueError("`signing_domains!` has more than its two groups")
    return found


def stated(read):
    """Each context the sources sign under with the note it must have, or None where the note is free, and the problems."""
    text = read(REGISTRY)
    try:
        rows = [] if text is None else registered(text)
    except ValueError as error:
        return [], [f"{REGISTRY}: {error}"]
    found = [] if rows else [f"{REGISTRY} registers no signing domain"]
    return [(context, None if raw else f"SigningDomain::{variant}, in a COSE Sig_structure.") for variant, context, raw in rows], found


def signed_bytes(context):
    """The bytes that a context stands for."""
    return context.removesuffix("\\0").encode() + (b"\0" if context.endswith("\\0") else b"")


def context_problems(contexts, where):
    for context in sorted(set(contexts)):
        if contexts.count(context) > 1:
            yield f"{context} is twice in {where}"
        if not context.startswith(FAMILY):
            yield f"{where}: {context} is outside the family {FAMILY}"
        if not context.isascii() or not context.isprintable() or "\\" in context.removesuffix("\\0"):
            yield f"{where}: {context!r} is not printable ASCII with at most one last \\0"
    ordered = sorted(set(contexts))
    for one in ordered:
        for other in ordered:
            if one != other and signed_bytes(other).startswith(signed_bytes(one)):
                yield f"{where}: {one} begins {other}"


def form_problems(manifest):
    if not isinstance(manifest, dict) or list(manifest) != KEYS or manifest["schema"] != SCHEMA:
        yield f"the manifest is not of the form {SCHEMA}"
        return
    if manifest["owner"] != FAMILY or manifest["about"] != ABOUT:
        yield "the manifest does not state its owner and what it is about as this check does"
    rows = manifest["contexts"]
    if not isinstance(rows, list) or any(
            not isinstance(row, dict) or list(row) != ["context", "note"] or not all(isinstance(value, str) and value for value in row.values())
            for row in rows):
        yield "an entry is not one context and its note"
        return
    if [row["context"] for row in rows] != sorted(row["context"] for row in rows):
        yield "the entries are not sorted by context"
    for row in rows:
        if re.search(r"\.rs\b|\brust/|\bcrates/", row["note"]):
            yield f"{row['context']}: its note names a path of this repository"


def use_problems(read, sources):
    """The production code that checks or names a raw signing context this check does not know."""
    for path in sources:
        if TEST_FILE.search(path):
            continue
        text = read(path)
        if not (RAW_CHECK.search(text) or NAMED.search(text)):
            continue
        code = production(text)
        if path != REGISTRY:
            for name in NAMED.findall(code):
                yield f"{path} names {name}, and only `SigningDomain` states a signing domain"
        if RAW_CHECK.search(code) and path not in RAW_CHECKS and not path.startswith(PRIMITIVES):
            yield f"{path} checks a signature outside `Signed::verify`, and RAW_CHECKS does not name the file"
    for path in RAW_CHECKS:
        if not RAW_CHECK.search(production(read(path) or "")):
            yield f"{path} checks no raw signature, and RAW_CHECKS names it"


def problems(manifest, read, sources):
    """`read` gives the text of a path or None, and `sources` lists the Rust files of the crates."""
    found = list(form_problems(manifest))
    if any("form" in problem or "one context" in problem for problem in found):
        return found
    wanted, unread = stated(read)
    found += unread
    listed = [row["context"] for row in manifest["contexts"]]
    found += context_problems([context for context, _ in wanted], "the sources")
    found += context_problems(listed, "the manifest")
    names = {context for context, _ in wanted}
    found += [f"the sources sign under {context}, which the manifest leaves out" for context in sorted(names - set(listed))]
    found += [f"the manifest has {context}, under which no source signs" for context in sorted(set(listed) - names)]
    notes = {row["context"]: row["note"] for row in manifest["contexts"]}
    found += [f"{context}: its note is not {note!r}" for context, note in wanted if note and notes.get(context, note) != note]
    return found + list(use_problems(read, sources))


def selftest():
    row = lambda context, note: {"context": context, "note": note}
    manifest = {
        "schema": SCHEMA, "owner": FAMILY, "about": ABOUT,
        "contexts": [
            row("rtdb.a/answer/v1", "SigningDomain::Answer, in a COSE Sig_structure."),
            row("rtdb.a/due/v1", "SigningDomain::Due, in a COSE Sig_structure."),
            row("rtdb.control/founder/v2\\0", "The founder entry."),
            row("rtdb/frame/v2\\0", "A frame."),
            row("rtdb/purge/v2\\0", "A purge."),
        ],
    }
    checker, local, foreign = RAW_CHECKS
    registry = ('macro_rules! signing_domains { ($x:tt) => {} }\n\nsigning_domains! {\n    cose {\n        // Old = "rtdb.a/old/v1",\n'
                '        Answer = "rtdb.a/answer/v1",\n        #[cfg(test)]\n        Test = "rtdb.a/test/v1",\n        Due = "rtdb.a/due/v1",\n    }\n'
                '    raw {\n        Founder = "rtdb.control/founder/v2\\0",\n        Frame = "rtdb/frame/v2\\0",\n'
                '        Purge = "rtdb/purge/v2\\0",\n    }\n}\n')
    files = {
        REGISTRY: registry,
        local: "fn f() { LocalKey::verify(a, b, c); }\n",
        checker: "fn f() { key.verify_der_signature(a, b); }\n",
        foreign: "fn f() { signed.verify_in_context(a, b); }\n",
        "rust/crates/a/src/lib.rs": "#[cfg(test)]\nmod tests { fn f() { key.verify_der_signature(a, b); } }\n",
    }

    def judge(change=None, **texts):
        changed = json.loads(json.dumps(manifest))
        if change:
            change(changed)
        tree = files | texts
        return problems(changed, tree.get, sorted(tree))

    def at(number, **values):
        return lambda changed: changed["contexts"][number].update(values)

    assert judge() == [], judge()
    controls = (
        ("which the manifest leaves out", judge(lambda changed: changed["contexts"].pop(1))),
        ("which the manifest leaves out", judge(lambda changed: changed["contexts"].pop())),
        ("which the manifest leaves out", judge(**{REGISTRY: registry.replace("#[cfg(test)]\n        ", "")})),
        ("under which no source signs", judge(at(4, context="rtdb/purge/v3\\0"))),
        ("under which no source signs", judge(at(4, context="rtdb/purge/v2"))),
        ("rtdb/purge/v2\\0 is twice in the manifest", judge(lambda changed: changed["contexts"].append(changed["contexts"][-1]))),
        ("rtdb.a/due/v1 is twice in the sources", judge(**{REGISTRY: registry.replace("rtdb.a/answer/v1", "rtdb.a/due/v1")})),
        ("rtdb.a/due/v1 begins rtdb.a/due/v10", judge(**{REGISTRY: registry.replace("rtdb.a/answer/v1", "rtdb.a/due/v10")})),
        ("outside the family", judge(**{REGISTRY: registry.replace("rtdb.a/answer/v1", "a/answer/v1")})),
        ("not sorted", judge(lambda changed: changed["contexts"].reverse())),
        ("of the form", judge(lambda changed: changed.pop("owner"))),
        ("one context and its note", judge(at(0, source="a.rs"))),
        ("names a path", judge(at(3, note="A frame of rust/crates/typed-memory."))),
        ("its note is not", judge(at(0, note="SigningDomain::Due, in a COSE Sig_structure."))),
        ("is not understood", judge(**{REGISTRY: registry.replace('"rtdb.a/answer/v1"', "ANSWER")})),
        ("registers no signing domain", judge(**{REGISTRY: "signing_domains! {\n    cose {\n    }\n    raw {\n    }\n}\n"})),
        ("has no `raw`", judge(**{REGISTRY: registry.replace("    raw {", "    bare {")})),
        ("its note is not", judge(**{REGISTRY: registry.replace('        Purge = "rtdb/purge/v2\\0",\n', "").replace("    }\n    raw", '        Purge = "rtdb/purge/v2\\0",\n    }\n    raw')})),
        ("names NEW_SIGNING_CONTEXT", judge(**{"rust/crates/b/src/lib.rs": 'const NEW_SIGNING_CONTEXT: &[u8] = b"rtdb/new/v1\\0";'})),
        ("RAW_CHECKS does not name", judge(**{"rust/crates/b/src/lib.rs": "fn f() { key.verify_der_signature(a, b); }"})),
        ("checks no raw signature", judge(**{checker: "fn f() {}\n"})),
    )
    for wording, found in controls:
        assert any(wording in problem for problem in found), (wording, found)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--selftest", action="store_true")
    options = parser.parse_args()
    if options.selftest:
        selftest()
        return 0
    root = options.root

    def read(path):
        return (root / path).read_text(encoding="utf-8") if (root / path).is_file() else None

    text = read(MANIFEST)
    if text is None:
        print(f"signing-domains: {MANIFEST} does not exist", file=sys.stderr)
        return 1
    manifest = json.loads(text)
    found = [] if text == json.dumps(manifest, indent=2) + "\n" else [f"{MANIFEST} is not written as `json.dumps(manifest, indent=2)`"]
    found += problems(manifest, read, sorted(str(path.relative_to(root)) for path in (root / "rust/crates").glob("*/src/**/*.rs")))
    for problem in found:
        print(f"signing-domains: {problem}", file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
