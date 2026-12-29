"""domain_tags.py: no tag of a digest, a code, a derived key or a signature begins another one.

A tag is the first thing that a hash, an HMAC, a key derivation or a signature takes, so that two messages of different
kinds are never the same bytes. That holds only while no tag begins another one. A tag here is a literal of RTDB's
production code that begins with `rtdb` and one of `/ . -`, and ends in a version (`/v2`, `.v2`, `-v2`) or in a NUL byte.
The signing contexts come from `contracts/signing-domains.json`, which `dev/lint-signing-domains.py` holds to the sources.

Refused:
- a tag that begins another one, unless NESTED says why the two never meet,
- a signing context that is also a tag of anything else, or that begins one, or that one begins,
- a tag that two crates state, unless SHARED says which one message both compute,
- a row of either table that no longer names what the sources have.

It reads text and builds nothing. It does not see a tag that is put together from parts or that has another form.

usage:
  domain_tags.py [--root ROOT | --meta META]
  domain_tags.py --selftest
"""
import argparse
import collections
import json
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from cg import blank, item_end

ROOT = Path(__file__).resolve().parents[2]
MANIFEST = "contracts/signing-domains.json"
REGISTRY = "rust/crates/crypto/src/signing_domain.rs"

LITERAL = re.compile(r'(b?)"((?:[^"\\]|\\.)*)"', re.S)
CANDIDATE = re.compile(r'"rtdb[/.-][^"\n]*(?:v\d+|\\0|\\x00)"')
TAG = re.compile(rb"rtdb[/.-].*(?:[/.-]v\d+|\0)", re.S)
ESCAPE = re.compile(r'\\(x[0-9A-Fa-f]{2}|\n\s*|.)', re.S)
ESCAPED = {"0": "\0", "n": "\n", "r": "\r", "t": "\t", "\\": "\\", '"': '"', "'": "'"}
TEST_ITEM = re.compile(r"#\[cfg\((?:test\b|all\(test\b|any\(test\b)[^\]]*\]")
TEST_FILE = re.compile(r"(?:^|/)(?:tests?|\w+_tests?|test_support)(?:\.rs$|/)")

# (the shorter tag, the longer one): why no message of one is ever compared with a message of the other.
NESTED = {
    ("rtdb/iid/v1", "rtdb/iid/v1\\0"): "the first derives the key from the lineage secret, and the second is taken under that key",
    ("rtdb/place/v1", "rtdb/place/v1\\0"): "the first derives the key from the lineage secret, and the second is taken under that key",
}
# A tag that more than one crate states: the one message that all of them compute.
SHARED = {}


def unescaped(text):
    def one(match):
        body = match[1]
        if body[0] == "x":
            return chr(int(body[1:], 16))
        return "" if body[0] == "\n" else ESCAPED.get(body, match[0])
    return ESCAPE.sub(one, text).encode("latin-1", "replace")


def shown(tag):
    return tag.decode("latin-1").replace("\0", "\\0")


def tags(text):
    """The tags in the production code of one source."""
    if not CANDIDATE.search(text):
        return set()
    code, kept = blank(text), blank(text, keep_strings=True)
    tests, at = [], 0
    for test in TEST_ITEM.finditer(code):
        if test.start() >= at:
            at = item_end(code, test.end()) + 1
            tests.append((test.start(), at))
    return {
        value for match in LITERAL.finditer(kept)
        if not any(start <= match.start() < end for start, end in tests) and TAG.fullmatch(value := unescaped(match[2]))
    }


def problems(contexts, sources, nested, shared):
    """`contexts` are the signing contexts, and `sources` is `(crate, path, text)` for each production source."""
    crates, places = collections.defaultdict(set), collections.defaultdict(set)
    for crate, path, text in sources:
        if path == REGISTRY:
            continue
        for tag in tags(text):
            crates[tag].add(crate)
            places[tag].add(path)
    found = []
    for context in contexts:
        for path in sorted(places.get(context, ())):
            found.append(f"{path} states the signing context {shown(context)}: take it from `SigningDomain`")
        places[context].add(REGISTRY)
    met = set()
    ordered = sorted(places)
    for at, one in enumerate(ordered):
        # What begins with `one` follows it in the order.
        for other in ordered[at + 1:]:
            if not other.startswith(one):
                break
            pair = (shown(one), shown(other))
            met.add(pair)
            if pair not in nested or {one, other} & set(contexts):
                found.append(f"{pair[0]} ({min(places[one])}) begins {pair[1]} ({min(places[other])})")
    several = {shown(tag): names for tag, names in crates.items() if len(names) > 1}
    found += [f"{tag} is stated by {', '.join(sorted(names))}" for tag, names in sorted(several.items()) if tag not in shared]
    found += [f"NESTED has {pair}, which the sources do not" for pair in sorted(set(nested) - met)]
    found += [f"SHARED has {tag}, which no two crates state" for tag in sorted(set(shared) - set(several))]
    return found


def selftest():
    contexts = [b"rtdb/frame/v2\0"]
    clean = 'const A: &[u8] = b"rtdb/page/v1\\0"; const CODE: &str = "rtdb.page/lost";\n'

    def judge(text, crate="a", nested=(), shared=()):
        rows = [("a", "a.rs", clean), (crate, "b.rs", text), ("crypto", REGISTRY, 'x = "rtdb/frame/v2\\0"')]
        return problems(contexts, rows, dict.fromkeys(nested), dict.fromkeys(shared))

    pair = ("rtdb/page/v1", "rtdb/page/v1\\0")
    assert judge("") == [], judge("")
    assert judge('// b"rtdb/page/v1"\n#[cfg(test)]\nmod tests { const T: &[u8] = b"rtdb/page/v1"; }\n') == []
    assert judge('const B: &str = "rtdb/page/v1";', nested=[pair]) == []
    assert judge(clean, "b", shared=["rtdb/page/v1\\0"]) == []
    controls = (
        ("begins rtdb/page/v1\\0", judge('const B: &str = "rtdb/page/v1";')),
        ("begins rtdb/page/v1\\0", judge('const B: &[u8] = b"rtdb/page/v1";')),
        ("begins rtdb/page/v1\\0more\\0", judge('const B: &[u8] = b"rtdb/page/v1\\x00more\\0";')),
        ("states the signing context", judge('const B: &[u8] = b"rtdb/frame/v2\\0";')),
        ("begins rtdb/frame/v2\\0", judge('const B: &[u8] = b"rtdb/frame/v2";', nested=[("rtdb/frame/v2", "rtdb/frame/v2\\0")])),
        ("is stated by a, b", judge(clean, "b")),
        ("NESTED has", judge("", nested=[pair])),
        ("SHARED has", judge("", shared=["rtdb/page/v1\\0"])),
    )
    for wording, found in controls:
        assert any(wording in problem for problem in found), (wording, found)
    print(f"domain-tags: selftest passed ({len(controls)} mutants killed, 4 controls clean)")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--root", type=Path, default=ROOT)
    source.add_argument("--meta", type=Path, help="read the workspace root from this metadata file")
    parser.add_argument("--selftest", action="store_true")
    options = parser.parse_args()
    if options.selftest:
        selftest()
        return 0
    if options.meta:
        options.root = Path(json.loads(options.meta.read_text(encoding="utf-8"))["workspace_root"])
    manifest = json.loads((options.root / MANIFEST).read_text(encoding="utf-8"))
    contexts = [unescaped(row["context"]) for row in manifest["contexts"]]
    crates = options.root / "rust/crates"
    sources = (
        (path.relative_to(crates).parts[0], name, path.read_text(encoding="utf-8"))
        for path in sorted(crates.glob("*/src/**/*.rs"))
        if not TEST_FILE.search(name := str(path.relative_to(options.root)))
    )
    found = problems(contexts, sources, NESTED, SHARED)
    for problem in found:
        print(f"domain-tags: {problem}", file=sys.stderr)
    return int(bool(found))


if __name__ == "__main__":
    sys.exit(main())
