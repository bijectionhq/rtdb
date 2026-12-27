#!/usr/bin/env python3
"""Refuse a type that prints or serializes a credential held as plain text or bytes.

A credential in memory is an `rtdb_auth::Secret`, whose `Debug` writes
`[REDACTED]`, or a `Zeroizing`, whose `Debug` names the type alone. Neither can
be serialized. A type that holds a credential as text or bytes, and that can be
printed or serialized, puts it in the first log line, error or message made of
the type. This check reads the sources, compiles nothing and refuses

- a field or an enum variant that
  - its type prints or writes: `Debug`, `Display`, `Error` or `Serialize` is
    derived, or a written `Debug` or `Display` names the field for more than its
    presence or its size (`TOLD`),
  - has a name that says credential or key (`WORDS`), and
  - has a type of plain text or bytes, outside `SEALED`,
- a lockfile with a `zeroize` older than `OPAQUE`, whose `Zeroizing` prints its
  value, or with one that depends on `serde`, whose `Zeroizing` serializes it,
- `DisplayErrorContext`, which prints an SDK error with the raw answer of the
  service, and a key service can answer with a key.

`credential_fields.tsv` names each such field that stays, with what it holds. A
row that names no such field is refused too.

Tests, benchmarks, examples, build scripts, `vendor/` and `verification/` are
not read. The check reads names: it does not see a credential under another
name, in a local variable or in an argument of a format string, and it reads a
written `Debug` or `Display` only in the file of its type.

`--self-test` runs the controls.
"""

import argparse
from pathlib import Path
import re
import subprocess
import sys
import tomllib

sys.path.insert(0, str(Path(__file__).resolve().parent))
from unsafe_sites import closing, code, tested  # noqa: E402  (same directory)

ROOT = Path(__file__).resolve().parents[1]
REGISTER = Path(__file__).with_suffix(".tsv")

WORDS = ("password", "passphrase", "passwd", "secret", "token", "bearer", "authorization", "cookie", "credential",
         "ticket", "api_key", "apikey", "access_key", "admin_key", "private_key", "signing_key", "key_pem",
         "capability_chain", "wrapping_key", "master_key", "mac_key", "hmac_key", "secret_key", "session_key",
         "encryption_key", "sealing_key", "data_key", "root_key", "kek", "dek")
CREDENTIAL = re.compile(rf"(?:^|_)(?:{'|'.join(WORDS)})(?:s|_value|_bytes|_b64)?$")
PLAIN = re.compile(r"\b(?:String|str|Bytes|BytesMut|HeaderValue|Url|Value|RawValue)\b|\[\s*u8\b|\bVec<\s*u8\s*>")
SEALED = re.compile(r"\bSecret\b|\bZeroizing<")
OPAQUE = (1, 9, 1)

ATTRIBUTES = r"(?:#\[(?:[^\[\]]|\[[^\[\]]*\])*\]\s*)*"
VISIBILITY = r"(?:pub(?:\([^)]*\))?\s+)?"
ITEM = re.compile(rf"(?m)^[ \t]*({ATTRIBUTES}){VISIBILITY}(struct|enum)\s+(\w+)")
MEMBER = re.compile(rf"\s*{ATTRIBUTES}{VISIBILITY}(?:r#)?(\w+)\s*(.*)", re.S)
PRINTS = re.compile(r"\bimpl\b[^{;]*?\b(?:Debug|Display)\s+for\s+(?:\w+::)*(\w+)[^{;]*\{")
DERIVED = re.compile(r"\bderive\b[^\]]*\b(?:Debug|Display|Error|Serialize)\b")
TEST_MODULE = re.compile(rf"#\[cfg\((?:all\(\s*)?test\b[^\]]*\]\s*{ATTRIBUTES}{VISIBILITY}mod\s+\w+\s*\{{")
TEST_FILE = re.compile(r"(?m)^#!\[cfg\(test\)\]")
# An arrow and a shift close or open no bracket.
BRACKET = re.compile(r"->|=>|<<\s|[(\[{<]|[)\]}>]|,")
# What a written `Debug` may tell of a credential: that it is there, and its size.
TOLD = re.compile(r"\bself\.\w+\.(?:is_some|is_none|is_empty|len)\(\)|\b\w+(?:\(_\)|\s*\{\s*\.\.\s*\})")


def says_credential(name):
    return bool(CREDENTIAL.search(re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", name).lower()))


def plain(kind):
    return bool(PLAIN.search(kind)) and not SEALED.search(kind)


def bracketed(text, start):
    """The offset after the bracket that closes the one at `start`, in a declaration."""
    depth = 0
    for found in BRACKET.finditer(text, start):
        if len(found[0]) == 1 and found[0] != ",":
            depth += 1 if found[0] in "([{<" else -1
            if depth == 0:
                return found.end()
    return len(text)


def split(body):
    """The parts of a declaration's body, between its outermost commas."""
    depth, start = 0, 0
    for found in BRACKET.finditer(body):
        if found[0] == ",":
            if depth == 0:
                yield body[start:found.start()]
                start = found.end()
        elif len(found[0]) == 1:
            depth += 1 if found[0] in "([{<" else -1
    yield body[start:]


def named(body):
    """`(field, type)` of each named field."""
    for part in split(body):
        member = MEMBER.match(part)
        if member and member[2].startswith(":"):
            yield member[1], member[2][1:].strip()


def members(item, name, text, at):
    """`(field or variant, type)` of the declaration whose name ends at `at`. A tuple structure's value has its name."""
    at += len(text[at:]) - len(text[at:].lstrip())
    if text.startswith("<", at):
        at = bracketed(text, at)
        at += len(text[at:]) - len(text[at:].lstrip())
    if text.startswith("(", at):
        yield name, text[at + 1:bracketed(text, at) - 1].strip()
        return
    opened = re.compile(r"[{;]").search(text, at)
    if opened is None or opened[0] == ";":
        return
    body = text[opened.end():closing(text, opened.start()) - 1]
    if item == "struct":
        yield from named(body)
        return
    for part in split(body):
        variant = MEMBER.match(part)
        if variant and variant[2].startswith("("):
            yield variant[1], variant[2][1:bracketed(variant[2], 0) - 1].strip()
        elif variant and variant[2].startswith("{"):
            yield from named(variant[2][1:bracketed(variant[2], 0) - 1])


def without_test_modules(text):
    if TEST_FILE.search(text):
        return ""
    while found := TEST_MODULE.search(text):
        text = text[:found.start()] + text[closing(text, found.end() - 1):]
    return text


def fields(source):
    """`(type, field, kind)` of each plain credential that its type prints or serializes."""
    letters = source.lower().replace("_", "")
    if not any(word.replace("_", "") in letters for word in WORDS):
        return
    text = without_test_modules(code(source))
    written = {}
    for found in PRINTS.finditer(text):
        body = text[found.end():closing(text, found.end() - 1)]
        written[found[1]] = written.get(found[1], "") + TOLD.sub("", body)
    for found in ITEM.finditer(text):
        attributes, item, name = found.groups()
        derives = bool(DERIVED.search(attributes))
        if not derives and name not in written:
            continue
        for member, kind in members(item, name, text, found.end()):
            shown = r"\bself\.0\b" if member == name else rf"\b{member}\b"
            if says_credential(member) and plain(kind) and (derives or re.search(shown, written[name])):
                yield name, member, " ".join(kind.split())


def raw_errors(source):
    """The lines whose code names the SDK's printer of a whole error."""
    if "DisplayErrorContext" not in source:
        return []
    return [number for number, line in enumerate(code(source).split("\n"), 1) if "DisplayErrorContext" in line]


def unsealed(path, text):
    """What makes the `Zeroizing` of a lockfile print or serialize its value."""
    out = []
    for package in tomllib.loads(text).get("package", []):
        if package["name"] != "zeroize":
            continue
        version = package["version"]
        if tuple(int(part) for part in re.findall(r"\d+", version)[:3]) < OPAQUE:
            out.append(f"{path}: the Zeroizing of zeroize {version} prints its value. "
                       f"Lock {'.'.join(map(str, OPAQUE))} or a later version")
        if any(dependency.split()[0] == "serde" for dependency in package.get("dependencies", [])):
            out.append(f"{path}: zeroize depends on serde, so a Zeroizing serializes its value. "
                       "Find the manifest that enables the feature")
    return out


def register(text):
    rows = {}
    for number, line in enumerate(text.splitlines(), 1):
        if not line or line.startswith("#"):
            continue
        cells = line.split("\t")
        if len(cells) != 4 or not all(cells) or tuple(cells[:3]) in rows:
            raise SystemExit(f"{REGISTER.name}:{number}: a row is one path, type, field and what it holds, stated once")
        rows[tuple(cells[:3])] = cells[3]
    return rows


def refusals(found, rows):
    """The fields of `found` without a row, and the rows that name no such field."""
    out = [f"{path}: {name}.{field} is a plain {kind}. Hold a credential in an rtdb_auth::Secret or a Zeroizing. "
           f"If it is none, state in {REGISTER.name} what it holds"
           for (path, name, field), kind in found.items() if (path, name, field) not in rows]
    return out + [f"{REGISTER.name}: {path}: {name}.{field} is not such a field"
                  for path, name, field in rows if (path, name, field) not in found]


def listed(pattern):
    """`(path, text)` of each file of the working tree that git does not ignore."""
    paths = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", pattern],
                           cwd=ROOT, check=True, capture_output=True, encoding="utf-8").stdout.split("\0")
    for path in sorted(set(filter(None, paths))):
        if "vendor" not in path.split("/") and (ROOT / path).is_file():
            yield path, (ROOT / path).read_text(encoding="utf-8")


REFUSED = (
    "#[derive(Clone, Debug)]\npub struct Login {\n    pub person: String,\n    pub password: String,\n}\n",
    "#[derive(Debug)]\nstruct Login { person: String, password: String }\n",
    "#[derive(\n    Clone,\n    Debug,\n)]\n#[serde(transparent)]\nstruct Access<T> where T: Copy {\n    refresh_token: Option<String>,\n}\n",
    "#[derive(Debug)]\nenum Auth {\n    Basic { user: String, secret: Vec<u8> },\n}\n",
    "#[derive(Debug)]\nenum Auth { None, Bearer(String) }\n",
    "#[derive(Debug)]\npub struct SessionToken([u8; 32]);\n",
    "struct Key {\n    private_key: Bytes,\n}\nimpl std::fmt::Debug for Key {\n    x(&self.private_key)\n}\n",
    "struct Token(String);\nimpl fmt::Display for Token {\n    x(&self.0)\n}\n",
    "#[derive(serde::Serialize)]\nstruct Snapshot {\n    root_key: [u8; KEY_BYTES],\n}\n",
    "#[cfg(test)]\nmod tests {\n    fn x() {}\n}\n#[derive(Debug)]\nstruct Login {\n    password: String,\n}\n",
)
ADMITTED = (
    "#[derive(Debug)]\npub struct Login {\n    pub person: String,\n    pub password: Secret,\n}\n",
    "#[derive(Debug)]\nstruct Held {\n    data_key: Zeroizing<[u8; 32]>,\n}\n",
    "pub struct Login {\n    pub password: String,\n}\n",
    "#[derive(Deserialize)]\nstruct Login {\n    password: String,\n}\n",
    "struct Key {\n    private_key: Bytes,\n}\nimpl std::fmt::Debug for Key {\n    x(\"private_key\", self.private_key.len())\n}\n",
    "enum Auth {\n    Bearer(String),\n}\nimpl fmt::Debug for Auth {\n    Self::Bearer(_) => x()\n}\n",
    "#[derive(Debug)]\nstruct Page {\n    token_digest: String,\n    token_count: u64,\n}\n",
    "#[derive(Debug)]\nstruct Page {\n    // password: String,\n    note: String,\n}\n",
    "#[cfg(test)]\nmod tests {\n    #[derive(Debug)]\n    struct Login {\n        password: String,\n    }\n}\n",
)


def self_test():
    for source in REFUSED:
        if not list(fields(source)):
            raise SystemExit(f"credential fields self-test: this was admitted:\n{source}")
    for source in ADMITTED:
        if list(fields(source)):
            raise SystemExit(f"credential fields self-test: this was refused:\n{source}")
    row = ("a.rs", "Login", "token")
    if not refusals({}, {row: "a cursor"}) or not refusals({row: "String"}, {}) or refusals({row: "String"}, {row: "a cursor"}):
        raise SystemExit("credential fields self-test: the register does not follow the source")
    if raw_errors('// DisplayErrorContext\nx("DisplayErrorContext")') or raw_errors("\nDisplayErrorContext(&error)") != [2]:
        raise SystemExit("credential fields self-test: a printed SDK error is misjudged")
    lock = '[[package]]\nname = "zeroize"\nversion = "{}"\ndependencies = [{}]\n\n' \
           '[[package]]\nname = "zoo"\nversion = "1.0.0"\ndependencies = ["serde"]\n'
    if unsealed("Cargo.lock", lock.format("1.9.1", '"zeroize_derive"')) \
            or len(unsealed("Cargo.lock", lock.format("1.9.1", '"serde"'))) != 1 \
            or len(unsealed("Cargo.lock", lock.format("1.9.0", ""))) != 1:
        raise SystemExit("credential fields self-test: a lockfile is misjudged")
    print(f"credential fields self-test: PASS ({len(REFUSED)} refused, {len(ADMITTED)} admitted)")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--self-test", action="store_true")
    if parser.parse_args().self_test:
        self_test()
        return
    sources = [(path, text) for path, text in listed("*.rs") if not path.startswith("verification/") and not tested(path)]
    if not sources:
        raise SystemExit("credential fields: no source was read")
    rows = register(REGISTER.read_text(encoding="utf-8"))
    found = {(path, name, field): kind for path, text in sources for name, field, kind in fields(text)}
    refused = refusals(found, rows)
    refused += [f"{path}:{line}: prints an SDK error with the raw answer in it. Print its code and message"
                for path, text in sources for line in raw_errors(text)]
    refused += [refusal for path, text in listed("*Cargo.lock") for refusal in unsealed(path, text)]
    if refused:
        print(f"credential fields: {len(refused)} refused", *refused, sep="\n")
        raise SystemExit(1)
    print(f"credential fields: {len(found)} plain fields are named for a credential, and each has a row")


if __name__ == "__main__":
    main()
