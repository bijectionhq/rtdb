"""Require an allowance for every unrestricted root declaration and vice versa."""

import argparse
import collections
import json
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cg
from meta_from_manifests import metadata

PROCESS_ROOTS = {
    "rtdb-host", "rtdb-cli", "rtdb-ffi", "rtdb-ffi-core", "rtdb-ffi-ephemeral", "rtdb-ffi-sql",
    "rtdb-identity-issuer",
}
HARNESS_ROOTS = {"rtdb-acceptance"}
LIB_TARGETS = {"lib", "rlib", "cdylib", "staticlib", "proc-macro"}
ITEM = re.compile(
    r'\bpub\s+(?:(?:async|const|safe|unsafe|default|extern\s*(?:"[^"]*")?)\s+)*'
    r'(?:use\s+(?P<use_tree>[^;]+);|(?P<kind>extern\s+crate|fn|struct|enum|trait|type|'
    r'const|static|mod|union)\s+(?:mut\s+)?(?P<name>(?:r#)?[^\W\d]\w*))',
)
USE_TOKEN = re.compile(r'::|[{},*]|(?:r#)?[^\W\d]\w*')


def imports(tree):
    """Expand a Rust use tree into the exact paths and aliases it declares."""
    tokens = USE_TOKEN.findall(tree)
    cursor = 0

    def branch(prefix):
        nonlocal cursor
        path = [] if tokens[cursor] != "::" else [""]
        if path:
            cursor += 1
        while tokens[cursor] != "{":
            path.append(tokens[cursor])
            cursor += 1
            if cursor == len(tokens) or tokens[cursor] != "::":
                break
            cursor += 1
        if cursor < len(tokens) and tokens[cursor] == "{":
            cursor += 1
            while tokens[cursor] != "}":
                yield from branch(prefix + path)
                if tokens[cursor] == ",":
                    cursor += 1
            cursor += 1
            return
        if path == ["self"] and prefix:
            name = "::".join(prefix)
        else:
            name = "::".join(prefix + path)
        if cursor < len(tokens) and tokens[cursor] == "as":
            name += " as " + tokens[cursor + 1]
            cursor += 2
        yield name

    yield from branch([])


def publication(source):
    code = cg.blank(source)
    scopes = [
        (start, end, " ".join(header[re.search(rf"\b{kind}\b", header).start():].split()))
        for start, end, kind, header in cg.blocks(code) if kind in {"impl", "mod"}
    ]
    for match in ITEM.finditer(code):
        position = match.start()
        scope = " > ".join(name for start, end, name in scopes if start < position < end)
        prefix = f"{scope} > " if scope else ""
        line = code.count("\n", 0, position) + 1
        if match["use_tree"]:
            for path in imports(match["use_tree"]):
                yield f"{prefix}use {path}", line, "*" in path
        else:
            kind = " ".join(match["kind"].split())
            yield f"{prefix}{kind} {match['name']}", line, False


def source_files(meta, repo):
    packages = {package["name"]: package for package in meta["packages"]
                if package["id"] in meta["workspace_members"]}
    missing = (PROCESS_ROOTS | HARNESS_ROOTS) - packages.keys()
    if missing:
        raise ValueError(f"workspace root packages missing: {', '.join(sorted(missing))}")
    for name in sorted(PROCESS_ROOTS | HARNESS_ROOTS):
        package = packages[name]
        targets = [target for target in package["targets"]
                   if LIB_TARGETS.intersection(target["kind"])
                   or (name in PROCESS_ROOTS and "bin" in target["kind"])]
        if not targets:
            continue
        directory = Path(package["manifest_path"]).parent
        crate = cg.Crate({**package, "targets": targets}, meta["workspace_root"])
        files = set((directory / "src").rglob("*.rs"))
        files.update(Path(path) for path in crate.files)
        for path in sorted(files):
            yield name, path.resolve().relative_to(repo).as_posix(), path


def allowlist(path):
    entries = {}
    for number, line in enumerate(path.read_text().splitlines(), 1):
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        fields = line.split("\t")
        if len(fields) != 4 or any(not field.strip() for field in fields):
            raise ValueError(f"{path}:{number}: expected crate, source path, item, and reason")
        crate, source, item, reason = fields
        key = (crate, source, item)
        if key in entries:
            raise ValueError(f"{path}:{number}: repeated allowance for {', '.join(key)}")
        entries[key] = reason
    return entries


def violations(actual, allowed):
    counts = collections.Counter()
    for key, line, glob in actual:
        counts[key] += 1
        if glob:
            yield f"{key[1]}:{line}: public glob re-export {key[2]} requires explicit names"
        elif key not in allowed:
            yield f"{key[1]}:{line}: {key[0]} public {key[2]} has no entry-point allowance"
        elif counts[key] > 1:
            yield f"{key[1]}:{line}: repeated public declaration {key[2]}"
    for crate, path, item in sorted(allowed.keys() - counts.keys()):
        yield f"{path}: remove obsolete {crate} entry-point allowance for {item}"


def self_test():
    sample = r'''
// pub struct Comment;
const TEXT: &str = r#"pub fn literal() {}"#;
pub(crate) struct Restricted;
pub(super) fn restricted() {}
pub(in crate::server) const INTERNAL: u16 = 0;
pub extern crate libc;
pub const COUNT: usize = 0;
pub enum Mode {}
pub trait Serve {}
pub type Count = usize;
pub static mut STATE: u8 = 0;
pub async unsafe extern "C" fn launch() {}
pub mod endpoint {
    pub use crate::{host::{self, Driver as Entry}, launch};
    pub struct Listener;
    impl Listener {
        pub const fn open() {}
    }
}
'''
    actual = [name for name, _, _ in publication(sample)]
    assert actual == [
        "extern crate libc", "const COUNT", "enum Mode", "trait Serve", "type Count",
        "static STATE", "fn launch", "mod endpoint",
        "mod endpoint > use crate::host",
        "mod endpoint > use crate::host::Driver as Entry",
        "mod endpoint > use crate::launch",
        "mod endpoint > struct Listener",
        "mod endpoint > impl Listener > fn open",
    ], actual
    key = ("rtdb-host", "rust/crates/host/src/lib.rs", "fn launch")
    assert not list(violations([(key, 1, False)], {key: "Starts the server."}))
    assert list(violations([(key, 1, False)], {}))
    assert list(violations([(key, 1, True)], {key: "Starts the server."}))
    assert list(violations([(key, 1, False), (key, 2, False)], {key: "Starts the server."}))
    assert list(publication("pub use crate::internal::*;")) == [("use crate::internal::*", 1, True)]
    obsolete = ("rtdb-host", "rust/crates/host/src/lib.rs", "fn retired")
    assert list(violations([(key, 1, False)], {
        key: "Starts the server.",
        obsolete: "Started the retired server.",
    })) == ["rust/crates/host/src/lib.rs: remove obsolete rtdb-host entry-point allowance for fn retired"]


def check(meta, repo):
    try:
        actual = (
            ((crate, relative, item), line, glob)
            for crate, relative, path in source_files(meta, repo)
            for item, line, glob in publication(path.read_text())
        )
        allowed = allowlist(Path(__file__).with_name("root-entrypoints.allow"))
        errors = list(violations(actual, allowed))
    except (OSError, ValueError) as error:
        print(f"root-entrypoints: {error}", file=sys.stderr)
        return 1
    for error in errors:
        print(f"root-entrypoints: {error}", file=sys.stderr)
    return int(bool(errors))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--meta", type=Path, help="read workspace metadata from this file")
    args = parser.parse_args()
    if args.self_test:
        self_test()
        return 0
    repo = Path(__file__).resolve().parents[2]
    return check(json.loads(args.meta.read_text()) if args.meta else metadata(repo), repo)


if __name__ == "__main__":
    sys.exit(main())
