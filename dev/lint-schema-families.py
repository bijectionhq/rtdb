#!/usr/bin/env python3
"""Enforces the per-family `Schema` / `SchemaId` / `SchemaAdmitted` contract without building Rust.

Replaces `dev/lint-format-rows.py` (Pass B §3.3, owner ruling of 2026-12-07):
1. Every `(SYMBOL, proto_file, MessageName)` family declared in a crate's `build.rs` resolves to a
   real `package` and `message` in the local or imported proto directory, and its fully-qualified protobuf family
   name is globally unique across the workspace.
2. Every production `impl Schema for <Type>` uses a build-derived `NAME` and `ID` (never a
   hand-numbered `SchemaId([...])` literal), claims a unique family name, has no duplicate or
   self-referential `ANCESTORS` entry, and is registered in `base_inventory()` so writers admit it
   and election/fold enforce readability.
3. No global `FORMAT_VERSION` / `MIN_READ_FORMAT_VERSION` / `FormatFloor` is reintroduced in
   `format`, `cow-tree`, `fold-persisted`, `writer`, or `cell`.
"""
import argparse
import re
import sys
import tempfile
import tomllib
from pathlib import Path

BUILD_FAMILY_RE = re.compile(r'\(\s*"([A-Z0-9_]+)"\s*,\s*"([^"]+\.proto)"\s*,\s*"([A-Za-z_]\w*)"\s*\)')
IMPL_SCHEMA_RE = re.compile(r'\bimpl\s+(?:[A-Za-z0-9_:]+::)?Schema\s+for\s+([A-Za-z_]\w*)\s*\{')
CONST_NAME_RE = re.compile(r'\bconst\s+NAME\s*:\s*&\s*\'static\s+str\s*=\s*([^;]+);')
CONST_ID_RE = re.compile(r'\bconst\s+ID\s*:\s*(?:[A-Za-z0-9_:]+::)?SchemaId\s*=\s*([^;]+);')
CONST_ANCESTORS_RE = re.compile(r'\bconst\s+ANCESTORS\s*:[^=]+=\s*&\[([\s\S]*?)\];')
ANCESTOR_ID_RE = re.compile(r'\bid\s*:\s*([^,}]+)')
HAND_NUMBERED_ID_RE = re.compile(r'\bSchemaId\s*\(\s*\[')
INVENTORY_ADD_RE = re.compile(r'\.add(?:_lazy(?:_revision)?)?::<\s*([^>]+)\s*>\s*\(')
PROTO_PKG_RE = re.compile(r'^\s*package\s+([A-Za-z0-9_.]+)\s*;', re.M)
PROTO_MSG_RE = re.compile(r'\bmessage\s+([A-Za-z_]\w*)\s*\{')


def test_only_module(rs, src_dir):
    """Recognize external Rust modules whose sole declaration is gated on test support."""
    if rs == src_dir / "lib.rs":
        return False
    directory = rs.parent
    parents = ([src_dir / "lib.rs"] if directory == src_dir else
               [directory.with_suffix(".rs"), directory / "mod.rs"])
    existing = [path for path in parents if path.is_file()]
    if len(existing) != 1:
        return False
    parent = existing[0].read_text(encoding="utf-8")
    declaration = rf'\bmod\s+{re.escape(rs.stem)}\s*;'
    if len(re.findall(declaration, parent)) != 1:
        return False
    return bool(re.search(
        r'(?m)^\s*#\[cfg\((?:test|any\(test,\s*feature\s*=\s*"test-support"\))\)\]\s*'
        r'(?:#\[doc\(hidden\)\]\s*)?(?:pub(?:\(crate\))?\s+)?' + declaration, parent))


def strip_cfg_test(source):
    """Strip `#[cfg(test)] mod ... { ... }` blocks and `#[cfg(test)]` trailing tails."""
    out = []
    i = 0
    n = len(source)
    while i < n:
        m = re.search(r'#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]', source[i:])
        if not m:
            out.append(source[i:])
            break
        start = i + m.start()
        out.append(source[i:start])
        j = i + m.end()
        # Skip whitespace/attributes/comments after #[cfg(test)]
        while j < n and source[j] in " \t\r\n":
            j += 1
        # Find the item attached to #[cfg(test)] (up to matching '}' or ';')
        brace = source.find("{", j)
        semi = source.find(";", j)
        if semi != -1 and (brace == -1 or semi < brace):
            i = semi + 1
            continue
        if brace == -1:
            break
        depth = 0
        k = brace
        while k < n:
            if source[k] == "{":
                depth += 1
            elif source[k] == "}":
                depth -= 1
                if depth == 0:
                    k += 1
                    break
            k += 1
        i = k
    return "".join(out)


def extract_block(text, open_brace_idx):
    depth = 0
    for i in range(open_brace_idx, len(text)):
        if text[i] == "{":
            depth += 1
        elif text[i] == "}":
            depth -= 1
            if depth == 0:
                return text[open_brace_idx + 1 : i]
    return text[open_brace_idx + 1 :]


def imported_families(crate, build):
    """Resolve the match arms that join a file to a dependency's DEP_*_PROTO directory."""
    bindings = dict(re.findall(r'let (\w+) = imported\("([\w-]+)"\)\?;', build))
    if not bindings:
        return {}
    deps = tomllib.loads((crate / "Cargo.toml").read_text())["dependencies"]
    paths = {}
    for patterns, variable in re.findall(r'((?:"[^"]+\.proto"\s*\|\s*)*"[^"]+\.proto")\s*=>\s*(\w+)\.join\(file\)', build):
        owner = bindings.get(variable)
        if owner not in deps:
            raise ValueError(f"{variable} has no direct proto dependency")
        directory = crate.parent / owner.removeprefix("rtdb-")
        package = tomllib.loads((directory / "Cargo.toml").read_text())["package"]
        if package.get("links") != owner or "cargo::metadata=proto=" not in (directory / "build.rs").read_text():
            raise ValueError(f"{owner} does not publish its proto directory")
        for name in re.findall(r'"([^"]+\.proto)"', patterns):
            paths[name] = directory / "proto" / name
    return paths


def collect_build_families(crates_dir):
    errors = []
    # crate_name -> { f"{SYMBOL}_NAME": fq_name, f"{SYMBOL}_ID": fq_name }
    symbols = {}
    fq_owners = {}
    for crate in sorted(crates_dir.iterdir()):
        build_rs = crate / "build.rs"
        if not build_rs.is_file():
            continue
        text = build_rs.read_text(encoding="utf-8")
        crate_syms = {}
        try:
            imported = imported_families(crate, text)
        except (OSError, ValueError, KeyError) as error:
            errors.append(f"{build_rs}: {error}")
            continue
        for symbol, proto_rel, message in BUILD_FAMILY_RE.findall(text):
            proto_path = imported.get(proto_rel, crate / "proto" / proto_rel)
            if not proto_path.is_file():
                errors.append(f"{build_rs}: family {symbol} references missing proto {proto_rel}")
                continue
            proto_text = proto_path.read_text(encoding="utf-8")
            pkg_match = PROTO_PKG_RE.search(proto_text)
            if not pkg_match:
                errors.append(f"{proto_path}: missing package declaration for schema family {symbol}")
                continue
            messages = set(PROTO_MSG_RE.findall(proto_text))
            if message not in messages:
                errors.append(f"{proto_path}: message {message} for family {symbol} does not exist")
                continue
            fq = f"{pkg_match.group(1)}.{message}"
            if fq in fq_owners:
                errors.append(f"{build_rs}: duplicate schema family name {fq!r} (already claimed in {fq_owners[fq]})")
            else:
                fq_owners[fq] = str(build_rs)
            crate_syms[f"{symbol}_NAME"] = fq
            crate_syms[f"{symbol}_ID"] = fq
        if crate_syms:
            symbols[crate.name] = crate_syms
    return symbols, errors


def collect_inventory_types(root):
    inventory_rs = root / "rust/crates/fold-persisted/src/catalog_image/inventory.rs"
    if not inventory_rs.is_file():
        return set(), [f"missing base inventory file {inventory_rs}"]
    text = strip_cfg_test(inventory_rs.read_text(encoding="utf-8"))
    m = re.search(r'\bpub\s+fn\s+base_inventory\s*\(\s*\)[^{]*\{', text)
    if not m:
        return set(), [f"{inventory_rs}: missing `pub fn base_inventory()`"]
    body = extract_block(text, m.end() - 1)
    registered = set()
    for ty in INVENTORY_ADD_RE.findall(body):
        short = ty.strip().split("::")[-1]
        registered.add(short)
    return registered, []


def check_no_global_format_version(root):
    errors = []
    banned_crates = ["format", "cow-tree", "fold-persisted", "writer", "cell"]
    for name in banned_crates:
        src_dir = root / "rust/crates" / name / "src"
        if not src_dir.is_dir():
            continue
        for rs in sorted(src_dir.rglob("*.rs")):
            prod = strip_cfg_test(rs.read_text(encoding="utf-8"))
            if re.search(r'\b(?:FORMAT_VERSION|MIN_READ_FORMAT_VERSION|struct\s+FormatFloor)\b', prod):
                errors.append(f"{rs}: global FORMAT_VERSION / FormatFloor is retired; use per-family Schema/SchemaAdmitted")
    return errors


def check_repo(root):
    errors = []
    crates_dir = root / "rust/crates"
    if not crates_dir.is_dir():
        return [f"missing {crates_dir}"]

    build_syms, build_errors = collect_build_families(crates_dir)
    errors.extend(build_errors)
    registered, inv_errors = collect_inventory_types(root)
    errors.extend(inv_errors)
    errors.extend(check_no_global_format_version(root))

    claimed_names = {}
    for crate in sorted(crates_dir.iterdir()):
        src_dir = crate / "src"
        if not src_dir.is_dir():
            continue
        crate_syms = build_syms.get(crate.name, {})
        for rs in sorted(src_dir.rglob("*.rs")):
            if rs.name == "tests.rs" or "tests" in rs.relative_to(src_dir).parts:
                continue
            prod = strip_cfg_test(rs.read_text(encoding="utf-8"))
            if IMPL_SCHEMA_RE.search(prod) and test_only_module(rs, src_dir):
                continue
            for m in IMPL_SCHEMA_RE.finditer(prod):
                ty = m.group(1)
                body = extract_block(prod, m.end() - 1)
                name_m = CONST_NAME_RE.search(body)
                id_m = CONST_ID_RE.search(body)
                if not name_m or not id_m:
                    errors.append(f"{rs}: impl Schema for {ty} must declare NAME and ID")
                    continue
                name_expr = name_m.group(1).strip()
                id_expr = id_m.group(1).strip()

                if HAND_NUMBERED_ID_RE.search(id_expr):
                    errors.append(f"{rs}: impl Schema for {ty} uses a hand-numbered SchemaId literal ({id_expr}); derive ID in build.rs")

                name_sym = name_expr.split("::")[-1]
                resolved_name = crate_syms.get(name_sym)
                if resolved_name is None:
                    lit = re.fullmatch(r'"([^"]*)"', name_expr)
                    if lit:
                        resolved_name = lit.group(1)
                if not resolved_name:
                    errors.append(f"{rs}: impl Schema for {ty} has empty or unresolved NAME ({name_expr})")
                else:
                    if resolved_name in claimed_names:
                        errors.append(f"{rs}: impl Schema for {ty} duplicates family NAME {resolved_name!r} (already claimed by {claimed_names[resolved_name]})")
                    else:
                        claimed_names[resolved_name] = f"{ty} in {rs}"

                anc_m = CONST_ANCESTORS_RE.search(body)
                if anc_m:
                    anc_ids = [a.strip() for a in ANCESTOR_ID_RE.findall(anc_m.group(1))]
                    seen = set()
                    for anc_id in anc_ids:
                        if anc_id == id_expr or anc_id in ("Self::ID", f"{ty}::ID"):
                            errors.append(f"{rs}: impl Schema for {ty} lists its own write ID ({anc_id}) in ANCESTORS")
                        if anc_id in seen:
                            errors.append(f"{rs}: impl Schema for {ty} lists duplicate ancestor ID {anc_id}")
                        seen.add(anc_id)

                if ty not in registered:
                    errors.append(f"{rs}: production Schema {ty} is not registered in base_inventory()")

    return errors


def selftest():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "rust/crates/demo/proto").mkdir(parents=True)
        (root / "rust/crates/demo/src").mkdir(parents=True)
        (root / "rust/crates/fold-persisted/src/catalog_image").mkdir(parents=True)
        (root / "rust/crates/format/src").mkdir(parents=True)

        (root / "rust/crates/demo/proto/demo.proto").write_text(
            'syntax = "proto3";\npackage rtdb.demo;\nmessage Rec { uint64 a = 1; }\n', encoding="utf-8"
        )
        (root / "rust/crates/demo/build.rs").write_text(
            'const F: &[(&str, &str, &str)] = &[("REC", "demo.proto", "Rec")];\n', encoding="utf-8"
        )
        good_impl = (
            'impl Schema for Rec {\n'
            '    const NAME: &\'static str = REC_NAME;\n'
            '    const ID: SchemaId = REC_ID;\n'
            '}\n'
        )
        good_inv = (
            'pub fn base_inventory() -> SchemaInventory {\n'
            '    let mut inv = SchemaInventory::default();\n'
            '    inv.add::<demo::Rec>().unwrap();\n'
            '    inv\n'
            '}\n'
        )
        (root / "rust/crates/demo/src/lib.rs").write_text(good_impl, encoding="utf-8")
        (root / "rust/crates/fold-persisted/src/catalog_image/inventory.rs").write_text(good_inv, encoding="utf-8")
        assert check_repo(root) == [], f"clean fixture failed: {check_repo(root)}"

        demo = root / "rust/crates/demo/src"
        shared = root / "rust/crates/shared"
        (shared / "proto").mkdir(parents=True)
        (shared / "Cargo.toml").write_text('[package]\nlinks = "rtdb-shared"\n')
        (shared / "build.rs").write_text('println!("cargo::metadata=proto={}/proto", root);')
        (demo.parent / "Cargo.toml").write_text('[dependencies]\nrtdb-shared.workspace = true\n')
        build = demo.parent / "build.rs"
        local = build.read_text()
        build.write_text(local + 'let shared = imported("rtdb-shared")?;\n"other.proto" | "demo.proto" => shared.join(file),')
        proto = demo.parent / "proto/demo.proto"
        moved = shared / "proto/demo.proto"
        assert any("missing proto" in e for e in check_repo(root))
        proto.rename(moved)
        assert check_repo(root) == []
        (shared / "Cargo.toml").write_text('[package]\nlinks = "wrong"\n')
        assert any("does not publish" in e for e in check_repo(root))
        moved.rename(proto)
        build.write_text(local)
        fixture = demo / "fixture.rs"
        fixture.write_text(good_impl.replace("REC_ID", "SchemaId([1; 32])"), encoding="utf-8")
        for guard in ('#[cfg(test)]', '#[cfg(any(test, feature = "test-support"))]'):
            (demo / "lib.rs").write_text(good_impl + guard + "\n#[doc(hidden)]\npub mod fixture;\n", encoding="utf-8")
            assert check_repo(root) == [], "test-only fixture counted as production"
        for guard in ("", '#[cfg(feature = "storage")]', '#[cfg(test)]\nmod other;'):
            (demo / "lib.rs").write_text(good_impl + guard + "\npub mod fixture;\n", encoding="utf-8")
            assert any("hand-numbered" in e for e in check_repo(root)), "missed external production schema"
        fixture.unlink()

        # Mutant 1: hand-numbered SchemaId literal
        (root / "rust/crates/demo/src/lib.rs").write_text(
            good_impl.replace("REC_ID", "SchemaId([1; 32])"), encoding="utf-8"
        )
        assert any("hand-numbered SchemaId" in e for e in check_repo(root)), "missed hand-numbered SchemaId"

        # Mutant 2: duplicate family NAME across two Schema impls
        (root / "rust/crates/demo/src/lib.rs").write_text(
            good_impl + good_impl.replace("for Rec", "for Rec2"), encoding="utf-8"
        )
        assert any("duplicates family NAME" in e for e in check_repo(root)), "missed duplicate family NAME"

        # Mutant 3: self or duplicate ancestor ID
        (root / "rust/crates/demo/src/lib.rs").write_text(
            'impl Schema for Rec {\n'
            '    const NAME: &\'static str = REC_NAME;\n'
            '    const ID: SchemaId = REC_ID;\n'
            '    const ANCESTORS: &\'static [Ancestor<Self>] = &[Ancestor { id: REC_ID, decode_and_upgrade: f }];\n'
            '}\n', encoding="utf-8"
        )
        assert any("lists its own write ID" in e for e in check_repo(root)), "missed self ancestor"

        # Mutant 4: unregistered production Schema missing from base_inventory()
        (root / "rust/crates/demo/src/lib.rs").write_text(good_impl, encoding="utf-8")
        (root / "rust/crates/fold-persisted/src/catalog_image/inventory.rs").write_text(
            'pub fn base_inventory() -> SchemaInventory { SchemaInventory::default() }\n', encoding="utf-8"
        )
        assert any("not registered in base_inventory" in e for e in check_repo(root)), "missed unregistered schema"

        # Mutant 5: reintroduced global FORMAT_VERSION
        (root / "rust/crates/fold-persisted/src/catalog_image/inventory.rs").write_text(good_inv, encoding="utf-8")
        (root / "rust/crates/format/src/lib.rs").write_text("pub const FORMAT_VERSION: u32 = 280;\n", encoding="utf-8")
        assert any("FORMAT_VERSION" in e for e in check_repo(root)), "missed reintroduced FORMAT_VERSION"
    print("schema-families: selftest passed (10 mutants killed)")


def main():
    parser = argparse.ArgumentParser(description="Validate per-family Schema/SchemaId/SchemaAdmitted invariants.")
    parser.add_argument("--selftest", action="store_true")
    if parser.parse_args().selftest:
        selftest()
        return 0
    root = Path(__file__).resolve().parent.parent
    errors = check_repo(root)
    for e in errors:
        print(e)
    if errors:
        print(f"schema families: {len(errors)} error(s)")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
