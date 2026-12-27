#!/usr/bin/env python3
"""Refuses duplicate field numbers or names, reuse of reserved numbers or names, and deprecated
protobuf options across every client proto (`rust/proto/**/*.proto`) and every owner proto
(`rust/crates/*/proto/**/*.proto`), and verifies every owner proto is compiled by its crate's
`build.rs`.

Replaces `dev/lint-proto-numbers.py` for the per-owner schema model (Pass B §3.5, owner ruling
of 2026-12-07).
"""
import argparse
import re
import sys
import tempfile
from pathlib import Path

TOKEN = re.compile(r'//[^\n]*|/\*[\s\S]*?\*/|"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|\w+|\S')


def tokens(source):
    for match in TOKEN.finditer(source):
        text = match.group(0)
        if text.startswith("//") or text.startswith("/*"):
            continue
        yield text, source.count("\n", 0, match.start()) + 1


def ranges(items):
    numbers, names, i = [], [], 0
    while i < len(items):
        tok = items[i]
        if tok.startswith('"'):
            names.append(tok.strip('"'))
        elif tok.isdigit():
            lo = int(tok)
            hi = lo
            if i + 2 < len(items) and items[i + 1] == "to":
                hi = 536870911 if items[i + 2] == "max" else int(items[i + 2])
                i += 2
            numbers.append((lo, hi))
        i += 1
    return numbers, names


def check_proto(path, check_deprecated=True):
    errors = []
    source = path.read_text(encoding="utf-8")
    toks = list(tokens(source))
    stack = []
    i = 0
    bracket = 0
    while i < len(toks):
        tok, line = toks[i]
        if check_deprecated and i + 2 < len(toks) and (tok, toks[i + 1][0], toks[i + 2][0]) == ("deprecated", "=", "true"):
            errors.append(f"{path}:{line}: deprecated = true is forbidden")
        if tok == "[":
            bracket += 1
        elif tok == "]":
            bracket -= 1
        if bracket:
            i += 1
            continue
        if tok in ("message", "enum") and i + 2 < len(toks) and toks[i + 2][0] == "{":
            stack.append({"kind": tok, "name": toks[i + 1][0], "nums": {}, "names": {}, "rn": [], "rs": []})
            i += 3
            continue
        if tok in ("oneof", "service", "extend") and i + 2 < len(toks) and toks[i + 2][0] == "{":
            stack.append({"kind": tok, "name": toks[i + 1][0]})
            i += 3
            continue
        if tok == "{":
            stack.append({"kind": "other"})
            i += 1
            continue
        if tok == "}":
            if stack:
                block = stack.pop()
                if block["kind"] in ("message", "enum"):
                    for number, (field, at) in block["nums"].items():
                        if any(lo <= number <= hi for lo, hi in block["rn"]):
                            errors.append(f"{path}:{at}: {block['name']}.{field} reuses reserved number {number}")
                    for field, at in block["names"].items():
                        if field in block["rs"]:
                            errors.append(f"{path}:{at}: {block['name']}.{field} reuses a reserved name")
            i += 1
            continue
        owner = next((b for b in reversed(stack) if b["kind"] in ("message", "enum")), None)
        inner = stack[-1]["kind"] if stack else None
        if owner and tok == "reserved" and inner in ("message", "enum"):
            j = i + 1
            items = []
            while j < len(toks) and toks[j][0] != ";":
                items.append(toks[j][0])
                j += 1
            nums, names = ranges(items)
            owner["rn"] += nums
            owner["rs"] += names
            i = j + 1
            continue
        if owner and inner in ("message", "enum", "oneof") and i + 2 < len(toks):
            if re.fullmatch(r"[A-Za-z_]\w*", tok) and toks[i + 1][0] == "=" and toks[i + 2][0].lstrip("-").isdigit():
                name, number = tok, int(toks[i + 2][0])
                prev = toks[i - 1][0] if i else ""
                if owner["kind"] == "enum" or prev not in ("option",):
                    if prev == "option" or tok in ("option",):
                        i += 1
                        continue
                    if number in owner["nums"]:
                        errors.append(f"{path}:{line}: {owner['name']}.{name} reuses number {number} of {owner['nums'][number][0]}")
                    else:
                        owner["nums"][number] = (name, line)
                    if name in owner["names"]:
                        errors.append(f"{path}:{line}: {owner['name']} declares {name} twice")
                    else:
                        owner["names"][name] = line
                i += 3
                continue
        i += 1
    return errors


def compiled_protos(proto_dir, build_text):
    """Prost compiles imports transitively. Only follow files owned by this crate."""
    files = {path.relative_to(proto_dir).as_posix(): path for path in proto_dir.rglob("*.proto")}
    pending = [name for name in files if f'"{name}"' in build_text or f'"proto/{name}"' in build_text]
    reached = set()
    while pending:
        name = pending.pop()
        if name in reached:
            continue
        reached.add(name)
        words = [word for word, _ in tokens(files[name].read_text(encoding="utf-8"))]
        for i, word in enumerate(words):
            if word == "import":
                target = i + 1
                if words[target:target + 1] in (["public"], ["weak"]):
                    target += 1
                if target < len(words) and words[target].strip('"') in files:
                    pending.append(words[target].strip('"'))
    return reached


def check_repo(root):
    errors = []
    client_protos = sorted((root / "rust/proto").rglob("*.proto")) if (root / "rust/proto").is_dir() else []
    for path in client_protos:
        errors.extend(check_proto(path, check_deprecated=True))

    crates_dir = root / "rust/crates"
    if crates_dir.is_dir():
        for crate in sorted(crates_dir.iterdir()):
            proto_dir = crate / "proto"
            if not proto_dir.is_dir():
                continue
            build_rs = crate / "build.rs"
            build_text = build_rs.read_text(encoding="utf-8") if build_rs.is_file() else ""
            compiled = compiled_protos(proto_dir, build_text)
            for path in sorted(proto_dir.rglob("*.proto")):
                rel = path.relative_to(proto_dir).as_posix()
                errors.extend(check_proto(path, check_deprecated=True))
                if not build_rs.is_file():
                    errors.append(f"{path}: owner proto has no {crate.name}/build.rs")
                elif rel not in compiled:
                    errors.append(f"{path}: owner proto is not referenced in {build_rs}")
    return errors


def selftest():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "rust/proto").mkdir(parents=True)
        (root / "rust/crates/demo/proto").mkdir(parents=True)
        (root / "rust/crates/demo/build.rs").write_text('let _ = "demo.proto";\n', encoding="utf-8")
        good = 'syntax = "proto3";\npackage rtdb.demo;\nmessage Rec {\n  reserved 2;\n  reserved "old";\n  uint64 a = 1;\n  string b = 3;\n}\n'
        (root / "rust/proto/client.proto").write_text(good, encoding="utf-8")
        (root / "rust/crates/demo/proto/demo.proto").write_text(good, encoding="utf-8")
        assert check_repo(root) == [], f"clean repo failed: {check_repo(root)}"

        owner = root / "rust/crates/demo/proto"
        (owner / "demo.proto").write_text('import "part.proto";', encoding="utf-8")
        (owner / "part.proto").write_text('import public "leaf.proto";', encoding="utf-8")
        (owner / "leaf.proto").write_text(good, encoding="utf-8")
        assert check_repo(root) == []
        (owner / "part.proto").write_text('// import "leaf.proto";', encoding="utf-8")
        assert any("leaf.proto: owner proto is not referenced" in e for e in check_repo(root))
        (owner / "part.proto").unlink()
        (owner / "leaf.proto").unlink()

        # Mutant 1: duplicate field number in owner proto
        (root / "rust/crates/demo/proto/demo.proto").write_text(
            'syntax = "proto3";\nmessage Rec {\n  uint64 a = 1;\n  string b = 1;\n}\n', encoding="utf-8"
        )
        assert any("reuses number 1" in e for e in check_repo(root)), "missed duplicate number"

        # Mutant 2: reuse reserved number in range
        (root / "rust/crates/demo/proto/demo.proto").write_text(
            'syntax = "proto3";\nmessage Rec {\n  reserved 2 to 5;\n  string b = 4;\n}\n', encoding="utf-8"
        )
        assert any("reuses reserved number 4" in e for e in check_repo(root)), "missed reserved number"

        # Mutant 3: reuse reserved name
        (root / "rust/crates/demo/proto/demo.proto").write_text(
            'syntax = "proto3";\nmessage Rec {\n  reserved "old";\n  string old = 1;\n}\n', encoding="utf-8"
        )
        assert any("reuses a reserved name" in e for e in check_repo(root)), "missed reserved name"

        # Mutant 4: duplicate field name
        (root / "rust/crates/demo/proto/demo.proto").write_text(
            'syntax = "proto3";\nmessage Rec {\n  string a = 1;\n  string a = 2;\n}\n', encoding="utf-8"
        )
        assert any("declares a twice" in e for e in check_repo(root)), "missed duplicate name"

        # Mutant 5: deprecated option in owner proto
        (root / "rust/crates/demo/proto/demo.proto").write_text(
            'syntax = "proto3";\nmessage Rec {\n  string a = 1 [deprecated = true];\n}\n', encoding="utf-8"
        )
        assert any("deprecated = true" in e for e in check_repo(root)), "missed deprecated option"

        # Mutant 6: orphaned owner proto not wired in build.rs
        (root / "rust/crates/demo/proto/demo.proto").write_text(good, encoding="utf-8")
        (root / "rust/crates/demo/proto/orphan.proto").write_text(good, encoding="utf-8")
        assert any("not referenced in" in e for e in check_repo(root)), "missed uncompiled owner proto"
        (root / "rust/crates/demo/proto/orphan.proto").unlink()

        # Mutant 7: file/message option deprecated = true in client proto (replaces lint-proto-schema.py),
        # while comments, strings, and deprecated = false remain clean.
        (root / "rust/proto/client.proto").write_text(
            'syntax = "proto3";\n// deprecated = true\n/* deprecated = true */\n'
            'message Rec {\n  option deprecated = false;\n  reserved "deprecated";\n  string a = 1;\n}\n',
            encoding="utf-8",
        )
        assert check_repo(root) == [], f"clean deprecated control failed: {check_repo(root)}"
        (root / "rust/proto/client.proto").write_text(
            'syntax = "proto3";\nmessage Rec {\n  option deprecated /* reason */ = true;\n  string a = 1;\n}\n',
            encoding="utf-8",
        )
        assert any("deprecated = true" in e for e in check_repo(root)), "missed client option deprecated = true"

        (root / "rust/proto/client.proto").write_text(good, encoding="utf-8")
        domain = root / "rust/proto/data"
        domain.mkdir()
        (domain / "types.proto").write_text(
            'syntax = "proto3";\nmessage Row {\n  reserved 2;\n  string id = 2;\n}\n',
            encoding="utf-8",
        )
        assert any("types.proto" in e and "reuses reserved number 2" in e for e in check_repo(root)), \
            "missed reserved number in a nested client proto"
    print("proto-schemas: selftest passed (9 mutants killed)")


def main():
    parser = argparse.ArgumentParser(description="Validate protobuf numbering, reservations, and owner compilation.")
    parser.add_argument("--selftest", action="store_true")
    if parser.parse_args().selftest:
        selftest()
        return 0
    root = Path(__file__).resolve().parent.parent
    errors = check_repo(root)
    for e in errors:
        print(e)
    if errors:
        print(f"proto schemas: {len(errors)} error(s)")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
