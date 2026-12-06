#!/usr/bin/env python3
"""Refuses duplicate field numbers or names, and reuse of reserved numbers or names, in any
message or enum of rust/proto/*.proto. Parallel lanes can pick the same next free number in
different places without a textual conflict, and nothing compiles the proto before landing."""
import re
import sys
from pathlib import Path

TOKEN = re.compile(r'//[^\n]*|/\*[\s\S]*?\*/|"(?:\\.|[^"\\])*"|\w+|\S')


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


def check(path):
    errors = []
    toks = list(tokens(path.read_text()))
    stack = []  # each: dict(kind, name, nums{n: (field, line)}, names{}, reserved_nums, reserved_names)
    i = 0
    bracket = 0
    while i < len(toks):
        tok, line = toks[i]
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
        if tok == "{":  # option blocks and the like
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
            # a field: [label] type name = number ...;  or enum value: NAME = number;
            if re.fullmatch(r"[A-Za-z_]\w*", tok) and toks[i + 1][0] == "=" and toks[i + 2][0].lstrip("-").isdigit():
                name, number = tok, int(toks[i + 2][0])
                prev = toks[i - 1][0] if i else ""
                if owner["kind"] == "enum" or prev not in ("option",):
                    if prev == "option" or tok in ("option",):
                        i += 1
                        continue
                    allow_alias = False
                    if number in owner["nums"] and not (owner["kind"] == "enum" and allow_alias):
                        errors.append(f"{path}:{line}: {owner['name']}.{name} reuses number {number} of {owner['nums'][number][0]}")
                    elif number not in owner["nums"]:
                        owner["nums"][number] = (name, line)
                    if name in owner["names"]:
                        errors.append(f"{path}:{line}: {owner['name']} declares {name} twice")
                    else:
                        owner["names"][name] = line
                i += 3
                continue
        i += 1
    return errors


def main():
    root = Path(__file__).resolve().parent.parent
    errors = [e for p in sorted((root / "rust/proto").glob("*.proto")) for e in check(p)]
    for e in errors:
        print(e)
    if errors:
        print(f"proto numbers: {len(errors)} collision(s)")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
