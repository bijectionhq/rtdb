#!/usr/bin/env python3
"""Holds `dev/architecture/stored-growth.md` against the code: every kind of stored object, collection record, control
register and recovery witness row has one row in its tables, and the row says of deletion what the declaration allows.

A name comes from its one declaration:
  `KeyFamily::X`       the enum in unit-store/src/unit_name/family.rs, which refuses every other object name
  `collection/<name>`  `collection_kinds!` in unit-store/src/collection_kind.rs, and `object-admission`
  `register/<name>`    each `RegisterFamily::new` and `create_only` outside tests
  `witness/<name>`     each `WitnessKey` in dr-recovery/src/family_head/recovery/witness.rs
The second column of the table is `deleted`, `overwritten`, `stays` or `unused`. A register without a delete in its write
discipline cannot be `deleted`, and one that is only ever created is no `overwritten` one. A collection kind that a disposal
keeps cannot be `deleted`, and one that a disposal removes is `deleted`.
"""
import argparse
import re
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools/crate-graph"))
import cg

PAGE = "dev/architecture/stored-growth.md"
FAMILY = "rust/crates/unit-store/src/unit_name/family.rs"
KINDS = "rust/crates/unit-store/src/collection_kind.rs"
WITNESS = "rust/crates/dr-recovery/src/family_head/recovery/witness.rs"
STATES = {"deleted", "overwritten", "stays", "unused"}
ALLOWED = {
    "Cas": {"overwritten", "unused"},
    "CreateOnly": {"stays", "unused"},
    "CasThenDelete": STATES,
    "CreateThenDelete": {"deleted", "stays", "unused"},
}
ROW = re.compile(r"^\| `((?:KeyFamily::|collection/|register/|witness/)[^`]+)` \| ([^|]*) \|", re.M)
COMMENT = re.compile(r"^\s*//.*$", re.M)
TEST_MODULE = re.compile(r"\n\s*#\[cfg\(test\)\]\n\s*(?:pub(?:\([^)]*\))? )?mod \w+ \{")


def call(text, start):
    """The arguments of the call whose opening parenthesis is at `start`."""
    depth = 0
    for i in range(start, len(text)):
        depth += {"(": 1, ")": -1}.get(text[i], 0)
        if depth == 0:
            return text[start + 1:i]
    return text[start + 1:]


def production(path):
    return TEST_MODULE.split(path.read_text(encoding="utf-8"))[0]


def step_family(path, text, args):
    """Read the literal returned by a sibling step module's family accessor."""
    function = re.search(r"\bstep::(\w+_family)\(\)", args)
    module = re.search(r"\buse (\w+) as step;", text)
    if not function or not module:
        return []
    source = path.with_name(module[1] + ".rs")
    if not source.is_file():
        return []
    body = cg.blank(source.read_text(encoding="utf-8"), keep_strings=True)
    return re.findall(rf"""const fn {function[1]}\(\) -> &'static str\s*\{{\s*"([^"]+)"\s*\}}""", body)


def registers(root, problems):
    out = {}
    for path in sorted((root / "rust/crates").glob("*/src/**/*.rs")):
        relative = path.relative_to(root).as_posix()
        if re.search(r"/tests?/|/tests?\.rs$|_tests\.rs$", relative):
            continue
        text = path.read_text(encoding="utf-8")
        if "RegisterFamily::new(" not in text:
            continue
        source = cg.SourceFile(path, cg.PROD, ())
        text = source.attrs
        for m in re.finditer(r"(?:RegisterFamily::new|Self::create_only)\(", text):
            if source.region_at(m.start())[0] == cg.TEST:
                continue
            args = call(text, m.end() - 1)
            args = re.sub(r"(?:\w+::)*register_owner!\([^)]*\)", "OWNER", args)
            discipline = re.search(r"WriteDiscipline::(\w+)", args)
            if not discipline:
                continue  # the constructor that forwards its caller's discipline
            names = re.findall(r'"([^"]+)"', args)
            if not names:
                names = step_family(path, text, args)
            if not names and re.search(r"\bfamily\b", args):
                names = re.findall(r'=> "([^"]+)"', text[max(0, m.start() - 400):m.start()])
            if not names:
                problems.append(f"{relative}: the name of this register family cannot be read: {' '.join(args.split())}")
            for name in names:
                out[f"register/{name}"] = ALLOWED[discipline[1]]
    return out


def witness_names(text, problems):
    constants = dict(re.findall(r"""\bconst\s+(\w+)\s*:\s*&'static\s+str\s*=\s*"([^"]+)";""", text))
    for arg in re.findall(r'(?:Self|WitnessKey)::new\(\s*([^,]+),', text):
        literal = re.fullmatch(r'"([^"]+)"', arg.strip())
        reference = re.fullmatch(r'(?:Self|WitnessKey)::(\w+)', arg.strip())
        if literal:
            yield literal[1]
        elif reference and reference[1] in constants:
            yield constants[reference[1]]
        else:
            problems.append(f"{WITNESS}: cannot read witness kind {arg.strip()}")


def declared(root, problems):
    out = {}
    family = (root / FAMILY).read_text(encoding="utf-8")
    body = re.search(r"pub enum KeyFamily \{(.*?)\n\}", family, re.S)
    for name in re.findall(r"^    (\w+),$", body[1] if body else "", re.M):
        out[f"KeyFamily::{name}"] = STATES
    for name, disposal in re.findall(r'^    \w+ = "([^"]+)" => (Swept|Settled|Kept)', production(root / KINDS), re.M):
        out[f"collection/{name}"] = {"overwritten", "stays"} if disposal == "Kept" else {"deleted"}
    out["collection/object-admission"] = STATES
    for name in witness_names(production(root / WITNESS), problems):
        out[f"witness/{name}"] = STATES
    out.update(registers(root, problems))
    for prefix, least in (("KeyFamily::", 5), ("collection/", 5), ("register/", 20), ("witness/", 5)):
        if sum(name.startswith(prefix) for name in out) < least:
            problems.append(f"fewer than {least} names of `{prefix}` were found: a declaration has moved, so repair this check")
    return out


def compare(code, page, problems):
    rows = {}
    for name, state in ROW.findall(page):
        if name in rows:
            problems.append(f"{PAGE}: `{name}` has two rows")
        rows[name] = state.strip()
    for name in sorted(code.keys() - rows.keys()):
        problems.append(f"{PAGE}: `{name}` has no row: say what is written, per what, who deletes it and what bounds it")
    for name in sorted(rows.keys() - code.keys()):
        problems.append(f"{PAGE}: the code declares no `{name}`")
    for name in sorted(rows.keys() & code.keys()):
        if rows[name] not in code[name]:
            problems.append(f"{PAGE}: `{name}` is \"{rows[name]}\", but its declaration allows {', '.join(sorted(code[name]))}")
    return problems


def selftest():
    problems = []
    witness = """pub const CELL: &'static str = "cell"; Self::new(Self::CELL, parts); WitnessKey::new("part", parts)"""
    assert list(witness_names(witness, problems)) == ["cell", "part"] and not problems
    assert not list(witness_names("Self::new(Self::MISSING, parts)", problems)) and len(problems) == 1
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        src = root / "rust/crates/demo/src"
        src.mkdir(parents=True)
        register = 'RegisterFamily::new(scope, WriteDiscipline::Cas, OWNER, {}, 1)'
        (src / "lib.rs").write_text(
            'use names as step;\n/// ' + register.format('"example"') +
            '\n#[test]\nfn fixture() { ' + register.format('name') + '; }\n' +
            'const LIVE: RegisterFamily = ' + register.format('step::live_family()') + ';\n')
        names = src / "names.rs"
        names.write_text("""pub const fn live_family() -> &'static str { "live" }""")
        problems = []
        assert registers(root, problems) == {"register/live": ALLOWED["Cas"]} and not problems
        names.unlink()
        assert not registers(root, problems) and len(problems) == 1
    code = {"register/a": ALLOWED["CreateOnly"], "register/b": ALLOWED["Cas"]}
    good = "| `register/a` | stays | x |\n| `register/b` | overwritten | y |\n"
    assert not compare(code, good, [])
    for bad in (good.replace("stays", "deleted"), good.replace("`register/b`", "`register/c`"), good + good,
                "| `register/a` | stays | x |\n"):
        assert compare(code, bad, []), bad
    assert COMMENT.sub("", '/// x "slot"\nlet a = 1;') == "\nlet a = 1;"
    assert call("f(a, (b), c) d", 1) == "a, (b), c"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parent.parent)
    parser.add_argument("--page", type=Path)
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--selftest", action="store_true")
    options = parser.parse_args()
    if options.selftest:
        selftest()
        return 0
    problems = []
    code = declared(options.root, problems)
    if options.list:
        for name, states in sorted(code.items()):
            print(name, "/".join(sorted(states)), sep="\t")
    page = (options.page or options.root / PAGE).read_text(encoding="utf-8") if not options.list else ""
    if not options.list:
        compare(code, page, problems)
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
