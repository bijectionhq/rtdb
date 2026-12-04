"""Check directory register prefixes against the cell's Terraform IAM policy."""

import re
import sys
from collections import defaultdict
from pathlib import Path


KIND = r"[a-z][a-z0-9_-]*"
STRING = r'"(?:\\.|[^"\\])*"'
RUST_FORMAT = re.compile(
    rf'//[^\n]*|/\*[\s\S]*?\*/|(?P<format>\bformat\s*!\s*[(\[{{]\s*)?'
    rf'(?P<string>r(?P<hashes>\#*)"[\s\S]*?"(?P=hashes)|{STRING})'
)
HCL_TOKEN = re.compile(rf'(?P<comment>\#[^\n]*|//[^\n]*|/\*[\s\S]*?\*/)|{STRING}|[\w.-]+|\n|[^\s]')
HCL_FOR = re.compile(rf'\bfor (\w+) in (\[ [^\]]*\]|local\.[\w-]+) : ({STRING})')
SCOPES = {
    "unit.pool": "pool",
    "pool": "pool",
    "local.multi_config.cell": "cell",
    "local.multi_domain": "domain",
}
GRANT = re.compile(rf"({KIND})/\$\{{([^}}]+)\}}/(.*)")
DENIED_RESOURCE = re.compile(rf"\$\{{local\.multi_registers_arn\}}/({KIND})/\*")
LAYOUT_PREFIXES = {"name": "v2/", "route": "v2/", "retry": "v3/"}
CONDITIONAL = re.compile(r"\b(?:CAS|create[- ]only|If-Match|If-None-Match)\b", re.I)
OVERWRITE_OR_DELETE = re.compile(r"\b(?:overwrite|delete[- ]only)\b", re.I)


def read_allowlist(source):
    allowed = set()
    for number, line in enumerate(source.splitlines(), 1):
        if not line.strip():
            continue
        entry, _, reason = line.partition("#")
        entry = entry.strip()
        if not re.fullmatch(rf"{KIND}(?:/<(?:pool|cell|domain)>/(?:{KIND}/)+)?", entry) or not reason.strip():
            raise ValueError(f"allow.txt line {number} must name a kind or scoped sub-prefix and give a # reason")
        allowed.add(entry)
    return allowed


def read_declarations(source, allowed):
    declared = {}
    subprefixes = sorted(entry for entry in allowed if "/" in entry)
    for line in source.splitlines():
        row = re.match(r"^//!\s*\|\s*`([^`]+)`\s*\|[^|]*\|[^|]*\|([^|]+)\|\s*$", line)
        if not row:
            continue
        key, write = row.groups()
        match = re.fullmatch(rf"({KIND})/<(pool|cell|domain)>/.+", key)
        if not match:
            raise ValueError(f"invalid register table key {key!r}, expected a kind and a scope")
        kind, scope = match.groups()
        prefix = f"{kind}/<{scope}>/"
        subprefix = next((entry[len(prefix):] for entry in subprefixes if key.startswith(entry)), "")
        layout_prefix = LAYOUT_PREFIXES.get(kind, "")
        if layout_prefix and not key.startswith(prefix + layout_prefix + "<hh>/"):
            raise ValueError(f"{kind}/ must declare its version and hash shard")
        subprefix = layout_prefix or subprefix
        previous_scope, previous_conditional = declared.get((kind, subprefix), (scope, False))
        if scope != previous_scope:
            raise ValueError(f"register {kind!r} has multiple table scopes without a scoped sub-prefix in allow.txt")
        conditional = bool(CONDITIONAL.search(write) or not OVERWRITE_OR_DELETE.search(write))
        declared[kind, subprefix] = (scope, conditional or previous_conditional)
    if not declared:
        raise ValueError("could not find the register key table in registers.rs")
    return declared


def builder_kinds(source):
    for token in RUST_FORMAT.finditer(source):
        if token["format"] and (key := re.match(rf'(?:r\#*)?"({KIND})/', token["string"])):
            yield key[1]


def hcl_attributes(tokens, closing, start, stop):
    attributes = {}
    while start < stop:
        if tokens[start] in ("\n", ","):
            start += 1
            continue
        name, equals = tokens[start:start + 2]
        if equals != "=":
            raise ValueError(f"expected an HCL attribute at {name!r}")
        start += 2
        end = start
        while end < stop and tokens[end] not in ("\n", ","):
            end = closing.get(end, end) + 1
        attributes[name] = tokens[start:end]
        start = end
    return attributes


def hcl_policy(source):
    tokens = [match[0] for match in HCL_TOKEN.finditer(source) if not match["comment"]]
    closing = {}
    stack = []
    for i, token in enumerate(tokens):
        if token in ("{", "[", "("):
            stack.append(i)
        elif token in ("}", "]", ")"):
            if not stack or tokens[stack[-1]] != {"}": "{", "]": "[", ")": "("}[token]:
                raise ValueError("unbalanced delimiters in multi_registers.tf")
            closing[stack.pop()] = i
    if stack:
        raise ValueError("unbalanced delimiters in multi_registers.tf")

    locals_ = {}
    for i, token in enumerate(tokens[:-1]):
        if token == "locals" and tokens[i + 1] == "{":
            locals_.update(hcl_attributes(tokens, closing, i + 2, closing[i + 1]))

    deny = []
    for i in range(2, len(tokens)):
        if tokens[i - 2:i + 1] == ["Sid", "=", '"DenyUnconditionalWrites"']:
            start = max(start for start, end in closing.items() if start < i < end and tokens[start] == "{")
            deny = hcl_attributes(tokens, closing, start + 1, closing[start]).get("Resource", [])
    return locals_, deny


def hcl_paths(tokens, locals_):
    for token in tokens:
        if token.startswith('"'):
            yield token[1:-1]
    for variable, kinds, template in HCL_FOR.findall(" ".join(token for token in tokens if token != "\n")):
        placeholder = "${" + variable + "}"
        if placeholder not in template:
            continue
        values = locals_.get(kinds.removeprefix("local."), []) if kinds.startswith("local.") else re.findall(STRING, kinds)
        for value in values:
            if re.fullmatch(rf'"{KIND}"', value):
                yield template[1:-1].replace(placeholder, value[1:-1])


def grant_paths(locals_):
    # Follow the grant sets' references so an unused prefix cannot satisfy the check.
    pending = ["multi_register_grants", "multi_control_grants"]
    visited = set()
    while pending:
        name = pending.pop()
        if name in visited:
            continue
        visited.add(name)
        tokens = locals_.get(name, [])
        yield from hcl_paths(tokens, locals_)
        pending.extend(token.removeprefix("local.") for token in tokens if token.startswith("local."))


def check(table, builders, policy, allowlist):
    allowed = read_allowlist(allowlist)
    declared = read_declarations(table, allowed)
    kinds = {kind for kind, _ in declared}

    problems = []
    for file, source in builders.items():
        missing = set(builder_kinds(source)) - kinds
        problems.extend(f"{file}: {kind}/ key builder has no registers.rs table row" for kind in sorted(missing))

    locals_, deny = hcl_policy(policy)
    granted_scopes = defaultdict(set)
    for path in grant_paths(locals_):
        match = GRANT.fullmatch(path)
        if match and match[2] in SCOPES:
            granted_scopes[match[1], match[3]].add(SCOPES[match[2]])
    denied = {match[1] for path in hcl_paths(deny, locals_) if (match := DENIED_RESOURCE.fullmatch(path))}

    for (kind, subprefix), (scope, _) in sorted(declared.items()):
        if (kind, subprefix) not in granted_scopes:
            problems.append(f"{kind}/<{scope}>/{subprefix} has no IAM grant")
    conditional = {kind for (kind, _), (_, requires_deny) in declared.items() if requires_deny}
    problems.extend(f"{kind}/ is missing from DenyUnconditionalWrites" for kind in sorted(conditional - denied))

    problems.extend(f"{kind}/ has an IAM grant but no registers.rs table row" for kind in sorted({
        kind for kind, _ in granted_scopes
    } - kinds - allowed))
    for (kind, subprefix), scopes in sorted(granted_scopes.items()):
        declaration = declared.get((kind, subprefix), declared.get((kind, "")))
        if kind in LAYOUT_PREFIXES and subprefix != LAYOUT_PREFIXES[kind]:
            problems.append(f"{kind}/ must grant only its versioned hash layout")
        if declaration is None:
            continue
        expected, _ = declaration
        for scope in sorted(scopes - {expected}):
            if f"{kind}/<{scope}>/{subprefix}" not in allowed:
                problems.append(f"{kind}/<{scope}>/{subprefix} has an IAM grant but is declared {expected}-scoped")
    return problems


def main():
    here = Path(__file__).resolve().parent
    root = here.parents[1]
    table = root / "rust/crates/store/src/directory/registers.rs"
    policy = root / "aws/terraform/rtdb-cluster/multi_registers.tf"
    try:
        problems = check(
            table.read_text(encoding="utf-8"),
            {path.relative_to(root): path.read_text(encoding="utf-8") for path in sorted(table.with_suffix("").rglob("*.rs"))},
            policy.read_text(encoding="utf-8"),
            (here / "allow.txt").read_text(encoding="utf-8"),
        )
    except (OSError, ValueError) as error:
        problems = [str(error)]
    for problem in problems:
        print(f"registers-iam: {problem}", file=sys.stderr)
    return int(bool(problems))


if __name__ == "__main__":
    sys.exit(main())
