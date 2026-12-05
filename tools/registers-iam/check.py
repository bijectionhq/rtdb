"""Check directory register prefixes against the cell's Terraform IAM policy."""

import re
import sys
from collections import defaultdict
from fnmatch import fnmatchcase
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
PROTECTED = {"route": "route/<cell>/v2/", "named": "named/<cell>/"}
NODE_PRINCIPALS = 'ArnEquals = { "aws:PrincipalArn" = local.multi_node_register_principals }'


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


def hcl_delimiters(tokens):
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
    return closing


def hcl_policy(source):
    tokens = [match[0] for match in HCL_TOKEN.finditer(source) if not match["comment"]]
    closing = hcl_delimiters(tokens)
    locals_ = {}
    for i, token in enumerate(tokens[:-1]):
        if token == "locals" and tokens[i + 1] == "{":
            locals_.update(hcl_attributes(tokens, closing, i + 2, closing[i + 1]))

    statements = {}
    for i in range(2, len(tokens)):
        if tokens[i - 2:i] == ["Sid", "="]:
            start = max(start for start, end in closing.items() if start < i < end and tokens[start] == "{")
            statements[tokens[i].strip('"')] = hcl_attributes(tokens, closing, start + 1, closing[start])
    node_grants = {}
    grants = locals_.get("multi_register_grants", [])
    for i in range(len(grants)):
        if grants[i:i + 6] == ["unit.role", "=", "=", '"node"', "?", "{"]:
            start = i + 5
            grant_delimiters = hcl_delimiters(grants)
            node_grants = hcl_attributes(grants, grant_delimiters, start + 1, grant_delimiters[start])
            break
    return locals_, statements, node_grants


def hcl_iam_statements(tokens):
    closing = hcl_delimiters(tokens)
    starts = set()
    for i, token in enumerate(tokens[:-1]):
        if token in {"Action", "NotAction"} and tokens[i + 1] == "=":
            starts.add(max(start for start, end in closing.items() if start < i < end and tokens[start] == "{"))
    for start in sorted(starts):
        yield hcl_attributes(tokens, closing, start + 1, closing[start])


def hcl_paths(tokens, locals_):
    expression = " ".join(token for token in tokens if token != "\n")
    for token in HCL_TOKEN.finditer(HCL_FOR.sub("", expression)):
        if token[0].startswith('"'):
            yield token[0][1:-1]
    for variable, kinds, template in HCL_FOR.findall(expression):
        placeholder = "${" + variable + "}"
        if placeholder not in template:
            continue
        values = locals_.get(kinds.removeprefix("local."), []) if kinds.startswith("local.") else re.findall(STRING, kinds)
        for value in values:
            if re.fullmatch(rf'"{KIND}"', value):
                yield template[1:-1].replace(placeholder, value[1:-1])


def grant_paths(tokens, locals_):
    pending = [tokens]
    visited = set()
    while pending:
        tokens = pending.pop()
        yield from hcl_paths(tokens, locals_)
        expression = HCL_FOR.sub("", " ".join(token for token in tokens if token != "\n"))
        for token in HCL_TOKEN.finditer(expression):
            name, is_local = token[0].removeprefix("local."), token[0].startswith("local.")
            if is_local and name not in visited:
                visited.add(name)
                pending.append(locals_.get(name, []))


def is_expression(tokens, expected):
    return [token for token in tokens if token != "\n"] == [match[0] for match in HCL_TOKEN.finditer(expected)]


def protected_grants(paths):
    for path in paths:
        first, slash, _ = path.partition("/")
        for kind in PROTECTED:
            if fnmatchcase(kind + "/", first + (slash or "*")):
                yield kind


def check_node_protection(locals_, statements, grants):
    problems = []
    if grants.keys() != {"read", "create", "swap", "delete"}:
        return ["node register grants must declare exactly read, create, swap and delete"]
    created = set(grant_paths(grants["create"], locals_))
    for kind, prefix in sorted(PROTECTED.items()):
        if not any(match and match[1] == kind and SCOPES.get(match[2]) == "cell"
                   and f"{kind}/<cell>/{match[3]}" == prefix for match in map(GRANT.fullmatch, created)):
            problems.append(f"node {prefix} requires a create-only grant")
    for operation in ("swap", "delete"):
        for kind in sorted(set(protected_grants(grant_paths(grants[operation], locals_)))):
            problems.append(f"node {operation} must never grant {PROTECTED[kind]}")

    shared = list(hcl_iam_statements(locals_.get("multi_register_policy", [])))
    write_sids = {'"RegistersCreateOnly"', '"RegistersCompareAndSet"', '"RegistersDelete"'}
    for statement in shared:
        if (statement.get("Sid", [""])[0] not in write_sids
            and not any(is_expression(statement.get("Action", []), action) for action in ('"s3:GetObject"', '"s3:ListBucket"'))):
            problems.append("node writes must use the designated conditional register grant sets")
    for sid, operation, action, condition in (
        ("RegistersCreateOnly", "create", '"s3:PutObject"', '{ StringEquals = { "s3:if-none-match" = "*" } }'),
        ("RegistersCompareAndSet", "swap", '"s3:PutObject"', '{ Null = { "s3:if-match" = "false" } }'),
        ("RegistersDelete", "delete", '"s3:DeleteObject"', ""),
    ):
        matches = [statement for statement in shared if statement.get("Sid") == [f'"{sid}"']]
        statement = matches[0] if len(matches) == 1 else {}
        resource = f'[for prefix in grants.{operation} : "${{local.multi_registers_arn}}/${{prefix}}*"]'
        if not all(is_expression(statement.get(key, []), value) for key, value in {
            "Effect": '"Allow"', "Action": action, "Resource": resource, "Condition": condition,
        }.items()):
            problems.append(f"{sid} must use its designated grant set and write condition")

    for name, expression in (
        ("multi_node_register_principals", '[for key in keys(local.multi_node_units) : aws_iam_role.multi[key].arn]'),
        ("multi_node_protected_registers", 'local.multi_services ? '
            '[for prefix in [local.multi_route_prefix, local.multi_named_prefix] : "${local.multi_registers_arn}/${prefix}*"] : []'),
        ("multi_route_prefix", 'local.multi_services ? "route/${local.multi_config.cell}/v2/" : null'),
        ("multi_named_prefix", 'local.multi_services ? "named/${local.multi_config.cell}/" : null'),
    ):
        if not is_expression(locals_.get(name, []), expression):
            problems.append(f"{name} must cover the node principals or their protected register prefixes")
    for sid, action, extra in (
        ("DenyNodeRegisterPutWithoutCreateCondition", '"s3:PutObject"', 'StringNotEquals = { "s3:if-none-match" = "*" }'),
        ("DenyNodeRegisterCompareAndSet", '"s3:PutObject"', 'Null = { "s3:if-match" = "false" }'),
        ("DenyNodeRegisterDelete", '["s3:DeleteObject", "s3:DeleteObjectVersion"]', ""),
    ):
        statement = statements.get(sid, {})
        if not all(is_expression(statement.get(key, []), value) for key, value in {
            "Effect": '"Deny"', "Principal": '"*"', "Action": action, "Resource": "local.multi_node_protected_registers",
            "Condition": f"{{ {NODE_PRINCIPALS} {extra} }}",
        }.items()):
            problems.append(f"{sid} must deny the operation on route/ and named/ for every node role")
    return problems


def check(table, builders, policy, allowlist):
    allowed = read_allowlist(allowlist)
    declared = read_declarations(table, allowed)
    kinds = {kind for kind, _ in declared}

    problems = []
    for file, source in builders.items():
        missing = set(builder_kinds(source)) - kinds
        problems.extend(f"{file}: {kind}/ key builder has no registers.rs table row" for kind in sorted(missing))

    locals_, statements, node_grants = hcl_policy(policy)
    problems.extend(check_node_protection(locals_, statements, node_grants))
    deny = statements.get("DenyUnconditionalWrites", {}).get("Resource", [])
    granted_scopes = defaultdict(set)
    for grants in ("multi_register_grants", "multi_control_grants"):
        for path in grant_paths(locals_.get(grants, []), locals_):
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
    table = root / "rust/crates/cell/src/registers.rs"
    builders = [
        table.with_suffix(""),
        root / "rust/crates/store/src/directory/registers",
    ]
    policy = root / "aws/terraform/rtdb-cluster/multi_registers.tf"
    try:
        problems = check(
            table.read_text(encoding="utf-8"),
            {path.relative_to(root): path.read_text(encoding="utf-8")
             for directory in builders for path in sorted(directory.rglob("*.rs"))},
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
