"""Check the surviving route-hijack invariant across Rust ControlFamily/RegisterFamily and Terraform IAM.

Restores the narrowed gate from dd4230e635^:tools/registers-iam/check.py:
  (a) ControlFamily::Route ("route") and ControlFamily::NameBinding ("name-binding") are structurally
      class `cell-create` (`ScopeKind::Cell`, `GrantClass::CellCreateOnly`) in `rtdb-cell::records`
      and emit `rtdb/cell/<scope>/cell-create/...` via `rtdb-store::register::RegisterFamily`.
  (b) `aws/terraform/rtdb-cluster/multi_registers.tf` grants nodes only create-only
      (`s3:if-none-match = "*"`) writes on `(node, cell, cell-create)` and enforces bucket-policy
      Denies on node CAS (`DenyNodeCellProtectedCompareAndSet`) and node delete
      (`DenyNodeCellProtectedDelete`) over the `cell-create` prefix.
"""

import re
import sys
from fnmatch import fnmatchcase
from pathlib import Path


STRING = r'"(?:\\.|[^"\\])*"'
RUST_STRIP = re.compile(
    rf'(?P<string>r(?P<hashes>\#*)"[\s\S]*?"(?P=hashes)|{STRING})'
    r'|//[^\n]*|/\*[\s\S]*?\*/'
)
HCL_TOKEN = re.compile(rf'(?P<comment>\#[^\n]*|//[^\n]*|/\*[\s\S]*?\*/)|{STRING}|[\w.-]+|\n|[^\s]')

PROTECTED_FAMILIES = {
    "Route": "route",
    "NameBinding": "name-binding",
}
CELL_CREATE_RESOURCE = '"${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-create/*"'
CELL_CREATE_PROBE = "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-create/rtdb-cell/route/00/probe"
NODE_PRINCIPALS_EXPR = "[for key in keys(local.multi_node_units) : aws_iam_role.multi[key].arn]"
READ_ONLY_ACTIONS = {'"s3:GetObject"', '"s3:ListBucket"', '"s3:HeadObject"'}


def strip_rust_comments(source):
    return RUST_STRIP.sub(lambda match: match["string"] if match["string"] is not None else " ", source)


def find_balanced(source, open_idx, open_ch, close_ch):
    depth = 0
    i = open_idx
    n = len(source)
    while i < n:
        ch = source[i]
        if ch == '"':
            i += 1
            while i < n:
                if source[i] == "\\":
                    i += 2
                elif source[i] == '"':
                    i += 1
                    break
                else:
                    i += 1
            continue
        if ch == open_ch:
            depth += 1
        elif ch == close_ch:
            depth -= 1
            if depth == 0:
                return i
        i += 1
    raise ValueError(f"unbalanced {open_ch}{close_ch} in Rust source")


def split_top_level(text, sep=","):
    parts = []
    depth = 0
    start = 0
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == '"':
            i += 1
            while i < n:
                if text[i] == "\\":
                    i += 2
                elif text[i] == '"':
                    i += 1
                    break
                else:
                    i += 1
            continue
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
        elif ch == sep and depth == 0:
            part = text[start:i].strip()
            if part:
                parts.append(part)
            start = i + 1
        i += 1
    tail = text[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def extract_block(source, pattern):
    match = re.search(pattern, source)
    if not match:
        return None
    open_idx = source.find("{", match.end() - 1)
    if open_idx == -1:
        return None
    close_idx = find_balanced(source, open_idx, "{", "}")
    return source[open_idx + 1:close_idx]


def check_register_family(register_source):
    problems = []
    code = strip_rust_comments(register_source)

    scope_impl = extract_block(code, r"\bimpl\s+ScopeKind\s*\{")
    if not scope_impl or not re.search(r"\b(?:Self|ScopeKind)::Cell\s*=>\s*\"cell\"", scope_impl):
        problems.append("ScopeKind::Cell must format as \"cell\" in rtdb-store::register")

    class_impl = extract_block(code, r"\bimpl\s+GrantClass\s*\{")
    if not class_impl or not re.search(r"\b(?:Self|GrantClass)::CellCreateOnly\s*=>\s*\"cell-create\"", class_impl):
        problems.append("GrantClass::CellCreateOnly must format as \"cell-create\" in rtdb-store::register")

    family_impl = extract_block(code, r"\bimpl\s+RegisterFamily\s*\{")
    if not family_impl:
        problems.append("could not find impl RegisterFamily in rtdb-store::register")
        return problems

    new_sig = re.search(r"\bfn\s+new\s*\(([^)]*)\)\s*->\s*Self\s*\{", family_impl)
    if not new_sig:
        problems.append("could not find RegisterFamily::new in rtdb-store::register")
    else:
        params = [re.sub(r"\s+", " ", part.strip()) for part in split_top_level(new_sig.group(1))]
        if len(params) < 2 or not params[0].endswith(": ScopeKind") or not params[1].endswith(": GrantClass"):
            problems.append("RegisterFamily::new must take (scope_kind: ScopeKind, grant_class: GrantClass, ...)")

    base_body = extract_block(family_impl, r"\bfn\s+base\s*\([^)]*\)[^{]*\{")
    expected_base = re.compile(
        r'format!\s*\(\s*"rtdb/\{\}/\{\}/\{\}/\{\}/\{\}"\s*,\s*'
        r'self\.scope_kind\.as_str\(\)\s*,\s*scope\s*,\s*'
        r'self\.grant_class\.as_str\(\)\s*,\s*self\.owner\.as_str\(\)\s*,\s*self\.family\s*,?\s*\)'
    )
    if not base_body or not expected_base.search(base_body):
        problems.append(
            "RegisterFamily::base must emit rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>"
        )
    return problems


def parse_create_only_cell_binding(impl_body):
    """Returns (scope_kind, grant_class) emitted by ControlFamily::create_only for Cell scope, or None."""
    sig = re.search(r"\bfn\s+create_only\s*\(([^)]*)\)\s*->\s*RegisterFamily\s*\{", impl_body)
    if not sig:
        return None, None
    open_idx = sig.end() - 1
    close_idx = find_balanced(impl_body, open_idx, "{", "}")
    body = impl_body[open_idx + 1:close_idx]
    params = split_top_level(sig.group(1))
    takes_scope = any("CreateOnlyScope" in param for param in params)

    new_call = re.search(r"\bRegisterFamily::new\s*\(", body)
    if not new_call:
        return takes_scope, None
    call_open = new_call.end() - 1
    call_close = find_balanced(body, call_open, "(", ")")
    args = [re.sub(r"\s+", "", arg) for arg in split_top_level(body[call_open + 1:call_close])]
    if len(args) < 2:
        return takes_scope, None

    scope_arg, class_arg = args[0], args[1]
    if takes_scope:
        cell_arm = re.search(
            r"\bCreateOnlyScope::Cell\s*=>\s*\(\s*([A-Za-z0-9_:]+)\s*,\s*([A-Za-z0-9_:]+)\s*\)",
            body,
        )
        binding = re.search(
            r"let\s*\(\s*(\w+)\s*,\s*(\w+)\s*\)\s*=\s*match\b",
            body,
        )
        if cell_arm and binding and (scope_arg, class_arg) == (binding.group(1), binding.group(2)):
            return True, (cell_arm.group(1), cell_arm.group(2))
        return True, (scope_arg, class_arg)
    return False, (scope_arg, class_arg)


def check_control_families(records_source):
    problems = []
    code = strip_rust_comments(records_source)

    impl_body = extract_block(code, r"\bimpl\s+ControlFamily\s*\{")
    if not impl_body:
        return ["could not find impl ControlFamily in rtdb-cell::records"]

    takes_scope, create_only_cell = parse_create_only_cell_binding(impl_body)
    if create_only_cell is None:
        problems.append("ControlFamily::create_only must construct a cell-create RegisterFamily")
    elif create_only_cell != ("ScopeKind::Cell", "GrantClass::CellCreateOnly"):
        problems.append(
            "ControlFamily::create_only for cell scope must produce "
            f"(ScopeKind::Cell, GrantClass::CellCreateOnly), got {create_only_cell}"
        )

    decl_body = extract_block(impl_body, r"\bfn\s+declaration\s*\(\s*self\s*\)\s*->\s*RegisterFamily\s*\{")
    if not decl_body:
        return problems + ["could not find ControlFamily::declaration in rtdb-cell::records"]
    match_body = extract_block(decl_body, r"\bmatch\s+self\s*\{")
    if not match_body:
        return problems + ["could not find match self in ControlFamily::declaration"]

    arms = {}
    for arm in split_top_level(match_body):
        pat, sep, expr = arm.partition("=>")
        if not sep:
            continue
        pat = pat.strip()
        expr = expr.strip()
        variant_match = re.fullmatch(r"(?:Self|ControlFamily)::([A-Za-z0-9_]+)", pat)
        if variant_match:
            arms[variant_match.group(1)] = expr

    for variant, expected_family in sorted(PROTECTED_FAMILIES.items()):
        expr = arms.get(variant)
        if expr is None:
            problems.append(f"ControlFamily::{variant} is missing from ControlFamily::declaration")
            continue

        create_call = re.fullmatch(r"(?:Self|ControlFamily)::create_only\s*\(([\s\S]*)\)", expr)
        if create_call:
            args = split_top_level(create_call.group(1))
            if takes_scope:
                if len(args) < 4:
                    problems.append(f"ControlFamily::{variant} create_only call has unexpected arity")
                    continue
                scope_arg = re.sub(r"\s+", "", args[0])
                family_arg = args[2].strip()
                if scope_arg != "CreateOnlyScope::Cell":
                    problems.append(
                        f"ControlFamily::{variant} must use CreateOnlyScope::Cell (cell-create), got {scope_arg}"
                    )
            else:
                if len(args) < 3:
                    problems.append(f"ControlFamily::{variant} create_only call has unexpected arity")
                    continue
                family_arg = args[1].strip()
            if family_arg != f'"{expected_family}"':
                problems.append(
                    f"ControlFamily::{variant} must declare family \"{expected_family}\", got {family_arg}"
                )
            continue

        new_call = re.fullmatch(r"RegisterFamily::new\s*\(([\s\S]*)\)", expr)
        if new_call:
            args = [re.sub(r"\s+", "", arg) for arg in split_top_level(new_call.group(1))]
            scope_arg = args[0] if len(args) > 0 else "<missing>"
            class_arg = args[1] if len(args) > 1 else "<missing>"
            if (scope_arg, class_arg) != ("ScopeKind::Cell", "GrantClass::CellCreateOnly"):
                problems.append(
                    f"ControlFamily::{variant} must have class cell-create "
                    f"(ScopeKind::Cell, GrantClass::CellCreateOnly), got ({scope_arg}, {class_arg})"
                )
            problems.append(
                f"ControlFamily::{variant} must derive its class structurally via ControlFamily::create_only(..)"
            )
            continue

        problems.append(
            f"ControlFamily::{variant} must declare class cell-create via ControlFamily::create_only(..)"
        )
    return problems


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


def hcl_attributes(tokens, closing, start, stop):
    attributes = {}
    while start < stop:
        if tokens[start] in ("\n", ","):
            start += 1
            continue
        if start + 1 >= stop or tokens[start + 1] != "=":
            raise ValueError(f"expected an HCL attribute at {tokens[start]!r}")
        name = tokens[start]
        start += 2
        end = start
        while end < stop and tokens[end] not in ("\n", ","):
            end = closing.get(end, end) + 1
        attributes[name] = tokens[start:end]
        start = end
    return attributes


def hcl_list_elements(tokens):
    clean = [token for token in tokens if token != "\n"]
    if not clean or clean[0] != "[" or clean[-1] != "]":
        return None
    closing = hcl_delimiters(clean)
    if closing.get(0) != len(clean) - 1:
        return None
    elements = []
    i = 1
    stop = len(clean) - 1
    while i < stop:
        if clean[i] == ",":
            i += 1
            continue
        start = i
        while i < stop and clean[i] != ",":
            i = closing.get(i, i) + 1
        elements.append(clean[start:i])
    return elements


def hcl_object_attributes(tokens):
    clean = [token for token in tokens if token != "\n"]
    if not clean or clean[0] != "{" or clean[-1] != "}":
        return None
    closing = hcl_delimiters(clean)
    if closing.get(0) != len(clean) - 1:
        return None
    # Re-parse with original newlines preserved so adjacent attributes without commas parse cleanly.
    orig_closing = hcl_delimiters(tokens)
    first = next((idx for idx, tok in enumerate(tokens) if tok == "{"), None)
    if first is None:
        return None
    return hcl_attributes(tokens, orig_closing, first + 1, orig_closing[first])


def strip_newlines(tokens):
    return [token for token in tokens if token != "\n"]


def tokenize_expr(expected):
    return [match[0] for match in HCL_TOKEN.finditer(expected) if not match["comment"] and match[0] != "\n"]


def is_expression(tokens, expected):
    return strip_newlines(tokens) == tokenize_expr(expected)


def string_list(tokens):
    clean = strip_newlines(tokens)
    if len(clean) == 1 and clean[0].startswith('"'):
        return [clean[0]]
    elements = hcl_list_elements(tokens)
    if elements is not None and all(len(el) == 1 and el[0].startswith('"') for el in elements):
        return [el[0] for el in elements]
    return None


def resolve_strings(tokens, locals_, visited=None):
    if visited is None:
        visited = set()
    strings = []
    for token in tokens:
        if token.startswith('"'):
            strings.append(token[1:-1])
        elif token.startswith("local."):
            name = token.removeprefix("local.")
            if name not in visited:
                visited.add(name)
                strings.extend(resolve_strings(locals_.get(name, []), locals_, visited))
    return strings


def action_allows_write_or_delete(action_token):
    if action_token in READ_ONLY_ACTIONS:
        return False
    raw = action_token.strip('"')
    if raw.startswith("s3:Get") or raw.startswith("s3:List") or raw.startswith("s3:Head"):
        return False
    return True


def resource_matches_cell_create(resource):
    return fnmatchcase(CELL_CREATE_PROBE, resource)


def extract_resource_block(tokens, closing, resource_type, resource_name):
    for i in range(len(tokens) - 3):
        if (
            tokens[i] == "resource"
            and tokens[i + 1] == f'"{resource_type}"'
            and tokens[i + 2] == f'"{resource_name}"'
            and tokens[i + 3] == "{"
        ):
            return tokens[i + 4:closing[i + 3]]
    return None


def extract_node_statements(statements_tokens):
    closing = hcl_delimiters(statements_tokens)
    for i in range(len(statements_tokens) - 5):
        if statements_tokens[i:i + 6] == ["unit.role", "=", "=", '"node"', "?", "["]:
            list_tokens = statements_tokens[i + 5:closing[i + 5] + 1]
            list_closing = hcl_delimiters(list_tokens)
            objects = []
            idx = 1
            stop = len(list_tokens) - 1
            while idx < stop:
                if list_tokens[idx] in ("\n", ","):
                    idx += 1
                    continue
                if list_tokens[idx] != "{":
                    raise ValueError(f"expected statement object in node statements, got {list_tokens[idx]!r}")
                end = list_closing[idx]
                objects.append(hcl_attributes(list_tokens, list_closing, idx + 1, end))
                idx = end + 1
            return objects
    return None


def extract_bucket_policy_statements(policy_block_tokens):
    closing = hcl_delimiters(policy_block_tokens)
    for i in range(len(policy_block_tokens) - 2):
        if policy_block_tokens[i:i + 3] == ["Statement", "=", "["]:
            list_tokens = policy_block_tokens[i + 2:closing[i + 2] + 1]
            list_closing = hcl_delimiters(list_tokens)
            statements = {}
            idx = 1
            stop = len(list_tokens) - 1
            while idx < stop:
                if list_tokens[idx] in ("\n", ","):
                    idx += 1
                    continue
                if list_tokens[idx] != "{":
                    raise ValueError(f"expected bucket policy statement object, got {list_tokens[idx]!r}")
                end = list_closing[idx]
                attrs = hcl_attributes(list_tokens, list_closing, idx + 1, end)
                sid = strip_newlines(attrs.get("Sid", []))
                if len(sid) == 1 and sid[0].startswith('"'):
                    statements[sid[0].strip('"')] = attrs
                idx = end + 1
            return statements
    return None


def check_condition_map(condition_tokens, expected_operators):
    """Checks an HCL Condition = { Op = { key = expr, ... } } block, order-insensitive."""
    outer = hcl_object_attributes(condition_tokens)
    if outer is None or set(outer.keys()) != set(expected_operators.keys()):
        return False
    for operator, expected_inner in expected_operators.items():
        inner = hcl_object_attributes(outer[operator])
        if inner is None or set(inner.keys()) != set(expected_inner.keys()):
            return False
        for key, expected_expr in expected_inner.items():
            if not is_expression(inner[key], expected_expr):
                return False
    return True


def check_terraform_policy(policy_source):
    problems = []
    tokens = [match[0] for match in HCL_TOKEN.finditer(policy_source) if not match["comment"]]
    closing = hcl_delimiters(tokens)

    locals_ = {}
    for i, token in enumerate(tokens[:-1]):
        if token == "locals" and tokens[i + 1] == "{":
            locals_.update(hcl_attributes(tokens, closing, i + 2, closing[i + 1]))

    if not is_expression(locals_.get("multi_cell", []), 'local.multi_services ? local.multi_config.cell : ""'):
        problems.append('multi_cell must resolve to local.multi_services ? local.multi_config.cell : ""')

    if not is_expression(locals_.get("multi_node_register_principals", []), NODE_PRINCIPALS_EXPR):
        problems.append("multi_node_register_principals must cover every node IAM role ARN")

    protected_tokens = locals_.get("multi_node_protected_classes", [])
    protected_clean = strip_newlines(protected_tokens)
    protected_ok = False
    if (
        len(protected_clean) >= 7
        and protected_clean[:3] == ["local.multi_services", "?", "["]
        and protected_clean[-3:] == [":", "[", "]"]
    ):
        list_end = hcl_delimiters(protected_clean)[2]
        if list_end == len(protected_clean) - 4:
            elems = hcl_list_elements(protected_clean[2:list_end + 1])
            if elems is not None and any(el == [CELL_CREATE_RESOURCE] for el in elems):
                protected_ok = True
    if not protected_ok:
        problems.append("multi_node_protected_classes must include the cell-create prefix")

    role_policy = extract_resource_block(tokens, closing, "aws_iam_role_policy", "multi_registers")
    if not role_policy or "local.multi_register_statements" not in role_policy:
        problems.append("aws_iam_role_policy.multi_registers must attach local.multi_register_statements")

    node_statements = extract_node_statements(locals_.get("multi_register_statements", []))
    if node_statements is None:
        problems.append("could not find node role statements in multi_register_statements")
    else:
        create_writes = [
            stmt for stmt in node_statements
            if strip_newlines(stmt.get("Sid", [])) == ['"NodeCellCreateWrite"']
        ]
        if len(create_writes) != 1:
            problems.append("node role must declare exactly one NodeCellCreateWrite statement")
        else:
            stmt = create_writes[0]
            actions = string_list(stmt.get("Action", []))
            resources = string_list(stmt.get("Resource", []))
            if (
                not is_expression(stmt.get("Effect", []), '"Allow"')
                or actions != ['"s3:PutObject"']
                or resources != [CELL_CREATE_RESOURCE]
                or not check_condition_map(
                    stmt.get("Condition", []),
                    {"StringEquals": {'"s3:if-none-match"': '"*"'}},
                )
            ):
                problems.append(
                    'NodeCellCreateWrite must allow only s3:PutObject on cell-create/* '
                    'with Condition StringEquals s3:if-none-match = "*"'
                )

        for stmt in node_statements:
            sid = strip_newlines(stmt.get("Sid", []))
            if sid == ['"NodeCellCreateWrite"']:
                continue
            if is_expression(stmt.get("Effect", []), '"Deny"'):
                continue
            actions = string_list(stmt.get("Action", [])) or strip_newlines(stmt.get("Action", []))
            if not any(action_allows_write_or_delete(action) for action in actions):
                continue
            for resource in resolve_strings(stmt.get("Resource", []), locals_):
                if resource_matches_cell_create(resource):
                    sid_name = sid[0].strip('"') if sid else "<unnamed>"
                    problems.append(
                        f"node statement {sid_name} must not grant write or delete over cell-create/*"
                    )
                    break

    bucket_policy_block = extract_resource_block(tokens, closing, "aws_s3_bucket_policy", "multi_registers")
    bucket_statements = (
        extract_bucket_policy_statements(bucket_policy_block) if bucket_policy_block is not None else None
    )
    if bucket_statements is None:
        problems.append("could not find aws_s3_bucket_policy.multi_registers Statement list")
        return problems

    uncond = bucket_statements.get("DenyUnconditionalWrites", {})
    uncond_resources = resolve_strings(uncond.get("Resource", []), locals_)
    if (
        not is_expression(uncond.get("Effect", []), '"Deny"')
        or not is_expression(uncond.get("Principal", []), '"*"')
        or string_list(uncond.get("Action", [])) != ['"s3:PutObject"']
        or not any(resource_matches_cell_create(res) for res in uncond_resources)
        or not check_condition_map(
            uncond.get("Condition", []),
            {"Null": {'"s3:if-none-match"': '"true"', '"s3:if-match"': '"true"'}},
        )
    ):
        problems.append("DenyUnconditionalWrites must deny unconditional s3:PutObject over rtdb/*")

    def resource_covers_cell_create(resource_tokens):
        if is_expression(resource_tokens, "local.multi_node_protected_classes"):
            return protected_ok
        resources = string_list(resource_tokens)
        return resources is not None and CELL_CREATE_RESOURCE in resources

    cas_deny = bucket_statements.get("DenyNodeCellProtectedCompareAndSet", {})
    if (
        not is_expression(cas_deny.get("Effect", []), '"Deny"')
        or not is_expression(cas_deny.get("Principal", []), '"*"')
        or string_list(cas_deny.get("Action", [])) != ['"s3:PutObject"']
        or not resource_covers_cell_create(cas_deny.get("Resource", []))
        or not check_condition_map(
            cas_deny.get("Condition", []),
            {
                "ArnEquals": {'"aws:PrincipalArn"': "local.multi_node_register_principals"},
                "Null": {'"s3:if-match"': '"false"'},
            },
        )
    ):
        problems.append(
            "DenyNodeCellProtectedCompareAndSet must deny node s3:PutObject CAS over cell-create/*"
        )

    del_deny = bucket_statements.get("DenyNodeCellProtectedDelete", {})
    del_actions = string_list(del_deny.get("Action", []))
    if (
        not is_expression(del_deny.get("Effect", []), '"Deny"')
        or not is_expression(del_deny.get("Principal", []), '"*"')
        or del_actions is None
        or set(del_actions) != {'"s3:DeleteObject"', '"s3:DeleteObjectVersion"'}
        or not resource_covers_cell_create(del_deny.get("Resource", []))
        or not check_condition_map(
            del_deny.get("Condition", []),
            {"ArnEquals": {'"aws:PrincipalArn"': "local.multi_node_register_principals"}},
        )
    ):
        problems.append(
            "DenyNodeCellProtectedDelete must deny node DeleteObject/DeleteObjectVersion over cell-create/*"
        )

    return problems


def check(records_source, register_source, policy_source):
    problems = []
    problems.extend(check_register_family(register_source))
    problems.extend(check_control_families(records_source))
    problems.extend(check_terraform_policy(policy_source))
    return problems


def repo_sources(root):
    records = (root / "rust/crates/cell/src/records.rs").read_text(encoding="utf-8")
    register = (root / "rust/crates/store/src/register.rs").read_text(encoding="utf-8")
    policy = (root / "aws/terraform/rtdb-cluster/multi_registers.tf").read_text(encoding="utf-8")
    return records, register, policy


def _remove_statement_block(policy_source, sid):
    sid_match = re.search(rf'Sid\s*=\s*"{re.escape(sid)}"', policy_source)
    if not sid_match:
        raise ValueError(f"selftest could not locate statement {sid}")
    open_idx = policy_source.rfind("{", 0, sid_match.start())
    close_idx = find_balanced(policy_source, open_idx, "{", "}")
    end = close_idx + 1
    if end < len(policy_source) and policy_source[end] == ",":
        end += 1
    return policy_source[:open_idx] + policy_source[end:]


def selftest(records_source, register_source, policy_source):
    """Verify the real inputs pass and three canonical route-hijack mutants are all killed."""
    baseline = check(records_source, register_source, policy_source)
    if baseline:
        raise AssertionError(f"selftest baseline failed: {baseline}")

    # Mutant 1: route re-classed mutable.
    mutated_records, count = re.subn(
        r"Self::Route\s*=>\s*[^\n]+,",
        'Self::Route => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellMutable, WriteDiscipline::CasThenDelete, OWNER, "route", 1),',
        records_source,
        count=1,
    )
    if count != 1:
        raise AssertionError("selftest failed to inject route-mutable mutant")
    if not check(mutated_records, register_source, policy_source):
        raise AssertionError("mutant survived: route re-classed mutable")

    # Mutant 2: a bucket-policy Deny removed (check both CAS and Delete Denies).
    for sid in ("DenyNodeCellProtectedCompareAndSet", "DenyNodeCellProtectedDelete"):
        mutated_policy = _remove_statement_block(policy_source, sid)
        if not check(records_source, register_source, mutated_policy):
            raise AssertionError(f"mutant survived: {sid} removed")

    # Mutant 3: the create condition dropped from NodeCellCreateWrite.
    node_write_match = re.search(r'Sid\s*=\s*"NodeCellCreateWrite"[\s\S]*?\}', policy_source)
    if not node_write_match:
        raise AssertionError("selftest could not locate NodeCellCreateWrite")
    open_idx = policy_source.rfind("{", 0, node_write_match.start())
    close_idx = find_balanced(policy_source, open_idx, "{", "}")
    block = policy_source[open_idx:close_idx + 1]
    mutated_block, count = re.subn(
        r'\n\s*Condition\s*=\s*\{\s*StringEquals\s*=\s*\{\s*"s3:if-none-match"\s*=\s*"\*"\s*\}\s*\}',
        "",
        block,
        count=1,
    )
    if count != 1:
        raise AssertionError("selftest failed to inject dropped create-condition mutant")
    mutated_policy = policy_source[:open_idx] + mutated_block + policy_source[close_idx + 1:]
    if not check(records_source, register_source, mutated_policy):
        raise AssertionError("mutant survived: NodeCellCreateWrite create condition dropped")


def main(argv=None):
    args = sys.argv[1:] if argv is None else argv
    here = Path(__file__).resolve().parent
    root = here.parents[1]
    try:
        records, register, policy = repo_sources(root)
        if args == ["--selftest"]:
            selftest(records, register, policy)
            print("registers-iam: selftest passed (3 mutants killed)")
            return 0
        if args:
            print(f"registers-iam: unexpected arguments: {args}", file=sys.stderr)
            return 2
        problems = check(records, register, policy)
    except (OSError, ValueError, AssertionError) as error:
        problems = [str(error)]
    for problem in problems:
        print(f"registers-iam: {problem}", file=sys.stderr)
    return int(bool(problems))


if __name__ == "__main__":
    sys.exit(main())
