"""Check the thin-shell rules in verification/rtdb/shells/<shell>.json.

Each rule file has a checks array and may require other named shells.
Each check lists path globs and regular expressions or a structural law.
Every glob must match a file.
A required expression must match at least one file in the check.
The mutation selftests that hold each law to its bound source live in the `shell_tests` package and run under --selftest.
`shell_audit.py --check` asks `broken`: each rule against the source, and whether each planted error still has its text.
"""

import argparse
import ast
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tomllib

from gate import ERRORS, HERE, ROOT
from terraform_outputs import terraform_output_failures

sys.path.insert(0, str(ROOT / "tools/crate-graph"))
import cg
from persisted import PROTO_TOKEN

sys.path.insert(0, str(ROOT / "rust/release"))
from build import locked_logkeeper_revision

RULES = HERE / "shells"
LOGKEEPER_ROLL = HERE / "dependencies" / "logkeeper-seat-roll.json"
LOGKEEPER_FRAME_COMMITMENT = HERE / "dependencies" / "logkeeper-frame-commitment.json"
LOGKEEPER_RESTORABLE_FLOOR = HERE / "dependencies" / "logkeeper-restorable-floor.json"
LOGKEEPER_SPLIT_DIGESTS = HERE / "dependencies" / "logkeeper-split-digests.json"
LOGKEEPER_SEGMENT_CONTINUITY = HERE / "dependencies" / "logkeeper-segment-continuity.json"
LOGKEEPER_UNBORN_RETIREMENT = HERE / "dependencies" / "logkeeper-unborn-retirement.json"
LOGKEEPER_CHECKPOINT_MADE = HERE / "dependencies" / "logkeeper-checkpoint-made.json"
LOGKEEPER_LOG_CALLS = HERE / "dependencies" / "logkeeper-log-calls.json"


class MissingShellPaths(ValueError):
    """A shell law has no source to check."""


class SourceTree:
    """A read-only snapshot of the files under one root, shared by every shell check that reads it.

    Each distinct path pattern is globbed once and each file is read once.
    Anything that writes under the root after a read takes a fresh snapshot.
    """

    def __init__(self, root):
        self.root = root
        self._resolved = root.resolve()
        self._matches = {}
        self._sources = {}

    def _matching(self, pattern):
        if (matched := self._matches.get(pattern)) is None:
            path = Path(pattern)
            if path.is_absolute() or ".." in path.parts:
                raise ValueError(f"shell path must stay in the repository: {pattern}")
            skip = {".lake", "target"} - set(path.parts)
            matched = self._matches[pattern] = frozenset(
                candidate for candidate in self.root.glob(pattern)
                if candidate.is_file()
                and not (skip & set(candidate.relative_to(self.root).parts))
                and candidate.resolve().is_relative_to(self._resolved)
            )
        return matched

    def paths(self, patterns, exclude=()):
        files = set()
        for pattern in patterns:
            matched = self._matching(pattern)
            if not matched:
                raise MissingShellPaths(f"shell path matched no files: {pattern}")
            files.update(matched)
        for pattern in exclude:
            files.difference_update(self._matching(pattern))
        if not files:
            raise MissingShellPaths(f"shell paths matched no files after exclusions: {patterns}")
        return sorted(files)

    def read(self, path):
        if (source := self._sources.get(path)) is None:
            source = self._sources[path] = path.read_text()
        return source


REPOSITORY = SourceTree(ROOT)


def cargo_aws_https_failures(root, sources, shell, laws):
    manifests = {path: tomllib.loads(source) for path, source in sources.items()}
    workspaces = {path.parent.resolve(): manifest["workspace"].get("dependencies", {})
                  for path, manifest in manifests.items() if "workspace" in manifest}
    connector_features = {
        "default", "default-https-client", "client-hyper", "tls-rustls", "legacy-client", "rustls",
        "default-client", "legacy-https-client", "legacy-rustls-ring", "rustls-aws-lc",
        "rustls-aws-lc-fips", "rustls-ring", "s2n-tls", "__rustls", "wire-mock",
    }

    def fields(dependency):
        return dependency if isinstance(dependency, dict) else {}

    for path, manifest in manifests.items():
        if workspace_path := manifest.get("package", {}).get("workspace"):
            workspace = workspaces.get((path.parent / workspace_path).resolve(), {})
        else:
            workspace = next((workspaces[parent] for parent in path.resolve().parents if parent in workspaces), {})
        tables = [manifest, *manifest.get("target", {}).values()]
        dependencies = [table.get(key, {}) for table in tables
                        for key in ("dependencies", "dev-dependencies", "build-dependencies")]
        dependencies.append(manifest.get("workspace", {}).get("dependencies", {}))
        aliases = {}
        for table in dependencies:
            for name, dependency in table.items():
                local = fields(dependency)
                inherited = fields(workspace.get(name)) if local.get("workspace") else {}
                package = local.get("package", inherited.get("package", name))
                sdk_defaults = package.startswith("aws-sdk-") or package == "aws-config"
                if sdk_defaults or package in {"aws-smithy-runtime", "aws-smithy-http-client"}:
                    law, forbidden = laws["sdk"], connector_features
                elif package == "logkeeper-net":
                    law, forbidden = laws["logkeeper"], {"default-https"}
                else:
                    continue
                aliases.setdefault(name, {})[law] = forbidden
                defaults = local.get("default-features", inherited.get("default-features", True))
                features = forbidden.intersection(local.get("features", []))
                if features or (sdk_defaults and defaults):
                    yield f"{path.relative_to(root)}: {shell}: forbidden {law} ({name})"
        for entries in manifest.get("features", {}).values():
            for entry in entries:
                alias, _, feature = entry.partition("/")
                for law, forbidden in aliases.get(alias.removesuffix("?"), {}).items():
                    if feature in forbidden:
                        yield f"{path.relative_to(root)}: {shell}: forbidden {law} ({entry})"


def frame_stream_matches(root, sources):
    """Check that the aligned replay admits Home with no ordinal and refuses extension frames."""
    for path, source in sources.items():
        code = cg.blank(source)
        if path.name == "replay.rs":
            guard = (
                r"if entry\.coordinates\.stream != FrameStream::Home \|\| entry\.coordinates\.ordinal != 0 \{"
                r"\s*return Err\(rtdb_history::frame_header::extension_unsupported\(\)\);\s*\}"
            )
        else:
            guard = r"if header\.requires_extension\(\) \{\s*return Err\(Anomaly::from_code\(crate::errors::FRAME_EXTENSION_UNSUPPORTED,"
        if not re.search(guard, code):
            yield f"{path.relative_to(root)}: base replay must refuse extension frames before opening them"


def proto_source_digest(source):
    tokens = PROTO_TOKEN.findall(re.sub(r"//[^\n]*|/\*.*?\*/", " ", source, flags=re.S))
    return hashlib.sha256(" ".join(tokens).encode()).hexdigest()


RUST_ITEM = r"(?:\b(?:struct|enum|fn)|\bmacro_rules!)\s+{}\b"
TOKEN = re.compile(r"\w+|[^\w\s]")
RUST_PRELUDE = {"Bytes", "BTreeMap", "BTreeSet", "Option", "String", "Vec"}


def rust_item(source, name):
    """The tokens of one item: the serde traits that it derives, its serde attributes, and its body with those of its members."""
    code = re.sub(r"//[^\n]*|/\*.*?\*/", " ", source, flags=re.S)
    found = list(re.finditer(RUST_ITEM.format(re.escape(name)), code))
    if len(found) != 1:
        raise ValueError(f"{len(found)} items are named {name}")
    start = found[0].start()
    opening = re.compile(r"[{;]").search(code, start)
    end = opening.start() if opening[0] == ";" else cg.match_close(code, opening.start())
    head = code[max(code.rfind("}", 0, start), code.rfind(";", 0, start)) + 1:start]
    traits = {trait for part in calls(TOKEN.findall(head), "derive") for trait in part} & {"Serialize", "Deserialize"}
    return [*sorted(traits), *(token for part in calls(TOKEN.findall(head), "serde") for token in part), *TOKEN.findall(code[start:end + 1])]


def calls(tokens, name):
    """Each `name(..)` of an attribute, however the attribute wraps it."""
    return [tokens[at:closing(tokens, at + 1)] for at, token in enumerate(tokens) if token == name and tokens[at + 1:at + 2] == ["("]]


def stored_shape(tokens):
    """What of an item decides its bytes: the traits that serde derives, its serde attributes, and its members in order.

    Visibility, other attributes and a comma before a closing bracket decide none. A function counts with its whole body.
    """
    kept, at = [], 0
    while at < len(tokens):
        if tokens[at] == "#" and tokens[at + 1:at + 2] == ["["]:
            end = closing(tokens, at + 1)
            kept.extend(token for part in calls(tokens[at:end], "serde") for token in part)
            at = end
        elif tokens[at] == "pub":
            at += 1
            if tokens[at:at + 2] in (["(", "crate"], ["(", "super"], ["(", "in"]):
                at = closing(tokens, at)
        elif tokens[at] == "," and tokens[at + 1:at + 2] in (["}"], [")"]):
            at += 1
        else:
            kept.append(tokens[at])
            at += 1
    return " ".join(kept)


def closing(tokens, at):
    """The index after the bracket that closes the one at `at`."""
    depth = 0
    for index in range(at, len(tokens)):
        depth += tokens[index] in "([{"
        depth -= tokens[index] in ")]}"
        if not depth:
            return index + 1
    raise ValueError("a bracket is not closed")


def positional_form_failures(root, sources, shell, form):
    """A form without field names is read back only by the shape that wrote it.

    `items` states that shape: by file, what each type stores, in order. A type may move to another file, and its order and
    its methods may change. If a stored member changes, the form needs a new name, so that older bytes are refused by name.
    `opaque` lists the types that carry their own names or whose shape is fixed elsewhere. A type that is in neither fails, so
    a new member cannot escape.
    """
    texts = {path.relative_to(root).as_posix(): source for path, source in sources.items()}
    name = form["name"]
    if f'b"{name}\\0' not in texts[form["writer"]]:
        yield f"{shell}: {form['writer']} does not write {name}: state the shape of its new form"
        return
    known = {item.split()[-1] for items in form["items"].values() for item in items} | set(form["opaque"]) | RUST_PRELUDE
    for path, items in sorted(form["items"].items()):
        for item, stated in items.items():
            tokens = rust_item(texts[path], item)
            shape = stored_shape(tokens)
            if shape != stated:
                yield (f"{shell}: {item} is stored as `{shape}`, and {name} was written with `{stated}`: "
                       "give the form a new name and state the new shape")
            kind = tokens[tokens.index(item) - 1]
            if path == form["writer"] or kind not in ("struct", "enum"):
                continue
            body = re.sub(r"#\s*\[.*?\]", " ", " ".join(tokens))
            variants = set(re.findall(r"[{,]\s*([A-Z]\w*)\s*(?=[,({}])", body)) if kind == "enum" else set()
            for used in sorted(set(re.findall(r"\b[A-Z]\w*[a-z]\w*\b|\b[FI]\d+\b", body)) - known - variants - {"Serialize", "Deserialize"}):
                yield f"{shell}: {name}: {item} holds {used}, which the form does not list"


def check_shell(tree, manifest, *, chain=(), missing_only=False):
    if manifest.stem in chain:
        raise ValueError(f"shell dependency cycle: {' -> '.join((*chain, manifest.stem))}")
    rule = json.loads(manifest.read_text())
    checks = rule["checks"]
    if not checks:
        raise ValueError(f"{manifest.name}: no shell checks")
    root = tree.root
    failures = []
    for name in rule.get("requires", []):
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", name):
            raise ValueError(f"{manifest.stem}: invalid required shell {name!r}")
        dependency = manifest.with_name(f"{name}.json")
        if not dependency.is_file():
            raise ValueError(f"{manifest.stem}: missing required shell {name}")
        failures.extend(check_shell(tree, dependency, chain=(*chain, manifest.stem), missing_only=missing_only))
    for check in checks:
        allowed = {"paths", "exclude", "require", "forbid", "cargo_aws_https", "terraform_outputs", "frame_stream_matches",
                   "frozen_proto", "open_admissions", "positional_form", "note"}
        if not check.get("paths") or check.keys() - allowed:
            raise ValueError(f"{manifest.name}: invalid shell check {check}")
        if not any(check.get(key) for key in ("require", "forbid", "cargo_aws_https", "terraform_outputs", "frame_stream_matches",
                                             "frozen_proto", "open_admissions", "positional_form")):
            raise ValueError(f"{manifest.name}: shell check has no expressions")
        if missing_only and not check.get("require"):
            continue
        try:
            paths = tree.paths(check["paths"], check.get("exclude", ()))
        except MissingShellPaths as error:
            if not missing_only:
                raise
            for name in check["require"]:
                failures.append(f"{manifest.stem}: missing {name} ({error})")
            continue
        sources = {path: tree.read(path) for path in paths}
        if not missing_only:
            if frozen := check.get("frozen_proto"):
                for path, source in sources.items():
                    if frozen.get(path.relative_to(root).as_posix()) != proto_source_digest(source):
                        failures.append(f"{manifest.stem}: PO-1 descriptor source changed: {path.relative_to(root)}")
            if admissions := check.get("open_admissions"):
                for path, source in sources.items():
                    code = cg.blank(source)
                    inventory = re.search(r"\bfn base_inventory\([^)]*\)[^{]+\{", code)
                    body = code[inventory.end():cg.match_close(code, inventory.end() - 1)] if inventory else ""
                    types = sorted(re.findall(r"\binventory\.add::<([^>]+)>\(", body))
                    if types != admissions:
                        failures.append(f"{manifest.stem}: PO-1 open admission set changed: {path.relative_to(root)}")
            if law := check.get("cargo_aws_https"):
                failures.extend(cargo_aws_https_failures(root, sources, manifest.stem, law))
            if form := check.get("positional_form"):
                failures.extend(positional_form_failures(root, sources, manifest.stem, form))
            if check.get("frame_stream_matches"):
                failures.extend(frame_stream_matches(root, sources))
            if check.get("terraform_outputs"):
                failures.extend(terraform_output_failures(root, sources, manifest.stem))
        if not missing_only or rule.get("enforce_forbids"):
            for name, expression in check.get("forbid", {}).items():
                regex = re.compile(expression, re.MULTILINE)
                for path, source in sources.items():
                    for match in regex.finditer(source):
                        line = source.count("\n", 0, match.start()) + 1
                        failures.append(f"{path.relative_to(root)}:{line}: {manifest.stem}: forbidden {name}")
        for name, expression in check.get("require", {}).items():
            regex = re.compile(expression, re.MULTILINE)
            if not any(regex.search(source) for source in sources.values()):
                failures.append(f"{manifest.stem}: missing {name} in {', '.join(check['paths'])}")
    return failures


def planted_errors(path):
    """The planted errors that a selftest writes in plain text: (line, kind, shell, law, original, occurrences).

    A call takes its values from its own arguments and from the loops around it over a literal table. One that computes
    them, or that reads another repository, is left to the selftest itself. The second result counts the calls left.
    """
    found, left = [], 0

    def bind(target, value, names):
        if isinstance(target, ast.Name):
            return {**names, target.id: value}
        if isinstance(target, (ast.Tuple, ast.List)) and isinstance(value, (ast.Tuple, ast.List)) \
                and len(target.elts) == len(value.elts):
            for part, item in zip(target.elts, value.elts):
                names = bind(part, item, names)
        return names

    def text(node, names, depth=0):
        """The value of an expression, or None where only a run of the test gives it."""
        if depth > 8:
            return None
        if isinstance(node, ast.Name):
            return text(names[node.id], names, depth + 1) if node.id in names else None
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            sides = text(node.left, names, depth + 1), text(node.right, names, depth + 1)
            return "".join(sides) if all(isinstance(side, str) for side in sides) else None
        try:
            return ast.literal_eval(node)
        except ValueError:
            return None

    def read(call, names):
        nonlocal left
        if not isinstance(call.func, ast.Attribute) \
                or call.func.attr not in ("check_rejected_replacements", "check_forbidden_replacements"):
            return
        options = {word.arg: word.value for word in call.keywords}
        values = [text(argument, names) for argument in call.args[:3]]
        times = text(options["occurrences"], names) if "occurrences" in options else 1
        if len(values) == 3 and all(isinstance(value, str) for value in values) and isinstance(times, int) \
                and not options.keys() & {"source", "manifest"}:
            found.append((call.lineno, "require" if "rejected" in call.func.attr else "forbid", *values, times))
        else:
            left += 1

    def run(statements, names):
        """Read the statements in their order, since a name may get a new value between two calls."""
        for statement in statements:
            if isinstance(statement, ast.For):
                table = statement.iter
                while isinstance(table, ast.Name) and table.id in names:
                    table = names[table.id]
                if isinstance(table, (ast.Tuple, ast.List)):
                    for row in table.elts:
                        run(statement.body, bind(statement.target, row, dict(names)))
                    continue
            nested = [node for node in ast.iter_child_nodes(statement) if isinstance(node, ast.stmt)]
            for part in ast.iter_child_nodes(statement):
                if not isinstance(part, ast.stmt):
                    for node in ast.walk(part):
                        if isinstance(node, ast.Call):
                            read(node, names)
            if isinstance(statement, (ast.FunctionDef, ast.ClassDef)):
                run(nested, dict(names))
            elif nested:
                run(nested, names)
            if isinstance(statement, ast.Assign) and len(statement.targets) == 1:
                names = bind(statement.targets[0], frozen(statement.value, names), names)

    def frozen(value, names):
        """What a name holds now, as text where it is text: a later value of another name must not change it."""
        held = text(value, names)
        return value if held is None or not isinstance(held, str) else ast.Constant(held)

    run(ast.parse(path.read_text(encoding="utf-8")).body, {})
    return found, left


def stale_planted_errors(tree, manifests, folder):
    """Planted errors whose rule or whose original text is gone. Such a control tests nothing."""
    stale, left = [], 0
    rules = {name: json.loads(path.read_text(encoding="utf-8"))["checks"] for name, path in manifests.items()}
    for path in sorted(folder.glob("*.py")):
        if path.name in ("__init__.py", "base.py"):
            continue
        planted, computed = planted_errors(path)
        left += computed
        for line, kind, shell, law, original, times in planted:
            place = f"{path.relative_to(folder.parent).as_posix()}:{line}: {shell}"
            check = next((check for check in rules.get(shell, ()) if law in check.get(kind, {})), None)
            if check is None:
                stale.append(f"{place}: no rule {law!r}")
                continue
            try:
                paths = tree.paths(check["paths"], check.get("exclude", ()))
            except MissingShellPaths as error:
                stale.append(f"{place}: {law}: {error}")
                continue
            counts = [count for count in (tree.read(source).count(original) for source in paths) if count]
            if counts != [times]:
                stale.append(f"{place}: {law}: the text of the planted error stands {sum(counts)} times in "
                             f"{len(counts)} files, and {times} in one is right: {original!r}")
    return stale, left


def broken(tree=REPOSITORY, rules=RULES, folder=HERE / "shell_tests"):
    """What `shell_audit.py --check` refuses: a rule that the code no longer meets, and a planted error that no longer fits."""
    manifests = {path.stem: path for path in sorted(rules.glob("*.json"))}
    failures = []
    for name, manifest in manifests.items():
        try:
            failures.extend(check_shell(tree, manifest))
        except (*ERRORS, KeyError, TypeError, re.error) as error:
            failures.append(f"{name}: {error}")
    stale, left = stale_planted_errors(tree, manifests, folder)
    # A rule that others require is checked with each of them.
    return [*dict.fromkeys([*failures, *stale])], left


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shells", nargs="*", help="check the named shells (default: all registered shells)")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--selftest", action="store_true")
    mode.add_argument("--missing-only", action="store_true", help="report required laws that are absent")
    parser.add_argument("--logkeeper-root", type=Path, help="check dependency rules against the pinned Logkeeper source")
    args = parser.parse_args()
    if args.missing_only and args.logkeeper_root is not None:
        parser.error("--missing-only checks the RTDB working tree")
    if args.logkeeper_root is not None:
        try:
            revision = locked_logkeeper_revision(ROOT / "Cargo.lock")
            git_environment = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
            root, checkout = subprocess.check_output(
                ["git", "rev-parse", "--show-toplevel", "HEAD"],
                cwd=args.logkeeper_root, env=git_environment, text=True,
            ).splitlines()
            dirty = subprocess.check_output(
                ["git", "status", "--porcelain", "--untracked-files=all", "--ignore-submodules=none"],
                cwd=args.logkeeper_root, env=git_environment, text=True,
            )
            index = subprocess.check_output(
                ["git", "ls-files", "-v", "-z"], cwd=args.logkeeper_root, env=git_environment,
            )
            hidden = any(entry[:1].islower() or entry[:1] == b"S" for entry in index.split(b"\0"))
            if Path(root).resolve() != args.logkeeper_root.resolve() or checkout != revision or dirty or hidden:
                raise ValueError(f"--logkeeper-root must be a clean checkout of Cargo.lock's Logkeeper revision {revision}")
        except (*ERRORS, KeyError) as error:
            parser.error(str(error))
    logkeeper = None if args.logkeeper_root is None else SourceTree(args.logkeeper_root)
    if args.selftest:
        from shell_tests import selftest
        return not selftest(logkeeper)
    manifests = {path.stem: path for path in RULES.glob("*.json")}
    if args.missing_only and not manifests:
        parser.error(f"no shell rules in {RULES}")
    if missing := set(args.shells) - manifests.keys():
        parser.error(f"unknown shell rules: {', '.join(sorted(missing))}")
    names = sorted(set(args.shells) or manifests)
    try:
        failures = [failure for name in names for failure in check_shell(REPOSITORY, manifests[name], missing_only=args.missing_only)]
        if logkeeper is not None:
            if "seat-roll" in names:
                failures.extend(check_shell(logkeeper, LOGKEEPER_ROLL))
            if "frame-commitment" in names:
                failures.extend(check_shell(logkeeper, LOGKEEPER_FRAME_COMMITMENT))
            if "restorable-floor" in names:
                failures.extend(check_shell(logkeeper, LOGKEEPER_RESTORABLE_FLOOR))
            if "fork-filter-opening" in names:
                failures.extend(check_shell(logkeeper, LOGKEEPER_SPLIT_DIGESTS))
            if "seal-evidence" in names:
                failures.extend(check_shell(logkeeper, LOGKEEPER_SEGMENT_CONTINUITY))
            if "fork-discard-fence" in names:
                failures.extend(check_shell(logkeeper, LOGKEEPER_UNBORN_RETIREMENT))
            if "checkpoint-made" in names:
                failures.extend(check_shell(logkeeper, LOGKEEPER_CHECKPOINT_MADE))
            if "log-calls" in names:
                failures.extend(check_shell(logkeeper, LOGKEEPER_LOG_CALLS))
        if failures:
            print("\n".join(failures), file=sys.stderr)
            return 1
        if not args.missing_only:
            print(f"{len(names)} thin shells checked")
        return 0
    except (*ERRORS, KeyError, TypeError, re.error) as error:
        print(error, file=sys.stderr)
        return 2 if args.missing_only else 1


if __name__ == "__main__":
    sys.exit(main())
