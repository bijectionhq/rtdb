"""What `preflight.py` has to know about RTDB, and the rules that RTDB adds.

    inventory    a model, an area input or a shell without an active row in `inventory.tsv`, or the reverse
                 or an area that mounts a file which does not exist: its rows are not judged then
    fence        a Lean module imports or names what its layer must not reach
    layer        a Lean module imports a layer that does not stand below its own, by the order in `rtdb/lean_layers.py`
    shell        the source holds no text that a required law of `rtdb/shells` matches
    area         a Verus area includes a missing file, or requires a function that its file does not define
    gate         a file with contracts lacks a line that Cargo Verus needs, in a crate that it checks whole
    plan-rule    a rewrite of a query plan has no row in `plan_rules.tsv`, or its contract or law is not there
    fold         a commit that is not pushed yet changes code of the fold, raises no `FOLD_ENCODER` and doesn't say why
    ungiven      (advice) a new contract asks something of an argument that only Verus sees, and a shipped caller gives none
    source       a manifest or lock file of the product names Verus, so that every clean machine would clone it

Each rule calls the checker that owns it, so none is stated twice. The rest stays with those checkers:
`shell_gate.py` runs the `forbid` and structural laws, the laws over Logkeeper's source and the mutants, and
`audit_axioms.py` reads the built Lean modules.
"""

from fnmatch import fnmatch
from functools import cache
from importlib import import_module
import json
from pathlib import Path
import re
import subprocess
import sys
import warnings

from preflight import (
    RUST_NESTING, RUST_NOISE, Estate, Finding, blank, census_findings, closing, function_body, line_at, mask_lean, mask_rust, reader,
)

HERE = Path(__file__).resolve().parent
LINK = "verification/rtdb/link"
# The code that decides which state a log prefix reaches and which bytes that state has. This is the only list of it. It
# names whole crates, so a new file is in it from its first commit.
# - columnar: a fold reads and builds the stored columns with it (`read_value`, `build_array`, `to_field`).
# - log: it takes the frame off each record, and gives the fold the keeper times that stand in the frame (`unframe_frame_payload`).
# - keys, index, geometry, text, text-epochs, domain, index-witness: row ids, index keys, statistics and dues.
# - codec-derive: it writes the stored form of the types that derive it.
# Not in it: erase-ledger, lineage, reclaim-ledger, unit-store and layout. They keep what stands beside the log, under formats of
# their own, and no record is folded by them.
FOLD = tuple(f"rust/crates/{crate}/src" for crate in (
    "catalog", "codec-derive", "columnar", "cow-tree", "domain", "fold-contract", "fold-core", "fold-persisted", "format", "geometry", "history", "index",
    "index-witness", "keys", "log", "text", "text-epochs", "tx", "typed", "value"))
ENCODER = "rust/crates/fold-persisted/src/sections/catalog/encoder.rs"
ENCODER_NUMBER = re.compile(r"\bFOLD_ENCODER: u64 = (\d+);")
FOLD_UNCHANGED = re.compile(r"(?m)^Fold: unchanged, \S.*\S")
TEST_FILE = re.compile(r"(?:^|/)tests(?:/|\.rs$)|_tests\.rs$")
UNSHIPPED = re.compile(r"#\[(?P<kind>cfg|cfg_attr)\((?:all\()?(?:test|verus_keep_ghost)\b")
ITEM_STOP = re.compile(r"[;,{(\[]")


def shipped(text):
    """The code that a build ships: without comments, tests, contracts and proofs. What it takes for shipped by mistake is reported
    and never passed over."""
    code, kept, at = mask_rust(text), [], 0
    while match := RUST_NOISE.search(text, at):
        end = match.end()
        kept.append(text[at:match.start()])
        if match[0] == "/*":
            depth = 1
            while depth and (edge := RUST_NESTING.search(text, end)):
                depth += 1 if edge[0] == "/*" else -1
                end = edge.end()
        comment = match[0].startswith(("//", "/*"))
        kept.append(blank(text[match.start():end]) if comment else text[match.start():end])
        at = end
    text, out, at = "".join((*kept, text[at:])), [], 0
    while match := UNSHIPPED.search(code, at):
        end = closing(code, match.start() + 1)
        if match["kind"] == "cfg":
            # The item goes with its attribute, up to its semicolon, its comma or its body.
            while stop := ITEM_STOP.search(code, end):
                if stop[0] in "([":
                    end = closing(code, stop.start())
                    continue
                end = closing(code, stop.start()) if stop[0] == "{" else stop.end()
                break
        out.append(text[at:match.start()])
        at = end
    return " ".join("".join((*out, text[at:])).split())


class Repository(Estate):
    root = HERE.parent
    lean_roots = (("verification/rtdb", "RTDB"),)
    foreign = ("Logkeeper",)
    marker_pins = {"Datum": ("verification/rtdb/lake-manifest.json", "verification/rtdb/lakefile.lean")}
    registries = (
        "verification/verus/*/area.json", "verification/rtdb/dependencies/*/area.json",
        "verification/rtdb/link/areas/*/controls.json", "verification/cases/*.json",
    )
    ghost_reviews = "verification/ghost_cfg.tsv"
    rules = ("inventory", "fences", "layers", "shells", "areas", "gates", "sources", "census", "plan_rules", "fold", "ungiven")

    def census(self, files):
        return census_findings("verification/rtdb", reader(self.root))

    def default_file(self, registry):
        # A Link control without a file changes the correspondence itself.
        return f"{registry.rpartition('/')[0]}/Equivalences.lean" if registry.startswith(LINK) else None

    def elsewhere(self, registry, file):
        return file.startswith("logkeeper/") or (
            registry.startswith("verification/rtdb/dependencies/") and not (self.root / file).is_file()
            and file.rpartition("/")[2] in self.logkeeper_sources(registry))

    def pins(self, file):
        return ("Cargo.toml", "Cargo.lock") if file.startswith("datum/geometry/") else ()

    def source_reader(self):
        local = reader(self.root)

        @cache
        def read(file):
            if not self.pins(file):
                return local(file)
            try:
                return self.owner("datum_sources").read_bytes(self.root, file).decode()
            except (FileNotFoundError, UnicodeDecodeError):
                return None

        return read

    @cache
    def logkeeper_sources(self, registry):
        config = json.loads((self.root / registry).read_text(encoding="utf-8"))
        return {source.rpartition("/")[2] for source in config.get("logkeeper_sources", ())}

    def link_file(self, area):
        return f"{LINK}/areas/{area}/Equivalences.lean"

    def marker_modules(self, namespace):
        manifest, lakefile = self.marker_pins[namespace]
        lock = json.loads((self.root / manifest).read_text(encoding="utf-8"))
        if not isinstance(lock, dict) or not isinstance(lock.get("packages"), list):
            raise ValueError(f"missing package list in {manifest}")
        datum = [package for package in lock["packages"] if isinstance(package, dict) and package.get("name") == "datum"]
        url, folder = "https://github.com/bijectionhq/datum.git", "verification/lean"
        if (len(datum) != 1 or datum[0].get("url") != url or datum[0].get("subDir") != folder
                or not isinstance(datum[0].get("rev"), str) or not re.fullmatch("[0-9a-f]{40}", datum[0]["rev"])):
            raise ValueError(f"expected a full Datum Lean pin in {manifest}")
        revision = datum[0]["rev"]
        config = (self.root / lakefile).read_text(encoding="utf-8")
        starts = list(re.finditer(r"(?m)^[ \t]*require\s+datum\b", mask_lean(config)))
        declaration = rf'\s+from\s+git\s+"{re.escape(url)}"\s*@\s*"{revision}"\s*/\s*"{folder}"'
        if len(starts) != 1 or not re.match(declaration, config[starts[0].end():]):
            raise ValueError("lake-manifest.json and lakefile.lean disagree on Datum")
        sources = self.owner("datum_sources").archive_sources(self.root, revision, folder)
        base = Path("datum") / folder
        return {".".join(path.relative_to(base).with_suffix("").parts): source.decode()
                for path, source in sources.items() if path.suffix == ".lean"
                and (path == base / "Datum.lean" or path.is_relative_to(base / "Datum"))}

    def skip(self, file):
        return file.startswith((f"{LINK}/selftest/", f"{LINK}/vendor/"))

    def owner(self, module):
        """A checker of the checkout that is read, which with `--root` is not this one."""
        folder = str(self.root.resolve() / "verification/rtdb")
        if folder not in sys.path:
            sys.path.insert(0, folder)
        sys.dont_write_bytecode = True
        return import_module(module)

    def line_of(self, file, *texts):
        """The line of the first text that the file holds, or the first line."""
        content = (self.root / file).read_text(encoding="utf-8")
        return next((line_at(content, content.index(text)) for text in texts if text in content), 1)

    def inventory(self, files):
        table = "verification/rtdb/inventory.tsv"
        checker = self.owner("check_inventory")
        try:
            rows = checker.inventory()
        except ValueError as error:
            line = re.search(r"inventory\.tsv:(\d+)", str(error))
            return [Finding(table, int(line[1]) if line else 1, "inventory", str(error))]
        broken = {}
        actual = checker.model_inputs(broken)
        # Nobody can tell which rows of such an area are right, so its one finding stands for them.
        active = {key for key, row in rows.items() if row["state"] == "active" and key[1] not in broken}
        areas = {name: manifest.parent.relative_to(checker.ROOT).as_posix() + "/"
                 for name, manifest in checker.manifests().items()}

        def finding(key, message):
            path, area = key
            # The harness and the manifest of an area decide what it reads.
            folder = areas.get(area)
            also = tuple(file for file in files if folder and file.startswith(folder))
            return Finding(table, self.line_of(table, f"\n{path}\t{area}\t") + 1 if key in rows else 1, "inventory",
                           message.format(path=path, area=area), (path, *also))

        def unmounted(area, manifest, missing):
            gone = missing.relative_to(checker.ROOT).as_posix()
            return Finding(manifest.relative_to(checker.ROOT).as_posix(), 1, "inventory", f"area {area} mounts {gone}, which does not exist",
                           (gone, *(file for file in files if file.startswith(areas[area]))))

        return [*(unmounted(area, *what) for area, what in broken.items()),
                *(finding(key, "`{path}` (area {area}) has no active row") for key in actual - active),
                *(finding(key, "`{path}` (area {area}) has an active row, but nothing reads it") for key in active - actual)]

    def fences(self, files):
        checker = self.owner("audit_axioms")
        folder = "verification/rtdb/"
        paths = {file.removeprefix(folder).removesuffix(".lean").replace("/", "."): file for file in files
                 if file == f"{folder}RTDB.lean" or file.startswith(f"{folder}RTDB/") and file.endswith(".lean")}
        sources = {module: (self.root / file).read_text(encoding="utf-8")
                   for module, file in paths.items() if (self.root / file).is_file()}
        errors = checker.fence_errors(sources)
        graph = {module: list(checker.imports(list(checker.lean_tokens(source))))
                 for module, source in sources.items()} if errors else {}
        found = []
        for error in errors:
            module, _, message = error.partition(": ")
            name = message.rpartition(" ")[2]
            # An import between the two modules can cause it as well.
            also = tuple(sorted(paths[item] for item in checker.reachable(module, graph) if item in paths))
            found.append(Finding(paths[module], self.line_of(paths[module], f"import {name}", name), "fence", message, also))
        return found

    def layers(self, files):
        checker = self.owner("lean_layers")
        folder = "verification/rtdb/"
        paths = {file.removeprefix(folder).removesuffix(".lean").replace("/", "."): file for file in files
                 if file == f"{folder}RTDB.lean" or file.startswith(f"{folder}RTDB/") and file.endswith(".lean")}
        texts = {module: (self.root / file).read_text(encoding="utf-8")
                 for module, file in paths.items() if (self.root / file).is_file()}
        return [Finding(paths[module], line_at(texts[module], at), "layer", message)
                for module, at, message in checker.read(texts)[2]]

    def shells(self, files):
        checker = self.owner("shell_gate")
        tree = checker.SourceTree(checker.ROOT)
        manifests = {path.stem: path for path in sorted(checker.RULES.glob("*.json"))}
        found, rules = [], {}

        def report(name, message, *texts):
            manifest = manifests[name].relative_to(checker.ROOT).as_posix()
            patterns = {pattern for check in rules.get(name, {}).get("checks", ()) for pattern in check.get("paths", ())}
            read = {path.relative_to(checker.ROOT).as_posix() for pattern in patterns for path in checker.ROOT.glob(pattern)}
            found.append(Finding(manifest, self.line_of(manifest, *texts), "shell", message, tuple(sorted(patterns | read))))

        for name, path in manifests.items():
            try:
                rules[name] = json.loads(path.read_text(encoding="utf-8"))
            except ValueError as error:
                report(name, f"the rule does not load: {error}")

        @cache
        def concerned(name):
            """Whether a changed path can alter what a shell finds. `*` crosses folders here, which takes in too much and never too little."""
            rule = rules.get(name, {})
            return (self.changed is None or manifests[name].relative_to(checker.ROOT).as_posix() in self.changed
                    or any(not self.changed.isdisjoint(self.pins(pattern))
                           or any(fnmatch(path, pattern.replace("**/", "*")) for path in self.changed)
                           for check in rule.get("checks", ()) for pattern in check.get("paths", ()))
                    or any(other in manifests and concerned(other) for other in rule.get("requires", ())))

        # A shell checks those that it requires, so only the others start a check.
        required = {other for rule in rules.values() for other in rule.get("requires", ())}
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            for name in filter(concerned, rules.keys() - required):
                try:
                    failures = checker.check_shell(tree, manifests[name], missing_only=True)
                except (ValueError, KeyError, re.error) as error:
                    report(name, str(error))
                    continue
                for failure in failures:
                    shell, _, message = failure.partition(": ")
                    if shell not in manifests:  # A forbidden text, reported as `file:line: shell: forbidden ...`.
                        shell, message = name, failure
                    laws = (law for check in rules[shell]["checks"] for law in check.get("require", ()))
                    law = next((law for law in laws if message.startswith(f"missing {law} ")), None)
                    report(shell, message, *((json.dumps(law, ensure_ascii=False), json.dumps(law)) if law else ()))
        return found

    def areas(self, files):
        checker = self.owner("check_verus_bindings")
        read = self.source_reader()
        found = []
        for file in files:
            if not re.fullmatch(r"verification/(?:verus|rtdb/dependencies)/\w+/area\.json", file) or not (self.root / file).is_file():
                continue
            folder = file.removesuffix("area.json")
            also = tuple(other for other in files if other.startswith(folder))
            # A dependency area gets modules from Logkeeper when it runs.
            problems = checker.harness_problems(checker.ROOT, checker.ROOT / folder) if file.startswith("verification/verus/") else ()
            found += (Finding(file, 1, "area", problem, also) for problem in problems)
            try:
                functions = json.loads((self.root / file).read_text(encoding="utf-8")).get("required_functions", {})
            except ValueError:
                continue  # The core reports a registry that does not load.
            for function, source in functions.items():
                if self.elsewhere(file, source):
                    continue
                text = read(source)
                if text is None or not checker.defines_function(text, function.rpartition("::")[2]):
                    found.append(Finding(file, self.line_of(file, json.dumps(function)), "area",
                                         f"requires `{function}`, which {source} does not define", (source,)))
        return found

    def gates(self, files):
        from in_place_gates import REGISTRY, gaps
        found = []
        for crate, entry in json.loads((self.root / REGISTRY).read_text(encoding="utf-8"))["crates"].items() if REGISTRY in files else ():
            package = re.search(r'^name = "([^"]+)"', (self.root / crate / "Cargo.toml").read_text(encoding="utf-8"), re.M)[1]
            for gap in gaps(self.root, crate, package.replace("-", "_"), entry):
                found.append(Finding(gap.text if gap.name else gap.file, max(gap.line, 1), "gate",
                                     f"{gap}; `in_place.py {crate} --complete` writes what can be written"))
        return found

    def sources(self, files):
        # The whole of `verification/` is on the path: this file imports `preflight` from there.
        from verus_workspace import product_names_verus
        return [Finding(file, line, "source", "names Verus; only the copy that `verus_workspace.py` makes may depend on it")
                for file, line in product_names_verus(self.root, files)]

    def fold(self, files):
        """A log is refused only by the number that it names. So a change of the fold raises it, or says why no log changes its
        meaning. One raise covers all that is not pushed yet. A pushed commit can't be amended, so it isn't asked."""
        def git(*arguments):
            return subprocess.run(["git", *arguments], cwd=self.root, capture_output=True, text=True, check=False).stdout

        def content(commit, file):
            if commit:
                return git("show", f"{commit}:{file}")
            path = self.root / file
            return path.read_text(encoding="utf-8") if path.is_file() else ""

        def number(commit):
            found = ENCODER_NUMBER.search(content(commit, ENCODER))
            return int(found[1]) if found else 0

        if not git("for-each-ref", "--count=1", "refs/remotes"):
            return []
        commits = git("rev-list", "--no-merges", "HEAD", "--not", "--remotes", "--", *FOLD).split()
        # The last step is what no commit holds yet.
        steps = [*((f"{commit}^", commit) for commit in commits), ("HEAD", None)]
        if any(number(old) < number(new) for old, new in steps):
            return []
        found = []
        for old, new in steps:
            if new and FOLD_UNCHANGED.search(git("show", "-s", "--format=%B", new)):
                continue
            changed = git("diff", "--name-only", "--no-renames", "-z", old, *([new] if new else ()), "--", *FOLD).split("\0")
            if not new:
                changed += git("ls-files", "-z", "--others", "--exclude-standard", "--", *FOLD).split("\0")
            for file in changed:
                if file.endswith(".rs") and not TEST_FILE.search(file) and shipped(content(old, file)) != shipped(content(new, file)):
                    found.append(Finding(file, 1, "fold", f"{f'commit {new[:10]}' if new else 'an edit without a commit'} changes the fold: "
                                         "raise `FOLD_ENCODER`, or write `Fold: unchanged, <reason>` in the commit message"))
        return found

    def ungiven(self, files):
        """New contracts that rest on an argument which only Verus sees and which a shipped caller leaves out."""
        census = self.owner("census")
        return [Finding(path, line, "ungiven", f"the contract of `{name}` asks something of an argument that only Verus sees, and a shipped "
                        "call leaves it out: it counts as open. Speak of what the function that ships gets, or verify the callers")
                for path, line, name in census.premises.fresh(self.root, lambda text: census.read_premises(text, census.scan(text)["items"]))]

    def plan_rules(self, files):
        """Each rewrite of a query plan stands in one row of `plan_rules.tsv`, beside the function whose contract says which
        plan it builds, the Lean laws of that plan and what the rule asks before it copies, drops, merges or moves an expression
        that can be volatile. `open` in the place of the function says that there is no contract yet, and `stays` in the last
        place that the rule leaves each expression where it is."""
        table, folder, laws = "verification/rtdb/plan_rules.tsv", "rust/crates/plan/src/rules", "verification/rtdb/RTDB/Query/"
        read = reader(self.root)
        sources = {file: mask_rust(read(file) or "") for file in files
                   if file == f"{folder}.rs" or file.startswith(f"{folder}/") and file.endswith(".rs")}
        rules = {match[1]: (file, line_at(code, match.start())) for file, code in sources.items()
                 for match in re.finditer(r"^(?:pub(?:\([a-z]+\))? )?fn (\w+)[^{;]*->[^{;]*\bRewrite\b", code, re.M)}
        text = read(table)
        if text is None:
            return [Finding(file, line, "plan-rule", f"`{rule}` has no row, and there is no {table}") for rule, (file, line) in rules.items()]
        shapes = "rust/crates/plan/src/rule_shapes.rs"
        bodies = {}
        for code in [*sources.values(), mask_rust(read(shapes) or "")]:
            for match in re.finditer(r"\bfn (\w+)", code):
                bodies.setdefault(match[1], []).append(code[match.start():function_body(code, match.end())[1]])
        proved = {function.removeprefix("proof::") for file in files if re.fullmatch(r"verification/verus/\w+/area\.json", file)
                  for function in json.loads(read(file) or "{}").get("required_functions", {})}
        found, seen = [], set()
        for line, row in enumerate(text.splitlines()[1:], 2):
            cells = row.split("\t")
            if len(cells) != 4 or not all(cells):
                found.append(Finding(table, line, "plan-rule", "a row names a rule, its contract, its laws and what it asks of a volatile expression"))
                continue
            rule, contract, names, asks = cells
            file = rules[rule][0] if rule in rules else None
            if file is None or rule in seen:
                found.append(Finding(table, line, "plan-rule", f"`{rule}` " + ("has two rows" if file else "is no rule"), tuple(sources)))
            seen.add(rule)
            if contract != "open":
                if contract not in proved:
                    found.append(Finding(table, line, "plan-rule", f"no area requires `{contract}`"))
                elif file and not re.search(rf"\b{contract.rpartition('::')[2]}\(", re.sub(rf"\bfn {rule}\b", "", sources[file])):
                    found.append(Finding(table, line, "plan-rule", f"`{rule}` does not call `{contract}`", (file,)))
            if asks != "stays" and file:
                # What the rule and the functions that it calls here ask.
                reached, pending, asked = {rule}, [rule], False
                while pending and not asked:
                    for body in bodies.get(pending.pop(), ()):
                        asked |= bool(re.search(rf"\b{re.escape(asks)}\b", body.partition("(")[2]))
                        reached_here = set(re.findall(r"\b(\w+)(?:::<[^()]*>)?\(", body)) & bodies.keys() - reached
                        reached |= reached_here
                        pending += reached_here
                if not asked:
                    found.append(Finding(table, line, "plan-rule", f"`{rule}` does not ask `{asks}`", (file, shapes), asks))
            for name in names.split(" "):
                module, _, last = name.partition(".")
                lean = f"{laws}{module}.lean"
                if not re.search(rf"^(?:theorem |def |  \| )(?:\w+\.)*{re.escape(last.rpartition('.')[2])}\b", mask_lean(read(lean) or ""), re.M):
                    found.append(Finding(table, line, "plan-rule", f"there is no law `{name}`", (lean,), last))
        return found + [Finding(file, line, "plan-rule", f"`{rule}` has no row in {table}", (table,))
                        for rule, (file, line) in rules.items() if rule not in seen]
