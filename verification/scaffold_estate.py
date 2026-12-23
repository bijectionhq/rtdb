"""What `scaffold_link.py` writes for one decision module of RTDB.

| Part | Where |
| --- | --- |
| Contract seeds and `lean-link` markers | the Rust file |
| Mirrors and reference definitions | verification/rtdb/RTDB/<Subsystem>/<Name>.lean, imported from the root |
| Link theorems and controls | verification/rtdb/link/areas/<area>/, with a row in link/inventory.md |
| Harness, manifest, law stub and controls | verification/verus/<area>/ |
| Rows | verification/rtdb/inventory.tsv |

A definition gets a marker only if the Link generator can translate it, because one that it refuses
stops its whole area. The generator only reads text here. A seeded specification is `arbitrary()`,
which the generator refuses, so its area stays closed until its author writes the body.
The theorem tables of link/inventory.md and TRACE.md belong to `proof_index.py`.
"""

from collections import Counter
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path, PurePosixPath
import posixpath
import re
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
RTDB = HERE / "rtdb"
LINK = RTDB / "link"
for directory in (LINK, HERE, RTDB):  # rust_ast is in RTDB
    if str(directory) not in sys.path:
        sys.path.insert(0, str(directory))

import check_inventory  # noqa: E402
import registry  # noqa: E402
from rust_ast import brackets, tokenize  # noqa: E402
import scaffold_link as core  # noqa: E402  (circular: use it inside functions only)

VERUS = "verification/verus"
DEPENDENCIES = "verification/rtdb/dependencies"
LEAN = "verification/rtdb"
LEAN_ROOT = f"{LEAN}/RTDB.lean"
LINK_AREAS = "verification/rtdb/link/areas"
LINK_INVENTORY = "verification/rtdb/link/inventory.md"
INVENTORY = "verification/rtdb/inventory.tsv"
GHOST = "#[cfg(verus_keep_ghost)]"
FLAGS = ["--no-external-by-default"]
OWNER = "r-w1-core"
SHIPPED = re.compile(r"rust/crates/(?P<crate>[^/]+)/src/.+\.rs")
NAMESPACE = re.compile(r"RTDB(?:\.[A-Z]\w*){2,}")
MOUNT = re.compile(r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;')
SEED = "arbitrary()"


def add_arguments(parser):
    parser.add_argument("--lean", metavar="NAMESPACE",
                        help="the Lean namespace of the definitions (default: from the markers of the file, "
                             "else RTDB.<subsystem of its crate>.<Area>)")
    parser.add_argument("--link-area", metavar="NAME",
                        help="the Link area (default: the one that the markers of the file name, else the area)")
    parser.add_argument("--carrier", action="append", default=[], metavar="RUST=LEAN",
                        help="a Lean type that already mirrors a Rust type; repeat it for more types")
    parser.add_argument("--owner", choices=sorted(check_inventory.LANES), metavar="LANE",
                        help="the owner of new inventory rows (default: the usual one of the crate)")


def link_runner():
    """`link/run.py` under its own name, because `verification/run.py` is `run` too."""
    name = "rtdb_link_run"
    if name not in sys.modules:
        spec = spec_from_file_location(name, LINK / "run.py")
        module = module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


# ---------------------------------------------------------------- contracts

def ghost_blocks(text):
    """(start, end of the inside) of each `verus! {` at the top level, with whether it is ghost."""
    tokens = tokenize(text)
    pairs, index, found = brackets(tokens), 0, []
    while index < len(tokens):
        word = tokens[index][1]
        if [token[1] for token in tokens[index:index + 3]] == ["verus", "!", "{"]:
            before = text[:tokens[index][2]].rstrip()
            found.append((tokens[index][2], tokens[pairs[index + 2]][2], before.endswith(GHOST)))
            index += 2
            word = "{"
        index = pairs[index] + 1 if word in ("(", "[", "{") else index + 1
    return found


def above_comments(text, offset):
    """The start of the line at `offset`, or of the comment that stands directly above it."""
    start = text.rfind("\n", 0, offset) + 1
    while start:
        above = text.rfind("\n", 0, start - 1) + 1
        if not text[above:start].lstrip().startswith("//") or text[above:start].lstrip().startswith("//!"):
            break
        start = above
    return start


def attributes(text, function):
    return text[function.item_start:function.line_start]


def impl_header(text, function):
    """The `impl` line of a method without its attributes, and its offset."""
    found = re.compile(r"^[ \t]*(impl\b[^{]*?)\s*\{", re.M).search(text, text.rfind("\n", 0, function.block[0]) + 1, function.block[1])
    return (found[1], found.start()) if found else None


def seed(target, changes):
    """Give each public function without a contract an open specification and the clause that binds it."""
    text = changes.need(target.path)
    blocks = ghost_blocks(text)
    free, methods, headers, pieces, anchors = [], {}, {}, [], []
    for function in target.rust.of("exec"):
        attribute = attributes(text, function)
        if function.contract is not None or not function.public or "verifier::external" in attribute:
            continue
        try:
            if function.trait:
                raise core.ScaffoldError("it implements a trait, whose specification holds its contract")
            if any(start < function.line_start < end for start, end, _ in blocks):
                raise core.ScaffoldError("it stands inside `verus!`, so write the clause in its signature")
            if re.search(r"\basync\b", text[function.line_start:text.find("fn ", function.line_start)]):
                raise core.ScaffoldError("it is async")
            if any(other.name == f"{function.name}_spec" and other.owner == function.owner for other in target.rust.functions):
                raise core.ScaffoldError(f"`{function.name}_spec` exists, so bind the function to it by hand")
            header = impl_header(text, function) if function.owner else None
            if function.owner and not header:
                raise core.ScaffoldError("its `impl` was not read")
            spec, clause = core.seed_contract(function, "    " if function.owner else "")
        except core.ScaffoldError as problem:
            changes.note(f"`{function.path}` has no contract: {problem}")
            continue
        if header:
            methods.setdefault(header[0], []).append(spec)
            if "verus_verify" not in text[function.block[0]:header[1]]:
                headers[header[1]] = "#[cfg_attr(verus_keep_ghost, verus_verify)]\n"
            anchors.append(above_comments(text, function.block[0]))
        else:
            free.append(spec)
            anchors.append(above_comments(text, function.item_start))
        indent = re.match(r"[ \t]*", text[function.line_start:])[0]
        answer, ensures = clause.split(" => ", 1)
        pieces.append((function.line_start, f"{indent}#[cfg_attr(verus_keep_ghost, verus_spec({answer} =>\n"
                                            f"{indent}    {ensures},\n{indent}))]\n"))
    if not anchors:
        return
    items = "".join(f"{spec}\n" for spec in free)
    items += "".join(f"{header} {{\n{chr(10).join(specs)}}}\n\n" for header, specs in methods.items())
    ghost = [end for _, end, gated in blocks if gated]
    if ghost:
        pieces.append((text.rfind("\n", 0, ghost[0]) + 1, items))
    else:
        pieces.append((min(anchors), f"{GHOST}\nverus! {{\n\n{items}}} // verus!\n\n"))
    head = re.match(r"(?:[ \t]*(?://!.*|#!\[.*\])?\n)*", text)
    lines = "" if "unexpected_cfgs" in text[:head.end()] else "#![allow(unexpected_cfgs)]\n\n"
    lines += "" if re.search(r"\buse vstd::prelude::\*", text) else f"{GHOST}\nuse vstd::prelude::*;\n\n"
    if lines:
        pieces.append((head.end(), lines if not text[:head.end()].strip() or text[:head.end()].endswith("\n\n") else f"\n{lines}"))
    changes.insert(target.path, [*headers.items(), *pieces])


# ---------------------------------------------------------------- Lean and Link

def lean_files(changes):
    """Every Lean module of the package by its path from the root, with the ones of this plan."""
    names = {path.relative_to(changes.root).as_posix() for path in (changes.root / LEAN / "RTDB").rglob("*.lean")}
    return sorted(names | {path for path in changes.after if path.startswith(f"{LEAN}/RTDB/")})


def module_name(path):
    return ".".join(PurePosixPath(path).relative_to(LEAN).with_suffix("").parts)


def lean_home(changes, namespace):
    """The file that opens `namespace`, or the path of a new one."""
    path = f"{LEAN}/{namespace.replace('.', '/')}.lean"
    opens = re.compile(rf"^namespace {re.escape(namespace)}[ \t]*$", re.M)
    if (text := changes.read(path)) is not None:
        if opens.search(text) and re.search(rf"^end {re.escape(namespace)}[ \t]*$", text, re.M):
            return path
        raise core.ScaffoldError(f"{path} has no section `namespace {namespace}`: name another one with --lean")
    found = [name for name in lean_files(changes) if opens.search(changes.need(name))]
    if len(found) > 1:
        raise core.ScaffoldError(f"{namespace} is open in {', '.join(found)}: name another one with --lean")
    return found[0] if found else path


def declaring(changes, reference):
    """(the namespace, its file) that a reference of an existing definition stands in, or None."""
    parts = reference.split(".")[:-1]
    while len(parts) > 2:  # `OuterJoin.ApplyKind.moves` can stand in the section of `OuterJoin`
        try:
            home = lean_home(changes, ".".join(parts))
            if changes.read(home) is not None:
                return ".".join(parts), home
        except core.ScaffoldError:
            pass
        parts.pop()
    return None


def declares(text, name):
    return re.search(rf"^[ \t]*(?:@\[[^\]\n]*\][ \t]*)?(?:(?:private|protected|noncomputable|partial)[ \t]+)*"
                     rf"(?:def|abbrev|structure|inductive|class|opaque|theorem)[ \t]+{re.escape(name)}(?![\w.»])", text, re.M) is not None


def default_namespace(target, changes, links):
    """The namespace that the references of the file share, else one under the subsystem of its crate."""
    crate = SHIPPED.fullmatch(target.path)["crate"]
    found = (declaring(changes, lean) for (path, _), lean in links.items() if path == target.path)
    own = Counter(place[0] for place in found if place)
    if own:
        return own.most_common(1)[0][0]
    near = Counter(lean.split(".")[1] for (path, _), lean in links.items()
                   if path.startswith(f"rust/crates/{crate}/") and lean.startswith("RTDB."))
    word = core.camel(crate.split("-")[0], upper=True)
    if near:
        subsystem = near.most_common(1)[0][0]
    elif (changes.root / LEAN / "RTDB" / word).is_dir():
        subsystem = word
    else:
        subsystem = "Core"
        changes.note(f"no link of the crate `{crate}` names a subsystem, so the Lean module went to RTDB.Core: --lean moves it")
    return f"RTDB.{subsystem}.{core.camel(target.area, upper=True)}"


def import_lean(changes, module):
    """Reach a new module from the root: through the nearest file above it that only lists imports."""
    parts = module.split(".")
    for depth in range(len(parts) - 1, 0, -1):
        prefix = "/".join(parts[:depth])
        for path in (f"{LEAN}/{prefix}/All.lean", f"{LEAN}/{prefix}.lean"):
            text = changes.read(path)
            if text is None or re.search(r"^(?:namespace|def|theorem|structure|inductive)\b", text, re.M):
                continue
            imports = list(re.finditer(r"^import (\S+)[ \t]*\n", text, re.M))
            near = [line for line in imports if line[1].startswith(".".join(parts[:depth]) + ".")]
            if not near:
                continue
            if module not in {line[1] for line in imports}:
                same = [line for line in near if line[1].split(".")[:2] == parts[:2]]
                changes.insert(path, [((same or near)[-1].end(), f"import {module}\n")])
            return
    raise core.ScaffoldError(f"{LEAN_ROOT} has no import, so {module} cannot be reached")


class Lifts:
    """The maps from the types that Link generates to their Lean mirrors."""

    def __init__(self, adts, mirrors):
        self.adts, self.mirrors = adts, mirrors  # both by the Rust name; `mirrors` has the full Lean name
        self.used = {}

    def value(self, ty, text):
        """`text`, of a generated type, as a value of the Lean type. None when no map of this tool fits."""
        if ty[0] == "tuple":
            return text if all(self.value(part, "x") == "x" for part in ty[1]) else None
        name, args = ("Seq", (ty[1],)) if ty[0] == "slice" else core.last_segment(ty)
        if name in self.mirrors:
            self.used[name] = None
            return f"({map_name(name)} {text})" if all(self.value(arg, "x") == "x" for arg in args) else None
        inner = [self.value(arg, "x") for arg in args]
        if all(value == "x" for value in inner):
            return text
        if len(args) == 1 and name in {"Option", *core.SEQUENCES} and inner[0]:
            plain = re.fullmatch(r"\((\w+) x\)", inner[0])
            return f"({text}.map {plain[1] if plain else f'(fun x => {inner[0]})'})"
        return None

    def definition(self, name, types, changes):
        """The map of one struct or enum, constructor by constructor."""
        adt, mirror = self.adts[name], self.mirrors[name]
        scope = core.within(types, adt)
        generics = "".join(f" {{{generic} : Type}}" for generic in adt.generics)
        arguments = "".join(f" {generic}" for generic in adt.generics)

        def row(slots, pattern, result):
            names = [core.lean_name(core.camel(slot.name)) for slot in slots]
            values = [self.value(slot.ty, variable) for slot, variable in zip(slots, names)]
            if None in values:
                changes.note(f"`{map_name(name)}` maps a field of a type that this tool has no map for")
                return f"  | {pattern(names)} => sorry\n"
            return f"  | {pattern(names)} => {result(values)}\n"

        if adt.kind == "struct":
            rows = [row(adt.fields, lambda names: f"⟨{', '.join(names)}⟩", lambda values: f"⟨{', '.join(values)}⟩")]
        else:
            rows = [row(variant.fields, lambda names, v=variant: " ".join([f".{core.lean_name(v.name)}", *names]),
                        lambda values, v=variant: " ".join([f".{core.lean_name(core.camel(v.name))}", *values]))
                    for variant in adt.variants]
        head = scope.carriers.get(name, name)
        return (f"/-- The mirror of a generated `{name}`. -/\n"
                f"def {map_name(name)}{generics} : {head}{arguments} → {mirror}{arguments}\n{''.join(rows)}")

    def theorem(self, function, types, reference, changes):
        """`link_<definition>`, which relates what Link generates to the Lean reference. Its proof is open."""
        binders, arguments, proposition = core.binders(function, types, nonempty=True)
        values = []
        for slot in function.params:
            name = core.lean_name(slot.name)
            value = self.value(slot.ty, name)
            if value is None:
                changes.note(f"`link_{function.name}` passes `{slot.name}` as it is: write the map of its type")
            values.append(value or name)
        left, relation = f"{core.lean_name(function.name)}{arguments}", "↔" if proposition else "="
        answer = None if proposition else self.value(function.ret.ty, f"({left})")
        if answer is None and not proposition:
            changes.note(f"`link_{function.name}` compares its answer as it is: write the map of its type")
        elif answer and answer != f"({left})":
            left = answer[1:-1]
        return (f"theorem link_{function.name}{binders} :\n    {left} {relation} "
                f"{' '.join([reference, *values])} := by\n  sorry\n")


def map_name(name):
    return core.camel(name) + "Of"


def adts_of(function, text, adts):
    """The types of the module that a specification names, with those of their fields."""
    found, pending = {}, re.findall(r"\w+", text[function.line_start:function.body[1]])
    while pending:
        name = pending.pop()
        if name in adts and name not in found:
            found[name] = None
            for slots in (adts[name].fields, *(variant.fields for variant in adts[name].variants)):
                pending += [word for slot in slots for word in re.findall(r"\w+", slot.source)]
    return found


class Translation:
    """What the Link generator accepts, asked of the text of this plan."""

    def __init__(self, target, changes, area, registered):
        self.path, self.text, self.area = target.path, changes.need(target.path), area
        self.runner = link_runner()
        self.changes = changes
        portable = self.runner.load_portable_runner()
        project = portable.Project(ROOT, LINK, RTDB, "RTDB.Link", "Std", portable.load_generators(LINK / "mappings.py"))
        self.shapes, self.enums = project.mappings(area)
        self.functions, self.types = {}, {}
        for path, names in registered.items():
            if path == "types":
                self.types = {file: list(found) for file, found in names.items()}
            elif not path.startswith(registry.FOREIGN):
                self.functions[path] = {name: None for name in names
                                        if SEED not in text_of(changes.need(path), name)}
        if self.refusal({}, {}):
            self.functions, self.types = {}, {}

    def refusal(self, functions, types):
        files = {path: dict(names) for path, names in self.functions.items()}
        files.setdefault(self.path, {}).update(functions)
        declared = {path: list(names) for path, names in self.types.items()}
        own = declared.setdefault(self.path, [])
        own += [name for name in types if name not in own]
        replacements = {path: self.changes.need(path) for path in {*files, *declared}}
        try:
            self.runner.generate({self.area: {**files, "types": declared}}, replacements)
        except ValueError as problem:
            return str(problem).removeprefix(f"{self.area}: ").removeprefix(f"{self.path}:")
        return None

    def accept(self, candidates, adts):
        """Split the specifications into those that the generator takes together and the reasons for the others."""
        pending, reasons = list(candidates), {}
        while True:
            left = []
            for function in pending:
                types = [name for name in adts_of(function, self.text, adts) if name not in self.shapes and name not in self.enums]
                reasons[function.name] = self.refusal({function.name: None}, types)
                if reasons[function.name] is None:
                    self.functions.setdefault(self.path, {})[function.name] = None
                    own = self.types.setdefault(self.path, [])
                    own += [name for name in types if name not in own]
                else:
                    left.append(function)
            if len(left) == len(pending) or not left:
                return {name: reason for name, reason in reasons.items() if reason}
            pending = left


def text_of(source, name):
    """The text from a specification's name to the next function."""
    found = re.search(rf"\bspec\s+fn\s+{re.escape(name)}\b", source)
    if not found:
        return ""
    stop = re.compile(r"\bfn\s").search(source, found.end())
    return source[found.start():stop.start() if stop else len(source)]


def marks(item, area):
    """The references of the item's markers for one area; a helper has an empty one."""
    found = [marker.partition(" = ") for marker in item.markers]
    return [lean for name, _, lean in found if name.strip() == area]


def link(target, changes, specs, links):
    """Markers, Lean mirrors and definitions, the theorem stubs and their controls."""
    options, text = target.options, changes.need(target.path)
    known = {marker.partition(" = ")[0].strip() for item in (*target.rust.functions, *target.rust.adts) for marker in item.markers}
    area = options.link_area or (known.pop() if len(known) == 1 else target.area)
    if not core.NAME.fullmatch(area):
        raise core.ScaffoldError(f"{area!r} is no area name")
    adts = {adt.name: adt for adt in target.rust.adts}
    candidates = [function for function in target.rust.of("spec") if function.opened and function.body and function.ret and not function.markers]
    if options.lean and not NAMESPACE.fullmatch(options.lean):
        raise core.ScaffoldError(f"--lean {options.lean}: expected RTDB.<Subsystem>.<Name>")
    given = {}
    for pair in options.carrier:
        rust, _, lean = pair.partition("=")
        if rust not in adts or not lean:
            raise core.ScaffoldError(f"--carrier {pair}: expected a type of the file, `=` and its Lean type")
        given[rust] = lean

    names = Counter(function.name for function in target.rust.of("spec"))
    fresh = []
    for function in candidates:
        if function.owner:
            changes.note(f"`{function.path}` has no link: the generator reads no method")
        elif names[function.name] > 1:
            changes.note(f"`{function.path}` has no link: another specification of the file has its name")
        else:
            fresh.append(function)
    translation = Translation(target, changes, area, specs.get(area, {}))
    seeded = [function for function in fresh if SEED in text[slice(*function.body)]]
    refused = translation.accept([function for function in fresh if function not in seeded], adts)
    for name, reason in refused.items():
        changes.note(f"`{name}` has no link: the generator says {reason}")
    fresh = [function for function in fresh if function.name not in refused]
    linked = [(function, marks(function, area)[0]) for function in target.rust.of("spec") if any(marks(function, area))]
    directory = f"{LINK_AREAS}/{area}"
    proofs = changes.read(f"{directory}/Equivalences.lean")
    controls = json.loads(changes.read(f"{directory}/controls.json") or "[]")
    if not fresh and all(proofs and declares(proofs, f"link_{function.name}") for function, _ in linked):
        return link_controls(target, changes, directory, controls, linked)

    namespace = options.lean or default_namespace(target, changes, links)
    mapped = {name: entry[0] for name, entry in {**translation.shapes, **translation.enums}.items()}
    for name in [name for name in mapped if name in adts]:
        cases = translation.enums.get(name, (None, None, {}))[2]
        if set(cases) != {variant.name for variant in adts[name].variants}:
            changes.note(f"link/mappings.py maps another `{name}`: rename the type or give it an entry of its own area")
    mirrors = {name: given.get(name, f"{namespace}.{core.lean_name(name)}") for name in adts if name not in mapped}
    scalars = {"u8": "UInt8"}  # as the generator renders it

    # The markers. A specification is named without its `_spec`, unless another one has that name.
    short = Counter(function.name.removesuffix("_spec") for function in target.rust.of("spec"))
    pieces, definitions = [], []
    for function in fresh:
        stem = function.name.removesuffix("_spec")
        name = core.lean_name(core.camel(stem if short[stem] == 1 else function.name))
        definitions.append((function, name))
        linked.append((function, f"{namespace}.{name}"))
        pieces.append((function, f"{area} = {namespace}.{name}"))
    declared = {name: None for function in fresh for name in adts_of(function, text, adts) if name in mirrors}
    pieces += [(adts[name], area) for name in declared if area not in adts[name].markers]
    if pieces:
        changes.insert(target.path, [(item.line_start, f"{re.match(r'[ ]*', text[item.line_start:])[0]}// {registry.WORD}: {marker}\n")
                                     for item, marker in pieces])

    # The reference: what the file does not declare yet.
    if definitions:
        home = lean_home(changes, namespace)
        types = core.types_of(target.rust, "", {**mapped, **scalars, **given})
        short_path = target.path.removeprefix("rust/crates/")
        existing = changes.read(home) or ""
        ordered = [adt for adt in target.rust.adts if adt.name in declared and adt.name not in given]
        ordered = [adts[name] for name in prerequisites(ordered, adts)]
        parts = [core.lean_adt(adt, types, source=short_path) for adt in ordered if not declares(existing, core.lean_name(adt.name))]
        parts += [core.lean_definition(function, types, name, source=short_path)
                  for function, name in definitions if not declares(existing, name)]
        for name in types.open:
            changes.note(f"`{name}` has no Lean type here: mark it in its own file, or map it in link/mappings.py")
        body = "".join(f"{part}\n" for part in parts)
        if changes.create(home, f"/-!\n# {core.TODO}: what `{target.stem}` decides\n\n"
                                f"These are the decisions of `{target.path}`.\n"
                                f"The link area `{area}` compares them with the contracts of that file.\n-/\n\n"
                                f"namespace {namespace}\n\n{body}end {namespace}\n"):
            import_lean(changes, module_name(home))
        elif body:
            changes.before_last(home, f"end {namespace}", body)

    equivalences(target, changes, area, namespace, linked, adts, mirrors, {**mapped, **scalars})
    link_controls(target, changes, directory, controls, linked)
    inventory_line(target, changes, area, namespace, definitions)


def link_controls(target, changes, directory, present, linked):
    """One edit of each linked specification that its theorem should refuse."""
    text, path = changes.need(target.path), f"{directory}/controls.json"
    now = {function.name: function for function in core.read_rust(text).of("spec")}
    controls, held = [], {control["theorem"] for control in present}
    for function, _ in linked:
        name, flip = f"link_{function.name}", core.mutation(text, now[function.name])
        if name in held:
            continue
        if flip:
            controls.append({"name": f"todo_{function.name}", "file": target.path, "find": flip[0], "replace": flip[1], "theorem": name})
        elif SEED in text[slice(*now[function.name].body)]:
            changes.note(f"`{name}` has no control yet: run this again when `{function.name}` has its body")
        else:
            changes.note(f"`{name}` has no control: no line of its specification stands once and has an operator to change")
    if controls and not changes.create(path, json.dumps(controls, indent=2, ensure_ascii=False) + "\n"):
        changes.json_add(path, (), controls)


def prerequisites(chosen, adts):
    """The names of the types, each after those that its fields name."""
    done, names = {}, {adt.name for adt in chosen}

    def visit(name, path=()):
        if name in done or name in path:
            return
        slots = [*adts[name].fields, *(slot for variant in adts[name].variants for slot in variant.fields)]
        for word in (word for slot in slots for word in re.findall(r"\w+", slot.source)):
            if word in names:
                visit(word, (*path, name))
        done[name] = None

    for adt in chosen:
        visit(adt.name)
    return list(done)


def equivalences(target, changes, area, namespace, linked, adts, mirrors, known):
    """The maps and theorems that `Equivalences.lean` lacks, above its `#print axioms` lines."""
    path, section = f"{LINK_AREAS}/{area}/Equivalences.lean", f"RTDB.Link.{area}"
    proofs = changes.read(path)
    missing = [(function, reference) for function, reference in linked if not proofs or not declares(proofs, f"link_{function.name}")]
    if not missing:
        return
    generated = core.types_of(target.rust, "", known)
    lifts = Lifts(adts, mirrors)
    theorems = [lifts.theorem(function, generated, reference, changes) for function, reference in missing]
    maps, pending = {}, list(lifts.used)
    while pending:  # a map of one type can need that of another
        name = pending.pop(0)
        if name not in maps:
            maps[name] = lifts.definition(name, generated, changes)
            pending += [used for used in lifts.used if used not in maps]
    order = prerequisites([adts[name] for name in maps], adts)
    parts = [maps[name] for name in order if not proofs or not declares(proofs, map_name(name))]
    body = "".join(f"{part}\n" for part in (*parts, *theorems))
    prints = "".join(f"#print axioms link_{function.name}\n" for function, _ in missing)
    homes = {}
    for _, reference in missing:
        if place := declaring(changes, reference):
            homes[module_name(place[1])] = None
        else:
            changes.note(f"import the Lean module that declares `{reference}` in {path}")
    imports = ["RTDB.Link.Generated", *homes]
    if proofs is None:
        lines = "".join(f"import {name}\n" for name in imports)
        changes.create(path, f"{lines}\n/-! The specifications of `{target.path}` are the definitions of `{namespace}`. -/\n\n"
                             f"namespace {section}\n\n{body}{prints}\nend {section}\n")
        return
    end = list(re.finditer(rf"^end {re.escape(section)}[ \t]*$", proofs, re.M))
    if not end:
        raise core.ScaffoldError(f"{path} has no line `end {section}`")
    tail = re.search(r"((?:^#print axioms .*\n)*)(\s*)\Z", proofs[:end[-1].start()], re.M)
    above, below = tail.start(1), tail.end(1)
    pieces = [(above, body), (below, prints if tail[1] else f"{prints}\n")]
    present = list(re.finditer(r"^import (\S+)[ \t]*\n", proofs, re.M))
    absent = "".join(f"import {name}\n" for name in imports if name not in {line[1] for line in present})
    if absent:
        pieces.append((present[-1].end() if present else 0, absent))
    changes.insert(path, pieces)


def inventory_line(target, changes, area, namespace, definitions):
    """The row of a new area in the hand-written table of link/inventory.md."""
    text = changes.need(LINK_INVENTORY)
    table = re.search(r"^\| Verus area \| Lean reference.*\n(?:\|.*\n)+", text, re.M)
    if not table:
        raise core.ScaffoldError(f"{LINK_INVENTORY} has no table `Verus area`")
    if f"\n| `{area}` |" not in table[0]:
        names = ", ".join(name for _, name in definitions)
        listed = f"{{{names}}}" if len(definitions) > 1 else names
        changes.insert(LINK_INVENTORY, [(table.end(), (
            f"| `{area}` | `{namespace.removeprefix('RTDB.')}.{listed}` over `{target.path.removeprefix('rust/crates/')}` "
            f"| {core.TODO}: how each Rust value enters. | {core.TODO}: what the link leaves to reading. |\n"))])
    changes.note("render the theorem and area tables with `python3 -B verification/rtdb/proof_index.py --write`")


# ---------------------------------------------------------------- the Verus area

def harness_files(changes, area):
    directory = f"{VERUS}/{area}"
    names = {path.relative_to(changes.root).as_posix() for path in (changes.root / directory).glob("*.rs")}
    return sorted(names | {path for path in changes.after if posixpath.dirname(path) == directory and path.endswith(".rs")})


def mounts(changes, path):
    return [(posixpath.normpath(posixpath.join(posixpath.dirname(path), included)), name)
            for included, name in MOUNT.findall(changes.read(path) or "")]


def captured(changes, area):
    """The files that an area's harness reads, as `verification/run.py` finds them."""
    pending, found = harness_files(changes, area), {}
    while pending:
        path = pending.pop(0)
        if path not in found:
            found[path] = None
            pending += [included for included, _ in mounts(changes, path)]
    return list(found)


def callers(target, changes):
    """The files of the crate that call the module by its name."""
    crate = changes.root / "rust/crates" / SHIPPED.fullmatch(target.path)["crate"] / "src"
    calls = re.compile(rf"\b{re.escape(target.stem)}::")
    found = []
    for path in sorted(crate.rglob("*.rs")):
        name = path.relative_to(changes.root).as_posix()
        if name == target.path or "tests" in path.parts or path.stem == "tests" or path.stem.endswith("_tests"):
            continue
        if calls.search(re.sub(r"//.*", "", path.read_text(encoding="utf-8"))):
            found.append(name)
    return found


def mount(target, changes):
    """The name of the module in the harness, mounted if it is not. Answers with None for one that another file mounts."""
    directory, proof = f"{VERUS}/{target.area}", f"{VERUS}/{target.area}/proof.rs"
    for path in harness_files(changes, target.area):
        for included, name in mounts(changes, path):
            if included == target.path:
                stem = PurePosixPath(path).stem
                return f"proof::{name}" if stem == "proof" else f"proof::{stem}::{name}", False
    if target.path in captured(changes, target.area):
        return None, False
    text = changes.need(proof)
    taken = set(re.findall(r"\bmod\s+(\w+)", text))
    name = target.stem
    if name in taken:
        name = f"{PurePosixPath(target.path).parent.name}_{name}".replace("-", "_")
        if name in taken:
            raise core.ScaffoldError(f"{proof} has a module `{name}`: mount {target.path} by hand")
    line = f'#[path = "{posixpath.relpath(target.path, directory)}"]\nmod {name};\n'
    present = list(re.finditer(r'^#\[path = "[^"\n]+"\]\n(?:pub(?:\([^)\n]*\))? )?mod \w+;\n', text, re.M))
    after = present[-1].end() if present else None
    if after is None:
        stop = re.search(r"^(?:mod \w+;|fn main\(\))", text, re.M)
        if not stop:
            raise core.ScaffoldError(f"{proof} has no `mod` and no `fn main()` to mount the module above")
        after, line = stop.start(), f"{line}\n"
    changes.insert(proof, [(after, line)])
    return f"proof::{name}", True


def outside(text):
    """The imports of the shipped file that a harness must stand in for."""
    text = re.sub(r"#\[cfg\((?:all\()?test\b[^\n]*\]\s*(?:mod \w+ \{.*|[^\n]*\n)", "", text, flags=re.S)
    return [line.strip() for line in re.findall(r"^\s*(?:pub(?:\([^)]*\))? )?use ([^;]+);", text, re.M)
            if line.strip().split("::")[0] not in {"vstd", "std", "core", "alloc", "self"}]


def verus(target, changes):
    """The harness, the manifest with what it requires, the law stub of a new area, and its controls."""
    directory = f"{VERUS}/{target.area}"
    manifest, laws, proof = (f"{directory}/{name}" for name in ("area.json", "laws.rs", "proof.rs"))
    new = changes.read(manifest) is None
    if new and changes.read(proof) is None:
        changes.create(laws, f"// {core.TODO}: what the decisions of `{target.stem}` give together.\n"
                             f"use crate::{target.stem}::*;\nuse vstd::prelude::*;\n\nverus! {{\n\n"
                             f"/// {core.TODO}: state a law over the contracts of `{target.stem}` under its own name, or delete it.\n"
                             f"proof fn todo_law()\n    ensures arbitrary::<bool>(),\n{{\n}}\n\n}}\n")
        changes.create(proof, "#![feature(proc_macro_hygiene)]\n\nmod laws;\n\nfn main() {}\n")
    if new:
        changes.create(manifest, json.dumps({
            "summary": f"{core.TODO}: what `{target.stem}` decides, what is proved of it, and what stays with its caller.",
            "caller_sources": [], "flags": FLAGS, "required_functions": {}, "controls": {},
        }, indent=2) + "\n")
    config = json.loads(changes.need(manifest))
    module, mounted = mount(target, changes)
    if module is None:
        prefixes = {name.rpartition("::")[0] for name, path in config["required_functions"].items() if path == target.path}
        if len(prefixes) != 1:
            changes.note(f"another file mounts {target.path}: add its functions to {manifest} by hand")
            return
        module, = prefixes
    if mounted:
        used = callers(target, changes)
        if not used:
            changes.note(f"no file of the crate calls `{target.stem}::`: name its callers in {manifest}")
        if "caller_sources" in config:
            changes.json_add(manifest, ("caller_sources",), used)
        elif used:
            changes.json_add(manifest, (), {"caller_sources": used})
        for name in outside(changes.need(target.path)):
            changes.note(f"{proof} must stand in for `use {name}`")
        if "--verify-module" in config["flags"]:
            text = changes.need(manifest)
            last = list(re.finditer(r'"--verify-module"(,\s*)"[^"]+"', text))[-1]
            changes.insert(manifest, [(last.end(), f'{last[1]}"--verify-module"{last[1]}"{module.removeprefix("proof::")}"')])

    text = changes.need(target.path)
    proved = [function for function in target.rust.of("exec") if function.contract is not None and not function.trait
              and "verifier::external" not in attributes(text, function)]
    required = {f"{module}::{function.path}": target.path for function in proved}
    if new and changes.read(laws) is not None:
        required.update({f"proof::laws::{name}": laws for name in re.findall(r"^(?:pub )?(?:proof )?fn (\w+)", changes.need(laws), re.M)})
    changes.json_add(manifest, ("required_functions",), required)
    controlled = {(item["file"], item["function"].rpartition("::")[2]) for control in config["controls"].values()
                  for item in control.get("expect", []) if "function" in item}
    controls = {}
    for function in proved:
        if (target.path, function.name) in controlled:
            continue
        flip = core.mutation(text, function)
        if not flip:
            changes.note(f"`{function.path}` has no control: no line of its body stands once and has an operator to change")
            continue
        name = f"todo_{function.path.replace('::', '_').lower()}"
        controls[name] = {
            "defect": f"{core.TODO}: what goes wrong when `{function.path}` decides this way.",
            "mutate": [{"file": target.path, "find": flip[0], "replace": flip[1]}],
            "expect": [{"file": target.path, "function": function.name, "category": "postcondition not satisfied"}],
        }
    changes.json_add(manifest, ("controls",), controls)
    if not json.loads(changes.need(manifest))["controls"]:
        changes.note(f"{manifest} has no control, which check_verus_bindings.py refuses")


# ---------------------------------------------------------------- the inventory

def usual(table, accepts, default):
    owners = Counter(row["owner"] for row in table if row["state"] == "active" and accepts(row))
    return owners.most_common(1)[0][0] if owners else default


def rows(target, changes):
    """Every row that `check_inventory.py` asks of the area and of the Lean files that this plan creates."""
    lines = changes.need(INVENTORY).splitlines()
    columns = lines[0].split("\t")
    if tuple(columns) != check_inventory.FIELDS:
        raise core.ScaffoldError(f"{INVENTORY} has other columns than check_inventory.py")
    table = [dict(zip(columns, line.split("\t"))) for line in lines[1:]]
    crate = f"rust/crates/{SHIPPED.fullmatch(target.path)['crate']}/"
    directory = f"{VERUS}/{target.area}"

    def row(path, area, tool, owner, goal):
        return dict(zip(columns, (path, area, tool, "keep", target.options.owner or owner, goal, "design", "active")))

    manifest = json.loads(changes.need(f"{directory}/area.json"))
    inputs = [*captured(changes, target.area), *manifest.get("caller_sources", []), f"{directory}/area.json"]
    held = {path.relative_to(changes.root).as_posix() for path in (changes.root / directory).rglob("*") if path.is_file()}
    held |= {path for path in changes.after if path.startswith(f"{directory}/")}
    own = [line for line in table if line["area"] == target.area and line["state"] == "active"]
    goal = own[0]["target"] if own else f"{core.TODO}: what {target.stem} decides ({target.area})"
    owner = own[0]["owner"] if own else usual(table, lambda line: line["tool"] == "verus" and line["path"].startswith(crate), OWNER)
    fresh = [row(path, target.area, "verus", owner, goal) for path in dict.fromkeys(inputs) if not path.startswith(f"{directory}/")]
    for path in sorted(held | {path for path in inputs if path.startswith(f"{directory}/")}):
        fresh.append(row(path, "-", "verus", owner, goal))
        if path in inputs:
            fresh.append(row(path, target.area, "verus", owner, goal))
    # A new area stands below the last area of its crate.
    beside = target.area if own else next((line["area"] for line in reversed(table) if line["area"] != "-" and line["path"].startswith(crate)), None)
    changes.rows(INVENTORY, fresh, ("path", "area"), after=lambda line: line["area"] == beside or line["area"] == "-" and line["path"].startswith(f"{VERUS}/{beside}/"))

    for path in [path for path in changes.changed() if path.startswith(f"{LEAN}/RTDB/") and changes.before[path] is None]:
        parent = f"{posixpath.dirname(path)}/"
        subsystem = PurePosixPath(path).relative_to(f"{LEAN}/RTDB").parts[0]
        spec = f"spec/{subsystem.lower()}.allium"
        names = re.findall(r"^(?:structure|inductive|def) (\S+)", changes.need(path), re.M)
        where = f"{spec if (changes.root / spec).is_file() else f'{core.TODO}: its spec'}; rtdb-{crate.split('/')[2]}"
        changes.rows(INVENTORY, [row(
            path, "-", "lean", usual(table, lambda line: line["path"].startswith(parent), owner),
            f"{module_name(path)} ({', '.join(names)}) [{where}]",
        )], ("path", "area"), after=lambda line: line["path"].startswith(parent))


# ---------------------------------------------------------------- the plan

def plan(target, changes):
    if not SHIPPED.fullmatch(target.path):
        raise core.ScaffoldError(f"{target.path} is not the source of a crate under rust/crates")
    if (changes.root / DEPENDENCIES / target.area).exists():
        raise core.ScaffoldError(f"{target.area} is an area of the pinned Logkeeper sources, which mounts no file of RTDB")
    try:
        specs, links = registry.load_specs(changes.root), registry.links(changes.root)
    except ValueError as problem:
        raise core.ScaffoldError(f"the Link registry is not readable: {problem}") from problem
    seed(target, changes)
    target.rust = core.read_rust(changes.need(target.path))
    if not any(function.contract is not None for function in target.rust.of("exec")):
        raise core.ScaffoldError(f"{target.path} has no function with a contract, and none can be seeded: "
                                 + "; ".join(changes.notes))
    link(target, changes, specs, links)
    target.rust = core.read_rust(changes.need(target.path))
    verus(target, changes)
    rows(target, changes)
