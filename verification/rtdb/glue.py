"""Mechanical glue: which production functions provably decide nothing.

`certify` takes the census rows and marks an open function `glue` when

  1. its body parses in the mechanical grammar of `rust_ast.BodyReader` (projection,
     construction, assignment, calls, `?`, `.await`, listed macros, and a closure where
     `Judge` says that it may stand; every branch, loop, operator, cast, index and range is
     outside that grammar),
  2. it makes its answer from what it was given, or, given nothing, hands on a call or an
     empty value: it picks no constant, also not as the argument of its answer's call. It
     does not discard a `Result`, and
  3. every function it calls, found through modules, imports and types, is verified,
     linked or itself glue, or is a listed decision-free library operation.

A callee is never found by its name alone: an impl on the type itself must show it, and an
impl on a type the source does not give is one more function that must be covered. When the source does not determine a
receiver's type, or a path does not resolve, the function stays open and `reason` on its
row says so. A call through a trait counts only when every production implementation does.
Glue is the least fixpoint: recursion certifies nothing.

A `match` and a `loop` count in one shape (`Judge.on_match`): the scrutinee is a call of a verified
function that answers an enum of ours, each arm names a variant and does glue with all that the
answer holds, only an arm leaves the loop, and a shell law that the scope lists under `answers`
names the function, the step and every variant.

Order and time are proved by nothing here. A function that holds a lock's guard across an await,
or makes a second durable write (scope `durable_writes`), is `schedule`: not covered, with its
steps proved. Glue may call it, and its basis then says on whose order it rests.

A file that holds a lock and the wake that a change under it owes counts in one shape, `LOCKED`: the
whole file is that text, so nothing else can take the lock, set the flag or skip the wake. Not shown:
that a waiter asks for its wake before it looks, and that a guard is dropped at all.

A file named `timed.rs` counts in one shape too, `TIMED`: a state that changes only by a step under its
lock, at the time read there. Only two clocks are taken, since another trait's `now` could be anything.

One body with a `match` counts too, under its own basis: a table that gives each variant its
own text, no two alike. The source shows all that there is to say about it, so it needs no
proof. `BodyReader.names_each_case` is the whole rule.

So does the port of a plan (`Judge.port`): one `match` on a request, whose every arm calls the method of
a trait of ours that has the variant's own name, gives each field to the parameter of the same name, and
hands the answer back in the reply's variant of that name. A swap shows as a wrong name. When an
implementation of the trait is not covered, the port is a reviewed shell and not glue: `r["port"]`.
"""

from __future__ import annotations

import os
import re
import tomllib
from collections import defaultdict
from pathlib import Path

from census_cache import Aside
from rust_ast import (Adt, Alias, Const, Decides, FORMAT_MACROS, Fn, Impl, Module, NAMES, TRACE_MACROS,
                      Trait, read_tree)

COVERED = ("verified", "linked", "glue")
BASIS = "mechanical: no branch, calls only covered code"
NAMES_BASIS = "mechanical: names each case, no two alike"
LOCKED_BASIS = "mechanical: a lock whose guard gives back the wake that it owes"
PORT_BASIS = ("mechanical: a port, which gives each request to the method of its own name and hands the answer back by "
              "that name; not what the method does")
TIMED_BASIS = ("mechanical: one step under a lock, at the time read there; not which step the caller names, "
               "nor that no caller keeps the time")
HELD_GUARD = "holds a guard across an await"
SECOND_WRITE = "makes a second durable write"
STEPS_PROVED = "; its steps are proved"

# Attributes that leave a function's body as written. Any other may rewrite it.
INERT_ATTRIBUTES = {
    "allow", "expect", "warn", "deny", "forbid", "inline", "must_use", "doc", "deprecated", "cold", "track_caller",
    "cfg", "cfg_attr", "instrument", "tracing::instrument", "rustfmt::skip", "clippy::allow", "no_mangle",
}
PRIMITIVES = {"bool", "char", "str", "u8", "u16", "u32", "u64", "u128", "usize", "i8", "i16", "i32", "i64", "i128",
              "isize", "f32", "f64"}
PRELUDE = {
    **{n: ("std", "option", n) for n in ("Option",)}, "Some": ("std", "option", "Option", "Some"),
    "None": ("std", "option", "Option", "None"), "Result": ("std", "result", "Result"),
    "Ok": ("std", "result", "Result", "Ok"), "Err": ("std", "result", "Result", "Err"),
    "Vec": ("std", "vec", "Vec"), "String": ("std", "string", "String"), "Box": ("std", "boxed", "Box"),
    "Default": ("std", "default", "Default"), "From": ("std", "convert", "From"), "Into": ("std", "convert", "Into"),
    "AsRef": ("std", "convert", "AsRef"), "AsMut": ("std", "convert", "AsMut"), "TryFrom": ("std", "convert", "TryFrom"),
    "TryInto": ("std", "convert", "TryInto"), "Clone": ("std", "clone", "Clone"), "Copy": ("std", "marker", "Copy"),
    "Send": ("std", "marker", "Send"), "Sync": ("std", "marker", "Sync"), "Sized": ("std", "marker", "Sized"),
    "Unpin": ("std", "marker", "Unpin"), "Drop": ("std", "ops", "Drop"), "drop": ("std", "mem", "drop"),
    "Fn": ("std", "ops", "Fn"), "FnMut": ("std", "ops", "FnMut"), "FnOnce": ("std", "ops", "FnOnce"),
    "Iterator": ("std", "iter", "Iterator"), "IntoIterator": ("std", "iter", "IntoIterator"),
    "Extend": ("std", "iter", "Extend"), "ToString": ("std", "string", "ToString"),
    "ToOwned": ("std", "borrow", "ToOwned"), "PartialEq": ("std", "cmp", "PartialEq"), "Eq": ("std", "cmp", "Eq"),
    "PartialOrd": ("std", "cmp", "PartialOrd"), "Ord": ("std", "cmp", "Ord"),
    **{n: ("std", n) for n in PRIMITIVES},
}
STD_DERIVES = {"Clone", "Copy", "Debug", "Default", "PartialEq", "Eq", "PartialOrd", "Ord", "Hash"}
# Library types whose methods reach the value they hold.
# "std:Guard" is what a lock call answers. A function that hands a guard on names its real type.
GUARDS = {"std:Guard"} | {f"{home}:{guard}" for home in ("std", "parking_lot")
                          for guard in ("MutexGuard", "RwLockReadGuard", "RwLockWriteGuard")}
DEREF = {"std:Arc", "std:Rc", "std:Box", "std:Pin", "std:Cow"} | GUARDS
COLLECTIONS = {"std:" + n for n in ("Vec", "VecDeque", "BTreeSet", "BTreeMap", "HashSet", "HashMap", "BinaryHeap",
                                    "String")}
# Building a std collection decides nothing of its own (22 Dec coordinator ruling).
BUILDING = {"extend", "insert", "push", "push_back", "push_front", "retain"}
# Taking a lock guard is a trusted library call for these locks only (assumptions.md).
POISONING_LOCKS = {"std:Mutex", "std:RwLock"}
PLAIN_LOCKS = {"parking_lot:Mutex", "parking_lot:RwLock"}
SAME_TYPE = {"clone", "cloned", "copied", "by_ref", "to_owned", "as_mut", "as_ref", "borrow", "borrow_mut", "to_vec",
             "as_slice"}
SLICE_OWN = {"len", "is_empty"}  # inherent functions of a slice that may be called by its path
RESULT, OPTION, FUTURE = ("std", "result", "Result"), ("std", "option", "Option"), ("std", "future", "Future")
UNIT = ("tuple", ())
# These pass a value on. On a constant their answer is one as well, which `closed` does not see.
STEPS = {"map", "and_then", "map_err", "ok_or", "ok_or_else", "transpose", "collect", "to_string", "copied", "cloned"}
BORROWS = ("value", "ref", "mut")  # the order in which Rust tries a method's receiver
def parts(e) -> tuple:
    """What an expression, a statement or a list of them holds: expressions, and no name of a
    field, a segment or a pattern, which may be spelled like a kind of expression."""
    if not isinstance(e, tuple) or not e:
        return ()
    if e[0] == "path" or e[0] == "lit" or e[0] == "use":
        return ()
    if e[0] == "struct":
        return tuple(v for _, v in e[2]) + (e[3],)
    if e[0] == "method":
        return e[1], e[3]
    if e[0] in ("let", "closure"):
        return (e[3],)
    if e[0] == "match":
        return e[1], tuple(body for _, _, body in e[2])
    if e[0] == "leave":
        return (e[2],)
    return e[1:] if isinstance(e[0], str) else e


ITER = ("std", "iter", "Iter")  # any iterator of the library that gives each element it was made from


# Types: ("repo", Adt, args) ("lib", path, args) ("param", name, traits) ("dyn", traits)
#        ("tuple", types) ("poison", T), the answer of a poisoning lock, ("value", Fn, T), a named
#        function passed as a value, or None when the source does not determine it.
# `traits` holds Trait objects and library trait paths. References are erased.

def lib(path, *args):
    return ("lib", path, args)


def short(ty) -> str:
    return f"{ty[1][0]}:{ty[1][-1]}" if ty and ty[0] == "lib" else ""


def show(ty) -> str:
    if ty is None:
        return "an undetermined type"
    if ty[0] == "repo":
        return ty[1].name
    return ty[1][-1] if ty[0] == "lib" else ty[1] if ty[0] == "param" else "a " + ty[0] + " type"


def known(ty) -> bool:
    """A type the source gives whole. A function pointer, which may hold a closure, is none."""
    if not ty or ty[0] not in ("repo", "lib", "tuple"):
        return False
    return ty[0] == "repo" or all(map(known, ty[1] if ty[0] == "tuple" else ty[2]))


# A locked state, word for word but for the names after `$`. The order of the fields of the turn matters: the lock
# is free before the sleepers wake. The turn's own drop is judged like any other body: it assigns what a call answers.
LOCKED = """
$shown struct $lock { state: Mutex<$held>, $wake: Notify, }
$shown struct $turn<'a> { state: MutexGuard<'a, $held>, wake: $owed<'a>, }
struct $owed<'a> { $wake: &'a Notify, due: bool, }
impl $lock {
    $shown fn new(state: $held) -> Self { Self { state: Mutex::new(state), $wake: Notify::new() } }
    $shown fn $take(&self) -> $turn<'_> { $turn { state: self.state.lock(), wake: $owed { $wake: &self.$wake, due: false } } }
    $shown fn $wait(&self) -> Notified<'_> { self.$wake.notified() }
}
impl Deref for $turn<'_> { type Target = $held; fn deref(&self) -> &$held { &self.state } }
impl DerefMut for $turn<'_> { fn deref_mut(&mut self) -> &mut $held { &mut self.state } }
impl Drop for $turn<'_> { fn drop(&mut self) { self.wake.due = self.state$place.take_wake(); } }
impl Drop for $owed<'_> { fn $free(&mut self) { if self.due { self.$wake.notify_waiters(); } } }
"""
LOCKED_USES = {"use std::ops::{Deref, DerefMut};", "use parking_lot::{Mutex, MutexGuard};",
               "use tokio::sync::{Notify, futures::Notified};"}

# A state that changes only by a step under its lock, and each step has the time that was read under that lock.
TIMED = """
$shown struct $timed<S> { state: Mutex<S>, clock: Arc<dyn $clock>, }
impl<S> $timed<S> {
    $shown fn new(state: S, clock: Arc<dyn $clock>) -> Self { Self { state: Mutex::new(state), clock } }
    $shown fn $step<R>(&self, step: impl FnOnce(&mut S, $now) -> R) -> R {
        let mut state = self.state.lock();
        let now = self.clock.now();
        step(&mut state, now)
    }
}
"""
# The two clocks whose `now` is known, each with where its file may stand and all that the file may import.
TIMED_CLOCKS = {
    ("LeaseClock", "Duration"): ("keyhome/src/", {
        "use std::{sync::Arc, time::Duration};", "use parking_lot::Mutex;", "use crate::LeaseClock;"}),
    ("Monotonic", "Tick"): ("", {
        "use std::sync::Arc;", "use parking_lot::Mutex;", "use logkeeper_contract::effects::{Monotonic, Tick};"}),
}
RUST_WORD = re.compile(r"//[^\n]*|'\w+|->|::|\$?\w+|\S")


def rust_words(text: str) -> list[tuple[str, int]]:
    """The tokens of a text without strings, each with where it starts. Comments go."""
    return [(found[0], found.start()) for found in RUST_WORD.finditer(text) if not found[0].startswith("//")]


def whole_shape(form: str) -> re.Pattern:
    out, seen = [], set()
    for word, _ in rust_words(form):
        name = word[1:]
        if word == "$shown":
            out.append(r"(?:pub (?:\( (?:super|crate) \) )?)?")
        elif word == "$place":
            out.append(r"(?:\. \w+ )*")
        elif word[0] == "$":
            out.append(f"(?P={name}) " if name in seen else rf"(?P<{name}>\w+) ")
            seen.add(name)
        else:
            out.append(re.escape(word) + " ")
    return re.compile("".join(out).replace(", \\} ", "(?:, )?\\} "))


LOCKED_SHAPE, TIMED_SHAPE = whole_shape(LOCKED), whole_shape(TIMED)


def spelled(uses) -> set[str]:
    return {" ".join(word for word, _ in rust_words(use)) for use in uses}


def whole_file(text: str, shape: re.Pattern):
    """The `use` lines of a file, the match of `shape` with all the rest, and the line of a place in that match."""
    words = rust_words(text)
    last = max((at for at, (word, _) in enumerate(words) if word == "use"), default=-1)
    body = next((at + 1 for at in range(last, len(words)) if words[at][0] == ";"), len(words)) if last >= 0 else 0
    joined, starts = "", {}
    for word, at in words[body:]:
        starts[len(joined)] = at
        joined += word + " "
    uses = [line.strip() + " ;" for line in " ".join(word for word, _ in words[:body]).split(" ;") if line.strip()]
    return set(uses), shape.fullmatch(joined), lambda at: text.count("\n", 0, starts[at]) + 1


def locked(text: str) -> set[tuple[int, str]]:
    """The (line, name) of the functions of `LOCKED` that no other rule covers, when the whole file is that text."""
    uses, shape, line = whole_file(text, LOCKED_SHAPE)
    others = uses - spelled(LOCKED_USES)
    if shape is None or spelled(LOCKED_USES) - uses or len(others) != 1 or not re.fullmatch(
            rf"use (?:super|crate)(?: :: \w+)* :: {shape['held']} ;", *others):
        return set()
    return {(line(shape.start(name)), shape[name]) for name in ("take", "wait", "free")}


def timed(path: str, text: str) -> set[tuple[int, str]]:
    """The (line, name) of the step of `TIMED`, when the whole file is that text over one of its two clocks."""
    uses, shape, line = whole_file(text, TIMED_SHAPE)
    folder, wanted = TIMED_CLOCKS.get((shape["clock"], shape["now"]), ("", None)) if shape else ("", None)
    if wanted is None or uses != spelled(wanted) or not path.startswith(folder):
        return set()
    return {(line(shape.start("step")), shape["step"])}


def snake(name: str) -> str:
    """`PutIf` as `put_if`."""
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


class Scope:
    """Where a type is written: its module, `Self`, and what each generic name stands for."""

    def __init__(self, module, self_ty=None, generics=None, impl=None):
        self.module, self.self_ty, self.generics, self.impl = module, self_ty, generics or {}, impl


class Refusal:
    """A kept `Decides`."""

    def __init__(self, reason: str):
        self.reason = reason


class Index:
    """The repository's modules, types, traits and impls."""

    def __init__(self, root: Path, files, macros, library_dirs=(), tree=None):
        """`files` are the production sources. `tree` answers a new `rust_ast.Tree` of one of them."""
        self.root, self.files, self.listed_macros = root, set(files), set(macros)
        self.tree = tree or (lambda path: read_tree((root / path).read_text(errors="replace"), self.listed_macros))
        self.fns: dict[tuple[str, int, str], list[Fn]] = defaultdict(list)
        self.crates: dict[str, Module] = {}           # crate id -> root module
        self.externs: dict[str, dict[str, object]] = {}  # crate id -> extern name -> crate id or None (library)
        self.macro_names: set[str] = set()
        self.unseen_traits: set[str] = set()          # traits a macro or a derive may implement
        self.modules: list[Module] = []
        self.found: dict = {}
        # Answers that depend on nothing but their arguments once every module is read. A refusal
        # is kept as its message. Callers change none of them.
        self.kept: dict[tuple, object] = {}
        self.library_dirs = tuple(library_dirs)
        self.read_crates()
        self.macros_ok = self.listed_macros - self.macro_names
        self.index_impls()

    # ------------------------------------------------------------ loading

    def read_crates(self):
        manifests = {}
        for path in sorted({p for f in self.files for p in map(str, Path(f).parents)}):
            manifest = self.root / path / "Cargo.toml"
            if manifest.is_file():
                manifests[path] = tomllib.loads(manifest.read_text())
        workspace = {}
        for data in manifests.values():
            workspace.update(data.get("workspace", {}).get("dependencies", {}))
        roots, by_package = {}, {}
        for path, data in manifests.items():
            if "package" not in data or path.startswith(self.library_dirs):
                continue
            package = data["package"]["name"]
            source = str(Path(path) / data.get("lib", {}).get("path", "src/lib.rs"))
            if source in self.files:
                roots[path] = source
                by_package[package] = path
            mains = [b.get("path") for b in data.get("bin", []) if b.get("path")] + ["src/main.rs"]
            mains += [str(Path(f).relative_to(path)) for f in self.files if f.startswith(f"{path}/src/bin/")]
            for main in mains:
                if str(Path(path) / main) in self.files:
                    roots[f"{path}#{main}"] = str(Path(path) / main)
        names = {}
        for package, path in by_package.items():
            names[package] = manifests[path].get("lib", {}).get("name", package).replace("-", "_")
        for crate in roots:
            path = crate.split("#")[0]
            data, externs = manifests[path], {}
            tables = [data] + list(data.get("target", {}).values())
            for table in tables:
                for section in ("dependencies", "build-dependencies"):
                    for key, spec in table.get(section, {}).items():
                        spec = spec if isinstance(spec, dict) else {}
                        if spec.get("workspace"):
                            shared = workspace.get(key, {})
                            spec = {**(shared if isinstance(shared, dict) else {}), **spec}
                        package = spec.get("package", key)
                        local = by_package.get(package)
                        if local is None and "path" in spec:
                            local = next((by_package[p] for p, n in names.items() if n == key.replace("-", "_")), None)
                        name = names[package] if package in names and "package" not in spec else key.replace("-", "_")
                        externs[name] = local
            if "#" in crate and path in roots:
                externs[names[data["package"]["name"]]] = path
            self.externs[crate] = externs
        for crate, source in roots.items():
            self.crates[crate] = self.load(Module(crate, (), source, None), source, str(Path(source).parent))

    def load(self, module: Module, source: str, directory: str) -> Module:
        """Read `source` as `module`; its child modules live under `directory`."""
        tree = self.tree(source)
        if tree is None:
            module.file = source
            module.unread += 1
            return module
        read = tree.module
        read.crate, read.path, read.parent = module.crate, module.path, module.parent
        self.macro_names |= tree.macros
        self.unseen_traits |= tree.macro_traits | (tree.derives - STD_DERIVES)
        self.adopt(read, source, directory)
        return read

    def adopt(self, module: Module, source: str, directory: str):
        """Place a module of `source`, and every module below it, in its crate."""
        module.file = source
        self.modules.append(module)
        for items in module.items.values():
            for item in items:
                if isinstance(item, (Adt, Trait)):
                    item.key = (module.crate, module.path, item.name)
        for im in module.impls:
            im.file = source
        for fn in module.fns:
            fn.file = source
            self.fns[(source, fn.line, fn.name)].append(fn)
        for name, path, child in module.children:
            child.crate, child.path = module.crate, module.path + (name,)
            if child.file is not None:
                self.adopt(child, source, f"{directory}/{name}")
                continue
            here = str(Path(source).parent)
            options = [f"{here}/{path}"] if path else [f"{directory}/{name}.rs", f"{directory}/{name}/mod.rs"]
            for option in options:
                option = os.path.normpath(option)
                if option in self.files:
                    own = Path(option).name == "mod.rs" or path
                    read = self.load(child, option, str(Path(option).parent if own else Path(option).with_suffix("")))
                    module.items[name] = [read if item is child else item for item in module.items[name]]
                    break
            else:
                module.unread += 1

    def index_impls(self):
        self.inherent: dict = defaultdict(list)     # (type head, name) -> [(Impl, Fn)]
        self.by_trait: dict = defaultdict(list)     # trait -> [Impl]
        self.of_type: dict = defaultdict(list)      # type head -> [Impl] with a trait
        self.blanket: list[Impl] = []
        self.unknown_impls: dict = defaultdict(list)  # method name -> [Fn] of impls on undetermined types
        self.implements: dict[int, object] = {}     # id(Impl) -> its Trait, library path or None
        for module in self.modules:
            for im in module.impls:
                scope = self.impl_scope(im)
                head = self.head(scope.self_ty)
                trait = self.implements[id(im)] = self.trait_of(im)
                for fns in im.fns.values():
                    for fn in fns:
                        if head is None:
                            self.unknown_impls[fn.name].append(fn)
                if im.trait is None:
                    for name, fns in im.fns.items():
                        self.inherent[(head, name)].extend((im, fn) for fn in fns)
                    continue
                self.by_trait[self.trait_key(trait)].append(im)
                if head == "param":
                    self.blanket.append(im)
                elif head is not None:
                    self.of_type[head].append(im)

    def once(self, key: tuple, compute):
        """The answer of `compute()`, or its refusal, made at most once for `key`."""
        if key not in self.kept:
            try:
                self.kept[key] = compute()
            except Decides as reason:
                self.kept[key] = Refusal(str(reason))
        answer = self.kept[key]
        if isinstance(answer, Refusal):
            raise Decides(answer.reason)
        return answer

    @staticmethod
    def trait_key(trait):
        return trait.key if isinstance(trait, Trait) else trait[-1] if trait else None

    def trait_of(self, im: Impl):
        """The Trait, or the library path, an impl implements; None when undetermined."""
        if im.trait is None or im.trait[0] != "path":
            return None
        refs = self.traits((("path", im.trait[1], ()),), Scope(im.module))
        return refs[0] if refs else None

    @staticmethod
    def head(ty):
        if ty is None:
            return None
        if ty[0] == "repo":
            return ty[1].key
        if ty[0] == "lib":
            return short(ty)
        return ty[0]

    # ------------------------------------------------------------ names

    def extern(self, crate: str, name: str):
        if name in ("std", "core", "alloc"):
            return [("std",)]
        externs = self.externs.get(crate, {})
        if name in externs:
            local = externs[name]
            return [self.crates[local]] if local else [(name,)]
        return []

    def find(self, module: Module, name: str, seen=frozenset()):
        """What `name` means in `module`: items, or library paths as tuples."""
        key = (id(module), name)
        if key in seen:
            return []
        if not seen and key in self.found:
            return self.found[key]
        inner = seen | {key}
        out = list(module.items.get(name, ()))
        for path in module.uses.get(name, ()):
            out += self.path(path, module, inner)
        if not out:
            for glob in module.globs:
                for target in self.path(glob, module, inner):
                    if isinstance(target, Module):
                        out += self.find(target, name, inner)
                    elif isinstance(target, Adt) and name in target.variants:
                        out.append(("variant", target, name))
        if not out and module.around:  # a block's own names come first
            out = self.find(module.around, name, inner)
        unique = []
        for item in out:
            if not any(item is other or (isinstance(item, tuple) and item == other) for other in unique):
                unique.append(item)
        if not seen:
            self.found[key] = unique
        return unique

    def path(self, names, module: Module, seen=frozenset()):
        """What a path means. Beyond a type or trait the rest is ("assoc", item, name)."""
        first, rest = names[0], names[1:]
        home = module
        while home.around:  # `self` and `super` start at the module, not at a block
            home = home.around
        if first == "::":
            current = self.extern(module.crate, rest[0]) if rest else []
            rest = rest[1:]
        elif first == "crate":
            current = [self.crates[module.crate]]
        elif first == "self":
            current = [home]
        elif first == "super":
            current = [home.parent] if home.parent else []
        else:
            current = self.find(module, first, seen)
            if rest:
                current = [x for x in current if not isinstance(x, (Fn, Const))]
            current = current or self.extern(module.crate, first) or ([PRELUDE[first]] if first in PRELUDE else [])
        for name in rest:
            following = []
            for item in current:
                if isinstance(item, Module):
                    if name == "super":
                        following += [item.parent] if item.parent else []
                    else:
                        following += self.find(item, name, seen)
                elif isinstance(item, Adt) and name in item.variants:
                    following.append(("variant", item, name))
                elif isinstance(item, (Adt, Alias, Trait)):
                    following.append(("assoc", item, name))
                elif isinstance(item, tuple) and item[0] not in ("variant", "assoc"):
                    following.append(item + (name,))
            current = following
        return current

    # ------------------------------------------------------------ types

    def traits(self, bounds, scope: Scope) -> tuple:
        out = []
        for bound in bounds:
            found = [x for x in self.path(tuple(s for s, _ in bound[1]), scope.module)
                     if isinstance(x, Trait) or self.is_library(x)]
            out.append(found[0] if len(found) == 1 else None)
        return tuple(out)

    @staticmethod
    def is_library(item) -> bool:
        return isinstance(item, tuple) and item[0] not in ("variant", "assoc")

    def type(self, ast, scope: Scope, depth=0):
        if ast is None or depth > 12:
            return None
        kind = ast[0]
        if kind == "tuple":
            return ("tuple", tuple(self.type(t, scope, depth + 1) for t in ast[1]))
        if kind == "slice":
            return lib(("std", "slice", "[]"), self.type(ast[1], scope, depth + 1))
        if kind in ("dyn", "impl"):
            output = None
            for bound in ast[1]:
                output = dict(bound[2]).get("Output", output)
            traits = self.traits(ast[1], scope)
            if any(t is not None and not isinstance(t, Trait) and t[-1] == "Future" for t in traits):
                return lib(FUTURE, self.type(output, scope, depth + 1))
            return ("dyn", traits)
        if kind != "path":
            return None
        segments = ast[1]
        names = tuple(s for s, _ in segments)
        args = tuple(self.type(a, scope, depth + 1) for a in segments[-1][1])
        if names[0] == "Self":
            if len(names) == 1:
                return scope.self_ty
            assoc = scope.impl.assoc.get(names[1]) if isinstance(scope.impl, Impl) and len(names) == 2 else None
            return self.type(assoc, scope, depth + 1) if assoc else None
        if names[0] in scope.generics:
            return scope.generics[names[0]] if len(names) == 1 else None
        found = [x for x in self.path(names, scope.module) if isinstance(x, (Adt, Alias)) or self.is_library(x)]
        if len(found) != 1:
            return None
        item = found[0]
        if isinstance(item, Adt):
            return ("repo", item, args)
        if isinstance(item, Alias):
            given = dict(zip(item.generics, args + (None,) * len(item.generics)))
            return self.type(item.ty, Scope(item.module, None, given), depth + 1)
        if item[-1] == "Result" and item != RESULT:
            error = lib(item[:-1] + ("Error",))
            return lib(RESULT, args[0] if args else UNIT, args[1] if len(args) > 1 else error)
        if item[-1] in ("BoxFuture", "LocalBoxFuture"):
            return lib(FUTURE, *args[-1:])
        ty = ("lib", item, args)
        if short(ty) in ("std:Pin", "std:Box") and args and short(args[0]) in ("std:Future", "std:Box"):
            return args[0]
        return ty

    def bounds(self, generics, scope: Scope) -> dict:
        return {name: ("param", name, self.traits(b, scope)) for name, b in generics.items()}

    def impl_scope(self, im: Impl) -> Scope:
        """The scope of an impl's header. It is shared: a caller that adds to it takes a copy."""
        return self.once(("impl", id(im)), lambda: self.read_impl_scope(im))

    def read_impl_scope(self, im: Impl) -> Scope:
        scope = Scope(im.module, impl=im)
        scope.generics = self.bounds(im.generics, scope)
        scope.self_ty = self.type(im.self_ty, scope)
        return scope

    def scope(self, fn: Fn) -> Scope:
        """The scope of a function's own signature and body."""
        if isinstance(fn.impl, Impl):
            held = self.impl_scope(fn.impl)
            scope = Scope(held.module, held.self_ty, held.generics, held.impl)
        else:
            scope = Scope(fn.module, impl=fn.impl)
            if isinstance(fn.impl, Trait):
                scope.generics = self.bounds(fn.impl.generics, scope)
                scope.self_ty = ("param", "Self", (fn.impl,))
        scope.generics = {**scope.generics, **self.bounds(fn.generics, scope)}
        return scope

    def callee_scope(self, fn: Fn, receiver) -> Scope:
        """The scope of a callee's signature seen from a call on `receiver`: a generic the
        receiver fixes is that type, and one it does not fix is undetermined."""
        scope = Scope(fn.module, receiver, impl=fn.impl)
        if isinstance(fn.impl, Impl):
            scope.generics = dict.fromkeys(fn.impl.generics)
            pattern = fn.impl.self_ty
            if receiver and pattern[0] == "path" and receiver[0] in ("repo", "lib"):
                for formal, actual in zip(pattern[1][-1][1], receiver[2]):
                    if formal[0] == "path" and formal[1][0][0] in scope.generics:
                        scope.generics[formal[1][0][0]] = actual
            if receiver is None:
                scope.self_ty = self.type(pattern, scope)
        elif isinstance(fn.impl, Trait):
            scope.generics = dict.fromkeys(fn.impl.generics)
        scope.generics.update(dict.fromkeys(fn.generics))
        return scope

    def result(self, fn: Fn, receiver=None):
        return self.once(("result", id(fn), receiver), lambda: self.read_result(fn, receiver))

    def read_result(self, fn: Fn, receiver):
        ty = self.type(fn.ret, self.callee_scope(fn, receiver))
        return lib(FUTURE, ty) if fn.is_async else ty

    # ------------------------------------------------------------ dispatch

    def of_trait(self, trait, name: str) -> list[Fn]:
        """Every production function a call of `name` through `trait` may run."""
        key = id(trait) if isinstance(trait, Trait) else trait
        return self.once(("trait", key, name), lambda: self.find_of_trait(trait, name))

    def find_of_trait(self, trait, name: str) -> list[Fn]:
        key = self.trait_key(trait)
        if (trait.name if isinstance(trait, Trait) else key) in self.unseen_traits:
            raise Decides(f"calls {name} through {key[-1] if isinstance(key, tuple) else key}, "
                          "which a macro or derive may implement unseen")
        out, impls = [], [im for im in self.by_trait.get(key, ()) if not self.excluded(im)]
        for im in impls + self.by_trait.get(None, []):
            fns = im.fns.get(name)
            if fns:
                out += fns
            elif isinstance(trait, Trait) and im in impls:
                out += trait.fns.get(name, [])
        out = self.running(out)
        if isinstance(trait, Trait) and not out:
            raise Decides(f"calls {trait.name}::{name}, which no production code implements")
        return out

    @staticmethod
    def running(fns) -> list[Fn]:
        """The functions with a body that production code can run."""
        return [fn for fn in fns if fn.span and not (fn.row is not None and fn.row["basis"] == "test code")]

    def excluded(self, im: Impl) -> bool:
        """An impl every function of which the census leaves out (test code)."""
        return self.once(("excluded", id(im)), lambda: self.is_excluded(im))

    @staticmethod
    def is_excluded(im: Impl) -> bool:
        fns = [fn for group in im.fns.values() for fn in group]
        return bool(fns) and all(fn.row is not None and fn.row["status"] == "out-of-scope" for fn in fns)

    def supertraits(self, traits):
        out, pending = [], list(traits)
        while pending:
            trait = pending.pop()
            if any(trait is t for t in out):
                continue
            out.append(trait)
            if isinstance(trait, Trait):
                pending += self.traits(trait.supers, Scope(trait.module))
        return out

    def methods(self, ty, name: str, argument=None):
        """The functions `name` runs on exactly `ty` (no dereference): a list, "derived"
        for a derived impl, or None when the type has no such function."""
        # Of the argument only its head is read, and only by `from`.
        source = (self.head(argument),) if name == "from" and argument is not None else None
        return self.once(("methods", ty, name, source), lambda: self.find_methods(ty, name, argument))

    def find_methods(self, ty, name: str, argument):
        if ty is None:
            return None
        if ty[0] in ("param", "dyn"):
            traits = self.supertraits(ty[-1])
            owning = [t for t in traits if isinstance(t, Trait) and name in t.fns]
            if owning:
                return [fn for t in owning for fn in self.of_trait(t, name)]
            if None in traits:
                raise Decides(f"calls {name} on a type parameter with an unresolved bound")
            return None
        head = self.head(ty)
        own = self.running(fn for _, fn in self.inherent.get((head, name), ()))
        if own:
            # Rust tries `self`, `&self`, then `&mut self`, and an inherent function is first only
            # within one of them: a trait's function that asks less of the receiver runs instead.
            return own + [fn for fn in self.trait_methods(head, name) if self.sooner(fn, own)]
        out, derived = [], ty[0] == "repo" and {"clone": "Clone", "default": "Default"}.get(name) in ty[1].derives
        shown = name != "from" or argument is None
        for im in self.of_type.get(head, []) + self.blanket:
            fns = self.implementing(im, name)
            if not fns or not self.may_cover(im, ty):
                continue
            if name == "from" and argument is not None and im.trait[1][-1][1]:
                scope = self.impl_scope(im)
                source = self.head(self.type(im.trait[1][-1][1][0], scope))
                if source not in (None, "param") and source != self.head(argument) and \
                        self.head(argument) not in ("param", "dyn"):
                    continue
                shown |= source is not None
            else:
                shown = True
            out += self.running(fns)
        if derived and not out:
            return "derived"  # coherence: no other impl of the trait covers this type
        if out and not shown:
            raise Decides(f"converts {show(argument)} into {show(ty)} by an impl the source does not show")
        return out or None

    def implementing(self, im: Impl, name: str):
        """The functions `im` gives for `name`, its trait's default when it writes none."""
        trait, fns = self.implements[id(im)], im.fns.get(name)
        return fns or (trait.fns.get(name) if isinstance(trait, Trait) else None)

    def trait_methods(self, head, name: str, trait=None) -> list[Fn]:
        """What the impls on a type give for `name`: those of `trait`, or of every trait."""
        return self.running(fn for im in self.of_type.get(head, []) + self.blanket
                            if trait is None or self.implements[id(im)] == trait
                            for fn in self.implementing(im, name) or ())

    def may_cover(self, im: Impl, ty) -> bool:
        """Whether an impl can hold for `ty`: no parameter of its type stands for one that lacks
        a trait of ours the parameter is bound by."""
        self_ty = self.impl_scope(im).self_ty
        pairs = [(self_ty, ty)]
        if self_ty[0] in ("repo", "lib") and self_ty[0] == ty[0] and len(self_ty[2]) == len(ty[2]):
            pairs = zip(self_ty[2], ty[2])
        return all(self.may_have(im, trait, held) for param, held in pairs
                   if param and held and param[0] == "param" and held[0] in ("repo", "lib")
                   for trait in self.supertraits(param[-1]))

    def may_have(self, im: Impl, trait, ty) -> bool:
        """Whether an impl other than `im` may give `trait` to `ty`."""
        return not isinstance(trait, Trait) or trait.name in self.unseen_traits or any(
            other is not im and self.head(self.impl_scope(other).self_ty) in (None, "param", self.head(ty))
            for other in self.by_trait.get(trait.key, []) + self.by_trait.get(None, []))

    def may_be_for(self, im: Impl, ty, argument) -> bool:
        """Whether an impl on a type the source does not give can be one for `ty`.

        The name of its type may be an alias of anything, so a different name rules out nothing.
        The orphan rule of Rust does. An inherent impl is for a type of its own crate. An impl of
        a trait of another crate has a type of its own crate as `Self` or as an argument of the
        trait. And where it writes that argument, the call gives the same one. A type of the call
        that is not known rules out nothing."""
        crate, trait = im.module.crate, self.implements[id(im)]
        if im.trait is None:
            return self.may_be_local(ty, crate)
        if trait is None:
            return True
        given = im.trait[1][-1][1]
        if len(given) == 1 and argument is not None:
            wrote = self.head(self.type(given[0], self.impl_scope(im)))
            if wrote not in (None, "param") and self.head(argument) not in (wrote, "param", "dyn"):
                return False
        if isinstance(trait, Trait) and trait.key[0] == crate:
            return True
        return self.may_be_local(ty, crate) or bool(given) and (
            len(given) > 1 or self.may_be_local(argument, crate))

    def may_be_local(self, ty, crate: str) -> bool:
        """Whether the orphan rule may take `ty` for a type of `crate`. References are erased, and
        a `Box` or a `Pin` counts as what it holds."""
        if ty is None or ty[0] not in ("repo", "lib"):
            return True
        if ty[0] == "repo":
            return ty[1].key[0] == crate
        return short(ty) in ("std:Box", "std:Pin") and (not ty[2] or any(self.may_be_local(t, crate) for t in ty[2]))

    @staticmethod
    def sooner(fn: Fn, own) -> bool:
        """Whether Rust tries a trait's method `fn` before the inherent functions `own`."""
        least = min(BORROWS.index(f.receiver) if f.receiver in BORROWS else len(BORROWS) for f in own)
        return bool(fn.receiver) and (fn.receiver == "typed" or BORROWS.index(fn.receiver) < least)

    def undetermined(self, name: str, ty=None, argument=None) -> list[Fn]:
        """The functions of this name on types the source does not give. One of them may be what
        a call on `ty` runs, so each must count, but for those that `may_be_for` rules out. None
        shows what the call runs: that takes an impl on the type itself. Beside an inherent
        function of `ty` only a trait's can run: a second inherent one of the name does not
        compile. `argument` is the type that the call gives to the trait: the source of a `from`."""
        fns = [fn for fn in self.running(self.unknown_impls.get(name, ())) if self.may_be_for(fn.impl, ty, argument)]
        own = ty and ty[0] in ("repo", "lib") and self.running(
            fn for _, fn in self.inherent.get((self.head(ty), name), ()))
        return [fn for fn in fns if fn.impl.trait is not None and self.sooner(fn, own)] if own else fns


class Judge:
    """Types one parsed body and collects the functions it calls, or raises Decides."""

    def __init__(self, index: Index, config: dict, fn: Fn):
        self.x, self.config, self.fn = index, config, fn
        self.scope = index.scope(fn)
        self.calls: list[Fn] = []
        # The same calls for `writes`: each group is one call and all that it may run, or the
        # ("either", groups of each arm) of a match. A loop's groups stand twice.
        self.groups: list = []
        self.ran: list[Fn] = []  # what the last call of our own runs
        self.locked = False  # whether a guard made in this statement still lives
        self.order: str | None = None  # why the order of this body is not proved
        self.fixed: set[str] = set()  # locals bound to a value fixed in code
        self.unmade: set[str] = set()  # locals that only the code makes, also through calls
        self.behind: list[Fn] = []  # what stands behind a port
        self.locals: dict[str, object] = {}
        for pattern, ast in fn.params:
            if pattern == "self":
                self.locals["self"] = self.x.type(ast, self.scope) if ast else self.scope.self_ty
            else:
                self.bind(pattern, self.x.type(ast, self.scope))
        ret = self.x.type(fn.ret, self.scope)
        self.ret = ret
        self.outcome = ret[2][0] if ret and short(ret) == "std:Future" and ret[2] else ret

    def judge(self, block) -> list[Fn]:
        """The functions that a body calls. A table of names calls none."""
        strange = [a for a in self.fn.attrs if a not in INERT_ATTRIBUTES and not a.startswith(("verifier", "verus"))]
        if strange:
            raise Decides(f"carries #[{strange[0]}], which may rewrite its body")
        if block == NAMES:
            return self.calls
        if block[0] == "port":
            self.port(*block[1:])
            return self.calls
        if block[2] is None or block[2][0] != "async":  # on_async judges its own answer
            self.answer(block)
        self.block(block, self.outcome if self.fn.is_async else self.ret)
        if block[2] is None or block[2][0] != "async":
            self.given(block, bool(self.fn.params))
        return self.calls

    def answer(self, block, around=frozenset()):
        """Refuse an answer the code fixes: a constant, or success with nothing done.
        `around` holds the locals outside the block whose value the code fixes."""
        _, statements, tail = block
        statements = [s for s in statements if s[0] != "use"]
        if tail is None:
            if not statements:
                raise Decides("does nothing")
            return
        fixed = {n for s in statements if s[0] == "let" and s[1][0] == "bind" and self.closed(s[3], around) for n in [s[1][1]]} | around
        if not self.closed(tail, fixed):
            return
        if tail == ("tuple", ()) or (tail[0] == "call" and tail[1][1][-1][0] == "Ok" and tail[2] == (("tuple", ()),)):
            if any(s[0] == "expr" for s in statements) or any(s[0] == "let" and not self.closed(s[3], fixed)
                                                             for s in statements):
                return
            raise Decides("answers success without doing anything")
        raise Decides("answers a constant fixed in code")

    def given(self, block, input: bool):
        """Refuse an answer that only the code makes, also through calls. With an `input` the
        answer must be made from it, since what ignores it always answers the same. Without
        one a function may hand on a call or build an empty value, but it picks no value."""
        _, statements, tail = block
        if tail is None or tail == UNIT:
            return
        done = self.outcome == UNIT or self.outcome is None and self.fn.ret in (None, UNIT) or \
            short(self.outcome) in ("std:Result", "std:Option") and self.outcome[2][:1] == (UNIT,)
        if done and not (tail[0] == "call" and tail[1][1][-1][0] == "Err"):
            return  # what it calls is its work, and it has no other answer
        live = self.live(statements, self.locals.keys() - self.fixed)
        if self.reads(tail, live):
            return
        if input:
            raise Decides("answers what the code fixes, whatever it is given")
        needed, parts = self.names_in(tail), [tail]
        for s in reversed(statements):
            if s[0] != "use" and (needed & self.names(s[1]) if s[0] == "let" else needed & self.names_in(s[1:])):
                parts.append(s[1:] if s[0] != "let" else s[3])
                needed |= self.names_in(parts[-1])
        if any(self.picks(part) for part in parts):
            raise Decides("answers a call on values fixed in code")

    def live(self, statements, live) -> set[str]:
        """The locals made from one of `live` after `statements`. A statement that reads one
        may also put it into any other local that it names."""
        live = set(live)
        for s in statements:
            if s[0] == "let":
                made = self.reads(s[3], live)
                live = live | self.names_in(s[3]) | self.names(s[1]) if made else live - self.names(s[1])
            elif s[0] != "use" and self.reads(s[1:], live):
                live |= self.names_in(s[1:])
        return live

    @classmethod
    def names_in(cls, e) -> set[str]:
        """The names of one segment that an expression may read as a local."""
        if not isinstance(e, tuple):
            return set()
        if e[:1] == ("path",):
            return {e[1][0][0]} if len(e[1]) == 1 else set()
        return set().union(*(cls.names_in(part) for part in parts(e)))

    @classmethod
    def picks(cls, e) -> bool:
        """Whether an expression holds a value that the code picks: a literal, a constant, a
        text or a variant. An empty value and the call of a function pick none."""
        if not isinstance(e, tuple) or not e:
            return False
        if e[0] == "lit":
            return True
        if e[0] == "path":
            return e[1][-1][0] not in ("None", "PhantomData") and e[1][-1][0][:1].isupper()
        if e[0] in ("call", "struct"):
            names = [s for s, _ in (e[1][1] if e[0] == "call" else e[1][0])]
            if names[-1][:1].isupper() and (names[-1] == "Err" or len(names) > 1 and names[-2][:1].isupper()):
                return True  # which variant it is
            return any(cls.picks(part) for part in (e[2] if e[0] == "call" else parts(e)))
        if e[0] == "macro":
            return bool(e[3]) or cls.picks(e[2])
        return any(cls.picks(part) for part in parts(e))

    def closed(self, e, fixed) -> bool:
        """Whether an expression uses nothing the function was given or called for."""
        kind = e[0]
        if kind == "lit":
            return True
        if kind == "path":
            name = e[1][0][0]
            return name in fixed or not (len(e[1]) == 1 and (name in self.locals or name[:1].islower() or name[:1] == "_"))
        if kind in ("ref", "deref"):
            return self.closed(e[1], fixed)
        if kind in ("tuple", "array"):
            return all(self.closed(p, fixed) for p in e[1])
        if kind == "struct":
            return all(self.closed(v, fixed) for _, v in e[2]) and (e[3] is None or self.closed(e[3], fixed))
        if kind == "call":
            return e[1][1][-1][0][:1].isupper() and all(self.closed(a, fixed) for a in e[2])
        if kind == "block":
            return not e[1] and e[2] is not None and self.closed(e[2], fixed)
        return False

    # ------------------------------------------------------------ statements

    def bind(self, pattern, ty):
        kind = pattern[0]
        if kind == "bind":
            self.locals[pattern[1]] = ty
        elif kind == "tuple":
            parts = ty[1] if ty and ty[0] == "tuple" and len(ty[1]) == len(pattern[1]) else [None] * len(pattern[1])
            for part, t in zip(pattern[1], parts):
                if part:
                    if part == ("wild",) and t and (t[0] == "poison" or short(t) in ("std:Result", "std:Future")):
                        raise Decides("discards a value that may be an error")
                    self.bind(part, t)
        elif kind == "array":
            for part in pattern[1]:
                if part:
                    self.bind(part, ty[2][0] if short(ty) == "std:[]" and ty[2] else None)
        elif kind == "fields":
            fields = self.fields(ty) if ty and ty[0] == "repo" and ty[1].kind == "struct" else {}
            for name, part in pattern[2]:
                self.bind(part, fields.get(name))

    @classmethod
    def names(cls, pattern) -> set:
        """The locals that a pattern binds."""
        if pattern[0] == "bind":
            return {pattern[1]}
        parts = pattern[1] if pattern[0] in ("tuple", "array") else [p for _, p in pattern[2]] if pattern[0] == "fields" else ()
        return set().union(*(cls.names(p) for p in parts if p))

    def block(self, block, want=None):
        outer, module, fixed = dict(self.locals), self.scope.module, set(self.fixed)
        unmade = set(self.unmade)
        _, statements, tail = block
        locked = self.locked
        for s in statements:
            self.locked = locked  # what a statement does not name ends with it
            if s[0] == "use":
                self.enter(s[1])
            elif s[0] == "let":
                ty = self.x.type(s[2], self.scope) if s[2] else None
                value = self.eval(s[3], ty)
                if s[1] == ("wild",) or (s[1][0] == "bind" and s[1][1].startswith("_")):
                    self.discard(s[3], value)
                made = self.reads(s[3], self.locals.keys() - self.unmade)
                self.bind(s[1], ty or value)
                constant = self.closed(s[3], self.fixed)
                self.unmade -= self.names(s[1]) | (self.names_in(s[3]) if made else set())
                if not made:
                    self.unmade |= self.names(s[1])
                self.fixed -= self.names(s[1])
                if constant:
                    self.fixed |= self.names(s[1])
            elif s[0] == "assign":
                place = self.eval(s[1])
                if self.closed(s[2], self.fixed):
                    raise Decides("sets a value fixed in code")
                if not self.reads(s[2], self.locals.keys() - self.unmade):
                    raise Decides("sets what only the code makes")
                self.eval(s[2], place)
            else:
                self.discard(s[1], self.eval(s[1]))
                if self.reads(s[1], self.locals.keys() - self.unmade):
                    self.unmade -= self.names_in(s[1])
        self.locked = locked
        ty = self.eval(tail, want) if tail else UNIT
        self.locals, self.scope.module, self.fixed, self.unmade = outer, module, fixed, unmade
        return ty

    def enter(self, named: Module):
        """Read the names of a block with its own `use` lines, before those around it."""
        around = self.scope.module
        named.crate, named.path, named.parent, named.around = around.crate, around.path, around.parent, around
        for glob in named.globs:
            # A library's glob may hide a name of the module, and the source does not show which.
            targets = self.x.path(glob, named)
            if not targets or not all(isinstance(t, (Module, Adt)) for t in targets):
                raise Decides("brings in names that the source does not show")
        self.scope.module = named

    @staticmethod
    def discard(e, ty):
        """Refuse to drop an error, or a future or iterator nothing runs, or a call's unknown answer."""
        if ty is None and e[0] not in ("path", "field") or ty and (
                ty[0] == "poison" or short(ty) in ("std:Result", "std:Future", "std:Iter")):
            raise Decides("discards a value that may be an error")

    # ------------------------------------------------------------ expressions

    def eval(self, e, want=None):
        return getattr(self, "on_" + e[0])(e, want)

    def on_lit(self, e, want):
        return lib(("std", "str")) if e[1].endswith(('"', "#")) else want or lib(("std", "number"))

    def on_ref(self, e, want):
        return self.eval(e[1], want)

    def on_deref(self, e, want):
        ty = self.eval(e[1])
        if ty is None:
            raise Decides("dereferences a value whose type the source does not give")
        if short(ty) in DEREF and ty[2]:
            return ty[2][0]
        if ty[0] == "repo" and (fns := self.x.methods(ty, "deref")):
            self.require(fns)
            self.require(self.x.undetermined("deref"))
            return None
        return ty

    def on_tuple(self, e, want):
        wants = want[1] if want and want[0] == "tuple" and len(want[1]) == len(e[1]) else [None] * len(e[1])
        return ("tuple", tuple(self.eval(p, w) for p, w in zip(e[1], wants)))

    def on_array(self, e, want):
        types = [self.eval(p, want[2][0] if want and want[0] == "lib" and want[2] else None) for p in e[1]]
        return lib(("std", "slice", "[]"), types[0] if types else None)

    def on_block(self, e, want):
        return self.block(e, want)

    def on_async(self, e, want):
        outer = self.outcome
        self.outcome = want[2][0] if want and short(want) == "std:Future" and want[2] else None
        self.answer(e[1])
        ty = self.block(e[1], self.outcome)
        self.given(e[1], bool(self.fn.params))
        self.outcome = outer
        return lib(FUTURE, ty)

    # ------------------------------------------------------------ closures

    def on_closure(self, e, want):
        raise Decides("has a closure that it does not hand to a call which runs it on every value")

    def closure(self, e, types, want=None, whole=False):
        """The answer of a closure whose arguments have `types`, judged like a function's body:
        no branch, only covered calls, and an answer made from something it was given. With
        `whole` that is its argument, so that an error is wrapped and never replaced."""
        _, params, ret, body = e
        if len(params) != len(types):
            raise Decides("has a closure whose arguments the source does not give")
        outer, outcome, fixed = dict(self.locals), self.outcome, set(self.fixed)
        for (pattern, ast), given in zip(params, types):
            ty, names = self.x.type(ast, self.scope) or given, self.names(pattern)
            if whole and not self.derives(body, names):
                raise Decides("replaces an error by one that does not hold it")
            if not self.reads(body, names):
                self.discard(("call",), ty)
            self.bind(pattern, ty)
            self.fixed -= names
        self.outcome = want = self.x.type(ret, self.scope) if ret else want
        self.answer(body, frozenset(self.fixed))
        if not self.derives(body, self.locals.keys() - self.fixed):
            raise Decides("answers a constant fixed in code")
        ty = self.block(body, want)
        self.locals, self.outcome, self.fixed = outer, outcome, fixed
        return want or ty

    @classmethod
    def uses(cls, e, name) -> bool:
        """Whether an expression reads the local `name`, which no `let` in it hides."""
        if not isinstance(e, tuple):
            return False
        if e[:1] == ("block",) and any(s[0] == "let" and name in cls.names(s[1]) for s in e[1]):
            return False
        if e[:2] == ("path", ((name, ()),)):
            return True
        if e[:1] == ("macro",) and re.search(r"(?<!\{)(?:\{\{)*\{" + re.escape(name) + r"\b", e[3] or ""):
            return True
        return any(cls.uses(part, name) for part in parts(e))

    @classmethod
    def reads(cls, e, names) -> bool:
        return any(cls.uses(e, name) for name in names)

    @classmethod
    def derives(cls, block, names) -> bool:
        """Whether a block's answer is made from one of `names`, also through its own locals.
        A call on constants is a constant here. A block that answers nothing has none."""
        names = set(names)
        for s in block[1]:
            if s[0] == "let":
                made = cls.reads(s[3], names)
                names -= cls.names(s[1])
                if made:
                    names |= cls.names(s[1])
        return block[2] in (None, UNIT) or cls.reads(block[2], names)

    def applied(self, e, given, want=None, whole=False):
        """The answer of `e`, a closure or a named function, run on a value of type `given`."""
        if e[0] == "closure":
            return self.closure(e, [given], want, whole)
        if e[0] != "path" or (len(e[1]) == 1 and e[1][0][0] in self.locals):
            raise Decides("applies something other than a closure or a named function")
        if e[2] is None:
            name = e[1][-1][0]
            kind, found = self.target(e[1])
            if kind == "build":
                return found[0]
            if kind == "library" and name[:1].isupper():
                return {"Some": lib(OPTION, given)}.get(name)
            if kind == "member" and found[0] and name == "from" and not self.x.inherent.get((self.x.head(found[0]), name)):
                self.convert(given, found[0])
                return found[0]
            if kind == "library" and found[0] == "std" and name in ("from", "into"):
                target = want if found[-2] in ("From", "Into") else ("lib", found[:-1], ())
                self.convert(given, target)
                return target
            listed = kind == "library" and name in self.config.get("methods", ()) and name != "into"
            if listed or (kind == "member" and self.x.methods(found[0], name) == "derived"):
                return self.method_on(given, name, (), want)
        answer = self.eval(e)
        return answer[2] if answer and answer[0] == "value" else None

    def mapped(self, ty, kind, name, e, want):
        """`map` and `and_then` of an Option or a Result: what `?` does, spelled out. An
        absent value stays absent and an error stays the same error."""
        held, rest = ty[2][0] if ty[2] else None, tuple(ty[2][1:])
        same = want if want and short(want) == kind and len(want[2]) == len(ty[2]) else None
        if name == "map":
            return ("lib", ty[1], (self.applied(e, held, same[2][0] if same else None), *rest))
        answer = self.applied(e, held, same)
        return answer if answer and short(answer) == kind else same

    def absent(self, ty, name, e, want):
        """`ok_or` and `ok_or_else` name the error of an absent value. The error must be made
        from something: which constant stands for an absence is a decision."""
        inner = want[2] if want and short(want) == "std:Result" and len(want[2]) == 2 else (None, self.error())
        if name == "ok_or":
            if not self.reads(e, self.locals.keys() - self.fixed):
                raise Decides("answers an error fixed in code for an absent value")
            error = self.eval(e, inner[1])
        elif e[0] == "closure":
            error = self.closure(e, [], inner[1])
        else:  # a named function is given nothing, so what it answers is fixed as well
            raise Decides("answers an error fixed in code for an absent value")
        return lib(RESULT, ty[2][0] if ty[2] else None, error)

    def collected(self, want):
        """The target of `collect` when it keeps every element in its order. A map or a set
        drops elements, and an unknown target may be one."""
        inner = want
        if want and short(want) in ("std:Result", "std:Option") and want[2]:
            inner = want[2][0]  # ends at the first error, as `?` does
        if inner and short(inner) in ("std:Arc", "std:Rc", "std:Box") and inner[2] and short(inner[2][0]) == "std:[]":
            return want
        if short(inner) not in ("std:Vec", "std:VecDeque"):
            raise Decides("collects into something that may drop an element")
        return want

    def fields(self, ty) -> dict:
        adt, args = ty[1], ty[2]
        given = dict(zip(adt.generics, args + (None,) * len(adt.generics)))
        scope = Scope(adt.module, ty, given)
        return {name: self.x.type(ast, scope) for name, ast in adt.fields.items()}

    def on_field(self, e, want):
        ty = self.eval(e[1])
        for _ in range(8):
            if ty is None:
                return None
            if ty[0] == "tuple":
                return ty[1][int(e[2])] if e[2].isdigit() and int(e[2]) < len(ty[1]) else None
            if ty[0] == "repo":
                if e[2] in ty[1].fields:
                    return self.fields(ty).get(e[2])
                ty = self.step(ty)
            elif short(ty) in DEREF and ty[2]:
                ty = ty[2][0]
            else:
                return None
        return None

    def step(self, ty):
        """The target of a repository type's `Deref`, whose `deref` runs unseen here."""
        for im in self.x.of_type.get(self.x.head(ty), ()):
            if "deref" in im.fns and "Target" in im.assoc:
                self.require(im.fns["deref"])
                scope = self.x.callee_scope(im.fns["deref"][0], ty)
                return self.x.type(im.assoc["Target"], scope)
        return None

    def on_path(self, e, want):
        segments, qself = e[1], e[2]
        name = segments[-1][0]
        if qself is None and len(segments) == 1 and name in self.locals:
            return self.locals[name]
        if qself is not None:
            raise Decides(f"names an associated item ({name}) through a qualified path")
        kind, found = self.target(segments)
        if kind == "fn":
            self.require(found)
            return ("value", found[0], self.x.result(found[0]))
        if kind == "const":
            ty = self.x.type(found.ty, Scope(found.module))
            if not known(ty):
                raise Decides(f"names {found.name}, a constant that holds code or whose type the source does not give")
            return ty
        if kind == "build":
            return found[0]
        if kind == "library" and name[:1].isupper():
            return want if name == "None" else None
        if kind == "member" and name.isupper():
            return None  # an associated constant
        if kind == "member":
            ty, fns = found
            fns = self.x.methods(ty, name)
            if not self.x.inherent.get((self.x.head(ty), name)):
                self.require(self.x.undetermined(name, ty))
            if isinstance(fns, list):
                self.require(fns)
                return ("value", fns[0], self.x.result(fns[0], ty))
        raise Decides(f"passes {name}, which the source does not resolve to covered code")

    def target(self, segments):
        """What a value path names: ("fn", [Fn]) ("const", Const) ("build", (type, fields))
        ("member", (type, None)) ("trait", (Trait or path, name)) ("library", path)."""
        names = tuple(s for s, _ in segments)
        label = "::".join(names)
        first = names[0]
        if first in ("Self", *self.scope.generics) and len(names) <= 2:
            ty = self.scope.self_ty if first == "Self" else self.scope.generics[first]
            if len(names) == 1:
                if ty and ty[0] == "repo":
                    return "build", (ty, self.fields(ty))
                raise Decides(f"builds {label}, whose type the source does not give")
            if ty and ty[0] == "repo" and names[1] in ty[1].variants:
                return "build", self.variant(ty, names[1])
            return "member", (ty, None)
        found = self.x.path(names, self.scope.module)
        if not found:
            raise Decides(f"names {label}, which the source does not resolve")
        values = [f for f in found if not isinstance(f, (Module, Trait))]
        if values and all(isinstance(f, Fn) for f in values):
            return "fn", values
        if len(values) != 1:
            raise Decides(f"names {label}, which has more than one meaning")
        item = values[0]
        if isinstance(item, Const):
            return "const", item
        args = lambda n: tuple(self.x.type(a, self.scope) for a in segments[n][1]) if len(segments) >= -n else ()
        if isinstance(item, Adt):
            ty = ("repo", item, args(-1))
            return "build", (ty, self.fields(ty))
        if isinstance(item, Alias):
            ty = self.x.type(("path", segments, ()), self.scope)
            if ty and ty[0] == "repo":
                return "build", (ty, self.fields(ty))
            raise Decides(f"builds {label}, whose type the source does not give")
        if item[0] == "variant":
            return "build", self.variant(("repo", item[1], args(-2)), item[2])
        if item[0] == "assoc":
            owner, name = item[1], item[2]
            if isinstance(owner, Trait):
                return "trait", (owner, name)
            ty = self.x.type(("path", segments[:-1], ()), self.scope)
            if ty and ty[0] == "repo" and name in ty[1].variants:
                return "build", self.variant(ty, name)
            return "member", (ty, None)
        return "library", item

    def variant(self, ty, name):
        shape, fields = ty[1].variants[name]
        given = dict(zip(ty[1].generics, ty[2] + (None,) * len(ty[1].generics)))
        scope = Scope(ty[1].module, ty, given)
        return ty, {n: self.x.type(a, scope) for n, a in fields.items()}

    def on_struct(self, e, want):
        (segments, qself), fields, base = e[1], e[2], e[3]
        if qself is not None:
            raise Decides("builds a type through a qualified path")
        kind, found = self.target(segments)
        if kind == "build":
            ty, wants = found
        elif kind == "library":
            ty, wants = None, {}
        else:
            raise Decides(f"builds {segments[-1][0]}, which is not a type")
        for name, value in fields:
            self.eval(value, wants.get(name))
        if base is not None:
            self.eval(base, ty)
        if ty and want and want[0] == "repo" and want[1] is ty[1]:
            return want
        return ty

    def on_macro(self, e, want):
        name, args, text = e[1], e[2], e[3]
        if name not in self.x.macros_ok:
            raise Decides(f"expands {name}!, which the repository also defines")
        types = [self.eval(a) for a in args]
        if name in FORMAT_MACROS:
            shown = [(t, a) for t, a in zip(types, args) if a[0] != "lit"][1 if name.startswith("write") else 0:]
            for inline in re.findall(r"(?<!\{)(?:\{\{)*\{([A-Za-z_]\w*)", text or ""):
                if inline in self.locals:
                    shown.append((self.locals[inline], ("path", ((inline, ()),), None)))
            for ty, _ in shown:
                self.formatted(ty)
            return lib(("std", "string", "String")) if name == "format" else lib(RESULT, UNIT, lib(("std", "fmt", "Error")))
        if name in TRACE_MACROS:
            return UNIT
        return lib(("std", "vec", "Vec"), types[0] if types else None) if name == "vec" else lib(("std", "str"))

    def formatted(self, ty):
        """Formatting runs the value's own Display or Debug."""
        if ty is None or ty[0] in ("param", "dyn", "value", "poison"):
            raise Decides("formats a value whose type the source does not give")
        for part in ty[1] if ty[0] == "tuple" else ty[2]:
            self.formatted(part)
        if ty[0] == "repo":
            fns = self.x.methods(ty, "fmt")
            self.require(self.x.undetermined("fmt", ty))
            if isinstance(fns, list):
                self.require(fns)
            elif not ty[1].derives & {"Debug", "Error", "Display"}:
                raise Decides(f"formats {ty[1].name}, whose formatting the source does not show")

    # ------------------------------------------------------------ propagation

    @staticmethod
    def is_call(e) -> bool:
        return e[0] in ("call", "method") or (e[0] == "await" and e[1][0] in ("call", "method"))

    def on_await(self, e, want):
        if e[1][0] not in ("call", "method", "async"):
            raise Decides("awaits a value it did not call")
        ty = self.eval(e[1])
        if self.locked or any(map(self.guards, self.locals.values())):
            self.order = HELD_GUARD
        return ty[2][0] if ty and short(ty) == "std:Future" and ty[2] else None

    @classmethod
    def guards(cls, ty) -> bool:
        """Whether a value is, or visibly holds, the guard of a lock."""
        if not ty or ty[0] not in ("lib", "tuple", "poison", "repo"):
            return False
        if ty[0] == "poison":
            return cls.guards(ty[1])
        return ty[0] == "lib" and ty[1][-1].endswith("Guard") or any(map(cls.guards, ty[1] if ty[0] == "tuple" else ty[2]))

    # ------------------------------------------------------------ what a step answered

    def on_match(self, e, want):
        _, asked, arms = e
        self.ran = []
        ty = self.eval(asked, None)
        call = asked[1] if asked[0] == "try" else asked
        name = call[2] if call[0] == "method" else call[1][1][-1][0]
        if not self.ran or any(fn.name != name or fn.row is None or fn.row["status"] not in ("verified", "linked")
                               for fn in self.ran):
            raise Decides("branches with match on what no verified step answered")
        if not ty or ty[0] != "repo" or not ty[1].variants:
            raise Decides("branches with match on an answer that is no enum of ours")
        self.bound_by_law(name, ty[1], [path[-1] for path, _, _ in arms])
        types, either = [], []
        for path, pattern, body in arms:
            found = self.x.path(path, self.scope.module)
            if found != [("variant", ty[1], path[-1])]:
                raise Decides(f"has an arm for {'::'.join(path)}, which is no variant of the step's answer")
            outer, fixed, groups = dict(self.locals), set(self.fixed), self.groups
            self.groups = []
            fields = self.variant(ty, path[-1])[1]
            for field, part in pattern[2] if pattern else ():
                self.bind(part, fields.get(field))
                self.fixed -= self.names(part)
                if not all(self.uses(body, held) for held in self.names(part)):
                    raise Decides("passes over a part of what the step answered")
            told = body[2] if body[0] == "leave" else body
            if told not in (None, UNIT) and not (told[0] == "call" and told[2] == (UNIT,)) and self.closed(told, self.fixed):
                raise Decides("answers a constant fixed in code in an arm")
            answer = self.eval(body, want)
            if body[0] != "leave":
                types.append(answer)
            either.append(self.groups)
            self.locals, self.fixed, self.groups = outer, fixed, groups
        self.groups.append(("either", either))
        return UNIT if not types else types[0] if all(repr(t) == repr(types[0]) for t in types) else None

    def on_leave(self, e, want):
        if e[2] is not None:
            self.eval(e[2], self.outcome if e[1] == "return" else None)
        return UNIT

    def on_loop(self, e, want):
        groups, self.groups = self.groups, []
        self.block(e[1])
        self.groups = groups + self.groups * 2  # a write of a loop may come a second time
        return want or UNIT

    def port(self, asked, arms):
        """Judge the arms of a port. Each is `Reply::Name(port.name(..).await)` for the request `Name`."""
        params = {p[1] for p, _ in self.fn.params if p[0] == "bind"}
        call, reply = self.locals.get(asked), self.outcome
        if asked not in params or not self.fn.is_async or any(
                not ty or ty[0] != "repo" or not ty[1].variants for ty in (call, reply)):
            raise Decides("branches with match")
        through, seen = None, []
        for path, fields, body in arms:
            name = path[-1]
            if self.x.path(path, self.scope.module) != [("variant", call[1], name)]:
                raise Decides(f"has an arm for {'::'.join(path)}, which is no variant of the request")
            seen.append(name)
            given = self.variant(call, name)[1]
            if sorted(fields) != sorted(given):
                raise Decides(f"names other fields than {name} has")
            if params & set(fields):
                raise Decides(f"has a parameter and a field of one name in {name}")
            match body:
                case ("call", ("path", segments, None), (("await", ("method", ("path", ((port, ()),), None), method, args, ())),)):
                    pass
                case _:
                    raise Decides(f"does more for {name} than one awaited call, whose answer it hands back")
            if self.x.path([s for s, _ in segments], self.scope.module) != [("variant", reply[1], name)]:
                raise Decides(f"answers {name} with {segments[-1][0]}")
            if method != snake(name):
                raise Decides(f"calls {method} for {name}")
            if port not in params - {asked} or through not in (None, port):
                raise Decides("calls more than one parameter, or none")
            through, ty = port, self.locals[port]
            traits = [t for t in self.x.supertraits(ty[-1]) if isinstance(t, Trait) and method in t.fns] \
                if ty and ty[0] in ("param", "dyn") else []
            if len(traits) != 1 or len(traits[0].fns[method]) != 1:
                raise Decides(f"calls {method} through no trait of ours that declares it")
            wanted = [p[1] if p[0] == "bind" else None for p, _ in traits[0].fns[method][0].params if p != "self"]
            handed = [self.handed(a, fields) for a in args]
            if handed != wanted or not set(handed) <= (params - {asked, port}) | set(fields):
                raise Decides(f"gives {method} other things than what its parameters name")
            if not set(fields) <= set(handed):
                raise Decides(f"leaves out a field of {name}")
            outer = dict(self.locals)
            self.locals.update(given)
            self.eval(body, reply)
            self.locals = outer
            self.behind += self.x.of_trait(traits[0], method)
        if sorted(seen) != sorted(call[1].variants):
            raise Decides("does not have one arm for each request")

    @staticmethod
    def handed(e, fields) -> str | None:
        """The name that an argument passes on: itself, by `&`, or a field's clone."""
        if e[0] == "ref":
            e = e[1]
        elif e[0] == "method" and e[2:] == ("clone", (), ()) and e[1][0] == "path" and e[1][1][0][0] in fields:
            e = e[1]
        return e[1][0][0] if e[0] == "path" and len(e[1]) == 1 and e[1][0][1] == () and e[2] is None else None

    def bound_by_law(self, step: str, answer: Adt, arms):
        """A shell law must say which call each answer leads to. The scope names it by function."""
        law = self.config.get("answers", {}).get(f"{self.fn.file}::{self.fn.name}")
        if law is None:
            raise Decides("branches with match on a step's answer, and no law binds each answer to its call")
        text = self.x.once(("law", law), lambda: (self.x.root / law).read_text())
        missing = [n for n in (self.fn.name, step, *(f"{answer.name}::{arm}" for arm in arms)) if n not in text]
        if missing or self.fn.file not in text:
            raise Decides(f"matches on a step's answer, and {law} does not name {(missing or [self.fn.file])[0]}")

    def on_try(self, e, want):
        if not self.is_call(e[1]):
            raise Decides("propagates something other than a call's result")
        ty = self.eval(e[1])
        if ty and ty[0] == "poison":
            self.convert(lib(("std", "sync", "PoisonError")), self.error())
            return ty[1]
        if ty and short(ty) == "std:Option":
            return ty[2][0] if ty[2] else None
        known = ty and short(ty) == "std:Result" and len(ty[2]) == 2
        if ty is not None and not known:
            raise Decides(f"propagates {show(ty)}")
        self.convert(ty[2][1] if known else None, self.error())
        return ty[2][0] if known else None

    def error(self):
        ty = self.outcome
        return ty[2][1] if ty and short(ty) == "std:Result" and len(ty[2]) == 2 else None

    def convert(self, source, target):
        """Account for the `From` a `?` or `.into()` runs from `source` to `target`."""
        x = self.x
        if target is None or target[0] not in ("repo", "lib"):
            raise Decides("converts into a type the source does not give")
        if source and x.head(source) == x.head(target):
            if target[0] == "repo" and not target[2]:
                return  # the reflexive `From<T> for T`
        into = x.methods(source, "into") if source and source[0] in ("repo", "lib") else None
        fns = x.methods(target, "from", source)
        self.require(x.undetermined("from", target, source))
        self.require(x.undetermined("into", source, target))
        if source is None or source[0] in ("param", "dyn"):
            into = x.of_trait(("std", "convert", "Into"), "into")
        for found in (fns, into):
            if isinstance(found, list):
                self.require(found)
        if fns or into:
            return
        if target[0] == "repo":
            raise Decides(f"converts into {show(target)} by an impl the source does not show")
        if source and source[0] == "repo" and target[1][-1] not in ("Error", "Arc", "Rc", "Box", "Option"):
            raise Decides(f"converts {show(source)} into {show(target)} by an impl the source does not show")

    # ------------------------------------------------------------ calls

    def require(self, fns):
        self.calls.extend(fns)
        if fns:
            self.groups.append(list(fns))

    def arguments(self, args, fn: Fn | None = None, receiver=None, skip_self=False):
        """Evaluate every argument, expecting the callee's parameter types when known."""
        wants = []
        if fn is not None:
            scope = self.x.callee_scope(fn, receiver)
            formals = fn.params[1:] if skip_self and fn.receiver else fn.params
            wants = [self.x.type(ast, scope) if ast else receiver for _, ast in formals]
        wants += [None] * (len(args) - len(wants))
        # Our own function runs the closure, and it is covered or this call does not count.
        return [self.closure(a, [None] * len(a[1])) if fn is not None and a[0] == "closure" else self.eval(a, w)
                for a, w in zip(args, wants)]

    def run(self, fns, args, receiver, skip_self=False):
        self.require(fns)
        self.arguments(args, fns[0], receiver, skip_self)
        self.ran = list(fns)
        types = [self.x.result(fn, receiver) for fn in fns]
        return types[0] if all(repr(t) == repr(types[0]) for t in types[1:]) else None

    def on_call(self, e, want):
        segments, qself, args = e[1][1], e[1][2], e[2]
        name = segments[-1][0]
        if qself is not None:
            ty = self.x.type(qself[0], self.scope)
            if qself[1] is not None:
                self.of_named_trait(qself[1], ty, name)
            return self.member(ty, name, args, want)
        if len(segments) == 1 and name in self.locals:
            raise Decides(f"calls through the local value {name}")
        kind, found = self.target(segments)
        if kind == "fn":
            return self.run(found, args, None)
        if kind == "build":
            ty, wants = found
            for i, arg in enumerate(args):
                self.eval(arg, wants.get(str(i)))
            return want if want and want[0] == "repo" and want[1] is ty[1] else ty
        if kind == "member":
            return self.member(found[0], name, args, want)
        if kind == "trait":
            return self.through(found[0], name, args)
        if kind == "const":
            raise Decides(f"calls through the constant {name}")
        return self.library(found, args, want, segments)

    def through(self, trait: Trait, name, args):
        types = self.arguments(args)
        ty = types[0] if types else None
        fns = self.x.trait_methods(self.x.head(ty), name, trait) if ty and ty[0] in ("repo", "lib") else None
        fns = fns or self.x.of_trait(trait, name)
        self.require(self.x.undetermined(name))
        self.require(fns)
        return self.x.result(fns[0], ty)

    def of_named_trait(self, ast, ty, name):
        """Account for the trait that `<Type as Trait>::name` names, whatever else has the name."""
        refs = self.x.traits((ast,), self.scope)
        trait = refs[0] if refs else None
        if not isinstance(trait, Trait) and trait is not None:
            return  # a library trait: `member` finds the impl of the type
        fns = trait and self.x.trait_methods(self.x.head(ty), name, trait)
        if trait is None or not (fns or name in trait.fns):
            raise Decides(f"calls {name} of a trait the source does not give")
        self.require(fns or self.x.of_trait(trait, name))

    def member(self, ty, name, args, want):
        """`Type::name(args)`."""
        if ty is None:
            raise Decides(f"calls {name} of a type the source does not give")
        if name == "from" and len(args) == 1 and ty[0] in ("repo", "lib"):
            own = self.x.inherent.get((self.x.head(ty), "from"))
            if not own:
                self.convert(self.arguments(args)[0], ty)
                return ty
        if short(ty) == "std:[]" and name in SLICE_OWN and name in self.config.get("methods", ()) and len(args) == 1:
            # A function that a type itself has comes before one of a trait. Without this a trait's
            # `len` for `&[T]`, whose reference is erased here, would take its place.
            self.arguments(args)
            return self.trusted(ty, short(ty), ty[2][0] if ty[2] else None, name)
        fns = self.x.methods(ty, name)
        if fns == "derived":
            self.arguments(args)
            return ty
        if not self.x.inherent.get((self.x.head(ty), name)):
            self.require(self.x.undetermined(name, ty))
        if fns:
            return self.run(fns, args, ty)
        if ty[0] == "lib":
            return self.library(ty[1] + (name,), args, want, ())
        if ty[0] in ("param", "dyn"):
            for trait in self.x.supertraits(ty[-1]):
                if not isinstance(trait, Trait) and (trait[-1], name) in (("Default", "default"), ("Clone", "clone")):
                    self.require(self.x.of_trait(trait, name))
                    self.arguments(args)
                    return ty
        raise Decides(f"calls {show(ty)}::{name}, which the source does not show")

    def listed(self, path) -> bool:
        """Whether a library path is on the scope's list: from a listed crate, ending in an entry."""
        if path[0] not in self.config.get("libraries", ("std",)):
            return False
        return any(path[-len(entry):] == entry for entry in
                   (tuple(p.split("::")) for p in self.config.get("paths", [])))

    def library(self, path, args, want, segments):
        name, label = path[-1], "::".join(path)
        if name[:1].isupper():  # a tuple struct or variant of a library type
            inner = want[2] if want and want[0] == "lib" else ()
            position = {"Ok": 0, "Some": 0, "Err": 1}.get(name, 9)
            types = [self.eval(a, inner[position] if position < len(inner) else None) for a in args]
            if name in ("Ok", "Err") and path[:3] == RESULT:
                known = list(inner) if len(inner) == 2 else [None, None]
                known[position] = known[position] or types[0]
                return lib(RESULT, *known)
            if name == "Some":
                return want if want and short(want) == "std:Option" else lib(OPTION, types[0])
            return None
        if path[0] == "std" and path[-2:] == ("mem", "drop"):
            self.discard(args[0], self.arguments(args)[0])
            if args[0][0] == "path" and args[0][1][0][0] in self.locals:
                self.locals[args[0][1][0][0]] = None  # a dropped guard is held no more
            return UNIT
        if path[0] == "std" and path[-2:] in (("From", "from"), ("Into", "into")):
            self.convert(self.arguments(args)[0], want)
            return want
        if path[0] == "std" and path[-2:] == ("Default", "default"):
            return self.member(want, "default", args, want)
        if path[0] == "std" and name == "from" and len(args) == 1:
            ty = ("lib", path[:-1], ())
            self.convert(self.arguments(args)[0], ty)
            return ty
        if path[0] == "std" and path[-2:] == ("Clone", "clone") and len(args) == 1:
            return self.method_on(self.eval(args[0]), "clone", (), want)
        if not self.listed(path):
            raise Decides(f"calls {label}, which is not a listed decision-free library operation")
        owner = ("lib", path[:-1], ())
        inner = want[2][0] if want and want[0] == "lib" and want[1][-1] == path[-2] and want[2] else None
        if path[-2:] == ("Box", "pin") and want and short(want) == "std:Future":
            return self.eval(args[0], want)
        types = self.arguments(args) if not (inner and len(args) == 1) else [self.eval(args[0], inner)]
        if short(owner) == "std:Box" and types and short(types[0]) == "std:Future":
            return types[0]
        if path[-2] == "mem" or path[-1] == "clone":
            return types[0] if types else None
        if name in ("new", "pin", "with_capacity", "default"):
            if want and want[0] == "lib" and want[1][-1] == path[-2]:
                return want
            return ("lib", path[:-1], tuple(types) if name in ("new", "pin") else ())
        return ("lib", path[:-1], ())

    def on_method(self, e, want):
        receiver, name, args, given = e[1:]
        ty = self.eval(receiver)
        if name in STEPS and self.constant(receiver):
            raise Decides(f"calls .{name}() on a value fixed in code")
        if name == "collect" and not args and short(ty) == "std:Iter":
            return self.collected(self.x.type(given[0], self.scope) if given else want)
        return self.method_on(ty, name, args, want)

    def method_on(self, ty, name, args, want):
        x = self.x
        if ty and ty[0] == "poison" and (name, len(args)) in (("unwrap", 0), ("expect", 1)):
            self.arguments(args)
            return ty[1]
        if ty and ty[0] == "poison" and name == "unwrap_or_else" and self.takes_guard(args):
            return ty[1]
        for _ in range(8):
            if ty is None or ty[0] in ("value", "poison"):
                raise Decides(f"calls .{name}() on a receiver whose type the source does not give")
            # A function without `self` is no method: a dot never calls it.
            fns = x.methods(ty, name)
            if isinstance(fns, list):
                fns = [fn for fn in fns if fn.receiver] or None
            # A trait's method on what held `ty` runs before any of its own: the turn before counted it.
            self.require([fn for fn in x.undetermined(name, ty) if fn.receiver])
            if fns is not None and fns != "derived":
                return self.run(fns, args, ty, skip_self=True)
            if fns == "derived":
                return ty
            if name == "into" and not args:
                self.convert(ty, want)
                return want
            if name == "to_string" and not args and ty[0] in ("repo", "lib"):
                if ty[0] == "repo" and not (x.methods(ty, "fmt") or ty[1].derives & {"Display", "Error"}):
                    raise Decides(f"formats {ty[1].name}, whose formatting the source does not show")
                self.formatted(ty)
                return lib(("std", "string", "String"))
            if ty[0] in ("param", "dyn"):
                return self.bounded(ty, name, args)
            if ty[0] == "repo":
                target = self.step(ty)
                if target is None:
                    raise Decides(f"calls {ty[1].name}.{name}(), which the source does not show")
                ty = target
                continue
            if ty[0] == "tuple":
                raise Decides(f"calls .{name}() on a tuple")
            kind = short(ty)
            held = ty[2][0] if ty[2] else None
            if name in ("lock", "read", "write") and not args and kind in POISONING_LOCKS | PLAIN_LOCKS:
                guard = lib(("std", "sync", "Guard"), held)
                self.locked = True
                return ("poison", guard) if kind in POISONING_LOCKS else guard
            if kind in COLLECTIONS and name in BUILDING:
                if name == "retain" and not (args and args[0][0] == "path" and not (
                        len(args[0][1]) == 1 and args[0][1][0][0] in self.locals)):
                    raise Decides("retains through a predicate that is not a named function")
                types = self.arguments(args)
                if name == "extend" and (types[0] is None or short(types[0]) == "std:Result"):
                    raise Decides("extends by a value that may be an error, which is then dropped")
                return lib(("std", "bool")) if name == "insert" else UNIT
            if kind == "std:Result" and name == "map_err" and len(args) == 1:
                return self.map_error(ty, args[0], want)
            if kind in ("std:Option", "std:Result") and name in ("map", "and_then") and len(args) == 1:
                return self.mapped(ty, kind, name, args[0], want)
            if kind == "std:Iter" and name == "map" and len(args) == 1:
                return lib(ITER, self.applied(args[0], held))
            if kind == "std:Option" and name in ("ok_or", "ok_or_else") and len(args) == 1:
                return self.absent(ty, name, args[0], want)
            if name == "transpose" and not args and kind in ("std:Option", "std:Result"):
                outer, inner = (RESULT, OPTION) if kind == "std:Option" else (OPTION, RESULT)
                if held and short(held) == "std:" + outer[-1] and held[2]:
                    return ("lib", outer, (("lib", inner, (held[2][0], *ty[2][1:])), *held[2][1:]))
                return want
            if kind in ("std:Formatter", "std:DebugStruct"):
                return self.shown(kind, name, args)
            if kind in DEREF and (kind in GUARDS or name not in ("clone", "as_ref", "as_mut")):
                ty = held
                continue
            if name in self.config.get("methods", ()):
                self.arguments(args)
                return self.trusted(ty, kind, held, name)
            raise Decides(f"calls {show(ty)}.{name}(), which is not a listed decision-free library operation")
        raise Decides(f"calls .{name}() through too many dereferences")

    def constant(self, e) -> bool:
        """Whether the code fixes a receiver, also through methods that take nothing given."""
        if e[0] in ("ref", "deref", "try", "await"):
            return self.constant(e[1])
        if e[0] == "method":
            return self.constant(e[1]) and all(a[0] != "closure" and self.constant(a) for a in e[3])
        if e[0] in ("tuple", "array"):
            return all(map(self.constant, e[1]))
        if e[:2] == ("macro", "vec"):
            return all(map(self.constant, e[2]))
        return self.closed(e, self.fixed)

    def shown(self, kind, name, args):
        """What a hand-written `Debug` or `Display` hands to its formatter."""
        types = self.arguments(args)
        if kind == "std:Formatter" and (name, len(args)) in (("debug_struct", 1), ("debug_tuple", 1)):
            return lib(("std", "fmt", "DebugStruct"))
        if kind == "std:DebugStruct" and name == "field" and args:
            self.formatted(types[-1])
            return lib(("std", "fmt", "DebugStruct"))
        if (kind, name, len(args)) in (("std:Formatter", "write_str", 1), ("std:DebugStruct", "finish", 0),
                                       ("std:DebugStruct", "finish_non_exhaustive", 0)):
            return lib(RESULT, UNIT, lib(("std", "fmt", "Error")))
        raise Decides(f"calls {name}() of a formatter, which is not a listed decision-free library operation")

    def takes_guard(self, args) -> bool:
        """`PoisonError::into_inner` of `std` itself: it answers the guard, whatever the poison."""
        return len(args) == 1 and args[0][0] == "path" and args[0][2] is None and (
            self.target(args[0][1]) == ("library", ("std", "sync", "PoisonError", "into_inner")))

    def bounded(self, ty, name, args):
        """A library trait's method on a type parameter: every production impl must count."""
        if name not in self.config.get("methods", ()):
            raise Decides(f"calls .{name}() of a library trait on {show(ty)}")
        traits = [t for t in self.x.supertraits(ty[-1]) if not isinstance(t, Trait)]
        if not traits:
            raise Decides(f"calls .{name}() on {show(ty)}, whose bounds do not name it")
        for trait in traits:
            self.require(self.x.of_trait(trait, name))
        self.arguments(args)
        return ty if name in ("clone", "to_owned", "by_ref") else None

    def trusted(self, ty, kind, held, name):
        """The type a listed library method answers; copying runs the held values' `clone`."""
        if name in ("clone", "to_vec", "to_owned", "cloned") and kind not in ("std:Arc", "std:Rc"):
            pending = [t for t in ty[2] if t]
            self.require(self.x.undetermined("clone"))
            while pending:
                part = pending.pop()
                if part[0] == "repo":
                    if isinstance(fns := self.x.methods(part, "clone"), list):
                        self.require(fns)
                elif part[0] == "tuple":
                    pending += [t for t in part[1] if t]
                elif part[0] == "lib" and short(part) not in ("std:Arc", "std:Rc"):
                    pending += [t for t in part[2] if t]
        if kind in DEREF and name in ("as_ref", "as_mut"):
            return held
        if kind in ("std:Mutex", "std:RwLock", "std:Cell", "std:RefCell", "parking_lot:Mutex", "parking_lot:RwLock"):
            return held if name in ("into_inner", "borrow", "borrow_mut") and not kind.endswith(("Mutex", "RwLock")) else None
        if name in ("iter", "iter_mut", "into_iter"):
            if kind == "std:BTreeMap" and len(ty[2]) == 2:
                return lib(ITER, ("tuple", ty[2]))
            if kind in ("std:Vec", "std:VecDeque", "std:[]", "std:BTreeSet", "std:Option", "std:Iter"):
                return lib(ITER, held)
            return None  # a hash table gives its elements in no fixed order
        if name == "as_deref":
            if held and short(held) == "std:String":
                return lib(OPTION, lib(("std", "str")))
            return lib(OPTION, held[2][0]) if held and short(held) in DEREF and held[2] else None
        if name == "as_str":
            return lib(("std", "str"))
        if name in SAME_TYPE:
            return ty
        return None

    def map_error(self, ty, e, want):
        """`.map_err(f)` is the conversion `?` runs, spelled out. A closure must keep the error."""
        value = ty[2][0] if ty[2] else None
        target = want[2][1] if want and short(want) == "std:Result" and len(want[2]) == 2 else self.error()
        if e[0] == "closure":
            return lib(RESULT, value, self.closure(e, [ty[2][1] if len(ty[2]) > 1 else None], target, whole=True))
        if e[0] != "path" or (len(e[1]) == 1 and e[1][0][0] in self.locals):
            raise Decides("maps an error through something other than a named function")
        kind, found = self.target(e[1])
        if kind == "build":
            return lib(RESULT, value, found[0])
        if kind == "library" and found[0] == "std" and found[-1] in ("from", "into"):
            self.convert(ty[2][1] if len(ty[2]) > 1 else None, target)
            return lib(RESULT, value, target)
        if kind == "library" and found[-1][:1].isupper():
            return lib(RESULT, value, None)
        if kind == "member" and found[0] and e[1][-1][0] == "from":
            self.convert(ty[2][1] if len(ty[2]) > 1 else None, found[0])
            return lib(RESULT, value, found[0])
        answer = self.eval(e)
        return lib(RESULT, value, answer[2] if answer and answer[0] == "value" else None)


def find_index(config: dict, root: Path, files, library_dirs=(), tree=None) -> Index:
    """The index of the production sources `files`, which does not depend on what is covered."""
    own = [f for f in files if not f.startswith(tuple(library_dirs))]
    return Index(root, own, config.get("macros", ()), library_dirs, tree)


# Below this many functions processes cost more than they save.
JUDGED_ASIDE = 4000


def judge_rows(shared, part: tuple[int, int]) -> list[tuple]:
    """For each function of one part of `wanted`: the reason it decides, or None with the ids of the
    functions that it calls, whether it is a table of names (or the ids of what stands behind a port), the calls as `Judge.groups` of ids, and
    why its order is not proved. An `Aside` has the ids of its parent."""
    index, config, wanted = shared

    def ids(groups):
        return [("either", [ids(arm) for arm in g[1]]) if isinstance(g, tuple) else [id(fn) for fn in g] for g in groups]

    out = []
    for (path, line), r in wanted[part[0]:part[1]]:
        needs: list[Fn] = []
        table, order, bodies = False, None, []
        try:
            fns = index.fns.get((path, line, r["name"]))
            if not fns:
                raise Decides("is in the body of a function or a macro, which the module tree does not hold, "
                              "or could not be read")
            for fn in fns:
                block = "has no readable body" if fn.body is None else fn.body
                if isinstance(block, str):
                    raise Decides(block)
                judge = Judge(index, config, fn)
                needs += judge.judge(block)
                table, order = table or block == NAMES or [id(fn) for fn in judge.behind], order or judge.order
                bodies.append(ids(judge.groups))
            out.append((None, [id(fn) for fn in needs], table, [("either", bodies)], order))
        except Decides as reason:
            out.append((str(reason), [], False, [], None))
    return out


def counts(row) -> bool:
    """Whether glue may call a function: covered, or all but its order proved."""
    return row is not None and (row["status"] in COVERED or row.get("stepped", False))


def certify(rows, config: dict, root: Path, files, library_dirs=(), tree=None, index: Index | None = None) -> None:
    """Mark mechanical functions `glue`, or `schedule` when nothing but their order is left; leave
    the reason on every other open one.

    `files` are all production sources, also those without a function: module
    declarations, re-exports and types decide what a name means."""
    live = [r for r in rows if r["kind"] == "fn"]
    wanted = {(r["path"], r["line"]): r for r in live if r["status"] == "open" and not r["item"].get("divergent")}
    index = index or find_index(config, root, files, library_dirs, tree)
    for r in live:
        for fn in index.fns.get((r["path"], r["line"], r["name"]), ()):
            fn.row = r
    calls: dict[int, tuple[dict, list[Fn]]] = {}
    tables: dict[int, str] = {}  # id(row) -> the basis of a table of names
    bodies: dict[int, tuple[list, str | None]] = {}  # id(row) -> its groups of calls, and its order
    shared = (index, config, list(wanted.items()))
    if len(wanted) < JUDGED_ASIDE:
        judged = judge_rows(shared, (0, len(wanted)))
    else:
        size = len(wanted) // 32 + 1
        with Aside(min(os.cpu_count() or 1, 8), shared) as aside:
            running = [aside.submit(judge_rows, (at, at + size)) for at in range(0, len(wanted), size)]
            judged = [answer for part in running for answer in part.result()]
    named = {id(fn): fn for fns in index.fns.values() for fn in fns}
    ports: dict[int, set[int]] = {}  # id(row) -> the functions that stand behind a port
    shapes: dict[str, set] = {}
    for r, (reason, needs, table, groups, order) in zip(wanted.values(), judged):
        if reason is not None and (stem := Path(r["path"]).stem) in ("locked", "timed"):
            if r["path"] not in shapes:
                text = (root / r["path"]).read_text(encoding="utf-8")
                shapes[r["path"]] = locked(text) if stem == "locked" else timed(r["path"], text)
            if (r["line"], r["name"]) in shapes[r["path"]]:
                reason, tables[id(r)] = None, LOCKED_BASIS if stem == "locked" else TIMED_BASIS
        # Until `settle` says otherwise.
        r["reason"] = reason
        if reason is None:
            calls[id(r)] = (r, [named[fn] for fn in needs])
            bodies[id(r)] = (groups, order)
            if table:
                tables[id(r)] = NAMES_BASIS if table is True else PORT_BASIS
                if table is not True:
                    ports[id(r)] = set(table)
    settle(calls.values(), tables)
    for r, needs in calls.values():
        if counts(r):
            continue
        short_of = [fn for fn in needs if not counts(fn.row)]
        # The names of a port are held, whatever its methods do: each of them has a row of its own.
        r["port"] = id(r) in ports and all(id(fn) in ports[id(r)] for fn in short_of)
        blocked = short_of[0]
        r["reason"] = f"calls {blocked.name} ({blocked.file}:{blocked.line}), which is not covered"
    ordered([(r, needs, *bodies[id(r)]) for r, needs in calls.values() if counts(r)], named, config)


def ordered(done, named: dict[int, Fn], config: dict) -> None:
    """Find the order that no step proves in the functions of `done`, which are glue: each is
    (row, functions called, groups of calls, why its order is not proved)."""
    listed = config.get("durable_writes", {})

    def durable(fn: Fn) -> bool:
        holders = [fn.impl.name] if isinstance(fn.impl, Trait) else [
            ast[1][-1][0] for ast in (fn.impl.trait, fn.impl.self_ty) if ast and ast[0] == "path"] if fn.impl else []
        # A contract does not say how often its function writes.
        return any(fn.name in listed.get(h, ()) for h in holders) or bool(
            fn.is_async and fn.row and fn.row["status"] in ("verified", "linked", "schedule"))

    writing = {id(fn) for fn in named.values() if durable(fn)}
    writers = {id(fn.row) for fn in named.values() if id(fn) in writing and fn.row is not None}
    users, pending = defaultdict(list), []
    for r, needs, _, _ in done:
        for fn in needs:
            users[id(fn.row)].append(r)
    pending = list(writers)
    while pending:
        for r in users.get(pending.pop(), ()):
            if id(r) not in writers:
                writers.add(id(r))
                pending.append(id(r))

    def writes(groups) -> int:
        return sum(max(map(writes, g[1]), default=0) if isinstance(g, tuple) else
                   any(fn in writing or id(named[fn].row) in writers for fn in g) for g in groups)

    for r, _, groups, order in done:
        order = order or (SECOND_WRITE if writes(groups) > 1 else None)
        if order:
            r["status"], r["basis"], r["stepped"], r["order"] = "schedule", order + STEPS_PROVED, True, order
    # Glue shows on whose order it rests, through every glue between.
    resting = {id(fn.row): fn for fn in named.values() if fn.row is not None and fn.row["status"] == "schedule"}
    pending = list(resting)
    while pending:
        source = pending.pop()
        for r in users.get(source, ()):
            if id(r) not in resting and r["status"] == "glue":
                fn = resting[id(r)] = resting[source]
                r["basis"] += f"; rests on the order of {fn.name} ({fn.file}:{fn.line})"
                pending.append(id(r))


def settle(judged, tables: dict[int, str]) -> None:
    """Mark each row whose every callee is covered, until no more follow: the least fixpoint.
    `tables` gives the basis of a row that is no glue by its calls."""
    waits: dict[int, tuple[dict, set[int]]] = {}
    users: dict[int, list[int]] = defaultdict(list)
    ready = []
    for r, needs in judged:
        # A callee without a row is never covered.
        open_ = {id(fn.row) for fn in needs if not counts(fn.row)}
        waits[id(r)] = (r, open_)
        for callee in open_:
            users[callee].append(id(r))
        if not open_:
            ready.append(id(r))
    while ready:
        done = ready.pop()
        r = waits[done][0]
        r["status"], r["basis"] = "glue", tables.get(done, BASIS)
        r.pop("reason")
        for user in users.get(done, ()):
            waits[user][1].discard(done)
            if not waits[user][1]:
                ready.append(user)
