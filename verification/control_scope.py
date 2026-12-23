"""Choose the part of a proof that one negative control has to verify again.

A baseline always verifies everything that its area selects. A control starts
from the same sources with a few edits, so most of its queries are the ones the
baseline already answered. `scopes` names the smallest selection that can judge
the control, then larger ones, and always ends with the area's own selection:

    function  the one edited function
    modules   the modules that hold the edits, and those that must refuse them
    crate     everything the area selects, as the baseline does

`climb` runs them in that order. It takes a narrower answer only when it is
exactly the declared refusal. Any other answer, an unknown module name
included, is discarded and the next scope judges. So a scope can cost a run. It
can never fail a control that the whole area would pass.

What a narrower pass shows. Verus checks a function against the contracts of
the others and never against their bodies. An edit inside the body of an
executable function therefore changes the queries of that function alone, and
the scope is `exact`: the whole area would refuse the same functions, given its
baseline. (The one leak is a `const fn` that an array length or another type
evaluates.) An edit of a contract, a specification, a type or a constant can
also break a caller in a module that the scope leaves out. Such a pass shows
the declared refusals and that nothing else in those modules fails. It does not
show that no other module fails. Only a run of the whole area does, which is
what `--full-controls` asks for.

The verified-function floor of a control counts the whole area, so it applies
to the crate scope only.

This file is the same in Bijection, RTDB and Logkeeper. Change all three.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from functools import cached_property, lru_cache
import os
import posixpath
import re
from typing import Any, TypeVar

from mutants import Function, Source

Module = tuple[str, ...]
Answer = TypeVar("Answer")

# Each selection option, and how many arguments follow it.
SELECTIONS = {"--verify-module": 1, "--verify-only-module": 1, "--verify-function": 1, "--verify-root": 0}
# A file without one of these words mounts nothing and holds no inline module.
MOUNTS = re.compile(r"\bmod\b|\binclude!")
MODULE_ROOTS = ("mod.rs", "lib.rs", "main.rs", "proof.rs")
# One verifier with its solver can take this much memory.
WORKER_BYTES = 4 << 30


@dataclass(frozen=True)
class Scope:
    kind: str
    arguments: tuple[str, ...] = ()
    exact: bool = True

    def flags(self, declared: list[str]) -> list[str]:
        """The area's flags with this selection in place of its own."""
        return list(declared) if self.kind == "crate" else [*split(declared)[0], *self.arguments]

    def __str__(self) -> str:
        names = [argument for argument in self.arguments if not argument.startswith("--")]
        if "--verify-root" in self.arguments:
            names.insert(0, "the root")
        if self.kind == "function":
            return f"function {names[-1]}"
        return f"modules {', '.join(names)}" if self.kind == "modules" else "the whole area"


CRATE = Scope("crate")


def split(flags: list[str]) -> tuple[list[str], list[tuple[str, str]]]:
    """The flags that select nothing, and each selection with its value."""
    kept, selected, index = [], [], 0
    while index < len(flags):
        name, equals, value = flags[index].partition("=")
        index += 1
        if name not in SELECTIONS:
            kept.append(flags[index - 1])
            continue
        if SELECTIONS[name] and not equals:
            value = flags[index] if index < len(flags) else ""
            index += 1
        selected.append((name, value))
    return kept, selected


def selects(flags: list[str]) -> Callable[[Module], bool]:
    """Whether the area's own flags verify a module."""
    _, selected = split(flags)
    if not selected:
        return lambda module: True
    trees = [tuple(value.split("::")) for name, value in selected if name == "--verify-module"]
    exact = {tuple(value.split("::")) for name, value in selected if name == "--verify-only-module"}
    if any(name == "--verify-root" for name, _ in selected):
        exact.add(())
    return lambda module: module in exact or any(module[:len(tree)] == tree for tree in trees)


@dataclass(frozen=True)
class Mount:
    """One `mod name;` or `include!`: the inline modules around it, and where its file can be."""

    inside: Module
    name: str | None
    path: str | None


class Layout:
    """The modules and functions that one Rust text declares."""

    def __init__(self, text: str) -> None:
        self.source = source = Source("", text)
        self.mounts: list[Mount] = []
        self._inline: list[tuple[int, int, str]] = []
        absent: set[int] = set()
        for index, word in enumerate(source.words):
            if index in absent:
                continue
            if word == "macro_rules" and source.word(index + 1) == "!":
                absent.update(range(index, source.pairs.get(index + 3, index) + 1))
            elif word == "include" and source.word(index + 1) == "!" and source.word(index + 2) == "(":
                if source.pairs.get(index + 2) in (index + 4, index + 5) and source.tokens[index + 3].kind == "string":
                    self.mounts.append(Mount(self._around(index), None, literal(source.word(index + 3))))
            elif word == "mod" and index + 2 < len(source.tokens) and source.tokens[index + 1].kind == "word":
                name, after = source.word(index + 1).removeprefix("r#"), source.word(index + 2)
                present, path = self._attributes(index)
                if after == ";" and present:
                    self.mounts.append(Mount(self._around(index), name, path))
                elif after == "{" and index + 2 in source.pairs:
                    close = source.pairs[index + 2]
                    if present:
                        self._inline.append((index + 2, close, name))
                    else:
                        absent.update(range(index, close + 1))

    @cached_property
    def functions(self) -> list[Function]:
        return self.source.functions()

    def _around(self, index: int) -> Module:
        # An outer block is found before the ones inside it.
        return tuple(name for first, last, name in self._inline if first < index < last)

    def _attributes(self, index: int) -> tuple[bool, str | None]:
        """Whether Verus sees the module declared at `index`, and its `#[path]`."""
        source = self.source
        if source.word(index - 1) == "unsafe":
            index -= 1
        if source.word(index - 1) == ")" and source.word(source.pairs.get(index - 1, 0) - 1) == "pub":
            index = source.pairs[index - 1] - 1
        elif source.word(index - 1) == "pub":
            index -= 1
        present, path = True, None
        while source.word(index - 1) == "]" and source.word(source.pairs.get(index - 1, 0) - 1) == "#":
            opening = source.pairs[index - 1]
            if source.word(opening + 1) == "cfg" and opening + 2 in source.pairs:
                close = source.pairs[opening + 2]
                present &= source.configuration(opening + 3, close, True) is not False
            elif source.word(opening + 1) == "path" and source.word(opening + 2) == "=":
                path = literal(source.word(opening + 3))
            index = opening - 1
        return present, path

    def inline(self, offset: int) -> Module:
        """The inline modules around a place in the text."""
        tokens = self.source.tokens
        return tuple(name for first, last, name in self._inline
                     if tokens[first].end <= offset <= tokens[last].start)

    def nested(self) -> set[Module]:
        """The path of each inline module within the file."""
        return {self._around(first + 1) for first, _, _ in self._inline}

    def named(self, function: str) -> list[int]:
        """Where each function of this name is declared, whatever its mode or owner."""
        name = function.rsplit("::", 1)[-1]
        source = self.source
        return [source.tokens[index].start for index, word in enumerate(source.words)
                if word == "fn" and source.word(index + 1).removeprefix("r#") == name]

    def body_around(self, first: int, last: int) -> Function | None:
        """The executable function whose body alone the text between two offsets can change."""
        tokens, words = self.source.tokens, self.source.words
        for function in self.functions:
            if not (tokens[function.opening].end <= first and last <= tokens[function.closing].start):
                continue
            # A specification derived from the body shows the body to every caller.
            if "dual_spec" in words[function.first:function.opening]:
                return None
            return function if one_body(words[function.opening:function.closing + 1]) else None
        return None


def one_body(words: list[str]) -> bool:
    """Whether a body declares no function, which would have obligations of its own."""
    return not any(word == "fn" and (after[0].isalpha() or after[0] == "_") for word, after in zip(words, words[1:]))


def literal(text: str) -> str:
    return text.strip("#").lstrip("bcr#").strip('"')


@lru_cache(maxsize=256)
def layout(text: str) -> Layout:
    return Layout(text)


def places(harness: str, texts: Mapping[str, str]) -> dict[str, set[Module]]:
    """The module path of each staged file, once for each place that mounts it."""
    found: dict[str, set[Module]] = {}
    pending: list[tuple[str, Module, bool]] = [(harness, (), True)]
    while pending:
        file, module, owns_directory = pending.pop()
        if file not in texts or module in found.setdefault(file, set()):
            continue
        found[file].add(module)
        base = posixpath.dirname(file)
        directory = base
        if not owns_directory and posixpath.basename(file) not in MODULE_ROOTS:
            directory = file.removesuffix(".rs")
        for mount in layout(texts[file]).mounts if MOUNTS.search(texts[file]) else ():
            nested = posixpath.join(directory, *mount.inside)
            if mount.path is not None:
                # Beside the file, unless inline modules stand between.
                around = (nested, base) if mount.inside else (base,)
                candidates = [posixpath.join(place, mount.path) for place in around]
            else:
                candidates = [posixpath.join(place, name) for place in (nested, base)
                              for name in (f"{mount.name}.rs", f"{mount.name}/mod.rs")]
            target = next((path for path in map(posixpath.normpath, candidates) if path in texts), None)
            if target is None:
                continue
            name = () if mount.name is None else (mount.name,)
            pending.append((target, (*module, *mount.inside, *name), mount.path is not None))
    return found


def rust_texts(sources: Mapping[Any, bytes]) -> dict[str, str]:
    """The Rust among the staged sources, by repository path."""
    return {str(path): body.decode("utf-8") for path, body in sources.items() if str(path).endswith(".rs")}


class Harness:
    """The module tree that one area stages, and the scopes of its controls."""

    def __init__(self, harness: str, texts: Mapping[str, str], flags: list[str]) -> None:
        self.texts = texts
        self.selects = selects(flags)
        self.places = places(harness, texts)
        self.nested = {file: layout(texts[file]).nested() if MOUNTS.search(texts[file]) else set()
                       for file in self.places}

    def modules(self, file: str, inside: Module) -> set[Module]:
        return {(*module, *inside) for module in self.places.get(file, ())}

    @cached_property
    def everything(self) -> set[Module]:
        """Every module of the tree that the area verifies."""
        return {module for file in self.places for inside in {(), *self.nested[file]}
                for module in self.modules(file, inside) if self.selects(module)}

    def scopes(self, control: Mapping[str, Any],
               locate: Callable[[str, Mapping[str, str]], int] | None = None) -> list[Scope]:
        """The scopes that can judge a control, narrowest first and the crate last.

        `locate` gives the offset of an edit in the text it applies to, for a
        runner whose edits need more than a unique `find`.
        """
        texts: dict[str, str] = {}
        edited: set[Module] = set()
        bodies: set[tuple[str, str]] = set()
        local = True
        for edit in control["mutate"]:
            file, find, replace = edit["file"], edit["find"], edit["replace"]
            text = texts.get(file, self.texts.get(file))
            if text is None or file not in self.places:
                return [CRATE]
            at = locate(text, edit) if locate else text.find(find)
            if at < 0:
                return [CRATE]
            texts[file] = text[:at] + replace + text[at + len(find):]
            first, last = (at + offset for offset in differing(find, replace))
            edited |= self.modules(file, layout(text).inline(first) if self.nested[file] else ())
            if not local:
                continue
            body = layout(text).body_around(first, last)
            if body is not None and keeps_body(layout(text), body, texts[file], len(replace) - len(find)):
                bodies.add((file, body.key))
            else:
                local = False
        verified = {module for module in edited if self.selects(module)}
        if not local:
            for site in control["expect"]:
                file, function = site["file"], site["function"]
                if file not in self.places or not function:
                    return [CRATE]
                text = layout(self.texts[file])
                refusing = {module for at in text.named(function) for module in self.modules(file, text.inline(at))
                            if self.selects(module)}
                if not refusing:
                    return [CRATE]
                verified |= refusing
        if not verified:
            return [CRATE]
        ladder = [CRATE]
        if verified < self.everything:
            ladder.insert(0, Scope("modules", tuple(chosen(verified)), exact=local))
        if local and len(bodies) == len(edited) == 1:
            (_, key), = bodies
            # Verus names a method by its type, and a checked `const fn` by a
            # wrapper with a prefix. A pattern that also takes another function
            # of the module only adds one that still verifies.
            name = key.rsplit("::", 1)[-1]
            ladder.insert(0, Scope("function", (*chosen(verified), "--verify-function", f"*{name}")))
        return ladder


def differing(find: str, replace: str) -> tuple[int, int]:
    """The part of `find` that an edit changes. The rest only identifies the place."""
    first = len(os.path.commonprefix((find, replace)))
    rest = len(os.path.commonprefix((find[first:][::-1], replace[first:][::-1])))
    return first, len(find) - rest


def keeps_body(before: Layout, body: Function, changed: str, growth: int) -> bool:
    """Whether the function's braces still enclose one body, and end where the edit moved them."""
    tokens = before.source.tokens
    after = Source("", changed[tokens[body.opening].start:tokens[body.closing].end + growth])
    # A lone quote opens a string that this body does not close.
    return after.pairs.get(0) == len(after.tokens) - 1 and '"' not in after.words and one_body(after.words)


def chosen(modules: Iterable[Module]) -> list[str]:
    """The options that select exactly these modules."""
    options = []
    for module in sorted(modules):
        options += ["--verify-only-module", "::".join(module)] if module else ["--verify-root"]
    return options


def climb(ladder: list[Scope], attempt: Callable[[Scope], Answer],
          discarded: Callable[[Scope, Exception], None] = lambda scope, error: None) -> tuple[Scope, Answer]:
    """The first scope whose answer the control declares, or the crate's own verdict.

    `attempt` raises ValueError or KeyError for any other answer. A timeout is
    raised at once, because a larger scope repeats the query that ran out.
    """
    for scope in ladder[:-1]:
        try:
            return scope, attempt(scope)
        except (ValueError, KeyError) as error:
            discarded(scope, error)
    return ladder[-1], attempt(ladder[-1])


def default_jobs(variable: str | None = None) -> int:
    """How many controls to run at once: half the processors, as far as the memory goes."""
    if variable and (named := os.environ.get(variable)):
        return max(1, int(named))
    workers = processors() // 2
    try:
        workers = min(workers, os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") // WORKER_BYTES)
    except (OSError, ValueError):
        pass
    return max(1, workers)


def processors() -> int:
    if hasattr(os, "sched_getaffinity"):
        return len(os.sched_getaffinity(0))
    return os.cpu_count() or 1


def shared_threads(jobs: int, flags: list[str]) -> list[str]:
    """Verus takes every processor for itself. Give each of several workers its share."""
    if jobs <= 1 or any(flag.partition("=")[0] == "--num-threads" for flag in flags):
        return []
    return ["--num-threads", str(max(1, processors() // jobs))]
