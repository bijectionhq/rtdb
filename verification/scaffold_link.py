#!/usr/bin/env python3
"""Write the verification boilerplate of one sans-IO Rust module.

    python3 -B verification/scaffold_link.py --file <module.rs> --area <name> --dry-run
    python3 -B verification/scaffold_link.py --file <module.rs> --area <name> --write

The tool reads the structs, enums and functions of the file and plans every other
file that a verified and linked module needs in this repository: the contracts, the
Lean mirrors, the link registrations and theorems, the Verus area with its controls,
and the inventory rows. `--dry-run` prints the plan as one diff. `--write` applies it.
A second run adds only what is missing, so a grown module is scaffolded again.

What the tool cannot know stays open and is refused by the checks until it is filled:
a Lean definition and its theorem are `sorry`, a seeded specification is `arbitrary()`,
and a text that only its author can write begins with `TODO`. Nothing it writes is a
proof, and it runs no compiler, prover or test.

This file is the same in Bijection, RTDB and Logkeeper. `scaffold_estate.py` beside it
says which files a repository keeps and how it names things.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import difflib
import json
import os
from pathlib import Path, PurePosixPath
import re
import sys
import tempfile

# The estate imports this module by its name, also when it runs as a script.
sys.modules.setdefault("scaffold_link", sys.modules[__name__])
import scaffold_estate as estate  # also puts the directory of rust_ast on the path
from rust_ast import Cursor, IDENT, LIFE, OP, Unreadable, brackets, parse_type, tokenize

TODO = "TODO"
NAME = re.compile(r"[a-z][a-z0-9_]*")
UNSIGNED = {"u8", "u16", "u32", "u64", "u128", "usize", "nat"}
SIGNED = {"i8", "i16", "i32", "i64", "i128", "isize", "int"}
SEQUENCES = {"Vec", "VecDeque", "Seq"}
VIEWED = {"Vec", "str", "String"}
HOLDERS = {"Box", "Arc", "Rc", "Cow"}
GHOST = {"Ghost", "Tracked", "PhantomData"}
MODES = {"spec": "spec", "proof": "proof", "axiom": "proof", "exec": "exec"}
QUALIFIERS = {"open", "closed", "uninterp", "broadcast", "default", "tracked", "const", "async", "unsafe", "extern", "safe"}
CLAUSES = {"requires", "ensures", "returns", "decreases", "recommends", "no_unwind", "opens_invariants", "default_ensures"}
# After a `}`, these say that the brace closed an expression of a clause and not the body.
CONTINUES = {",", "else", "{", ".", "&&", "||", "&&&", "|||", "==>", "<==>", "==", "!=", "<=", ">=", "<", ">", "=",
             "+", "-", "*", "/", "%", ")", "as", "is", "via", "when", "by", "where"} | CLAUSES
LEAN_RESERVED = {
    "abbrev", "at", "axiom", "by", "calc", "class", "def", "deriving", "do", "else", "end", "example", "export", "extends", "for",
    "from", "fun", "have", "if", "import", "in", "inductive", "infix", "instance", "let", "local", "macro", "match", "mut",
    "mutual", "namespace", "notation", "open", "opaque", "partial", "prefix", "private", "protected", "public", "return",
    "scoped", "section", "set_option", "show", "structure", "suffices", "syntax", "termination_by", "then", "theorem", "this",
    "try", "universe", "unsafe", "variable", "where", "while", "with",
}
# One edit of a decision that its contract should refuse, in the order of preference.
FLIPS = (("<=", "<"), (">=", ">"), ("==", "!="), ("!=", "=="), ("&&", "||"), ("||", "&&"), ("<", "<="), (">", ">="),
         ("true", "false"), ("false", "true"), ("+", "-"), ("-", "+"))


class ScaffoldError(ValueError):
    """A request that this tool refuses, with the reason."""


# ---------------------------------------------------------------- the Rust module

@dataclass
class Slot:
    """A field, a parameter, a payload or an answer."""
    name: str
    ty: tuple                # as `rust_ast.parse_type` reads it: references are erased
    source: str              # as the file spells it


@dataclass
class Variant:
    name: str
    fields: list[Slot]
    named: bool


@dataclass
class Adt:
    name: str
    kind: str                # "struct" or "enum"
    generics: list[str]
    fields: list[Slot]
    variants: list[Variant]
    tuple: bool
    line_start: int          # offset of the line with the keyword: a marker stands directly above it
    item_start: int          # offset of the first attribute, or of the item
    public: bool
    markers: list[str]
    ghost: list[str]         # fields that no mirror carries

    @property
    def dataless(self) -> bool:
        return self.kind == "enum" and all(not variant.fields for variant in self.variants)


@dataclass
class Function:
    name: str
    owner: str | None        # the `impl` type of a method
    trait: str | None        # the trait of its `impl`
    mode: str                # "spec", "proof" or "exec"
    public: bool
    opened: bool             # an `open spec fn`: its body can be translated
    generics: list[str]
    receiver: str | None     # "&self", "&mut self", "self"
    params: list[Slot]
    ret: Slot | None         # its name is the one the contract gives the answer
    contract: str | None     # the clauses, whether from the signature or a `verus_spec` attribute
    line_start: int
    item_start: int
    body: tuple[int, int] | None    # offsets from `{` past `}`
    block: tuple[int, int] | None   # the `impl` around a method: from its first attribute past its brace
    markers: list[str]
    mutable: bool            # a parameter or the receiver is `&mut`

    @property
    def path(self) -> str:
        return f"{self.owner}::{self.name}" if self.owner else self.name

    @property
    def flat(self) -> str:
        """The name of the definition that Link generates."""
        return self.path.replace("::", "_")


@dataclass
class Rust:
    text: str
    adts: list[Adt] = field(default_factory=list)
    functions: list[Function] = field(default_factory=list)
    unread: list[str] = field(default_factory=list)

    def of(self, mode: str) -> list[Function]:
        return [function for function in self.functions if function.mode == mode]

    def named(self, path: str) -> Function | None:
        return next((function for function in self.functions if function.path == path), None)


class Reader:
    """The items of one file, with the ghost ones that `rust_ast.ItemReader` leaves out."""

    def __init__(self, text: str):
        self.text = text
        self.tokens = tokenize(text)
        self.pairs = brackets(self.tokens)
        self.rust = Rust(text)

    def read(self) -> Rust:
        self.items(Cursor(self.tokens, self.pairs, 0, len(self.tokens)), None, None, None)
        return self.rust

    def offset(self, index: int) -> int:
        return self.tokens[index][2] if index < len(self.tokens) else len(self.text)

    def end(self, index: int) -> int:
        _, word, start = self.tokens[index]
        return start + (2 if self.text.startswith("r#" + word, start) else 0) + len(word)

    def source(self, start: int, end: int) -> str:
        return self.text[self.offset(start):self.end(end - 1)] if end > start else ""

    def line_start(self, index: int) -> int:
        return self.text.rfind("\n", 0, self.offset(index)) + 1

    def markers(self, line_start: int) -> list[str]:
        """The `lean-link` markers in the lines directly above an item."""
        found = []
        while line_start:
            above = self.text.rfind("\n", 0, line_start - 1) + 1
            line = self.text[above:line_start].strip()
            if not re.match(r"//\s*lean-link\b", line):
                break
            found.insert(0, line.split("lean-link:", 1)[-1].strip())
            line_start = above
        return found

    def attributes(self, c: Cursor) -> tuple[bool, int, str | None]:
        """Whether the item is part of the module, its first token, and its `verus_spec` clauses."""
        kept, start, contract = True, c.i, None
        while c.peek() == "#":
            c.i += 1
            whole_file = c.take("!")
            inner = c.group()
            if whole_file:
                start = c.i
                continue
            words = [word for _, word, _ in self.tokens[inner.i:inner.end]]
            if words[:1] == ["test"] or words[:4] == ["cfg", "(", "test", ")"] or words[:5] == ["cfg", "(", "all", "(", "test"]:
                kept = False
            for index in range(inner.i, inner.end - 1):
                if self.tokens[index][1] == "verus_spec" and self.tokens[index + 1][1] == "(":
                    contract = self.source(index + 2, self.pairs[index + 1])
        return kept, start, contract

    def items(self, c: Cursor, owner, trait, block):
        while not c.done():
            start = c.i
            try:
                self.item(c, owner, trait, block)
            except (Unreadable, KeyError, IndexError) as problem:
                line = self.text.count("\n", 0, self.offset(start)) + 1
                self.rust.unread.append(f"line {line}: {problem}")
                c.i = start
                self.skip(c)
            if c.i == start:
                c.i += 1

    def skip(self, c: Cursor):
        """Move past one item: to its `;`, or past its `{...}`."""
        while not c.done():
            word = c.peek()
            if word in ("(", "[", "{"):
                c.i = self.pairs[c.i] + 1
                if word == "{":
                    return
                continue
            c.i += 1
            if word == ";":
                return

    def item(self, c: Cursor, owner, trait, block):
        kept, start, contract = self.attributes(c)
        if c.done():
            return
        if not kept:
            return self.skip(c)
        public = c.take("pub")
        if public and c.peek() == "(":
            c.group()
        mode, opened = "exec", False
        while (word := c.peek()) in QUALIFIERS or word in MODES:
            following = c.peek(1)
            if following in ("!", "::", ":", "="):
                break
            if word == "unsafe" and following in ("impl", "trait"):
                c.i += 1
                break
            if word == "const" and following not in QUALIFIERS | set(MODES) | {"fn"} or following == "crate":
                return self.skip(c)
            mode, opened = MODES.get(word, mode), opened or word == "open"
            c.i += 1
            if c.peek() == "(":
                c.group()
            while not c.done() and c.kind() not in (IDENT, OP):
                c.i += 1  # the ABI of `extern "C"`
        word = c.peek()
        if word == "fn":
            return self.function(c, start, public, mode, opened, contract, owner, trait, block)
        if word in ("struct", "enum") and c.kind(1) == IDENT:
            return self.adt(c, start, public, word)
        if word == "mod":
            c.i += 2
            if not c.take(";"):
                self.items(c.group(), None, None, None)
            return
        if word == "impl":
            return self.implementation(c, start)
        ahead = 0
        while c.kind(ahead) == IDENT and c.peek(ahead + 1) == "::":
            ahead += 2
        if c.kind(ahead) == IDENT and c.peek(ahead + 1) == "!" and c.peek(ahead + 2) == "{":
            # `verus! { ... }`, or a macro of the repository that passes such items on
            verus = c.peek(ahead) in ("verus", "verus_")
            c.i += ahead + 2
            inner = c.group()
            if verus or "spec fn" in self.source(inner.i, inner.end):
                self.items(inner, owner, trait, block)
            return
        self.skip(c)

    def generics(self, c: Cursor) -> list[str]:
        names = []
        if c.peek() != "<":
            return names
        depth, fresh = 0, True
        while not c.done():
            word, kind = c.peek(), c.kind()
            if word in ("(", "[", "{"):
                c.i = self.pairs[c.i] + 1
                continue
            c.i += 1
            if word == "<":
                depth += 1
            elif word == ">":
                depth -= 1
                if not depth:
                    return names
            elif depth == 1 and word == ",":
                fresh = True
            elif depth == 1 and fresh and kind in (LIFE, IDENT) and word != "const":
                if kind == IDENT:
                    names.append(word)
                fresh = False
        raise Unreadable("unbalanced angle brackets")

    def slot(self, name: str, c: Cursor) -> Slot:
        start = c.i
        try:
            ty = parse_type(c)
        except Unreadable:  # such as `Ghost<spec_fn(T) -> bool>`
            ty = ("other",)
            c.i = start
            while c.peek() not in (",", ""):
                if c.peek() == "<":
                    c.skip_angles()
                else:
                    c.i = self.pairs[c.i] + 1 if c.peek() in ("(", "[", "{") else c.i + 1
        return Slot(name, ty, self.source(start, c.i))

    def fields(self, c: Cursor, named: bool) -> tuple[list[Slot], list[str]]:
        slots, ghost = [], []
        while not c.done():
            first = c.i
            self.attributes(c)
            hidden = bool(re.search(r"#\[\s*cfg\s*\(", self.source(first, c.i)))
            if c.take("pub") and c.peek() == "(" and named:
                c.group()
            while c.peek() in ("ghost", "tracked"):
                c.i, hidden = c.i + 1, True
            name = c.ident() if named else ""
            if named:
                c.need(":")
            slot = self.slot(name, c)
            if hidden or last_segment(slot.ty)[0] in GHOST:
                ghost.append(name or f"field {len(slots)}")
            else:
                slots.append(slot)
            if not c.take(","):
                break
        if not named:
            for index, slot in enumerate(slots):
                slot.name = "value" if len(slots) == 1 else f"value{index}"
        return slots, ghost

    def adt(self, c: Cursor, start: int, public: bool, kind: str):
        line = self.line_start(c.i)
        c.i += 1
        name = c.ident()
        adt = Adt(name, kind, self.generics(c), [], [], False, line, self.offset(start), public, self.markers(line), [])
        while c.peek() not in ("{", "(", ";", ""):
            c.i += 1  # a `where` clause
        if kind == "struct":
            if c.peek() in ("{", "("):
                adt.tuple = c.peek() == "("
                adt.fields, adt.ghost = self.fields(c.group(), not adt.tuple)
            if adt.tuple or c.peek() == ";":
                self.skip(c)
        else:
            body = c.group()
            while not body.done():
                self.attributes(body)
                variant = Variant(body.ident(), [], False)
                if body.peek() in ("{", "("):
                    variant.named = body.peek() == "{"
                    variant.fields, ghost = self.fields(body.group(), variant.named)
                    adt.ghost += [f"{variant.name}.{name}" for name in ghost]
                while not body.done() and not body.take(","):
                    body.i += 1  # a discriminant
                adt.variants.append(variant)
        self.rust.adts.append(adt)

    def implementation(self, c: Cursor, start: int):
        c.i += 1
        self.generics(c)
        c.take("!")
        subject, trait = parse_type(c), None
        if c.take("for"):
            trait, subject = last_segment(subject)[0], parse_type(c)
        while c.peek() not in ("{", ""):
            c.i += 1
        block = self.offset(start), self.end(self.pairs[c.i])
        self.items(c.group(), last_segment(subject)[0] or TODO, trait, block)

    def parameters(self, c: Cursor) -> tuple[str | None, list[Slot], bool]:
        receiver, params, mutable = None, [], False
        while not c.done():
            self.attributes(c)
            words = [word for _, word, _ in self.tokens[c.i:min(c.i + 4, c.end)]]
            before = words[:words.index("self")] if "self" in words else None
            if before is not None and all(word in ("&", "mut", "tracked", "ghost") or word[0] == "'" for word in before):
                receiver = "".join(word + " " * (word == "mut") for word in before if word in ("&", "mut")) + "self"
                while not c.done() and c.peek() != ",":
                    c.i += 1
                mutable = mutable or receiver.startswith("&mut")
            else:
                while c.peek() in ("tracked", "ghost", "mut"):
                    c.i += 1
                if c.kind() == IDENT and c.peek(1) == ":":
                    name = c.ident()
                else:  # a pattern
                    name = f"argument{len(params)}"
                    while c.peek() not in (":", ""):
                        c.i = self.pairs[c.i] + 1 if c.peek() in ("(", "[", "{") else c.i + 1
                c.need(":")
                params.append(self.slot(name, c))
                mutable = mutable or bool(re.match(r"&\s*('\w+\s+)?mut\b", params[-1].source))
            if not c.take(","):
                break
        return receiver, params, mutable

    def answer(self, c: Cursor, contract: str | None) -> Slot | None:
        if not c.take("->"):
            return None
        c.take("tracked")
        if c.peek() == "(" and c.kind(1) == IDENT and c.peek(2) == ":":
            inner = c.group()
            name = inner.ident()
            inner.need(":")
            return self.slot(name, inner)
        ret = self.slot("out", c)
        named = re.match(r"\s*(\w+)\s*=>", contract or "")
        if named:
            ret.name = named[1]
        return ret

    def function(self, c: Cursor, start, public, mode, opened, contract, owner, trait, block):
        line = self.line_start(c.i)
        c.i += 1
        name = c.ident()
        generics = self.generics(c)
        receiver, params, mutable = self.parameters(c.group())
        ret = self.answer(c, contract)
        clauses, body = None, None
        while not c.done():
            word = c.peek()
            if word in CLAUSES and clauses is None:
                clauses = c.i
            if word in ("(", "[", "{"):
                close = self.pairs[c.i]
                following = self.tokens[close + 1][1] if close + 1 < c.end else ""
                if word == "{" and following not in CONTINUES:
                    body = self.offset(c.i), self.end(close)
                    if contract is None and clauses is not None:
                        contract = self.source(clauses, c.i)
                    c.i = close + 1
                    break
                c.i = close + 1
                continue
            c.i += 1
            if word == ";":
                break
        self.rust.functions.append(Function(
            name, owner, trait, mode, public, opened, generics, receiver, params, ret, contract, line,
            self.offset(start), body, block, self.markers(line), mutable))


def last_segment(ty: tuple) -> tuple[str, tuple]:
    return ty[1][-1] if ty[0] == "path" else ("", ())


def read_rust(text: str) -> Rust:
    try:
        return Reader(text).read()
    except Unreadable as problem:
        raise ScaffoldError(f"the file is not readable Rust: {problem}") from problem


# ---------------------------------------------------------------- names and types

def camel(name: str, *, upper: bool = False) -> str:
    """`NotApplied` and `not_applied` as `notApplied`; an acronym at the front is lowered whole."""
    text = "".join(part[0].upper() + part[1:] for part in name.split("_") if part) or name
    if upper:
        return text
    head = re.match(r"[A-Z]+(?=[A-Z][a-z])|[A-Z]+$|[A-Z]", text)
    return text[:head.end()].lower() + text[head.end():] if head else text


def lean_name(name: str) -> str:
    """`name` as Lean reads it: a reserved word stands between guillemets."""
    return f"\u00ab{name}\u00bb" if name in LEAN_RESERVED else name


@dataclass
class Types:
    """Rust types as Lean types. `carriers` maps a Rust name to its Lean name."""
    carriers: dict[str, str]
    sequence: str = "List"
    open: dict[str, None] = field(default_factory=dict)   # the types without a known carrier

    def lean(self, ty: tuple, *, atom: bool = False) -> str:
        text, compound = self.render(ty)
        return f"({text})" if atom and compound else text

    def render(self, ty: tuple) -> tuple[str, bool]:
        if ty[0] == "tuple":
            if not ty[1]:
                return "Unit", False
            return " \u00d7 ".join(self.lean(part, atom=True) for part in ty[1]), True
        if ty[0] == "slice":
            return f"{self.sequence} {self.lean(ty[1], atom=True)}", True
        name, args = last_segment(ty)
        if not name:
            self.open["a type without a name"] = None
            return f"{TODO}_type", False
        if name in self.carriers:
            head = self.carriers[name]
        elif name in UNSIGNED:
            return "Nat", False
        elif name in SIGNED:
            return "Int", False
        elif name == "bool":
            return "Bool", False
        elif name in ("str", "String"):
            return "String", False
        elif name == "char":
            return "Char", False
        elif name in HOLDERS and args:
            return self.render(args[-1])
        elif name in SEQUENCES and args:
            return f"{self.sequence} {self.lean(args[0], atom=True)}", True
        elif name == "Result" and len(args) == 2:
            return f"Except {self.lean(args[1], atom=True)} {self.lean(args[0], atom=True)}", True
        elif name in ("Ordering", "Option"):
            head = name
        else:
            head = name
            self.open[name] = None
        rendered = "".join(f" {self.lean(arg, atom=True)}" for arg in args)
        return f"{head}{rendered}", bool(rendered)


def types_of(rust: Rust, namespace: str = "", known: dict[str, str] | None = None, sequence: str = "List") -> Types:
    """The carriers of a module: its own types under `namespace`, then those that are mapped already."""
    prefix = f"{namespace}." if namespace else ""
    return Types({**{adt.name: prefix + lean_name(adt.name) for adt in rust.adts}, **(known or {})}, sequence)


def within(types: Types, item: Adt | Function) -> Types:
    """The same carriers inside a generic item. What stays open is shared."""
    names = {name: name for name in item.generics}
    owner = item.name if isinstance(item, Adt) else item.owner
    if owner:
        names["Self"] = types.carriers.get(owner, owner)
    return Types({**types.carriers, **names}, types.sequence, types.open)


# ---------------------------------------------------------------- Lean text

DERIVING = "DecidableEq, Repr"


def lean_adt(adt: Adt, types: Types, *, source: str, name: str | None = None) -> str:
    """The Lean mirror of one struct or enum."""
    scope = within(types, adt)
    parameters = "".join(f" ({generic} : Type)" for generic in adt.generics)
    keyword = "structure" if adt.kind == "struct" else "inductive"
    lines = [f"/-- `{adt.name}` of `{source}`. -/", f"{keyword} {name or lean_name(adt.name)}{parameters} where"]
    lines += [f"  {lean_name(camel(slot.name))} : {scope.lean(slot.ty)}" for slot in adt.fields]
    for variant in adt.variants:
        payload = "".join(f" ({lean_name(camel(slot.name))} : {scope.lean(slot.ty)})" for slot in variant.fields)
        lines.append(f"  | {lean_name(camel(variant.name))}{payload}")
    return "\n".join([*lines, f"  deriving {DERIVING}"]) + "\n"


def binders(function: Function, types: Types, *, self_name: str = "self", nonempty: bool = False) -> tuple[str, str, bool]:
    """The Lean binders of a function, its arguments, and whether it answers with a proposition."""
    scope = within(types, function)
    text = "".join(f" {{{generic} : Type}}" for generic in function.generics)
    if nonempty:
        text += "".join(f" [Nonempty {generic}]" for generic in function.generics)
    slots = [(lean_name(slot.name), scope.lean(slot.ty)) for slot in function.params]
    if function.receiver:
        slots.insert(0, (self_name, scope.carriers["Self"]))
    text += "".join(f" ({name} : {ty})" for name, ty in slots)
    return text, "".join(f" {name}" for name, _ in slots), bool(function.ret and last_segment(function.ret.ty)[0] == "bool")


def lean_definition(function: Function, types: Types, name: str, *, source: str, self_name: str = "self") -> str:
    """The reference definition that a link names. Its body is open."""
    text, _, proposition = binders(function, types, self_name=self_name)
    result = "Prop" if proposition else within(types, function).lean(function.ret.ty) if function.ret else "Unit"
    return f"/-- `{function.path}` of `{source}`. -/\ndef {name}{text} : {result} :=\n  sorry\n"


def link_theorem(function: Function, types: Types, reference: str, *, self_name: str = "self") -> str:
    """`link_<definition>`, which relates what Link generates to the Lean reference. Its proof is open."""
    text, arguments, proposition = binders(function, types, self_name=self_name, nonempty=True)
    relation = "\u2194" if proposition else "="
    return (f"theorem link_{function.flat}{text} :\n"
            f"    {function.flat}{arguments} {relation} {reference}{arguments} := by\n  sorry\n")


# ---------------------------------------------------------------- Verus text

def spec_type(ty: tuple) -> str:
    """The type of a specification's parameter: references go, and a list is its sequence."""
    if ty[0] == "tuple":
        parts = [spec_type(part) for part in ty[1]]
        return f"({', '.join(parts)}{',' if len(parts) == 1 else ''})"
    if ty[0] == "slice":
        return f"Seq<{spec_type(ty[1])}>"
    if ty[0] != "path":
        raise ScaffoldError("one of its types has no specification that this tool can write")
    name, args = last_segment(ty)
    if name == "Vec":
        return f"Seq<{spec_type(args[0])}>"
    if name in ("str", "String"):
        return "Seq<char>"
    path = "::".join(segment for segment, _ in ty[1] if segment != "::")
    return path + (f"<{', '.join(spec_type(arg) for arg in args)}>" if args else "")


def viewed(ty: tuple) -> bool:
    return ty[0] == "slice" or last_segment(ty)[0] in VIEWED


def spec_value(slot: Slot) -> str:
    """An executable value where its specification type is expected."""
    inner = ([ty for ty in (slot.ty[1:] if slot.ty[0] == "slice" else last_segment(slot.ty)[1])] if slot.ty[0] != "tuple"
             else list(slot.ty[1]))
    while inner:
        ty = inner.pop()
        if viewed(ty):
            raise ScaffoldError(f"`{slot.name}` holds a list or a text inside another type")
        inner += ty[1] if ty[0] == "tuple" else last_segment(ty)[1]
    if "&" in slot.source[1:]:
        raise ScaffoldError(f"`{slot.name}` holds a reference inside another type")
    return f"{slot.name}@" if viewed(slot.ty) else f"*{slot.name}" if slot.source.startswith("&") else slot.name


def seed_contract(function: Function, indent: str = "") -> tuple[str, str]:
    """An open specification for a function without a contract, and the clause that binds the function to it.

    The body is `arbitrary()`, which no implementation satisfies. Raises for a function whose
    contract is not an equation between its answer and its arguments.
    """
    if function.mutable:
        raise ScaffoldError("it writes through `&mut`, so its contract relates the old and the new value")
    if function.ret is None:
        raise ScaffoldError("it answers nothing")
    if any(slot.ty[0] in ("impl", "dyn", "other") or re.search(r"\bFn(Mut|Once)?\b", slot.source) for slot in function.params):
        raise ScaffoldError("it takes a closure or an unnamed type")
    parameters = [f"{slot.name}: {spec_type(slot.ty)}" for slot in function.params]
    if function.receiver:
        parameters.insert(0, "self")
    generics = f"<{', '.join(function.generics)}>" if function.generics else ""
    scope = "self." if function.receiver else "Self::" if function.owner else ""
    call = f"{scope}{function.name}_spec({', '.join(spec_value(slot) for slot in function.params)})"
    spec = (f"{indent}/// {TODO}: what `{function.path}` answers.\n"
            f"{indent}pub open spec fn {function.name}_spec{generics}({', '.join(parameters)}) -> {spec_type(function.ret.ty)} {{\n"
            f"{indent}    arbitrary()\n{indent}}}\n")
    return spec, f"{function.ret.name} => ensures {spec_value(function.ret)} == {call}"


def shipped(body: str) -> str:
    """The body with blanks for what only Verus reads: attributes, the item below a ghost `cfg`, proof blocks, assertions."""
    tokens = tokenize(body)
    pairs, result, at = brackets(tokens), list(body), 0

    def word(index: int) -> str:
        return tokens[index][1] if index < len(tokens) else ""

    def item_end(index: int) -> int:
        binding = word(index) == "let"
        while index < len(tokens) and word(index) != "}":
            brace, separator = word(index) == "{", word(index) in (";", ",")
            index = pairs.get(index, index)
            if separator or brace and not binding:
                return index
            index += 1
        return index - 1

    while at < len(tokens):
        opening = at + 1 + (word(at + 1) == "!")
        if word(at) == "#" and word(at + 1) == "[":
            last = pairs[at + 1]
            words = [word(index) for index in range(at + 2, last)]
            if words[:2] == ["cfg", "("] and "verus_keep_ghost" in words and "not" not in words:
                last = item_end(last + 1)
        elif word(at) in ("proof", "proof_decl", "assert") and word(opening) in ("{", "("):
            last = pairs[opening]
        else:
            at += 1
            continue
        for spot in range(tokens[at][2], tokens[last][2] + len(tokens[last][1])):
            if result[spot] != "\n":
                result[spot] = " "
        at = last + 1
    return "".join(result)


def mutation(text: str, function: Function) -> tuple[str, str] | None:
    """One line of the body that stands once in the file, and the line with one operator changed.

    It is a guess at a defect that the contract refuses. Its author checks that and names the defect.
    """
    if not function.body:
        return None
    body = shipped(text[slice(*function.body)]).splitlines()
    for before, after in FLIPS:
        for line in body:
            find = line.split("//", 1)[0].strip()
            # `<` and `>` may enclose generics, so an operator counts only between spaces.
            pattern = rf"\b{before}\b" if before.isalpha() else rf"(?<= ){re.escape(before)}(?= )"
            match = re.search(pattern, find)
            if match and '"' not in find and not find.startswith("#") and text.count(find) == 1:
                return find, find[:match.start()] + after + find[match.end():]
    return None


# ---------------------------------------------------------------- the plan

class Changes:
    """What to write. Every edit is made on text in memory, so a refused plan touches nothing."""

    def __init__(self, root: Path):
        self.root = Path(root)
        self.before: dict[str, str | None] = {}
        self.after: dict[str, str] = {}
        self.notes: list[str] = []

    def note(self, text: str):
        """Something that stays open, for the author."""
        if text not in self.notes:
            self.notes.append(text)

    def read(self, path: str) -> str | None:
        if path in self.after:
            return self.after[path]
        if path not in self.before:
            file = self.root / path
            self.before[path] = file.read_text(encoding="utf-8") if file.is_file() else None
        return self.before[path]

    def need(self, path: str) -> str:
        text = self.read(path)
        if text is None:
            raise ScaffoldError(f"{path} is missing")
        return text

    def put(self, path: str, text: str):
        self.read(path)
        self.after[path] = text

    def create(self, path: str, text: str) -> bool:
        """A new file. One that exists is left as it is."""
        if self.read(path) is not None:
            return False
        self.put(path, text)
        return True

    def insert(self, path: str, pieces: list[tuple[int, str]]):
        """Insert each text at its offset in the file as it now stands. Texts at one offset keep their order."""
        text, result, at = self.need(path), [], 0
        for offset, piece in sorted(pieces, key=lambda entry: entry[0]):
            result += [text[at:offset], piece]
            at = offset
        self.put(path, "".join(result) + text[at:])

    def before_last(self, path: str, line: str, piece: str):
        """Insert above the last line that reads `line`."""
        found = list(re.finditer(rf"^{re.escape(line)}[ \t]*$", self.need(path), re.M))
        if not found:
            raise ScaffoldError(f"{path} has no line `{line}`")
        self.insert(path, [(found[-1].start(), piece)])

    def json_add(self, path: str, keys: tuple[str, ...], entries: dict | list) -> list:
        """Add members to the object, or items to the list, at `keys`; the rest of the file keeps its layout.

        A member that is present stays. Answers with the names of the members, or the items, that were added.
        """
        text, added = json_insert(self.need(path), keys, entries, path)
        if added:
            self.put(path, text)
        return added

    def rows(self, path: str, rows: list[dict[str, str]], key: tuple[str, ...], after=None) -> list[dict[str, str]]:
        """Add the rows whose `key` columns are not in the table, below the last row that `after` accepts."""
        text = self.need(path)
        lines = text.split("\n")
        tail = lines.pop() if lines[-1] == "" else None
        columns = lines[0].split("\t")
        table = [dict(zip(columns, line.split("\t"))) for line in lines[1:]]
        present = {tuple(row.get(name, "") for name in key) for row in table}
        fresh = []
        for row in rows:
            if set(row) != set(columns):
                raise ScaffoldError(f"{path}: a row has the columns {sorted(row)}, the table has {sorted(columns)}")
            if any(re.search(r"[\t\r\n]", value) for value in row.values()):
                raise ScaffoldError(f"{path}: a value holds a tab or a line break")
            identity = tuple(row[name] for name in key)
            if identity not in present:
                present.add(identity)
                fresh.append(row)
        if fresh:
            at = max((index for index, row in enumerate(table, 2) if after and after(row)), default=len(lines))
            lines[at:at] = ["\t".join(row[name] for name in columns) for row in fresh]
            self.put(path, "\n".join(lines) + ("" if tail is None else "\n"))
        return fresh

    def changed(self) -> list[str]:
        return [path for path in self.after if self.after[path] != self.before.get(path)]

    def diff(self) -> str:
        parts = []
        for path in self.changed():
            before = self.before.get(path)
            for line in difflib.unified_diff((before or "").splitlines(keepends=True), self.after[path].splitlines(keepends=True),
                                             "/dev/null" if before is None else f"a/{path}", f"b/{path}"):
                parts.append(line if line.endswith("\n") else f"{line}\n\\ No newline at end of file\n")
        return "".join(parts)

    def write(self):
        """Write each file whole. A file that changed on disk since it was read is refused before any write."""
        for path in self.changed():
            file = self.root / path
            if (file.read_text(encoding="utf-8") if file.is_file() else None) != self.before.get(path):
                raise ScaffoldError(f"{path} changed while the plan was made")
        for path in self.changed():
            file = self.root / path
            file.parent.mkdir(parents=True, exist_ok=True)
            mode = file.stat().st_mode & 0o777 if file.exists() else 0o644
            handle, temporary = tempfile.mkstemp(dir=file.parent, prefix=".scaffold-")
            with os.fdopen(handle, "w", encoding="utf-8") as stream:
                stream.write(self.after[path])
            os.chmod(temporary, mode)
            os.replace(temporary, file)


def json_insert(text: str, keys: tuple[str, ...], entries: dict | list, path: str = "json") -> tuple[str, list]:
    """`text` with the members or items added at `keys`, and which of them were new."""
    decoder = json.JSONDecoder()

    def blank(at: int) -> int:
        while at < len(text) and text[at] in " \t\r\n":
            at += 1
        return at

    def members(at: int):
        """(key, start of its value) of each member of the object at `at`."""
        at = blank(at + 1)
        while text[at] != "}":
            key, at = decoder.raw_decode(text, at)
            at = blank(blank(at) + 1)
            yield key, at
            at = blank(decoder.raw_decode(text, at)[1])
            if text[at] == ",":
                at = blank(at + 1)

    json.loads(text)
    at = blank(0)
    for key in keys:
        at = next((start for name, start in members(at) if name == key), None) if text[at] == "{" else None
        if at is None:
            raise ScaffoldError(f"{path} has no {' > '.join(keys)}")
    value, end = decoder.raw_decode(text, at)
    if type(value) is not type(entries):
        raise ScaffoldError(f"{path}: {' > '.join(keys) or 'the top'} is a {type(value).__name__}")
    if isinstance(entries, dict):
        added = [key for key in entries if key not in value]
        pieces = [f"{json.dumps(key, ensure_ascii=False)}: {json.dumps(entries[key], indent=2, ensure_ascii=False)}" for key in added]
    else:
        added = [item for item in entries if item not in value]
        pieces = [json.dumps(item, indent=2, ensure_ascii=False) for item in added]
    if not added:
        return text, []
    base = re.match(r"[ \t]*", text[text.rfind("\n", 0, at) + 1:])[0]
    block = ",\n".join(base + "  " + piece.replace("\n", "\n" + base + "  ") for piece in pieces)
    kept = text[:end - 1].rstrip()
    result = f"{kept}{',' if value else ''}\n{block}\n{base}{text[end - 1:]}"
    json.loads(result)
    return result, added


@dataclass
class Target:
    """The module to scaffold."""
    path: str                # from the root of the repository
    area: str
    rust: Rust
    options: argparse.Namespace

    @property
    def stem(self) -> str:
        path = PurePosixPath(self.path)
        return path.parent.name if path.stem in ("mod", "lib") else path.stem


def resolve(root: Path, name: str) -> str:
    """The path of the Rust file from the root, whether given from there or from the working directory."""
    root = root.resolve()
    for file in ((root / name).resolve(), Path(name).resolve()):
        if file.is_file() and file.is_relative_to(root):
            if file.suffix != ".rs":
                raise ScaffoldError(f"{name} is not a Rust file")
            return file.relative_to(root).as_posix()
    raise ScaffoldError(f"{name} is no file of this repository")


def plan(root: Path, options: argparse.Namespace) -> Changes:
    if not NAME.fullmatch(options.area):
        raise ScaffoldError(f"{options.area!r} is no area name: use lower case letters, digits and `_`")
    changes = Changes(root)
    path = resolve(Path(root), options.file)
    rust = read_rust(changes.need(path))
    for problem in rust.unread:
        changes.note(f"{path} {problem}: this item was not read")
    if not rust.functions:
        raise ScaffoldError(f"{path} has no function to verify")
    for adt in rust.adts:
        for name in adt.ghost:
            changes.note(f"`{adt.name}` keeps `{name}` out of its Lean mirror: it is ghost, or built under a condition")
    estate.plan(Target(path, options.area, rust, options), changes)
    return changes


def parser() -> argparse.ArgumentParser:
    arguments = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    arguments.add_argument("--file", required=True, help="the Rust module, from the root of the repository")
    arguments.add_argument("--area", required=True, help="the area that owns the module")
    act = arguments.add_mutually_exclusive_group()
    act.add_argument("--dry-run", action="store_true", help="print the plan as a diff and write nothing (the default)")
    act.add_argument("--write", action="store_true", help="apply the plan")
    arguments.add_argument("--root", type=Path, default=estate.ROOT, help=argparse.SUPPRESS)
    estate.add_arguments(arguments)
    return arguments


def main(argv: list[str] | None = None) -> int:
    options = parser().parse_args(argv)
    try:
        changes = plan(options.root, options)
        changed = changes.changed()
        if options.write:
            changes.write()
        else:
            sys.stdout.write(changes.diff())
    except ScaffoldError as problem:
        print(f"scaffold_link: {problem}", file=sys.stderr)
        return 1
    print(f"{'wrote' if options.write else 'would write'} {len(changed)} files" if changed else "nothing is missing", file=sys.stderr)
    for path in changed if options.write else ():
        print(f"  {path}", file=sys.stderr)
    for note in changes.notes:
        print(f"open: {note}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
