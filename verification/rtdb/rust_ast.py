"""A Rust reader for the census: tokens, items, types, and the bodies that decide nothing.

`parse_file` reads the items of a file (structs, enums, traits, impls, functions,
uses, modules, aliases), looking inside `verus!`. `BodyReader.body` turns a function body
into an expression tree and is a whitelist: it knows only the constructs that decide
nothing, and raises `Decides` with the reason on every other token. A construct this
file has never heard of is therefore rejected, not skipped.

An item this reader cannot parse is left out. A name that is left out resolves to
nothing, and the glue rule rejects a call it cannot resolve.
"""

from __future__ import annotations

import re
from bisect import bisect_right

TOKEN = re.compile(r"""
    (?P<ws>\s+)
  | (?P<line>//[^\n]*)
  | (?P<block>/\*)
  | (?P<raw>(?:br|cr|r)(?P<h>\#*)"(?s:.*?)"(?P=h))
  | (?P<str>[bc]?"(?:[^"\\]|\\(?s:.))*")
  | (?P<char>b?'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.)|[^\\'\n])')
  | (?P<life>'[A-Za-z_]\w*)
  | (?P<num>\d[\d_]*(?:\.\d[\d_]*)?(?:[eE][+-]?\d[\d_]*)?\w*)
  | (?P<ident>(?:r\#)?[^\W\d]\w*)
  | (?P<op>::|->|=>|\.\.=|\.\.\.|\.\.|&&|\|\||==|!=|<=|>=|[-+*/%^&|]=|.)
""", re.X)
COMMENT_EDGE = re.compile(r"/\*|\*/")

IDENT, LIT, LIFE, OP = "i", "l", "'", "o"
KIND = {"raw": LIT, "str": LIT, "char": LIT, "num": LIT, "life": LIFE, "ident": IDENT, "op": OP}
CLOSE = {"(": ")", "[": "]", "{": "}"}


class Unreadable(Exception):
    """An item this reader does not parse."""


class Decides(Exception):
    """A body, or a call in it, that is not mechanical; the message says why."""


def tokenize(text: str) -> list[tuple[str, str, int]]:
    """(kind, text, offset) of every token. A tuple index `x.0.1` lexes as numbers."""
    out, i, n = [], 0, len(text)
    match = TOKEN.match
    while i < n:
        m = match(text, i)
        kind = m.lastgroup
        if kind == "h":
            kind = "raw"
        if kind == "block":
            depth, i = 1, i + 2
            while depth:
                e = COMMENT_EDGE.search(text, i)
                if not e:
                    return out
                depth += 1 if e.group() == "/*" else -1
                i = e.end()
            continue
        if kind == "num" and out and out[-1][1] == "." and "." in m.group():
            # `x.0.1`: two tuple indices, not a float
            head = m.group().split(".", 1)[0]
            out.append((LIT, head, i))
            i += len(head)
            continue
        if kind not in ("ws", "line"):
            word = m.group()
            out.append((KIND[kind], word[2:] if kind == "ident" and word.startswith("r#") else word, i))
        i = m.end()
    return out


def brackets(tokens) -> dict[int, int]:
    """Index of the closing token of every `(`, `[` and `{`."""
    pairs, stack = {}, []
    for i, (kind, word, _) in enumerate(tokens):
        if kind != OP:
            continue
        if word in "([{":
            stack.append(i)
        elif word in ")]}":
            if not stack or CLOSE[tokens[stack[-1]][1]] != word:
                raise Unreadable("unbalanced brackets")
            pairs[stack.pop()] = i
    if stack:
        raise Unreadable("unbalanced brackets")
    return pairs


# ---------------------------------------------------------------- types
#
# ("path", ((segment, args), ...), assoc)   a path type; `assoc` holds `Output = T` bindings
# ("tuple", (T, ...)), ("slice", T), ("dyn", bounds), ("impl", bounds), ("other",)
# References and lifetimes are erased.

class Cursor:
    def __init__(self, tokens, pairs, start, end):
        self.t, self.pairs, self.i, self.end = tokens, pairs, start, end

    def peek(self, k=0) -> str:
        """The spelling of the next token; a literal or lifetime never equals syntax."""
        j = self.i + k
        if j >= self.end:
            return ""
        kind, word, _ = self.t[j]
        return word if kind in (IDENT, OP) else kind

    def kind(self, k=0) -> str:
        j = self.i + k
        return self.t[j][0] if j < self.end else ""

    def take(self, word: str) -> bool:
        if self.peek() == word:
            self.i += 1
            return True
        return False

    def need(self, word: str):
        if not self.take(word):
            raise Unreadable(f"expected {word!r}, found {self.peek()!r}")

    def ident(self) -> str:
        if self.kind() != IDENT:
            raise Unreadable(f"expected a name, found {self.peek()!r}")
        self.i += 1
        return self.t[self.i - 1][1]

    def group(self) -> "Cursor":
        """A cursor inside the bracket at the front; this one moves past it."""
        end = self.pairs[self.i]
        inner = Cursor(self.t, self.pairs, self.i + 1, end)
        self.i = end + 1
        return inner

    def done(self) -> bool:
        return self.i >= self.end

    def skip_angles(self):
        """Move past a balanced `<...>`."""
        depth = 0
        while not self.done():
            word = self.peek()
            if word in ("(", "[", "{"):
                self.i = self.pairs[self.i] + 1
                continue
            depth += (word == "<") - (word == ">")
            self.i += 1
            if word == ">=" and depth == 1:
                return
            if depth == 0:
                return
        raise Unreadable("unbalanced angle brackets")


def parse_type(c: Cursor):
    word = c.peek()
    if word in ("&", "&&"):
        c.i += 1
        if c.kind() == LIFE:
            c.i += 1
        c.take("mut")
        return parse_type(c)
    if word == "*":
        c.i += 2  # `*const T`, `*mut T`
        parse_type(c)
        return ("other",)
    if word == "(":
        inner, parts, comma = c.group(), [], False
        while not inner.done():
            parts.append(parse_type(inner))
            comma = inner.take(",")
        return parts[0] if len(parts) == 1 and not comma else ("tuple", tuple(parts))
    if word == "[":
        inner = c.group()
        return ("slice", parse_type(inner))
    if word == "!":
        c.i += 1
        return ("other",)
    if word in ("dyn", "impl"):
        c.i += 1
        return (word, parse_bounds(c))
    if word in ("fn", "unsafe", "extern", "for"):
        if c.take("for"):
            c.skip_angles()
        while c.peek() in ("unsafe", "extern", "l"):
            c.i += 1
        if c.take("fn"):
            c.group()
            if c.take("->"):
                parse_type(c)
            return ("other",)
        return parse_type(c)
    if word == "<":
        c.skip_angles()  # `<T as Trait>::Name`
        while c.take("::"):
            c.ident()
        return ("other",)
    if word == "_":
        c.i += 1
        return ("other",)
    return parse_path_type(c)


def parse_path_type(c: Cursor):
    segments, assoc = [("::", ())] if c.take("::") else [], {}
    while True:
        name, args = c.ident(), ()
        if c.peek() == "::" and c.peek(1) == "<":
            c.i += 1
        if c.peek() == "<":
            args, found = parse_args(c)
            assoc.update(found)
        elif c.peek() == "(" and name in ("Fn", "FnMut", "FnOnce", "AsyncFn", "AsyncFnMut", "AsyncFnOnce"):
            c.group()
            if c.take("->"):
                parse_type(c)
        segments.append((name, args))
        if c.peek() == "::" and c.kind(1) == IDENT:
            c.i += 1
            continue
        if c.take("!"):
            raise Unreadable("a macro in type position")
        return ("path", tuple(segments), tuple(sorted(assoc.items())))


def parse_args(c: Cursor):
    c.need("<")
    args, assoc = [], {}
    while not c.take(">"):
        if c.kind() == LIFE:
            c.i += 1
        elif c.kind() == LIT or c.peek() in ("-", "true", "false"):
            c.i += 1
            args.append(("other",))
        elif c.peek() == "{":
            c.group()
            args.append(("other",))
        elif c.kind() == IDENT and c.peek(1) == "=":
            name = c.ident()
            c.i += 1
            assoc[name] = parse_type(c)
        else:
            args.append(parse_type(c))
            if c.take(":"):
                parse_bounds(c)
        if not c.take(",") and c.peek() != ">":
            raise Unreadable("generic arguments")
    return tuple(args), assoc


def parse_bounds(c: Cursor):
    bounds = []
    while True:
        if c.kind() == LIFE:
            c.i += 1
        elif c.peek() in ("?", "~"):
            c.i += 1
            c.take("const")
            parse_type(c)
        elif c.peek() == "(":
            bounds.extend(parse_bounds(c.group()))
        elif c.peek() in ("for",):
            c.i += 1
            c.skip_angles()
            continue
        elif (c.kind() == IDENT and c.peek() != "where") or c.peek() == "::":
            bounds.append(parse_path_type(c))
        if not c.take("+"):
            return tuple(bounds)


# ---------------------------------------------------------------- items

class Fn:
    __slots__ = ("name", "line", "generics", "params", "receiver", "ret", "is_async", "attrs",
                 "span", "module", "impl", "file", "row", "spec", "body")

    def __init__(self, **kw):
        self.row = self.body = None
        for k, v in kw.items():
            setattr(self, k, v)


class Adt:
    __slots__ = ("name", "kind", "generics", "fields", "variants", "derives", "module", "tuple", "key")


class Trait:
    __slots__ = ("name", "generics", "supers", "fns", "module", "key")


class Impl:
    __slots__ = ("generics", "trait", "self_ty", "fns", "assoc", "module", "file")


class Alias:
    __slots__ = ("name", "generics", "ty", "module")


class Const:
    __slots__ = ("name", "ty", "module")


class Module:
    """One module: its items by name, `use` names, globs and child module declarations."""

    def __init__(self, crate, path, file, parent):
        self.crate, self.path, self.file, self.parent = crate, path, file, parent
        self.items: dict[str, list] = {}
        self.uses: dict[str, list[tuple[str, ...]]] = {}
        self.globs: list[tuple[str, ...]] = []
        self.children: list[tuple[str, str | None, "Module"]] = []  # out-of-line `mod x;`
        self.impls: list[Impl] = []
        self.fns: list[Fn] = []
        self.unread = 0
        self.around: Module | None = None  # the module around a block that has its own `use` lines

    def add(self, name, item):
        self.items.setdefault(name, []).append(item)


# What a census build turns off. Every other predicate may hold either way.
CFG_OFF = {"test", "verus_keep_ghost", "verus_only", "loom", "miri"}
# What Verus turns on when it reads the same file.
CFG_GHOST = {"verus_keep_ghost", "verus_only"}


def cfg(c: Cursor, ghost: bool = False):
    """A `cfg` predicate as True, False or None (depends on the build). `ghost` reads it as Verus does."""
    name = c.ident()
    if c.peek() == "(":
        inner, values = c.group(), []
        while not inner.done():
            values.append(cfg(inner, ghost))
            inner.take(",")
        if name == "not":
            return None if values[0] is None else not values[0]
        if name == "all":
            return False if False in values else None if None in values else True
        if name == "any":
            return True if True in values else None if None in values else False
        return None
    if c.take("="):
        c.i += 1
        return None
    if ghost and name in CFG_GHOST:
        return True
    return False if name in CFG_OFF else None


class ItemReader:
    """Reads the items of one file into a Module."""

    def __init__(self, text: str, file: str, ghost: bool = False):
        self.text, self.file, self.ghost = text, file, ghost
        self.tokens = tokenize(text)
        self.pairs = brackets(self.tokens)
        self.newlines = [m.start() for m in re.finditer("\n", text)]
        self.macros: set[str] = set()          # macro_rules names this file defines
        self.macro_traits: set[str] = set()    # traits some macro body implements
        self.derives: set[str] = set()

    def line(self, index: int) -> int:
        return bisect_right(self.newlines, self.tokens[index][2]) + 1

    def cursor(self) -> Cursor:
        return Cursor(self.tokens, self.pairs, 0, len(self.tokens))

    def attributes(self, c: Cursor):
        """Read outer attributes: (built, [(name, first index, end index)], #[path] target)."""
        on, attrs, path = True, [], None
        while c.peek() == "#":
            if c.peek(1) == "!":
                c.i += 1
            c.i += 1
            inner = c.group()
            start = inner.i
            name = inner.ident()
            while inner.take("::"):
                name += "::" + inner.ident()
            if name == "cfg":
                if cfg(inner.group(), self.ghost) is False:
                    on = False
            elif name == "path" and inner.take("="):
                path = self.tokens[inner.i][1].strip('"')
            elif name == "derive":
                body = inner.group()
                while not body.done():
                    self.derives.add(body.t[body.i][1])
                    body.i += 1
            elif name == "cfg_attr":
                self.derives |= {word for kind, word, _ in self.tokens[start:inner.end] if kind == IDENT}
            attrs.append((name, start, inner.end))
        return on, attrs, path

    def items(self, c: Cursor, module: Module):
        while not c.done():
            start = c.i
            try:
                self.item(c, module)
            except (Unreadable, KeyError, IndexError):
                module.unread += 1
                c.i = max(c.i, start)
                self.recover(c, start)
            if c.i == start:
                c.i += 1

    def recover(self, c: Cursor, start: int):
        """Skip the item at `start`: to its `;` or past its `{...}`."""
        c.i = start
        while not c.done():
            word = c.peek()
            if word in ("(", "["):
                c.i = self.pairs[c.i] + 1
                continue
            if word == "{":
                c.i = self.pairs[c.i] + 1
                return
            c.i += 1
            if word == ";":
                return

    def generics(self, c: Cursor) -> dict[str, tuple]:
        out: dict[str, tuple] = {}
        if c.peek() != "<":
            return out
        c.i += 1
        while not c.take(">"):
            if c.kind() == LIFE:
                c.i += 1
                if c.take(":"):
                    parse_bounds(c)
            else:
                if c.peek() == "#":
                    c.i += 1
                    c.group()
                if c.take("const"):
                    c.ident()
                    c.need(":")
                    parse_type(c)
                    if c.take("="):
                        c.i += 1
                else:
                    name = c.ident()
                    out[name] = parse_bounds(c) if c.take(":") else ()
                    if c.take("="):
                        parse_type(c)
            if not c.take(",") and c.peek() != ">":
                raise Unreadable("generics")
        return out

    def where(self, c: Cursor, generics: dict[str, tuple]):
        if not c.take("where"):
            return
        while not c.done() and c.peek() not in ("{", ";", "=", "requires", "ensures", "returns", "decreases",
                                                "recommends", "no_unwind", "opens_invariants", "default_ensures"):
            if c.kind() == LIFE:
                c.i += 1
                c.need(":")
                parse_bounds(c)
            else:
                if c.take("for"):
                    c.skip_angles()
                ty = parse_type(c)
                c.need(":")
                bounds = parse_bounds(c)
                if ty[0] == "path" and len(ty[1]) == 1 and ty[1][0][0] in generics:
                    name = ty[1][0][0]
                    generics[name] = generics[name] + bounds
            if not c.take(","):
                break

    def item(self, c: Cursor, module: Module, holder=None):
        on, attrs, path = self.attributes(c)
        if c.done():
            return
        start = c.i
        if c.take("pub") or c.take("crate"):
            if c.peek() == "(":
                c.group()
        ghost = False
        while True:
            word = c.peek()
            if word in ("open", "closed", "uninterp", "broadcast", "default", "tracked", "ghost") and \
                    c.kind(1) in (IDENT, OP) and c.peek(1) not in ("!", "::", "(") or word in ("spec", "proof", "axiom"):
                ghost = ghost or word in ("spec", "proof", "axiom", "broadcast", "uninterp", "tracked", "ghost")
                c.i += 1
                if word in ("open", "closed", "spec") and c.peek() == "(":
                    c.group()
                continue
            break
        if ghost or not on:
            return self.recover(c, start)
        if c.peek() == "exec":
            c.i += 1
        # function qualifiers
        k, is_async = 0, False
        while c.peek(k) in ("const", "async", "unsafe", "extern", "safe", LIT):
            is_async = is_async or c.peek(k) == "async"
            k += 1
        if c.peek(k) == "fn":
            c.i += k
            return self.function(c, module, holder, attrs, is_async)
        word = c.peek()
        if word == "use":
            c.i += 1
            self.use(c, module, ())
            c.need(";")
        elif word == "mod":
            c.i += 1
            name = c.ident()
            if c.take(";"):
                child = Module(module.crate, module.path + (name,), None, module)
                module.children.append((name, path, child))
                module.add(name, child)
            else:
                child = Module(module.crate, module.path + (name,), self.file, module)
                module.add(name, child)
                self.items(c.group(), child)
                module.children.append((name, path, child))
        elif word in ("struct", "enum", "union"):
            self.adt(c, module, word, attrs)
        elif word in ("trait", "unsafe") and (word == "trait" or c.peek(1) == "trait"):
            c.take("unsafe")
            self.trait(c, module)
        elif word in ("impl", "unsafe"):
            c.take("unsafe")
            self.impl(c, module)
        elif word == "type":
            c.i += 1
            a = Alias()
            a.name, a.module = c.ident(), module
            a.generics = self.generics(c)
            if c.take(":"):
                parse_bounds(c)
            if holder is None:
                c.need("=")
            elif not c.take("="):
                return self.recover(c, start)
            a.ty = parse_type(c)
            self.recover(c, c.i)
            if holder is None:
                module.add(a.name, a)
            elif isinstance(holder, Impl):
                holder.assoc[a.name] = a.ty
        elif word in ("const", "static"):
            c.i += 1
            c.take("mut")
            item = Const()
            item.name, item.module = c.ident(), module
            c.need(":")
            item.ty = parse_type(c)
            self.recover_const(c)
            if holder is None:
                module.add(item.name, item)
        elif word == "extern":
            if c.peek(1) == "crate":
                raise Unreadable("extern crate")
            self.recover(c, start)
        elif word == "macro_rules":
            c.i += 2
            self.macros.add(c.ident())
            self.macro_impls(c.group())
            c.take(";")
        elif c.kind() == IDENT and c.peek(1) in ("!", "::"):
            name = c.ident()
            while c.take("::"):
                name = c.ident()
            c.need("!")
            if name in ("verus", "verus_"):
                self.items(c.group(), module)
            else:
                self.macro_impls(c.group())
            c.take(";")
        elif word == ";":
            c.i += 1
        else:
            raise Unreadable(f"item {word!r}")

    def macro_impls(self, body: Cursor):
        """Record each `impl ... Trait for` a macro's tokens spell: its impls are unseen."""
        for i in range(body.i, body.end):
            if self.tokens[i][1] == "for" and i > body.i:
                j = i - 1
                if self.tokens[j][1] == ">":
                    depth = 0
                    while j > body.i:
                        depth += (self.tokens[j][1] == ">") - (self.tokens[j][1] == "<")
                        j -= 1
                        if depth == 0:
                            break
                self.macro_traits.add(self.tokens[j][1])

    def recover_const(self, c: Cursor):
        while not c.done():
            if c.peek() in ("(", "[", "{"):
                c.i = self.pairs[c.i] + 1
                continue
            c.i += 1
            if self.tokens[c.i - 1][1] == ";":
                return

    @staticmethod
    def use(c: Cursor, module: Module, prefix: tuple[str, ...]):
        if c.take("::"):
            prefix = ("::",)
        while True:
            if c.peek() == "{":
                inner = c.group()
                while not inner.done():
                    ItemReader.use(inner, module, prefix)
                    inner.take(",")
                return
            if c.take("*"):
                module.globs.append(prefix)
                return
            name = c.ident()
            if name == "self" and prefix:
                path = prefix
            else:
                path = prefix + (name,)
            if c.take("::"):
                prefix = path
                continue
            alias = path[-1]
            if c.take("as"):
                alias = c.ident()
            if alias != "_":
                module.uses.setdefault(alias, []).append(path)
            return

    def fields(self, c: Cursor) -> dict:
        out = {}
        while not c.done():
            on, _, _ = self.attributes(c)
            if c.take("pub") and c.peek() == "(":
                c.group()
            if c.peek() in ("ghost", "tracked") and c.kind(1) == IDENT:
                c.i += 1
            name = c.ident()
            c.need(":")
            ty = parse_type(c)
            if on:
                out[name] = ty if name not in out else ("other",)
            c.take(",")
        return out

    def positional(self, c: Cursor) -> dict:
        out, n = {}, 0
        while not c.done():
            self.attributes(c)
            if c.take("pub") and c.peek() == "(" and c.peek(1) in ("crate", "super", "self", "in"):
                c.group()
            out[str(n)] = parse_type(c)
            n += 1
            c.take(",")
        return out

    def adt(self, c: Cursor, module: Module, kind: str, attrs):
        c.i += 1
        a = Adt()
        a.kind, a.module, a.name = kind, module, c.ident()
        a.key = (module.crate, module.path, a.name)
        a.fields, a.variants, a.tuple = {}, {}, False
        a.derives = {self.tokens[i][1] for name, s, e in attrs if name in ("derive", "cfg_attr")
                     for i in range(s, e)}
        a.generics = self.generics(c)
        self.where(c, a.generics)
        if kind == "enum":
            body = c.group()
            while not body.done():
                on, _, _ = self.attributes(body)
                name, shape, fields = body.ident(), "unit", {}
                if body.peek() == "(":
                    shape, fields = "tuple", self.positional(body.group())
                elif body.peek() == "{":
                    shape, fields = "braced", self.fields(body.group())
                if body.take("="):
                    while not body.done() and body.peek() != ",":
                        body.i = self.pairs[body.i] + 1 if body.peek() in ("(", "[", "{") else body.i + 1
                if on:
                    a.variants[name] = (shape, fields)
                body.take(",")
        elif c.peek() == "(":
            a.tuple, a.fields = True, self.positional(c.group())
            self.where(c, a.generics)
            c.need(";")
        elif not c.take(";"):
            a.fields = self.fields(c.group())
        module.add(a.name, a)

    def trait(self, c: Cursor, module: Module):
        c.need("trait")
        t = Trait()
        t.name, t.module, t.fns = c.ident(), module, {}
        t.key = (module.crate, module.path, t.name)
        t.generics = self.generics(c)
        t.supers = parse_bounds(c) if c.take(":") else ()
        self.where(c, t.generics)
        module.add(t.name, t)
        body = c.group()
        while not body.done():
            start = body.i
            try:
                self.item(body, module, t)
            except (Unreadable, KeyError, IndexError):
                module.unread += 1
                self.recover(body, start)
            if body.i == start:
                body.i += 1

    def impl(self, c: Cursor, module: Module):
        c.need("impl")
        im = Impl()
        im.module, im.fns, im.assoc, im.file = module, {}, {}, self.file
        im.generics = self.generics(c)
        c.take("const")
        negative = c.take("!")
        first = parse_type(c)
        im.trait, im.self_ty = None, first
        if c.take("for"):
            im.trait, im.self_ty = first, parse_type(c)
        self.where(c, im.generics)
        body = c.group()
        if negative:
            return
        module.impls.append(im)
        while not body.done():
            start = body.i
            try:
                self.item(body, module, im)
            except (Unreadable, KeyError, IndexError):
                module.unread += 1
                self.recover(body, start)
            if body.i == start:
                body.i += 1

    def function(self, c: Cursor, module: Module, holder, attrs, is_async):
        at = c.i
        c.need("fn")
        name = c.ident()
        generics = self.generics(c)
        params, receiver, args = [], False, c.group()
        while not args.done():
            self.attributes(args)
            if args.peek() in ("Tracked", "Ghost", "verus_tmp") and args.peek(1) == "(":
                raise Unreadable("ghost parameter")
            k = args.i
            while args.peek() in ("&", "mut") or args.kind() == LIFE:
                args.i += 1
            if args.peek() == "self" and args.peek(1) in ("", ",", ":"):
                args.i += 1
                held = [t[1] for t in args.t[k:args.i - 1]]
                receiver = "typed" if args.peek() == ":" else "value" if "&" not in held else "mut" if "mut" in held else "ref"
                params.append(("self", parse_type(args) if args.take(":") else None))
                args.take(",")
                continue
            args.i = k
            pattern = parse_pattern(args)
            args.need(":")
            params.append((pattern, parse_type(args)))
            args.take(",")
        ret = ("tuple", ())
        if c.take("->"):
            if c.peek() == "(" and c.kind(1) == IDENT and c.peek(2) == ":":
                named = c.group()  # Verus `-> (r: T)`
                named.i += 2
                ret = parse_type(named)
            else:
                ret = parse_type(c)
        self.where(c, generics)
        spec = c.peek() not in ("{", ";")
        while c.peek() not in ("{", ";"):
            if c.done():
                raise Unreadable("function without an end")
            c.i = self.pairs[c.i] + 1 if c.peek() in ("(", "[") else c.i + 1
        span = None
        if c.peek() == "{":
            span = (c.i, self.pairs[c.i])
            c.i = self.pairs[c.i] + 1
        else:
            c.i += 1
        fn = Fn(name=name, line=self.line(at), generics=generics, params=params, receiver=receiver, ret=ret,
                is_async=is_async, attrs=[a[0] for a in attrs], span=span, module=module, impl=holder,
                file=self.file, spec=spec)
        module.fns.append(fn)
        if holder is None:
            module.add(name, fn)
        else:
            holder.fns.setdefault(name, []).append(fn)


# ---------------------------------------------------------------- bodies
#
# Patterns: ("bind", name) | ("wild",) | ("tuple", (P, ...)) | ("fields", path, ((field, P), ...))
# Expressions:
#   ("lit", text)  ("path", ((segment, args), ...), qself)  ("field", E, name)
#   ("call", path, args, turbofish)  ("method", E, name, args)
#   ("struct", path, ((field, E), ...), base)  ("tuple", (E, ...))  ("array", (E, ...))
#   ("ref", E)  ("deref", E)  ("try", E)  ("await", E)  ("macro", name, (E, ...), format)
#   ("block", statements, tail), where a first statement ("use", Module) holds the block's own `use` lines
#    ("async", block)
#   ("match", E, ((path, P or None, E), ...)) and ("loop", block): see `BodyReader.answered` and `steps`
#   ("leave", "return", "break" or "continue", E or None), only as an arm of a match
# Statements: ("let", P, type, E)  ("expr", E)  ("assign", E, E)

def parse_pattern(c: Cursor):
    """An irrefutable pattern (the compiler rejects any other shape in these positions)."""
    while c.take("&") or c.take("&&") or c.take("mut") or c.take("ref"):
        pass
    if c.take("_"):
        return ("wild",)
    if c.peek() == "(":
        inner, parts = c.group(), []
        while not inner.done():
            if inner.take(".."):
                parts.append(None)
            else:
                parts.append(parse_pattern(inner))
            inner.take(",")
        return ("tuple", tuple(parts))
    if c.peek() == "[":  # irrefutable for an array; `let ... else` is refused where it stands
        inner, parts = c.group(), []
        while not inner.done():
            parts.append(None if inner.take("..") else parse_pattern(inner))
            if not inner.take(",") and not inner.done():
                raise Unreadable("an array pattern")
        return ("array", tuple(parts))
    path = [c.ident()]
    while c.take("::"):
        path.append(c.ident())
    if c.peek() == "(":
        inner, parts, n = c.group(), [], 0
        while not inner.done():
            if inner.take(".."):
                n = None  # the source does not say which field follows
            else:
                parts.append((".." if n is None else str(n), parse_pattern(inner)))
                n = None if n is None else n + 1
            inner.take(",")
        return ("fields", tuple(path), tuple(parts))
    if c.peek() == "{":
        inner, parts = c.group(), []
        while not inner.done():
            if inner.take(".."):
                parts.append(("..", ("wild",)))
                continue
            while inner.take("ref") or inner.take("mut"):
                pass
            if inner.kind() == LIT:
                name = inner.t[inner.i][1]
                inner.i += 1
            else:
                name = inner.ident()  # an attribute, `@` or `|` is not read here
            parts.append((name, parse_pattern(inner) if inner.take(":") else ("bind", name)))
            inner.take(",")
        return ("fields", tuple(path), tuple(parts))
    if len(path) > 1:
        raise Unreadable("a path pattern")
    return ("bind", path[0])


KEYWORD_REASON = {
    "if": "branches with if", "match": "branches with match", "while": "loops", "for": "loops", "loop": "loops",
    "else": "branches with else", "unsafe": "has an unsafe block", "break": "exits early",
    "continue": "exits early", "yield": "yields", "as": "casts a value", "move": "has a closure",
    "true": "fixes a boolean in code", "false": "fixes a boolean in code",
}
ITEM_WORDS = {"fn", "struct", "enum", "impl", "trait", "mod", "use", "static", "const", "type", "macro_rules", "union",
              "extern"}
FORMAT_MACROS = {"format", "format_args", "write", "writeln"}
TRACE_MACROS = {"trace", "debug", "info", "warn", "error"}


NAMES = ("names",)  # the body of a table that names each case


def plain(pattern) -> bool:
    """A pattern that takes every value and gives each part a name."""
    if pattern is None or pattern[0] not in ("bind", "tuple"):
        return False
    return not pattern[1][:1].isupper() if pattern[0] == "bind" else all(map(plain, pattern[1]))


def leaves(e) -> bool:
    """Whether an expression may leave the loop around it, or holds a loop of its own."""
    if not isinstance(e, tuple):
        return False
    return e[:1] in (("try",), ("leave",), ("loop",)) or any(map(leaves, e))


class BodyReader:
    def __init__(self, tokens, pairs, macros):
        self.tokens, self.pairs, self.macros = tokens, pairs, macros

    def body(self, span):
        c = Cursor(self.tokens, self.pairs, span[0], span[1] + 1)
        try:
            return self.block(c)
        except (Unreadable, KeyError, IndexError) as error:
            raise Decides(f"has a construct outside the mechanical grammar ({error})")

    def names_each_case(self, span) -> bool:
        """Whether the body is one `match` that gives each variant its own text, no two alike.

        Each arm is `Variant`, `Variant(..)` or `Variant { .. }`, whose parts it does not look
        at, and answers one plain text. `_`, a guard, `|` and an escape are no part of it, so
        the compiler's check that a `match` is complete makes the table complete."""
        c = Cursor(self.tokens, self.pairs, span[0], span[1] + 1)
        try:
            body = c.group()
            if not body.take("match"):
                return False
            body.take("*")
            body.ident()
            while body.take("."):
                body.ident()
            arms, texts = body.group(), []
            if not body.done():
                return False
            while not arms.done():
                arms.ident()
                arms.need("::")  # a bare name could also be a binding, which takes every case
                name = arms.ident()
                while arms.take("::"):
                    name = arms.ident()
                if arms.peek() in ("(", "{"):
                    parts = arms.group()
                    while not parts.done():
                        if not (parts.take("_") or parts.take("..") or parts.take(",")):
                            return False
                if not name[:1].isupper() or not arms.take("=>"):
                    return False
                inner = arms.group() if arms.peek() == "{" else arms
                text = inner.t[inner.i][1] if inner.kind() == LIT else ""
                inner.i += 1
                if not re.fullmatch(r'b?"[^"\\]+"', text) or text in texts or (inner is not arms and not inner.done()):
                    return False
                texts.append(text)
                if not arms.take(",") and not arms.done() and inner is arms:
                    return False
            return len(texts) > 1
        except (Unreadable, KeyError, IndexError):
            return False

    def hands_on(self, span):
        """The body ("port", asked, ((path, fields, E), ...)), when it is nothing but one `match` on
        one name, whose every arm is `Enum::Variant` or `Enum::Variant { a, b }` and one expression.

        A wildcard, a guard, `|`, `..`, a renamed field and a statement beside the match are no part
        of it. `glue.Judge.port` judges the arms."""
        c = Cursor(self.tokens, self.pairs, span[0], span[1] + 1)
        try:
            body, arms = c.group(), []
            body.need("match")
            asked, inside = body.ident(), body.group()
            if not body.done():
                return None
            while not inside.done():
                path, fields = [inside.ident()], []
                while inside.take("::"):
                    path.append(inside.ident())
                if inside.peek() == "{":
                    named = inside.group()
                    while not named.done():
                        fields.append(named.ident())
                        if not named.take(",") and not named.done():
                            return None
                inside.need("=>")
                arms.append((tuple(path), tuple(fields), self.expr(inside)))
                if not inside.take(",") and not inside.done():
                    return None
            return ("port", asked, tuple(arms)) if arms else None
        except (Unreadable, Decides, KeyError, IndexError):
            return None

    def block(self, c: Cursor):
        inner, statements = c.group(), []
        # `use` lines hold in the whole block, wherever they stand, so they come first.
        named = Module(None, (), None, None)
        while not inner.done():
            if inner.take(";"):
                continue
            word = inner.peek()
            if word == "#":
                raise Decides("has an attribute or conditional compilation in its body")
            if word == "use":
                inner.i += 1
                ItemReader.use(inner, named, ())
                inner.need(";")
                if named not in (s[1] for s in statements if s[0] == "use"):
                    statements.insert(0, ("use", named))
                continue
            if word in ITEM_WORDS:
                raise Decides(f"declares an item ({word}) in its body")
            if word == "let":
                inner.i += 1
                pattern, ty = parse_pattern(inner), None
                if inner.take(":"):
                    ty = parse_type(inner)
                inner.need("=")
                value = self.expr(inner)
                if inner.peek() == "else":
                    raise Decides("branches with let-else")
                inner.need(";")
                statements.append(("let", pattern, ty, value))
                continue
            if word == "return":
                inner.i += 1
                value = None if inner.peek() in ("", ";") else self.expr(inner)
                inner.take(";")
                if not inner.done():
                    raise Decides("returns before its end")
                return ("block", tuple(statements), value)
            value = self.expr(inner)
            if inner.take("="):
                if value[0] not in ("path", "field", "deref"):
                    raise Decides("assigns to a computed place")
                statements.append(("assign", value, self.expr(inner)))
                if not inner.done():
                    inner.need(";")
            elif inner.done():
                return ("block", tuple(statements), value)
            elif inner.take(";") or value[0] in ("block", "match", "loop"):
                statements.append(("expr", value))
            else:
                self.refuse(inner)
        return ("block", tuple(statements), None)

    def refuse(self, c: Cursor):
        word = c.peek()
        if word in KEYWORD_REASON:
            raise Decides(KEYWORD_REASON[word])
        if word in ("==", "!=", "<", ">", "<=", ">="):
            raise Decides(f"compares with {word}")
        if word in ("&&", "||", "!"):
            raise Decides(f"has boolean logic ({word})")
        if word in ("+", "-", "*", "/", "%", "^", "&", "|", "+=", "-=", "*=", "/=", "%=", "^=", "&=", "|="):
            raise Decides(f"computes with {word}")
        if word in ("..", "..=", "..."):
            raise Decides("builds a range")
        raise Decides(f"has a construct outside the mechanical grammar ({word or 'end'!r})")

    def expr(self, c: Cursor):
        """One expression. Every binary operator is outside the grammar, so it ends the
        expression and the caller, which expects a delimiter there, refuses it."""
        word, kind = c.peek(), c.kind()
        if word in ("&", "&&"):
            c.i += 1
            c.take("mut")
            return ("ref", self.expr(c))
        if word == "*":
            c.i += 1
            return ("deref", self.expr(c))
        if word in ("|", "||", "move"):
            return self.closure(c)
        if word == "static" or kind == LIFE:
            raise Decides("has a labelled block or static closure")
        if word == "match":
            return self.answered(c)
        if word == "loop":
            return self.steps(c)
        if word in KEYWORD_REASON or word in ("!", "-", "..", "..="):
            self.refuse(c)
        return self.postfix(c, self.primary(c))

    def answered(self, c: Cursor):
        """A `match` that does what a step answered: on a call, with one arm for each named variant.
        `_`, a bare name, a literal, `|`, a guard and a part of an answer that an arm passes over
        are no part of the shape. `Judge.on_match` says which steps and which arms count."""
        refusal = Decides(KEYWORD_REASON["match"])
        c.need("match")
        try:
            asked = self.expr(c)
        except Decides:
            raise refusal
        if (asked[1] if asked[0] == "try" else asked)[0] not in ("call", "method") or c.peek() != "{":
            raise refusal
        inner, arms = c.group(), []
        while not inner.done():
            start, path = inner.i, []
            while inner.kind() == IDENT:
                path.append(inner.ident())
                if not inner.take("::"):
                    break
            pattern = None
            if len(path) > 1 and inner.peek() in ("(", "{"):
                inner.i = start
                pattern = parse_pattern(inner)
                if not pattern[2] or not all(plain(part) for name, part in pattern[2]) or ".." in dict(pattern[2]):
                    raise refusal
            if len(path) < 2 or not path[-1][:1].isupper() or not inner.take("=>"):
                raise refusal
            if inner.peek() in ("return", "break", "continue"):
                word = inner.ident()
                body = ("leave", word, None if inner.peek() in ("", ",") else self.expr(inner))
            else:
                body = self.expr(inner)
                if body[0] in ("path", "field", "deref") and inner.take("="):
                    body = ("block", (("assign", body, self.expr(inner)),), None)
            arms.append((tuple(path), pattern, body))
            if not inner.take(",") and not inner.done() and body[0] != "block":
                self.refuse(inner)
        if not arms:
            raise refusal
        return ("match", asked, tuple(arms))

    def steps(self, c: Cursor):
        """A `loop` whose last act is a `match` on a step, and which only an arm of it can leave."""
        refusal = Decides(KEYWORD_REASON["loop"])
        c.need("loop")
        try:
            body = self.block(c)
        except Decides:
            raise refusal
        last = body[2] if body[2] is not None else body[1][-1][1] if body[1] and body[1][-1][0] == "expr" else ("lit",)
        if last[0] != "match" or leaves(body[1] if last is body[2] else body[1][:-1]) or leaves(last[1]) \
                or any(leaves(arm[2]) for arm in last[2] if arm[2][0] != "leave") \
                or any(leaves(arm[2][2]) for arm in last[2] if arm[2][0] == "leave"):
            raise refusal
        return ("loop", body)

    def closure(self, c: Cursor):
        """A closure is read like a function; `Judge.on_closure` says where one may stand."""
        params, ret = [], None
        c.take("move")
        if not c.take("||"):
            c.need("|")
            while not c.take("|"):
                if c.done():
                    raise Unreadable("a closure's parameters")
                pattern = parse_pattern(c)
                params.append((pattern, parse_type(c) if c.take(":") else None))
                c.take(",")
        if c.take("->"):
            ret = parse_type(c)
        body = self.expr(c)
        return ("closure", tuple(params), ret, body if body[0] == "block" else ("block", (), body))

    def primary(self, c: Cursor):
        word, kind = c.peek(), c.kind()
        if kind == LIT:
            c.i += 1
            return ("lit", self.tokens[c.i - 1][1])
        if word == "(":
            inner, parts, comma = c.group(), [], False
            while not inner.done():
                parts.append(self.expr(inner))
                comma = inner.take(",")
                if not comma and not inner.done():
                    self.refuse(inner)
            return parts[0] if len(parts) == 1 and not comma else ("tuple", tuple(parts))
        if word == "[":
            inner = c.group()
            return ("array", self.sequence(inner))
        if word == "{":
            return self.block(c)
        if word == "async":
            c.i += 1
            c.take("move")
            if c.peek() != "{":
                raise Decides("has a closure")
            return ("async", self.block(c))
        if word == "<":
            c.i += 1
            qself = parse_type(c)
            trait = parse_path_type(c) if c.take("as") else None
            c.need(">")
            segments = []
            while c.take("::"):
                segments.append((c.ident(), ()))
            return self.after_path(c, tuple(segments), (qself, trait))
        if kind != IDENT and not (word == "::" and c.kind(1) == IDENT):
            self.refuse(c)
        segments = [("::", ())] if c.take("::") else []
        while True:
            name, args = c.ident(), ()
            if c.peek() == "::" and c.peek(1) == "<":
                c.i += 1
                args, _ = parse_args(c)
            segments.append((name, args))
            if not c.take("::"):
                break
        if c.peek() == "!":
            c.i += 1
            if segments[0][0] == "::":
                segments = segments[1:]
            if len(segments) > 2 or (len(segments) == 2 and segments[0][0] not in ("tracing", "std", "log")):
                raise Decides(f"expands {segments[-1][0]}! through a path")
            return self.macro(segments[-1][0], c)
        return self.after_path(c, tuple(segments), None)

    def after_path(self, c: Cursor, segments, qself):
        if c.peek() != "{":
            return ("path", segments, qself)
        if not segments[-1][0][:1].isupper():
            raise Decides(f"has a block after {segments[-1][0]}")
        inner, fields, base = c.group(), [], None
        while not inner.done():
            if inner.take(".."):
                base = self.expr(inner)
                break
            if inner.peek() == "#":
                raise Decides("has an attribute or conditional compilation in its body")
            name = inner.t[inner.i][1]
            inner.i += 1
            fields.append((name, self.expr(inner) if inner.take(":") else ("path", ((name, ()),), None)))
            if not inner.take(",") and not inner.done():
                self.refuse(inner)
        if not inner.done():
            self.refuse(inner)
        return ("struct", (segments, qself), tuple(fields), base)

    def sequence(self, inner: Cursor):
        parts = []
        while not inner.done():
            parts.append(self.expr(inner))
            if not (inner.take(",") or inner.take(";")) and not inner.done():
                self.refuse(inner)
        return tuple(parts)

    def macro(self, name: str, c: Cursor):
        if name not in self.macros:
            raise Decides(f"expands {name}!, which is not a listed macro")
        inner = c.group()
        if name not in FORMAT_MACROS and name not in TRACE_MACROS:
            return ("macro", name, self.sequence(inner), None)
        parts, text = [], None
        while not inner.done():
            if inner.kind() == LIT:
                literal = self.tokens[inner.i][1]
                if text is None and literal.endswith(('"', "#")):
                    text = literal
            if name in TRACE_MACROS:
                k = inner.i  # `target: "x"`, `field = value`, `a.b = value`, `%v`, `?v`
                if inner.kind() == IDENT and inner.peek(1) == ":":
                    inner.i += 2
                else:
                    while inner.kind() == IDENT and inner.peek(1) == ".":
                        inner.i += 2
                    if inner.kind() in (IDENT, LIT) and inner.peek(1) == "=":
                        inner.i += 2
                    else:
                        inner.i = k
                if inner.peek() in ("%", "?"):
                    inner.i += 1
            elif inner.kind() == IDENT and inner.peek(1) == "=":
                inner.i += 2
            parts.append(self.expr(inner))
            if not inner.take(",") and not inner.done():
                self.refuse(inner)
        return ("macro", name, tuple(parts), text)

    def postfix(self, c: Cursor, e):
        while True:
            word = c.peek()
            if word == ".":
                c.i += 1
                if c.kind() == LIT:
                    e = ("field", e, c.t[c.i][1])
                    c.i += 1
                    continue
                name, given = c.ident(), ()
                if name == "await":
                    e = ("await", e)
                    continue
                if c.peek() == "::":
                    c.i += 1
                    given, _ = parse_args(c)
                    if c.peek() != "(":
                        raise Unreadable("generic arguments without a call")
                if c.peek() == "(":
                    e = ("method", e, name, self.sequence(c.group()), given)
                else:
                    e = ("field", e, name)
            elif word == "(":
                if e[0] == "closure":
                    raise Decides("calls a closure where it stands")
                if e[0] != "path":
                    raise Decides("calls a computed value")
                e = ("call", e, self.sequence(c.group()))
            elif word == "[":
                raise Decides("indexes a value")
            elif word == "?":
                c.i += 1
                e = ("try", e)
            else:
                return e


# ---------------------------------------------------------------- one file

class Tree:
    """What one file holds: its items, with the body of each function read, and what it says of macros."""

    def __init__(self, module: Module, reader: ItemReader):
        self.module, self.macros = module, reader.macros
        self.macro_traits, self.derives = reader.macro_traits, reader.derives


def read_tree(text: str, macros) -> Tree | None:
    """The items of a file, or None when its brackets do not pair up. The tree does not say which
    crate, module or path the file is: `glue.Index` places it.

    `body` of a function becomes its block, `NAMES`, a port, or the reason it decides something."""
    try:
        reader = ItemReader(text, "")
    except Unreadable:
        return None
    module = Module("", (), "", None)
    reader.items(reader.cursor(), module)
    bodies, pending = BodyReader(reader.tokens, reader.pairs, set(macros)), [module]
    while pending:
        here = pending.pop()
        pending += [child for _, _, child in here.children if child.file is not None]
        for fn in here.fns:
            if fn.span:
                try:
                    fn.body = bodies.body(fn.span)
                except Decides as reason:
                    fn.body = NAMES if bodies.names_each_case(fn.span) else bodies.hands_on(fn.span) or str(reason)
    return Tree(module, reader)
