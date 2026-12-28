"""Evaluates the Terraform text that grants rights, without Terraform: locals, resources and policy documents."""

from itertools import product
import json
import re
from pathlib import Path


class Unknown(Exception):
    """The text needs something that this reader does not know."""


NUMBER = re.compile(r"\d+(\.\d+)?")
NAME = re.compile(r"[^\W\d][\w-]*")
SPACE = re.compile(r"[ \t\r]+|#[^\n]*|//[^\n]*|/\*.*?\*/", re.S)
HEREDOC = re.compile(r"<<(-?)([\w-]+)[ \t]*\r?\n")
SYMBOLS = ("...", "=>", "==", "!=", "<=", ">=", "&&", "||", *"{}[]()=,.:?!<>+-*/%")
ESCAPES = {"n": "\n", "t": "\t", "r": "\r", '"': '"', "\\": "\\"}


def template(text, at, end):
    """The parts of a template from `at` to `end` ('"' or None for the whole text), and where it stops."""
    parts, literal = [], ""
    while True:
        if at >= len(text):
            if end is not None:
                raise SyntaxError("unterminated string")
            break
        if end is not None and text[at] == end:
            at += 1
            break
        if text.startswith(("$${", "%%{"), at):
            literal, at = literal + text[at] + "{", at + 3
        elif text.startswith(("${", "%{"), at):
            directive = text[at] == "%"
            tokens, stop = lex(text, at + 2, "}")
            if literal:
                parts.append(literal)
                literal = ""
            parts.append(("directive",) if directive else Parser(tokens).whole())
            at = stop
        elif end is not None and text[at] == "\\":
            literal, at = literal + ESCAPES[text[at + 1]], at + 2
        else:
            literal, at = literal + text[at], at + 1
    if literal or not parts:
        parts.append(literal)
    return ("template", parts), at


def lex(text, at=0, end=None):
    tokens, depth = [], 0
    while at < len(text):
        if skipped := SPACE.match(text, at):
            at = skipped.end()
        elif text[at] == "\n":
            tokens.append(("newline", "\n"))
            at += 1
        elif text[at] == '"':
            value, at = template(text, at + 1, '"')
            tokens.append(("string", value))
        elif found := HEREDOC.match(text, at):
            close = re.compile(rf"^[ \t]*{re.escape(found[2])}[ \t]*\r?$", re.M).search(text, found.end())
            value = text[found.end():close.start()]
            if found[1]:
                lines = value.split("\n")
                indent = min((len(line) - len(line.lstrip()) for line in lines if line.strip()), default=0)
                value = "\n".join(line[indent:] for line in lines)
            tokens.append(("string", ("heredoc", value)))
            at = close.end()
        elif found := NUMBER.match(text, at):
            tokens.append(("number", float(found[0]) if found[1] else int(found[0])))
            at = found.end()
        elif found := NAME.match(text, at):
            tokens.append(("name", found[0]))
            at = found.end()
        else:
            symbol = next((symbol for symbol in SYMBOLS if text.startswith(symbol, at)), None)
            if symbol is None:
                raise SyntaxError(f"unexpected {text[at]!r}")
            if symbol == end and depth == 0:
                return tokens, at + len(symbol)
            depth += (symbol in "{[(") - (symbol in "}])")
            tokens.append((symbol, symbol))
            at += len(symbol)
    if end is not None:
        raise SyntaxError("unterminated expression")
    return tokens, at


LEVELS = (("||",), ("&&",), ("==", "!="), ("<", ">", "<=", ">="), ("+", "-"), ("*", "/", "%"))


class Parser:
    def __init__(self, tokens):
        self.tokens, self.at, self.joined = tokens, 0, [True]

    def peek(self):
        while self.joined[-1] and self.at < len(self.tokens) and self.tokens[self.at][0] == "newline":
            self.at += 1
        return self.tokens[self.at][0] if self.at < len(self.tokens) else None

    def take(self, kind=None):
        found = self.peek()
        if kind is not None and found != kind:
            raise SyntaxError(f"expected {kind}, found {self.tokens[self.at:self.at + 6]}")
        self.at += 1
        return self.tokens[self.at - 1][1]

    def named(self, word):
        return self.peek() == "name" and self.tokens[self.at][1] == word

    def whole(self):
        value = self.expression()
        if self.peek() is not None:
            raise SyntaxError(f"left over {self.tokens[self.at:self.at + 6]}")
        return value

    def expression(self):
        condition = self.binary(0)
        if self.peek() != "?":
            return condition
        self.take()
        yes = self.expression()
        self.take(":")
        return ("if", condition, yes, self.expression())

    def binary(self, level):
        if level == len(LEVELS):
            return self.unary()
        left = self.binary(level + 1)
        while self.peek() in LEVELS[level]:
            left = ("binary", self.take(), left, self.binary(level + 1))
        return left

    def unary(self):
        if self.peek() in ("!", "-"):
            return ("unary", self.take(), self.unary())
        return self.postfix(self.primary())

    def postfix(self, value):
        while True:
            if self.peek() == ".":
                self.take()
                if self.peek() == "*":
                    self.take()
                    value = ("splat", value, self.postfix(("item",)))
                    return value
                value = ("index", value, ("literal", self.take()))
            elif self.peek() == "[":
                self.take()
                self.joined.append(True)
                if self.peek() == "*":
                    self.take()
                    self.take("]")
                    self.joined.pop()
                    return ("splat", value, self.postfix(("item",)))
                value = ("index", value, self.expression())
                self.take("]")
                self.joined.pop()
            else:
                return value

    def primary(self):
        kind = self.peek()
        if kind in ("string",):
            return self.take()
        if kind == "number":
            return ("literal", self.take())
        if kind == "(":
            self.take()
            self.joined.append(True)
            value = self.expression()
            self.take(")")
            self.joined.pop()
            return value
        if kind == "[":
            return self.sequence()
        if kind == "{":
            return self.mapping()
        word = self.take("name")
        if self.peek() == "(":
            self.take()
            self.joined.append(True)
            arguments, spread = [], False
            while self.peek() != ")":
                arguments.append(self.expression())
                if self.peek() == "...":
                    self.take()
                    spread = True
                if self.peek() == ",":
                    self.take()
            self.take(")")
            self.joined.pop()
            return ("call", word, arguments, spread)
        return ("literal", {"true": True, "false": False, "null": None}[word]) if word in ("true", "false", "null") else ("name", word)

    def loop(self, close):
        self.take("name")
        names = [self.take("name")]
        if self.peek() == ",":
            self.take()
            names.append(self.take("name"))
        if not self.named("in"):
            raise SyntaxError("expected in")
        self.take()
        source = self.expression()
        self.take(":")
        key, value, grouped = None, self.expression(), False
        if self.peek() == "=>":
            self.take()
            key, value = value, self.expression()
            if self.peek() == "...":
                self.take()
                grouped = True
        condition = None
        if self.named("if"):
            self.take()
            condition = self.expression()
        self.take(close)
        self.joined.pop()
        return ("for", names, source, key, value, grouped, condition)

    def sequence(self):
        self.take("[")
        self.joined.append(True)
        if self.named("for"):
            return self.loop("]")
        items = []
        while self.peek() != "]":
            items.append(self.expression())
            if self.peek() == ",":
                self.take()
        self.take("]")
        self.joined.pop()
        return ("list", items)

    def mapping(self):
        self.take("{")
        self.joined.append(True)
        if self.named("for"):
            return self.loop("}")
        self.joined[-1] = False
        items = []
        while True:
            while self.peek() in ("newline", ","):
                self.at += 1
            if self.peek() == "}":
                break
            key = ("literal", self.take()) if self.peek() == "name" and self.tokens[self.at + 1][0] in ("=", ":") else self.expression()
            if self.peek() not in ("=", ":"):
                raise SyntaxError(f"expected = in an object, found {self.tokens[self.at:self.at + 6]}")
            self.take()
            items.append((key, self.expression()))
        self.take("}")
        self.joined.pop()
        return ("object", items)

    def body(self, close=None):
        """The attributes and the blocks of a file or a block."""
        attributes, blocks = {}, []
        self.joined.append(False)
        while True:
            while self.peek() == "newline":
                self.at += 1
            if self.peek() == close:
                break
            word, labels = self.take("name"), []
            if self.peek() == "=":
                self.take()
                attributes[word] = self.expression()
                continue
            while self.peek() in ("string", "name"):
                label = self.take()
                labels.append(label if isinstance(label, str) else label[1][0])
            self.take("{")
            inner = self.body("}")
            self.take("}")
            blocks.append((word, labels, inner))
        self.joined.pop()
        return attributes, blocks


def distinct(values):
    result = []
    for value in values:
        if value not in result:
            result.append(value)
    return result


def flatten(value):
    return [inner for item in value for inner in (flatten(item) if isinstance(item, list) else [item])]


def encoded(value):
    """`jsonencode`: sorted keys, no white space, and the three characters that Terraform escapes."""
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return text.replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")


def merged(*values):
    result = {}
    for value in values:
        result.update(value or {})
    return result


def title(text):
    return re.sub(r"(^|\s)(\S)", lambda found: found[1] + found[2].upper(), text)


FUNCTIONS = {
    "alltrue": all, "anytrue": any, "ceil": lambda value: -int(-value // 1),
    "coalesce": lambda *values: next(value for value in values if value not in (None, "")),
    "compact": lambda values: [value for value in values if value not in (None, "")],
    "concat": lambda *values: [item for value in values for item in value],
    "contains": lambda values, item: item in values, "distinct": distinct, "endswith": lambda text, end: text.endswith(end),
    "flatten": flatten, "format": lambda text, *values: text % values, "join": lambda between, values: between.join(map(str, values)),
    "jsondecode": json.loads, "jsonencode": encoded, "keys": lambda value: sorted(value), "length": len,
    "lower": str.lower, "max": max, "merge": merged, "min": min, "one": lambda values: values[0] if values else None,
    "range": lambda *values: list(range(*values)), "replace": lambda text, old, new: text.replace(old, new),
    "setproduct": lambda *values: [list(item) for item in product(*values)],
    "setunion": lambda *values: sorted(distinct([item for value in values for item in value])), "slice": lambda values, start, end: values[start:end],
    "sort": sorted, "split": lambda between, text: text.split(between) if between else list(text), "startswith": lambda text, start: text.startswith(start),
    "strcontains": lambda text, part: part in text, "sum": sum, "title": title, "tolist": list, "tomap": dict,
    "toset": lambda values: sorted(distinct(values)), "tostring": str, "trimprefix": str.removeprefix, "trimsuffix": str.removesuffix,
    "values": lambda value: [value[key] for key in sorted(value)], "zipmap": lambda keys, values: dict(zip(keys, values)),
}


class Resource:
    """One instance of a resource or a data source: what its text says, and otherwise what `computed` knows."""

    def __init__(self, module, kind, name, body, scope):
        self.module, self.kind, self.name, self.body, self.scope = module, kind, name, body, scope

    def get(self, attribute):
        if attribute in self.body[0]:
            return self.module.evaluate(self.body[0][attribute], self.scope)
        return self.module.computed(self, attribute)


class Module:
    def __init__(self, directory, variables, computed, functions=None, *, sources=None):
        self.directory, self.variables, self.computed = Path(directory), variables, computed
        self.functions = {**FUNCTIONS, "file": lambda path: Path(path).read_text(), **(functions or {})}
        self.locals, self.defaults, self.resources, self.memo = {}, {}, {}, {}
        self.inputs, self.outputs, self.modules = {}, {}, {}
        if sources is None:
            sources = (path.read_text() for path in sorted(self.directory.glob("*.tf")))
        for text in sources:
            for word, labels, body in Parser(lex(text)[0]).body()[1]:
                if word == "locals":
                    self.locals.update(body[0])
                elif word == "variable":
                    self.defaults[labels[0]] = body[0].get("default")
                elif word == "module":
                    self.inputs[labels[0]] = body[0]
                elif word == "output":
                    self.outputs[labels[0]] = body[0]["value"]
                elif word in ("resource", "data"):
                    self.resources[(word, *labels)] = body

    def local(self, name):
        if name not in self.memo:
            if name not in self.locals:
                raise Unknown(f"local.{name}")
            self.memo[name] = self.evaluate(self.locals[name], {})
        return self.memo[name]

    def variable(self, name):
        if name in self.variables:
            return self.variables[name]
        if self.defaults.get(name) is None:
            raise Unknown(f"var.{name}")
        return self.evaluate(self.defaults[name], {})

    def instances(self, word, kind, name):
        """A resource, a list of them under `count`, or a map of them under `for_each`."""
        if (word, kind, name) not in self.resources:
            raise Unknown(f"{word}.{kind}.{name}")
        body = self.resources[(word, kind, name)]
        make = lambda scope: Resource(self, kind, name, body, scope)
        if "count" in body[0]:
            return [make({"count": {"index": index}}) for index in range(self.evaluate(body[0]["count"], {}))]
        if "for_each" in body[0]:
            every = self.evaluate(body[0]["for_each"], {})
            every = every if isinstance(every, dict) else {item: item for item in every}
            return {key: make({"each": {"key": key, "value": value}}) for key, value in every.items()}
        return make({})

    def every(self, kind):
        """Every instance of every resource of one kind."""
        for word, found, name in self.resources:
            if word == "resource" and found == kind:
                instances = self.instances(word, kind, name)
                yield from instances.values() if isinstance(instances, dict) else instances if isinstance(instances, list) else [instances]

    def reference(self, name, scope):
        if name in scope:
            return scope[name]
        return ("root", name)

    def index(self, value, key):
        if isinstance(value, tuple) and value[0] == "root":
            root = value[1:]
            if root == ("local",):
                return self.local(key)
            if root == ("var",):
                return self.variable(key)
            if root == ("path",):
                return str(self.directory)
            if root[0] == "data":
                return ("root", *root, key) if len(root) < 2 else self.instances("data", root[1], key)
            if root == ("module",) and key in self.modules:
                return self.modules[key]
            if root[0] in ("module", "terraform", "self"):
                raise Unknown(".".join((*root, str(key))))
            return self.instances("resource", root[0], key)
        if isinstance(value, Module):
            return value.evaluate(value.outputs[key], {})
        if isinstance(value, Resource):
            return value.get(key)
        if value is None or isinstance(value, dict) and key not in value:
            raise Unknown(f"no attribute {key}")
        return value[int(key)] if isinstance(value, list) else value[key]

    def evaluate(self, node, scope):
        kind = node[0]
        if kind == "literal":
            return node[1]
        if kind == "name":
            return self.reference(node[1], scope)
        if kind == "item":
            return scope["*"]
        if kind == "heredoc":
            return self.evaluate(template(node[1], 0, None)[0], scope)
        if kind == "template":
            if len(node[1]) == 1 and not isinstance(node[1][0], str):
                return self.evaluate(node[1][0], scope)
            text = [part if isinstance(part, str) else self.evaluate(part, scope) for part in node[1]]
            return "".join(str(part).lower() if isinstance(part, bool) else str(part) for part in text)
        if kind == "directive":
            raise Unknown("a template directive")
        if kind == "list":
            return [self.evaluate(item, scope) for item in node[1]]
        if kind == "object":
            return {self.evaluate(key, scope): self.evaluate(value, scope) for key, value in node[1]}
        if kind == "if":
            return self.evaluate(node[2] if self.evaluate(node[1], scope) else node[3], scope)
        if kind == "unary":
            value = self.evaluate(node[2], scope)
            return not value if node[1] == "!" else -value
        if kind == "binary":
            return self.binary(node, scope)
        if kind == "index":
            return self.index(self.evaluate(node[1], scope), self.evaluate(node[2], scope))
        if kind == "splat":
            value = self.evaluate(node[1], scope)
            items = value if isinstance(value, list) else [] if value is None else [value]
            return [self.evaluate(node[2], {**scope, "*": item}) for item in items]
        if kind == "for":
            return self.loop(node, scope)
        return self.call(node, scope)

    def binary(self, node, scope):
        _, symbol, left, right = node
        first = self.evaluate(left, scope)
        if symbol in ("&&", "||"):
            return bool(first and self.evaluate(right, scope)) if symbol == "&&" else bool(first or self.evaluate(right, scope))
        second = self.evaluate(right, scope)
        return {
            "==": lambda: first == second, "!=": lambda: first != second, "<": lambda: first < second, ">": lambda: first > second,
            "<=": lambda: first <= second, ">=": lambda: first >= second, "+": lambda: first + second, "-": lambda: first - second,
            "*": lambda: first * second, "/": lambda: first / second, "%": lambda: first % second,
        }[symbol]()

    def loop(self, node, scope):
        _, names, source, key, value, grouped, condition = node
        source = self.evaluate(source, scope)
        pairs = [(name, source[name]) for name in sorted(source)] if isinstance(source, dict) else list(enumerate(source))
        found = [] if key is None else {}
        for index, item in pairs:
            inner = {**scope, **dict(zip(names, (index, item) if len(names) == 2 else (item,)))}
            if condition is not None and not self.evaluate(condition, inner):
                continue
            if key is None:
                found.append(self.evaluate(value, inner))
            elif grouped:
                found.setdefault(self.evaluate(key, inner), []).append(self.evaluate(value, inner))
            else:
                found[self.evaluate(key, inner)] = self.evaluate(value, inner)
        return found

    def call(self, node, scope):
        _, name, arguments, spread = node
        if name in ("try", "can"):
            for argument in arguments:
                try:
                    value = self.evaluate(argument, scope)
                    return True if name == "can" else value
                except (Unknown, KeyError, IndexError, TypeError):
                    continue
            if name == "can":
                return False
            raise Unknown("try")
        values = [self.evaluate(argument, scope) for argument in arguments]
        if spread:
            values = [*values[:-1], *values[-1]]
        if name == "templatefile":
            text = self.functions["file"](values[0])
            return self.evaluate(template(text, 0, None)[0], dict(values[1]))
        if name not in self.functions:
            raise Unknown(f"{name}()")
        return self.functions[name](*values)

    def document(self, resource):
        """The JSON of an `aws_iam_policy_document`."""
        statements = []
        for word, labels, body in resource.body[1]:
            if word == "statement":
                statements.append(self.statement(body, resource.scope))
            elif word == "dynamic" and labels == ["statement"]:
                content = next(inner for name, _, inner in body[1] if name == "content")
                for item in self.evaluate(body[0]["for_each"], resource.scope):
                    statements.append(self.statement(content, {**resource.scope, "statement": {"value": item}}))
        return encoded({"Version": "2012-10-17", "Statement": statements})

    def statement(self, body, scope):
        attributes = {name: self.evaluate(value, scope) for name, value in body[0].items()}
        found = {"Sid": attributes.get("sid", ""), "Effect": attributes.get("effect", "Allow")}
        for name, key in (("actions", "Action"), ("not_actions", "NotAction"), ("resources", "Resource"), ("not_resources", "NotResource")):
            if name in attributes:
                found[key] = attributes[name]
        for word, _, (inner, _) in body[1]:
            inner = {name: self.evaluate(value, scope) for name, value in inner.items()}
            if word == "principals":
                found["Principal"] = "*" if inner["type"] == "*" else {inner["type"]: inner["identifiers"]}
            elif word == "condition":
                found.setdefault("Condition", {}).setdefault(inner["test"], {})[inner["variable"]] = inner["values"]
        return found
