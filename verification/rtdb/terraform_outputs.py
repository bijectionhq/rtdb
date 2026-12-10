"""Check the module-local addresses named by Terraform output expressions."""

from collections import defaultdict
import re


TOKEN = re.compile(
    r'(?P<skip>\s+|//[^\n]*|\#[^\n]*|/\*.*?\*/)'
    r'|(?P<template>"|<<-?(?P<marker>[\w-]+)[ \t]*\r?\n)'
    r'|[\w-]+|.', re.DOTALL,
)
NAME = re.compile(r'[^\W\d][\w-]*')
BLOCK_LABELS = {"resource": 2, "data": 2, "module": 1, "output": 1}
OTHER_ROOTS = {"var", "local", "path", "terraform", "count", "each", "self"}
CLOSE = {"{": "}", "[": "]", "(": ")"}


def tokens(source):
    """Keep expression tokens and labels, including expressions embedded in templates."""
    result = []

    def expression(start, end=None):
        while start < len(source):
            token = TOKEN.match(source, start)
            start = token.end()
            value = token[0]
            if token["skip"]:
                continue
            if value == end:
                return start
            if token["template"]:
                start = template(token, start)
            else:
                result.append((value, token.start()))
                if value in CLOSE:
                    start = expression(start, CLOSE[value])
                    result.append((CLOSE[value], start - 1))
        return start

    def template(token, start):
        marker = token["marker"]
        end = r'"' if marker is None else rf'^[ \t]*{re.escape(marker)}[ \t]*\r?$'
        control = re.compile(r'\\.|\$\$\{|%%\{|\$\{|%\{|' + end, re.MULTILINE)
        position = len(result)
        result.append(('""', token.start()))
        while match := control.search(source, start):
            start = match.end()
            if match[0] in ('${', '%{'):
                result.append(("{", match.start()))
                start = expression(start, "}")
                result.append(("}", start - 1))
            elif re.fullmatch(end, match[0]):
                if marker is None and len(result) == position + 1:
                    result[position] = (source[token.start():start], token.start())
                return start
        return len(source)

    expression(0)
    return result


def blocks(source):
    stream = tokens(source)
    depth = 0
    for index, (value, _) in enumerate(stream):
        if value in CLOSE:
            depth += 1
        elif value in CLOSE.values():
            depth -= 1
        elif depth == 0 and value in BLOCK_LABELS:
            end = index + 1 + BLOCK_LABELS[value]
            labels = tuple(label.strip('"') for label, _ in stream[index + 1:end])
            if end < len(stream) and stream[end][0] == "{":
                yield value, labels, stream, end


def references(stream, start):
    def walk(index, closing, locals_in_scope):
        group_locals = locals_in_scope
        bindings = set()
        if stream[index][0] == "for":
            names = index + 1
            while NAME.fullmatch(stream[names][0]) and stream[names + 1][0] in {",", "in"}:
                bindings.add(stream[names][0])
                if stream[names + 1][0] == "in":
                    index = names + 2
                    break
                names += 2
        while (value := stream[index][0]) != closing:
            if value in CLOSE:
                index = yield from walk(index + 1, CLOSE[value], group_locals)
            elif value == ":" and bindings:
                group_locals = group_locals | bindings
                bindings.clear()
            elif (NAME.fullmatch(value) and stream[index - 1][0] != "." and stream[index + 1][0] == "."
                  and value not in OTHER_ROOTS and value not in group_locals):
                parts = 3 if value in {"data", "resource"} else 2
                address = tuple(stream[index + offset * 2][0] for offset in range(parts))
                if value not in {"data", "resource", "module"}:
                    address = ("resource", *address)
                yield address, stream[index][1]
            index += 1
        return index

    yield from walk(start + 1, "}", set())


def terraform_output_failures(root, sources, shell):
    declarations = defaultdict(set)
    outputs = []
    for path, source in sources.items():
        for kind, labels, stream, start in blocks(source):
            if kind == "output":
                outputs.append((path, source, labels[0], stream, start))
            else:
                declarations[path.parent].add((kind, *labels))
    for path, source, output, stream, start in outputs:
        for address, offset in references(stream, start):
            if address not in declarations[path.parent]:
                line = source.count("\n", 0, offset) + 1
                display = ".".join(address[1:] if address[0] == "resource" else address)
                yield f"{path.relative_to(root)}:{line}: {shell}: output {output} references undeclared {display}"
