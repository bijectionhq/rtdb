#!/usr/bin/env python3
"""Hold the namespaces of `RTDB/` to one order, in which a module imports only what stands below it.

    python3 verification/rtdb/lean_layers.py             # the edges against the order
    python3 verification/rtdb/lean_layers.py --selftest

`LAYERS` is that order, from the bottom to the top. The layer of a module is the folder it lies in. A declaration keeps its
name when its module changes the layer, so the namespace that a file opens can be that of another layer: a law that joins two
subsystems lies in the upper one under the name that the specifications cite. `preflight.py` reads the same rule as `layer`.

It reads import headers and starts no other program.
"""

import argparse
from collections import defaultdict
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
ROOT = "RTDB"
LAYERS = (
    "Algebra", "Core", "Trust", "Trace", "Repr", "Log",
    "Read", "Query", "Transaction",
    "Recovery", "Writer",
    "Reclaim", "Erase",
    "Multi", "Serve", "Liveness", "Cell", "Due",
    "System", "Contract",
)
RANK = {name: rank for rank, name in enumerate(LAYERS)}
COMMENT = re.compile(r"/-|-/")
HEADER = re.compile(r"(?:(?:public|private|meta)\s+)*import\s+(?:all\s+)?([\w.«»]+)|module\b|prelude\b")


def header_end(text, at):
    """The first offset from `at` that is neither space nor comment."""
    while at < len(text):
        if text[at].isspace():
            at += 1
        elif text.startswith("--", at):
            at = text.find("\n", at) % (len(text) + 1)
        elif text.startswith("/-", at):
            depth = 0
            for mark in COMMENT.finditer(text, at):
                depth += 1 if mark[0] == "/-" else -1
                if depth == 0:
                    break
            at = mark.end() if depth == 0 else len(text)
        else:
            break
    return at


def imports(text):
    """Each imported module with its offset."""
    at = header_end(text, 0)
    while match := HEADER.match(text, at):
        if match[1]:
            yield match[1].replace("«", "").replace("»", ""), match.start()
        at = header_end(text, match.end())


def layer(module):
    parts = module.split(".")
    return parts[1] if len(parts) > 1 and parts[0] == ROOT else None


def components(graph):
    """The strongly connected components that hold a cycle."""
    index, low, stack, held, found = {}, {}, [], set(), []
    for start in sorted(graph):
        if start in index:
            continue
        index[start] = low[start] = len(index)
        stack.append(start)
        held.add(start)
        work = [(start, iter(sorted(graph[start])))]
        while work:
            node, rest = work[-1]
            for item in rest:
                if item not in index:
                    index[item] = low[item] = len(index)
                    stack.append(item)
                    held.add(item)
                    work.append((item, iter(sorted(graph.get(item, ())))))
                    break
                if item in held:
                    low[node] = min(low[node], index[item])
            else:
                work.pop()
                if work:
                    low[work[-1][0]] = min(low[work[-1][0]], low[node])
                if low[node] == index[node]:
                    part = stack[stack.index(node):]
                    del stack[-len(part):]
                    held.difference_update(part)
                    if len(part) > 1 or node in graph.get(node, ()):
                        found.append(sorted(part))
    return found


def read(sources):
    """The import graphs of the modules and of the layers, and each import that breaks the order as (module, offset, message)."""
    modules, layers, errors = {}, defaultdict(set), []
    for module, text in sorted(sources.items()):
        own, modules[module] = layer(module), set()
        if own is not None and own not in RANK:
            errors.append((module, 0, f"the layer {own} has no place in LAYERS"))
        for name, at in imports(text):
            if name != ROOT and not name.startswith(f"{ROOT}."):
                continue
            modules[module].add(name)
            other = layer(name)
            if own is None or other == own:
                continue
            if other is None:
                errors.append((module, at, f"a module below the root imports {name}"))
                continue
            layers[own].add(other)
            if own in RANK and RANK.get(other, len(LAYERS)) >= RANK[own]:
                errors.append((module, at, f"{own} lies below {other} and imports {name}"))
    for part in components(modules):
        errors.append((part[0], 0, f"the modules {', '.join(part)} import each other"))
    return modules, {name: layers[name] for name in {layer(item) for item in modules} - {None}}, errors


def sources(folder):
    paths = [folder / f"{ROOT}.lean", *(folder / ROOT).rglob("*.lean")]
    return {".".join(path.relative_to(folder).with_suffix("").parts): path.read_text(encoding="utf-8") for path in paths}


def selftest():
    below = "/- a note /- within -/ import RTDB.System.Run -/\nmodule\n-- import RTDB.System.Run\nimport Std\n"
    cases = {
        "an import of a lower layer": ({"RTDB.Core.A": below, "RTDB.Log.B": "public import all RTDB.Core.A\ndef x := 1\nimport RTDB.System.Run"}, 0, 0),
        "an import of an upper layer": ({"RTDB.Core.A": "import RTDB.Log.B\n", "RTDB.Log.B": ""}, 1, 0),
        "a cycle of two layers": ({"RTDB.Core.A": "import RTDB.Log.B\n", "RTDB.Log.B": "", "RTDB.Log.C": "import RTDB.Core.A\n"}, 1, 1),
        "a cycle of two modules in one layer": ({"RTDB.Log.A": "import RTDB.Log.B\n", "RTDB.Log.B": "import RTDB.Log.A\n"}, 1, 0),
        "a layer without a place": ({"RTDB.Unplaced.A": ""}, 1, 0),
        "an import of the root": ({"RTDB": "import RTDB.Core.A\n", "RTDB.Core.A": "import RTDB\n"}, 2, 0),
    }
    wrong = 0
    for name, (given, errors, cycles) in cases.items():
        _, layers, found = read(given)
        if (len(found), len(components(layers))) != (errors, cycles):
            wrong += 1
            print(f"{name}: expected {errors} errors and {cycles} cycles, found {found}", file=sys.stderr)
    print(f"{len(cases) - wrong} of {len(cases)} cases hold")
    return int(wrong > 0)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--selftest", action="store_true", help="plant each mistake beside a correct twin")
    if parser.parse_args().selftest:
        return selftest()
    modules, layers, errors = read(sources(HERE))
    for module, _, message in errors:
        print(f"{module}: {message}", file=sys.stderr)
    cycles = components(layers)
    for part in cycles:
        print(f"the layers {', '.join(part)} form one component", file=sys.stderr)
    print(f"{len(modules)} modules in {len(layers)} layers, {sum(map(len, layers.values()))} edges between layers: "
          f"{len(cycles)} cycles of layers, {len(components(modules))} cycles of modules, {len(errors)} errors")
    return int(bool(errors or cycles))


if __name__ == "__main__":
    sys.exit(main())
