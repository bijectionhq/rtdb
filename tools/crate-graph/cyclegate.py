"""Check production module cycles across the workspace and the writer and erasure crate boundary.

Paths resolve to their declaring modules, following workspace dependency aliases and
re-exports. Report cycles that would result from assigning modules to the gated crates.
"""
import argparse
import collections
import json
import os
from pathlib import Path
import re
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

GATED = 'check the writer and erasure boundary (crate-graph.md §7)'
GATED_MOVES = {'w-writer': ['rtdb-writer'], 'rtdb-erasure': ['rtdb-erasure']}
MODULE_ALLOW = Path('tools/crate-graph/module-cycles.allow')
TEST_MODULES = {'tests', 'test_support', 'testing', 'test_fixtures'}


PATH = re.compile(rf'(?<![A-Za-z0-9_:])(?:::)?({cg.IDENT}(?:\s*::\s*{cg.IDENT})+)')
USE = re.compile(r'(?<![A-Za-z0-9_])(pub(?:\s*\([^)]*\))?\s+)?use\s+([^;]*);')


def expand(tree):
    """Every (path, bound name) in a use tree: `a::{b, c::{d as e}, self}` -> [('a::b', 'b'), ('a::c::d', 'e'), ('a', 'a')]."""
    tree = re.sub(r'\s*(::|,|\{|\})\s*', r'\1', tree.strip())
    i = tree.find('{')
    if i < 0:
        if not tree: return []
        if tree.endswith('*'): return [(tree[:-1].rstrip(':') or 'self', '*')] if tree != '*' else []
        path, _, alias = tree.partition(' as ')
        path = path.strip()
        return [(path, alias.strip() or path.split('::')[-1])]
    prefix, inner = tree[:i], tree[i + 1:cg.match_close(tree, i)]
    parts, depth, s = [], 0, 0
    for j, ch in enumerate(inner):
        if ch == '{': depth += 1
        elif ch == '}': depth -= 1
        elif ch == ',' and depth == 0: parts.append(inner[s:j]); s = j + 1
    parts.append(inner[s:])
    out = []
    for p in parts:
        for x, name in expand(p):
            if x == 'self': x = prefix.rstrip(':'); name = x.split('::')[-1] if name == 'self' else name
            else: x = prefix + x
            out.append((x, name))
    return out


class Model:
    """Modules, re-exports and resolved references of the workspace."""

    def __init__(self, loaded):
        _, self.crates = loaded
        names = set(self.crates)
        self.alias = {n: {a: d for d, a, *_ in cg.internal_deps(c.pkg, names)} for n, c in self.crates.items()}
        self.lib_alias = {c.lib_name: n for n, c in self.crates.items()}
        self.mods = {}     # crate -> {module tuple: [files]}
        self.file_mod = {}  # path -> (crate, module tuple)
        for n, c in self.crates.items():
            libdir = None
            for t in c.pkg['targets']:
                if set(t['kind']) & {'lib', 'rlib', 'proc-macro', 'cdylib', 'staticlib'}: libdir = os.path.dirname(t['src_path'])
            bins = {os.path.normpath(t['src_path']): t['name'] for t in c.pkg['targets'] if 'bin' in t['kind']}
            m = self.mods.setdefault(n, {})
            for p, f in c.files.items():
                if f.region == cg.BUILD or f.region == cg.TEST: continue
                if p in c.lib_files and libdir:
                    rel = os.path.splitext(os.path.relpath(p, libdir))[0].split(os.sep)
                    if rel[-1] == 'mod': rel = rel[:-1]
                    if rel == ['lib']: rel = []
                    mod = tuple(rel)
                elif p in bins:
                    mod = (f'<bin:{bins[p]}>',)
                else:
                    continue
                m.setdefault(mod, []).append(p); self.file_mod[p] = (n, mod)
        self.reexports = {}  # (crate, module) -> {name: (crate, module)}
        for p, (n, mod) in self.file_mod.items():
            f = self.crates[n].files[p]
            for u in USE.finditer(f.code):
                if not u.group(1) or self._skipped(f, u.start()): continue
                for path, name in expand(u.group(2)):
                    if name == '*': continue
                    segs = path.split('::')
                    tgt = self._target(n, mod, segs, follow=False)
                    if tgt and tgt != (n, mod): self.reexports.setdefault((n, mod), {})[name] = tgt

    def _skipped(self, f, off):
        region, features = f.region_at(off)
        # cg treats any(test, feature = "test-support") as a feature region.
        return region in (cg.BUILD, cg.TEST) or features == ('test-support',)

    def _target(self, n, mod, segs, follow=True):
        """(crate, module) that a path from module `mod` of crate `n` names, or None if it leaves the workspace."""
        segs = [s for s in segs if s]
        if not segs: return None
        head = segs[0]
        if head == 'crate': crate, base, rest = n, (), segs[1:]
        elif head == 'self': crate, base, rest = n, mod, segs[1:]
        elif head == 'super':
            crate, base, rest = n, mod, segs
            while rest and rest[0] == 'super': base, rest = base[:-1], rest[1:]
        elif head in self.alias[n]: crate, base, rest = self.alias[n][head], (), segs[1:]
        elif head in self.lib_alias and self.lib_alias[head] == n and mod and mod[0].startswith('<bin:'):
            crate, base, rest = n, (), segs[1:]
        elif mod + (head,) in self.mods[n]: crate, base, rest = n, mod, segs
        else: return None
        mods = self.mods.get(crate, {})
        cur = base
        for i, s in enumerate(rest):
            if cur + (s,) in mods: cur = cur + (s,); continue
            if follow:
                seen = 0
                key, name = (crate, cur), s
                while key in self.reexports and name in self.reexports[key] and seen < 8:
                    key = self.reexports[key][name]; seen += 1
                if seen: return key
            break
        return (crate, cur)

    def references(self):
        """Yield (src crate, src module, dst crate, dst module, name) for every resolved path."""
        for p, (n, mod) in self.file_mod.items():
            f = self.crates[n].files[p]
            code = f.code
            spans = []
            for u in USE.finditer(code):
                spans.append((u.start(), u.end()))
                if self._skipped(f, u.start()): continue
                if u.group(1) and not mod: continue  # crate root facade
                for path, _ in expand(u.group(2)):
                    segs = path.split('::')
                    t = self._target(n, mod, segs)
                    if t: yield n, mod, t[0], t[1], segs[-1]
            spans.sort(); k = 0
            for m in PATH.finditer(code):
                while k < len(spans) and spans[k][1] <= m.start(): k += 1
                if k < len(spans) and spans[k][0] <= m.start() < spans[k][1]: continue
                if self._skipped(f, m.start()): continue
                segs = re.sub(r'\s+', '', m.group(1)).split('::')
                t = self._target(n, mod, segs)
                if t: yield n, mod, t[0], t[1], segs[-1]


def tarjan(nodes, adj):
    index, low, on, stack, out, i = {}, {}, set(), [], [], [0]
    def visit(v):
        work = [(v, iter(sorted(adj.get(v, ()))))]
        index[v] = low[v] = i[0]; i[0] += 1; stack.append(v); on.add(v)
        while work:
            x, it = work[-1]
            for w in it:
                if w not in index:
                    index[w] = low[w] = i[0]; i[0] += 1; stack.append(w); on.add(w)
                    work.append((w, iter(sorted(adj.get(w, ()))))); break
                if w in on: low[x] = min(low[x], index[w])
            else:
                work.pop()
                if work: low[work[-1][0]] = min(low[work[-1][0]], low[x])
                if low[x] == index[x]:
                    comp = []
                    while True:
                        w = stack.pop(); on.discard(w); comp.append(w)
                        if w == x: break
                    out.append(sorted(comp))
    for v in sorted(nodes):
        if v not in index: visit(v)
    return out


def feedback_edges(comp, weight):
    """Edges a greedy Eades-Lin-Smyth order of `comp` puts backwards: a small set whose removal breaks every cycle."""
    nodes = set(comp)
    out_w = lambda v: sum(w for (a, b), w in weight.items() if a == v and b in nodes)
    in_w = lambda v: sum(w for (a, b), w in weight.items() if b == v and a in nodes)
    s1, s2 = [], []
    while nodes:
        changed = True
        while changed:
            changed = False
            for v in sorted(nodes):
                if out_w(v) == 0: s2.insert(0, v); nodes.discard(v); changed = True
            for v in sorted(nodes):
                if in_w(v) == 0: s1.append(v); nodes.discard(v); changed = True
        if nodes:
            v = max(sorted(nodes), key=lambda v: out_w(v) - in_w(v)); s1.append(v); nodes.discard(v)
    order = {v: i for i, v in enumerate(s1 + s2)}
    return sorted(((a, b, w) for (a, b), w in weight.items() if a in order and b in order and order[a] > order[b]),
                  key=lambda e: (-e[2], e[0], e[1]))


def crate_graph(refs, moves):
    """Crate -> {crate: [(src module, dst module, name)]} after moving the module prefixes in `moves`."""
    owner = {}
    for tgt, prefixes in moves.items():
        for p in prefixes:
            c, _, rest = p.partition('::')
            owner[(c, tuple(rest.split('::')) if rest else ())] = tgt
    def own(c, mod):
        for k in range(len(mod), -1, -1):
            if (c, mod[:k]) in owner: return owner[(c, mod[:k])]
        return c
    g = collections.defaultdict(lambda: collections.defaultdict(list))
    for sn, smod, dn, dmod, name in refs:
        a, b = own(sn, smod), own(dn, dmod)
        if a == b: continue
        g[a][b].append(('::'.join((sn,) + smod), '::'.join((dn,) + dmod), name))
    return g, owner


def module_cycles(model, refs):
    """Project intra-library references onto top-level modules before finding SCCs."""
    def production(mod):
        return mod and not mod[0].startswith('<bin:') and TEST_MODULES.isdisjoint(mod)

    graphs = {crate: collections.defaultdict(set) for crate in model.crates}
    for src, a, dst, b, _ in refs:
        if src == dst and production(a) and production(b) and a[0] != b[0]:
            graphs[src][a[0]].add(b[0])
    return sorted((crate, tuple(comp)) for crate, graph in graphs.items()
                  for comp in tarjan(graph, graph) if len(comp) > 1)


def cycle_line(crate, modules):
    return f"{crate}: {', '.join(modules)}"


def parse_allowlist(text, source):
    entries = {}
    for number, line in enumerate(text.splitlines(), 1):
        crate, _, names = line.partition(': ')
        modules = tuple(names.split(', '))
        key = (crate, modules)
        if (not crate or len(modules) < 2 or sorted(set(modules)) != list(modules)
                or not all(re.fullmatch(cg.IDENT, name) for name in modules) or key in entries):
            raise ValueError(f'{source}:{number}: invalid or duplicate module cycle: {line}')
        entries[key] = number
    return entries


def module_problems(root, cycles):
    """Require an exact inventory and prevent widening it alongside a source change."""
    try:
        allowed = parse_allowlist((root / MODULE_ALLOW).read_text(), MODULE_ALLOW)
        actual = set(cycles)
        for crate, modules in sorted(actual - allowed.keys()):
            yield f'new or expanded production module cycle in {cycle_line(crate, modules)}'
        for crate, modules in sorted(allowed.keys() - actual):
            number = allowed[crate, modules]
            yield f'{MODULE_ALLOW}:{number}: remove stale module cycle {cycle_line(crate, modules)}'

        # Like stale-refs.baseline, compare both uncommitted and committed changes when Git has a baseline.
        for revision in ('HEAD', 'refs/remotes/origin/main'):
            source = f'{revision}:{MODULE_ALLOW}'
            previous = subprocess.run(['git', 'show', source], cwd=root, capture_output=True, text=True)
            if previous.returncode:
                continue
            ceiling = parse_allowlist(previous.stdout, source)
            for (crate, modules), number in allowed.items():
                if not any(crate == old and set(modules).issubset(names) for old, names in ceiling):
                    yield f'{MODULE_ALLOW}:{number}: cycle exceeds {revision} allowance for {cycle_line(crate, modules)}'
    except (OSError, ValueError) as error:
        yield str(error)


def check_cycles(model, refs):
    g, owner = crate_graph(refs, GATED_MOVES)
    nodes = set(g) | {b for v in g.values() for b in v}
    comps = [c for c in tarjan(nodes, {a: set(v) for a, v in g.items()}) if len(c) > 1]
    unmatched = sorted(f'{c}::{"::".join(m)}' for c, m in owner if (c, m) not in {(c2, m2[:len(m)]) for c2 in model.mods for m2 in model.mods[c2]})
    res = dict(unmatched_prefixes=unmatched, cycles=[])
    for c in comps:
        weight = {(a, b): len(g[a][b]) for a in c for b in g.get(a, {}) if b in c}
        cuts = feedback_edges(c, weight)
        res['cycles'].append(dict(crates=c, cut=[dict(src=a, dst=b, refs=w, sample=sorted(collections.Counter(
            f'{s} -> {d}' for s, d, _ in g[a][b]).items(), key=lambda x: -x[1])[:6],
            names=[x for x, _ in collections.Counter(n for *_, n in g[a][b]).most_common(6)]) for a, b, w in cuts]))
    return res


def main(argv=None, loaded=None):
    ap = argparse.ArgumentParser()
    ap.add_argument('--meta', help='workspace metadata file, or - for stdin')
    ap.add_argument('--json', action='store_true', help='emit diagnostics keyed by failure')
    a = ap.parse_args(argv)
    if loaded is None:
        repo = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        loaded = cg.load(a.meta or cg.workspace_meta(repo))[1:]
    model = Model(loaded)
    refs = list(model.references())
    w = check_cycles(model, refs)
    diagnostics = {}
    for problem in module_problems(Path(loaded[0]), module_cycles(model, refs)):
        message = f'cyclegate: {problem}'
        diagnostics[message] = message
    if a.json:
        for prefix in w['unmatched_prefixes']:
            problem = f"cyclegate: '{GATED}' moves a prefix that names no module: {prefix}"
            diagnostics[problem] = f"{problem}; update GATED_MOVES in cyclegate.py"
    elif w['unmatched_prefixes']:
        print(f"cyclegate: '{GATED}' moves prefixes that name no module: {', '.join(w['unmatched_prefixes'])}; "
              f"update GATED_MOVES in cyclegate.py")
    for c in w['cycles']:
        problem = f"cyclegate: '{GATED}' closes a crate cycle among {len(c['crates'])} crates: {', '.join(c['crates'])}"
        details = [problem]
        for e in c['cut']:
            details.append(f"  cut {e['src']} -> {e['dst']} ({e['refs']} refs): {', '.join(e['names'])}")
            details.extend(f"    {k:3} {s}" for s, k in e['sample'][:4])
        diagnostics[problem] = "\n".join(details)
    if a.json:
        print(json.dumps(diagnostics))
    else:
        for detail in diagnostics.values():
            print(detail)
    return int(bool(diagnostics or w['unmatched_prefixes']))


if __name__ == '__main__':
    sys.exit(main())
