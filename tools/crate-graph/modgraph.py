"""modgraph.py: the module graph inside the big crates, its cycles, and what a proposed crate split would do.

usage: modgraph.py META OUT            report SCCs for the crates in BIG, and run every scenario in SCENARIOS
       modgraph.py META OUT --json     also write OUT/modgraph.json

A module is a file module (`a/b.rs` or `a/b/mod.rs` is `a::b`); inline `mod` blocks belong to their file. In
production and feature-gated code (test regions are skipped), every path that starts with `crate`, `self`, `super`, a
child module of the current one, or a workspace crate's alias is resolved to the deepest module it names, following
`pub use` re-exports, so `crate::Foo` re-exported from `a::b` is charged to `a::b`. A crate root's own `pub use` lines are
facade, not dependencies, and are skipped.

The SCC report groups modules to a depth (top-level modules, and two levels where DEPTH2 says) and, for each component
with more than one member, lists a feedback edge set: the edges a greedy Eades-Lin-Smyth order puts backwards, with
their reference counts and the names they reference. Cutting them makes the component acyclic.

A scenario moves module prefixes into crates (new ones, or existing ones to merge into) and optionally drops crate
edges another fix removes. The crate graph is then rebuilt from the references themselves (not from Cargo.toml) and
every crate cycle is reported with the module references that close it. Nothing is built.
"""
import collections, json, os, re, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

BIG = ['rtdb-db', 'rtdb-node', 'rtdb-multi', 'rtdb-tx', 'rtdb-query', 'rtdb-storage', 'rtdb-index', 'rtdb-replication',
       'rtdb-server', 'rtdb-flight-sql']
DEPTH2 = {'rtdb-db': ('multi', 'domain')}

# Each scenario: {target crate: [module prefixes 'crate::a::b' or 'crate::<bin:name>']}, plus crate edges assumed cut.
SCENARIOS = {
    'fix 2: split rtdb-multi into cell, edge and process (crate-graph.md §4)': dict(
        moves={
            'rtdb-multi-edge': ['rtdb-multi::front', 'rtdb-multi::ingress', 'rtdb-multi::relay'],
            'rtdb-multi-process': ['rtdb-multi::process', 'rtdb-multi::worker', 'rtdb-multi::agent', 'rtdb-multi::control',
                                   'rtdb-multi::handoff', 'rtdb-multi::lifecycle_api', 'rtdb-multi::<bin:rtdb-multi>'],
        },
        # the three startup-parameter constants move to rtdb-pg-codec
        cut=[('rtdb-multi-edge', 'rtdb-pgwire')]),
    'dissolve rtdb-db into new band crates (crate-graph.md §7)': dict(moves={
        'w-log': ['rtdb-db::head', 'rtdb-db::db_log'],
        'w-writer': ['rtdb-db::replay', 'rtdb-db::acknowledged', 'rtdb-db::signed_time', 'rtdb-db::domain::jobs',
                     'rtdb-db::domain::dispatch', 'rtdb-db::domain::lineage', 'rtdb-db::domain::lineage_secrets',
                     'rtdb-db::domain::tags', 'rtdb-db::domain::versioned', 'rtdb-db::domain::unrooted',
                     'rtdb-db::multi::pipeline', 'rtdb-db::multi::flush', 'rtdb-db::multi::fresh', 'rtdb-db::multi::seat',
                     'rtdb-db::multi::timed_store', 'rtdb-db::multi::park', 'rtdb-db::multi::roots',
                     'rtdb-db::multi::parent_roots', 'rtdb-db::multi::fork', 'rtdb-db::multi::restore',
                     'rtdb-db::multi::backup', 'rtdb-db::multi::store_floor', 'rtdb-db::multi::store_hold',
                     'rtdb-db::multi::format_gate', 'rtdb-db::multi::funded', 'rtdb-db::multi::obligations',
                     'rtdb-db::multi::obligation_sink', 'rtdb-db::multi::replay_protection', 'rtdb-db::multi::adapter_submit'],
        'w-erasure': ['rtdb-db::domain::erasure', 'rtdb-db::domain::erase_ledger', 'rtdb-db::domain::collection',
                      'rtdb-db::multi::adapter_erase', 'rtdb-db::multi::reclaim'],
        'w-cell': ['rtdb-db::multi::due'],
        'w-test': ['rtdb-db::multi::log_cell'],
    }, cut=[]),
}
# The same dissolution, merged into the existing crate of each band instead of new crates.
SCENARIOS['dissolve rtdb-db into the existing band crates (crate-graph.md §7)'] = dict(moves={
    {'w-log': 'rtdb-logkeeper', 'w-writer': 'rtdb-replication', 'w-erasure': 'rtdb-reclaim', 'w-cell': 'rtdb-multi',
     'w-test': 'rtdb-simulation'}[k]: v
    for k, v in SCENARIOS['dissolve rtdb-db into new band crates (crate-graph.md §7)']['moves'].items()}, cut=[])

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

    def __init__(self, meta_path):
        self.meta, self.root, self.crates = cg.load(meta_path)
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
                if f.region in (cg.TEST, cg.BUILD): continue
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

    @staticmethod
    def _skipped(f, off):
        return f.region_at(off)[0] in (cg.TEST, cg.BUILD)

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
        """Yield (src crate, src module, dst crate, dst module, name) for every resolved path in production code."""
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


def unit(crate, mod, depth2):
    if not mod: return '<root>'
    if mod[0] in depth2 and len(mod) > 1: return '::'.join(mod[:2])
    return mod[0]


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


def scc_report(model, refs, crate, depth2):
    weight, names = collections.Counter(), collections.defaultdict(collections.Counter)
    for sn, smod, dn, dmod, name in refs:
        if sn != crate or dn != crate: continue
        a, b = unit(crate, smod, depth2), unit(crate, dmod, depth2)
        if a == b or b == '<root>' or a.startswith('<bin:'): continue
        weight[(a, b)] += 1; names[(a, b)][name] += 1
    adj = collections.defaultdict(set)
    for a, b in weight: adj[a].add(b)
    nodes = {unit(crate, m, depth2) for m in model.mods[crate]}
    comps = [c for c in tarjan(nodes, adj) if len(c) > 1]
    out = []
    for c in comps:
        sub = {k: w for k, w in weight.items() if k[0] in c and k[1] in c}
        cuts = feedback_edges(c, sub)
        out.append(dict(members=c, edges=len(sub), refs=sum(sub.values()),
                        cut=[dict(src=a, dst=b, refs=w, names=[x for x, _ in names[(a, b)].most_common(5)]) for a, b, w in cuts]))
    return dict(crate=crate, units=len(nodes), unit_edges=len(weight), sccs=out)


def crate_graph(model, refs, moves, cut):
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
        if a == b or (a, b) in cut: continue
        g[a][b].append(('::'.join((sn,) + smod), '::'.join((dn,) + dmod), name))
    return g, owner


def whatif(model, refs, scenario):
    g, owner = crate_graph(model, refs, scenario['moves'], set(scenario.get('cut', ())))
    nodes = set(g) | {b for v in g.values() for b in v}
    comps = [c for c in tarjan(nodes, {a: set(v) for a, v in g.items()}) if len(c) > 1]
    unmatched = sorted(f'{c}::{"::".join(m)}' for c, m in owner if (c, m) not in {(c2, m2[:len(m)]) for c2 in model.mods for m2 in model.mods[c2]})
    res = dict(moves={k: v for k, v in scenario['moves'].items()}, unmatched_prefixes=unmatched, cycles=[])
    for c in comps:
        weight = {(a, b): len(g[a][b]) for a in c for b in g.get(a, {}) if b in c}
        cuts = feedback_edges(c, weight)
        res['cycles'].append(dict(crates=c, cut=[dict(src=a, dst=b, refs=w, sample=sorted(collections.Counter(
            f'{s} -> {d}' for s, d, _ in g[a][b]).items(), key=lambda x: -x[1])[:6],
            names=[x for x, _ in collections.Counter(n for *_, n in g[a][b]).most_common(6)]) for a, b, w in cuts]))
    news = sorted(scenario['moves'])
    res['new_crate_deps'] = {n: sorted(g.get(n, {})) for n in news}
    return res


def main():
    meta, out = sys.argv[1], cg.out_dir(sys.argv[1:])
    model = Model(meta)
    refs = list(model.references())
    report = dict(sccs=[scc_report(model, refs, c, DEPTH2.get(c, ())) for c in BIG if c in model.crates])
    base_g, _ = crate_graph(model, refs, {}, set())
    base_cycles = [c for c in tarjan(set(base_g) | {b for v in base_g.values() for b in v}, {a: set(v) for a, v in base_g.items()}) if len(c) > 1]
    report['baseline_crate_cycles'] = base_cycles
    report['whatif'] = {name: whatif(model, refs, s) for name, s in SCENARIOS.items()}
    if '--json' in sys.argv: json.dump(report, open(os.path.join(out, 'modgraph.json'), 'w'), indent=1)
    print('MODULE SCCs (production references; top-level modules, two levels for ' +
          ', '.join(f'{c}::{{{",".join(v)}}}' for c, v in DEPTH2.items()) + ')')
    for r in report['sccs']:
        print(f"\n{r['crate']}: {r['units']} modules, {r['unit_edges']} module edges, {len(r['sccs'])} SCCs with more than one module")
        for s in r['sccs']:
            print(f"  SCC of {len(s['members'])} ({s['edges']} edges, {s['refs']} refs): {', '.join(s['members'])}")
            print(f"    cut {len(s['cut'])} edges ({sum(e['refs'] for e in s['cut'])} refs):")
            for e in s['cut']:
                print(f"      {e['src']} -> {e['dst']} ({e['refs']})  {', '.join(e['names'])}")
    print(f"\nBASELINE crate cycles from production references: {base_cycles or 'none'}")
    for name, w in report['whatif'].items():
        print(f"\nWHATIF {name}")
        if w['unmatched_prefixes']: print(f"  prefixes naming no module: {w['unmatched_prefixes']}")
        for n, deps in w['new_crate_deps'].items():
            print(f"  {n} depends on: {', '.join(d.replace('rtdb-', '') for d in deps)}")
        if not w['cycles']: print('  no crate cycle')
        for c in w['cycles']:
            print(f"  CYCLE among {len(c['crates'])} crates: {', '.join(c['crates'])}")
            for e in c['cut']:
                print(f"    cut {e['src']} -> {e['dst']} ({e['refs']} refs)  {', '.join(e['names'])}")
                for s, k in e['sample'][:4]: print(f"        {k:3} {s}")


if __name__ == '__main__':
    main()
