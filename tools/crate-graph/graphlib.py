"""Graph helpers over OUT/crates.json and OUT/edges.json shared by analyze.py, global.py and whatif.py."""
import functools, json, os, re, sys
sys.setrecursionlimit(10000)


def load(out):
    C = json.load(open(os.path.join(out, 'crates.json')))
    E = json.load(open(os.path.join(out, 'edges.json'))) if os.path.exists(os.path.join(out, 'edges.json')) else {}
    return C, E


def default_enabled(c, dep):
    """Whether an optional dependency is switched on by the crate's own `default` feature (transitively)."""
    seen, todo = set(), ['default']
    while todo:
        f = todo.pop()
        if f in seen or f not in c['features']: continue
        seen.add(f)
        for x in c['features'][f]:
            base = x.split('/')[0].rstrip('?')
            if base in (dep, 'dep:' + dep): return True
            todo.append(x)
    return False


def graphs(C):
    """(all normal edges, edges active with default features only)."""
    G = {n: set(c['normal_int']) for n, c in C.items()}
    D = {n: {d for d, v in c['normal_int'].items() if not v['optional'] or default_enabled(c, d)} for n, c in C.items()}
    return G, D


class Metrics:
    def __init__(self, G):
        self.G = G
        self.rev = {n: set() for n in G}
        for n in G:
            for m in G[n]: self.rev[m].add(n)

    @functools.lru_cache(None)
    def depth(self, n): return 0 if not self.G[n] else 1 + max(self.depth(m) for m in self.G[n])

    @functools.lru_cache(None)
    def closure(self, n):
        s = set()
        for m in self.G[n]: s |= {m} | self.closure(m)
        return frozenset(s)

    @functools.lru_cache(None)
    def rclosure(self, n):
        s = set()
        for m in self.rev[n]: s |= {m} | self.rclosure(m)
        return frozenset(s)

    def path(self, n):
        p = [n]
        while self.G[n]:
            n = max(sorted(self.G[n]), key=self.depth); p.append(n)
        return p
