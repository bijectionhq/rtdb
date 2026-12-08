"""whatif.py OUT: graph-only simulation of edge cuts (nothing is built).

Scenario `hygiene` deletes every normal edge with no reference in the dependent, or only test references.
Prints depth, closure and pulled lines before and after.
"""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import graphlib

out = sys.argv[1]
C, E = graphlib.load(out)
prod = {n: c['loc_regions'].get('prod', 0) + c['loc_regions'].get('feature', 0) for n, c in C.items()}
G0, _ = graphlib.graphs(C)
dead = [(e['src'], e['dst']) for e in E.values() if e['kind'] == 'normal' and not (e['prod'] + e['feature'] + e['build'])]
G1 = {n: set(v) for n, v in G0.items()}
for a, b in dead: G1[a].discard(b)
print(f"hygiene removes {len(dead)} edges: {sorted(dead)}")
M = [graphlib.Metrics(g) for g in (G0, G1)]
top = lambda m: max(C, key=lambda n: (m.depth(n), n))
for label, m in zip(('today', 'hygiene'), M):
    t = top(m)
    print(f"\n{label}: max depth {m.depth(t)}, transitively redundant edges "
          f"{sum(1 for n in C for d in m.G[n] if any(d in m.closure(x) for x in m.G[n] if x != d))}")
    print("  critical path:", ' -> '.join(x.replace('rtdb-', '') for x in m.path(t)))
print(f"\n{'crate':22} {'depth':>8} {'closure':>8} {'pulled prod lines':>18}")
for n in ['rtdb-log', 'rtdb-keys', 'rtdb-unit-store', 'rtdb-observe', 'rtdb-source', 'rtdb-query',
          'rtdb-search', 'rtdb-tx', 'rtdb-writer', 'rtdb-session', 'rtdb-pgwire', 'rtdb-cell', 'rtdb-edge', 'rtdb-cli', 'rtdb-host']:
    if n not in C:
        print(f"  note: {n} is not a workspace crate")
        continue
    d = [m.depth(n) for m in M]; c = [len(m.closure(n)) for m in M]; p = [prod[n] + sum(prod[x] for x in m.closure(n)) for m in M]
    print(f"{n:22} {d[0]:3}->{d[1]:3} {c[0]:3}->{c[1]:3} {p[0]:8}->{p[1]:8}")
