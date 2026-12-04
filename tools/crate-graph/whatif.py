"""whatif.py OUT: graph-only simulations of edge cuts (nothing is built).

Scenario `hygiene` deletes every normal edge with no reference in the dependent, or only test references.
Scenario `moves` also cuts the edges that the ranked boundary fixes in dev/doc/crate-graph.md remove by moving or
splitting code (CUTS below); each cut names the fix that removes it. Prints depth, closure and pulled lines.
"""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import graphlib

CUTS = {
    'F1 split rtdb-multi: process wiring to a binary crate': [('rtdb-multi', d) for d in ('rtdb-server', 'rtdb-node', 'rtdb-pgwire', 'rtdb-flight-sql', 'rtdb-auth', 'rtdb-adapter')],
    'F2 move storage::reclaim to the erasure crate': [('rtdb-storage', 'rtdb-reclaim'), ('rtdb-storage', 'rtdb-crypt')],
    'F3 crypt drops reclaim (dead key_table, service names)': [('rtdb-crypt', 'rtdb-reclaim')],
    'F4 auth takes its session types down': [('rtdb-auth', 'rtdb-node'), ('rtdb-auth', 'rtdb-tx')],
    'F5 IoRegion to base': [('rtdb-java-date', 'rtdb-storage')],
    'F6 artefact lane contract into fold': [('rtdb-search', 'rtdb-maintenance'), ('rtdb-vector', 'rtdb-maintenance'), ('rtdb-spatial', 'rtdb-maintenance')],
    'F7 metrics observers move to their owners': [('rtdb-metrics', d) for d in ('rtdb-maintenance', 'rtdb-storage', 'rtdb-plan', 'rtdb-kafka', 'rtdb-pg-source')],
    'F8 split rtdb-kafka: Connect ingestion out of the log backend': [('rtdb-kafka', d) for d in ('rtdb-tx', 'rtdb-replication', 'rtdb-expr', 'rtdb-java-date')],
    'F9 tx: geometry check into fold, db: flush seam': [('rtdb-tx', 'rtdb-spatial'), ('rtdb-db', 'rtdb-replication')],
    'F10 object-key names into store': [('rtdb-s3', 'rtdb-format'), ('rtdb-gcs', 'rtdb-format'), ('rtdb-azure', 'rtdb-format'), ('rtdb-store', 'rtdb-format')],
}
out = sys.argv[1]
C, E = graphlib.load(out)
prod = {n: c['loc_regions'].get('prod', 0) + c['loc_regions'].get('feature', 0) for n, c in C.items()}
G0, _ = graphlib.graphs(C)
dead = [(e['src'], e['dst']) for e in E.values() if e['kind'] == 'normal' and not (e['prod'] + e['feature'] + e['build'])]
G1 = {n: set(v) for n, v in G0.items()}
for a, b in dead: G1[a].discard(b)
G2 = {n: set(v) for n, v in G1.items()}
for name, cuts in CUTS.items():
    for a, b in cuts:
        if b not in G0[a]: print(f"  note: {name}: {a} -> {b} is not an edge")
        G2[a].discard(b)
print(f"hygiene removes {len(dead)} edges: {sorted(dead)}")
print(f"moves remove {sum(len(v) for v in CUTS.values())} more")
M = [graphlib.Metrics(g) for g in (G0, G1, G2)]
top = lambda m: max(C, key=lambda n: (m.depth(n), n))
for label, m in zip(('today', 'hygiene', 'moves'), M):
    t = top(m)
    print(f"\n{label}: max depth {m.depth(t)}, transitively redundant edges "
          f"{sum(1 for n in C for d in m.G[n] if any(d in m.closure(x) for x in m.G[n] if x != d))}")
    print("  critical path:", ' -> '.join(x.replace('rtdb-', '') for x in m.path(t)))
print(f"\n{'crate':22} {'depth':>12} {'closure':>12} {'pulled prod lines':>26}")
for n in ['rtdb-logkeeper', 'rtdb-storage', 'rtdb-crypt', 'rtdb-store', 'rtdb-java-date', 'rtdb-metrics', 'rtdb-kafka', 'rtdb-query',
          'rtdb-search', 'rtdb-tx', 'rtdb-db', 'rtdb-auth', 'rtdb-node', 'rtdb-pgwire', 'rtdb-multi', 'rtdb-server']:
    d = [m.depth(n) for m in M]; c = [len(m.closure(n)) for m in M]; p = [prod[n] + sum(prod[x] for x in m.closure(n)) for m in M]
    print(f"{n:22} {d[0]:3}->{d[1]:3}->{d[2]:3} {c[0]:3}->{c[1]:3}->{c[2]:3} {p[0]:8}->{p[1]:8}->{p[2]:8}")
