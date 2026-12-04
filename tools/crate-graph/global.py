"""global.py OUT: critical path, depth-driving thin edges, dev-dependency cycles and transitive redundancy."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import graphlib

out = sys.argv[1]
C, E = graphlib.load(out)
G, _ = graphlib.graphs(C)
M = graphlib.Metrics(G)
N = sorted(C)
top = max(N, key=lambda n: (M.depth(n), n))
print("CRITICAL PATH:", " -> ".join(M.path(top)), f"(depth {M.depth(top)})")
for start in [n for n in N if not M.rev[n]]:
    print(f"  root {start} (d{M.depth(start)}):", " -> ".join(M.path(start)))
print("\nDEPTH-DRIVING edges with <=3 production references (the source drops depth if cut):")
for n in N:
    d = M.depth(n)
    for m in sorted(G[n]):
        if M.depth(m) != d - 1: continue
        rest = [M.depth(x) for x in G[n] if x != m]
        nd = 1 + max(rest) if rest else 0
        e = E.get(f"{n}->{m}:normal", {})
        refs = e.get('prod', 0) + e.get('build', 0)
        if nd < d and refs <= 3:
            print(f"  {n}(d{d}) -> {m}  prod_refs={refs} feature_refs={e.get('feature', 0)}  cutting gives d{nd}")
Dv = {n: set(C[n]['dev_int']) | G[n] for n in N}
idx, low, st, on, sccs, i = {}, {}, [], set(), [], [0]
def sc(v):
    idx[v] = low[v] = i[0]; i[0] += 1; st.append(v); on.add(v)
    for w in Dv[v]:
        if w == v: continue
        if w not in idx: sc(w); low[v] = min(low[v], low[w])
        elif w in on: low[v] = min(low[v], idx[w])
    if low[v] == idx[v]:
        s = []
        while True:
            w = st.pop(); on.discard(w); s.append(w)
            if w == v: break
        if len(s) > 1: sccs.append(sorted(s))
for v in N:
    if v not in idx: sc(v)
print("\nDEV-DEP CYCLES (SCCs including dev edges):", sccs)
red = [(n, m) for n in N for m in G[n] if any(m in M.closure(x) for x in G[n] if x != m)]
print(f"\nnormal edges {sum(len(G[n]) for n in N)}, transitively redundant direct edges {len(red)}")
