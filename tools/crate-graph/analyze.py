"""analyze.py OUT: per-crate depth, fan-out, fan-in, transitive closure and the code each crate pulls in.

`pull` is the production lines of the crate plus every crate in its normal-dependency closure. `all` counts every
declared normal edge (every optional dependency on); `default` only those active with default features.
`ext` is the distinct external crates named directly by the crate or any crate in its closure.
"""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import graphlib

out = sys.argv[1]
C, E = graphlib.load(out)
G, D = graphlib.graphs(C)
ma, md = graphlib.Metrics(G), graphlib.Metrics(D)
prod = {n: c['loc_regions'].get('prod', 0) + c['loc_regions'].get('feature', 0) for n, c in C.items()}
rows = []
for n in C:
    cl = ma.closure(n); cd = md.closure(n)
    ext = set(x['name'] for m in cl | {n} for x in C[m]['normal_ext'])
    rows.append(dict(crate=n, depth=ma.depth(n), depth_default=md.depth(n), out=len(G[n]), fanin=len(ma.rev[n]),
                     closure=len(cl), closure_default=len(cd), dependents=len(ma.rclosure(n)), loc=C[n]['loc'],
                     prod=prod[n], pull=prod[n] + sum(prod[m] for m in cl), pull_default=prod[n] + sum(prod[m] for m in cd),
                     ext=len(ext), ext_direct=len(C[n]['normal_ext'])))
json.dump(rows, open(os.path.join(out, 'analyze.json'), 'w'), indent=1)
print(f"{'crate':26} {'d':>2} {'dD':>2} {'out':>3} {'in':>3} {'T':>3} {'TD':>3} {'R':>3} {'loc':>7} {'prod':>7} {'pull':>8} {'pullD':>8} {'ext':>4}")
for r in sorted(rows, key=lambda r: (-r['depth'], r['crate'])):
    print(f"{r['crate']:26} {r['depth']:2} {r['depth_default']:2} {r['out']:3} {r['fanin']:3} {r['closure']:3} {r['closure_default']:3} "
          f"{r['dependents']:3} {r['loc']:7} {r['prod']:7} {r['pull']:8} {r['pull_default']:8} {r['ext']:4}")
