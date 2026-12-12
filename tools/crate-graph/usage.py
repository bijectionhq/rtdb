"""usage.py [--meta] META OUT: measure every internal edge against the source of its dependent.

For each declared edge (normal, dev, build) it counts references to the dependency's crate name, `use dep::{..}`
trees included, split by region: prod, feature-gated (with the features), test, build. Writes OUT/edges.json and
prints the declared-but-unused, test-only, non-optional feature-only and thin normal edges.
Optional edges used only behind features are listed separately.
"""
import collections, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

args = sys.argv[1:]
if args[:1] == ['--meta']:
    args = args[1:]
meta_path, out = args[0], cg.out_dir(args)
meta, root, crates = cg.load(meta_path)
names = set(crates)
edges = {}
for n, c in crates.items():
    for dep, alias, kind, optional, target in cg.internal_deps(c.pkg, names):
        counts = collections.Counter(); feats = collections.Counter(); items = collections.Counter()
        sites = collections.defaultdict(list)
        for f, off, region, ff, its in cg.references(c, alias):
            counts[region] += 1
            for x in ff: feats[x] += 1
            for it in its: items[it] += 1
            if len(sites[region]) < 3: sites[region].append(f"{os.path.relpath(f.path, root)}:{f.line_of(off)}")
        edges[f"{n}->{dep}:{kind}"] = dict(src=n, dst=dep, kind=kind, alias=alias, optional=optional, target=target,
                                         prod=counts[cg.PROD], feature=counts[cg.FEATURE], test=counts[cg.TEST],
                                         build=counts[cg.BUILD], features=dict(feats), items=items.most_common(12),
                                         sites=dict(sites))
json.dump(edges, open(os.path.join(out, 'edges.json'), 'w'), indent=1, sort_keys=True)

normal = {k: e for k, e in edges.items() if e['kind'] == 'normal'}
def cls(e):
    if e['prod'] + e['build']: return 'used'
    if e['feature']: return 'optional-feature' if e['optional'] else 'feature-only'
    if e['test']: return 'test-only'
    return 'unused'
by = collections.defaultdict(list)
for k, e in normal.items(): by[cls(e)].append(e)
print(f"internal normal edges: {len(normal)}; used in production {len(by['used'])}, "
      f"feature-only {len(by['feature-only'])}, test-only {len(by['test-only'])}, unused {len(by['unused'])}; "
      f"optional feature-gated {len(by['optional-feature'])}")
print("\nUNUSED normal edges (no reference anywhere in the dependent's source):")
for e in sorted(by['unused'], key=lambda e: (e['src'], e['dst'])): print(f"  {e['src']} -> {e['dst']}{'  (optional)' if e['optional'] else ''}")
print("\nTEST-ONLY normal edges (belong in [dev-dependencies]):")
for e in sorted(by['test-only'], key=lambda e: (e['src'], e['dst'])): print(f"  {e['src']} -> {e['dst']}  test_refs={e['test']}  {e['sites'].get('test', [])[:1]}")
for kind, title in (
    ('feature-only', 'FEATURE-ONLY normal edges (make optional and enable through their feature)'),
    ('optional-feature', 'OPTIONAL feature-gated edges'),
):
    print(f"\n{title}:")
    for e in sorted(by[kind], key=lambda e: (e['src'], e['dst'])):
        print(f"  {e['src']} -> {e['dst']}  refs={e['feature']} features={sorted(e['features'])}")
print("\nTHIN production edges (1-3 production references):")
for e in sorted((e for e in by['used'] if e['prod'] + e['build'] <= 3), key=lambda e: (e['src'], e['dst'])):
    print(f"  {e['src']} -> {e['dst']}  prod={e['prod']} items={[i for i, _ in e['items']][:5]}  {e['sites'].get('prod', [])[:2]}")
dev = [e for e in edges.values() if e['kind'] == 'dev' and not (e['test'] + e['prod'] + e['feature'])]
print(f"\nUNUSED dev edges: {len(dev)}")
for e in sorted(dev, key=lambda e: (e['src'], e['dst'])): print(f"  {e['src']} -> {e['dst']}")
