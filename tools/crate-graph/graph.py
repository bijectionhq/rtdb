"""graph.py META OUT: parse `cargo metadata --no-deps` into OUT/crates.json (manifest edges, source lines per region)."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

meta_path, out = sys.argv[1], cg.out_dir(sys.argv[1:])
meta, root, crates = cg.load(meta_path)
names = set(crates)
res = {}
for n, c in crates.items():
    sec = {'normal': {}, 'dev': {}, 'build': {}}
    ext = {'normal': [], 'dev': [], 'build': []}
    for d in c.pkg['dependencies']:
        kind = d['kind'] or 'normal'
        if d['name'] in names:
            alias = (d.get('rename') or d['name']).replace('-', '_')
            sec[kind][d['name']] = dict(alias=alias, optional=d.get('optional', False), target=d.get('target'))
        else:
            ext[kind].append(dict(name=d['name'], optional=d.get('optional', False)))
    regions = {}
    for f in c.files.values():
        for r, k in f.region_lines().items(): regions[r] = regions.get(r, 0) + k
    res[n] = dict(dir=c.rel, lib_name=c.lib_name, has_lib=c.has_lib, bins=c.bins, features=c.features,
                  files=len(c.files), loc=sum(regions.values()), loc_regions=regions,
                  loc_lib_prod=c.lines(cg.PROD, lib_only=True),
                  **{k + '_int': v for k, v in sec.items()}, **{k + '_ext': v for k, v in ext.items()})
json.dump(res, open(os.path.join(out, 'crates.json'), 'w'), indent=1, sort_keys=True)
print(f"{len(res)} workspace crates, {sum(len(v['normal_int']) for v in res.values())} internal normal edges, "
      f"{sum(len(v['dev_int']) for v in res.values())} dev, {sum(len(v['build_int']) for v in res.values())} build; "
      f"{sum(v['loc'] for v in res.values())} lines of Rust reached from targets")
