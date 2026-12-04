"""surface.py META OUT: public-surface ratio, test helpers in production code, oversized files and types.

- Surface: free items (fn, struct, enum, trait, type, const, static, union) in a crate's production library code;
  `pub` is the share declared `pub` (not `pub(crate)`), `used` is the share of those whose name another workspace
  crate's source mentions. Names, not types, so homonyms count as used: `used` is an upper bound.
- Test helpers: production-region items whose name says test, mock, fake, stub, dummy or fixture, and production
  lines behind a feature whose name says test, testing, test-util, test-key, dst or sim.
- Oversized: production lines per file; per type, the lines and methods of its inherent and trait impls.
Writes OUT/surface.json.
"""
import collections, json, os, re, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

meta_path, out = sys.argv[1], cg.out_dir(sys.argv[1:])
meta, root, crates = cg.load(meta_path)
names = set(crates)
TESTY = re.compile(r'(?:^|_)(?:test|tests|testing|mock|mocks|fake|stub|dummy|fixture|for_test|for_tests)(?:_|$)|^(?:Test|Mock|Fake|Stub|Dummy)[A-Z]|(?:Test|Mock|Fake|Stub)(?:[A-Z]|$)')
TESTY_FEATURE = re.compile(r'test|testing|dst|sim|fixture|fake|mock', re.I)
FREE = {'fn', 'struct', 'enum', 'trait', 'type', 'const', 'static', 'union'}

words = {}
for n, c in crates.items():
    words[n] = set(re.findall(cg.IDENT, '\n'.join(f.code for f in c.files.values())))
dependents = collections.defaultdict(set)
for n, c in crates.items():
    for dep, *_ in cg.internal_deps(c.pkg, names): dependents[dep].add(n)

surface, helpers, files, types = {}, [], [], []
for n, c in crates.items():
    free = pub = used = 0
    unused_pub = []
    for p in sorted(c.files):
        f = c.files[p]
        rl = f.region_lines()
        rel = os.path.relpath(p, root)
        if p in c.lib_files or f.region == cg.PROD:
            files.append(dict(crate=n, file=rel, prod=rl.get('prod', 0) + rl.get('feature', 0), test=rl.get('test', 0)))
        decls = cg.declarations(f)
        for name, kind, is_pub, ctx, off in decls:
            region, feats = f.region_at(off)
            if region in (cg.TEST, cg.BUILD): continue
            if TESTY.search(name) and ctx in ('module', 'impl'):
                helpers.append(dict(crate=n, item=name, kind=kind, ctx=ctx, where=f"{rel}:{f.line_of(off)}", features=list(feats)))
            if p in c.lib_files and ctx == 'module' and kind in FREE and region == cg.PROD:
                free += 1
                if is_pub:
                    pub += 1
                    if any(name in words[d] for d in dependents[n]): used += 1
                    else: unused_pub.append(name)
        # impl blocks: type -> lines, methods
        for o, cl, k, h in cg.blocks(f.code):
            if k != 'impl' or f.region_at(o)[0] in (cg.TEST, cg.BUILD): continue
            hm = re.search(rf'impl\b(?:\s*<.*?>)?\s+(?:.*?\bfor\s+)?(?:&\s*(?:mut\s+)?)?(?:[A-Za-z_][A-Za-z0-9_]*::)*({cg.IDENT})', h, re.S)
            if not hm: continue
            body = f.code[o:cl]
            types.append(dict(crate=n, type=hm.group(1), file=rel, lines=f.line_of(cl) - f.line_of(o) + 1,
                              methods=len(re.findall(r'(?<![A-Za-z0-9_])fn\s', body)), trait=' for ' in h))
    surface[n] = dict(free=free, pub=pub, used=used, unused_pub=len(unused_pub), sample_unused=unused_pub[:8])
    gated = 0
    for f in c.files.values():
        for s, e, r, ff in f.ranges:
            if r == cg.FEATURE and any(TESTY_FEATURE.search(x) for x in ff) and f.region == cg.PROD:
                gated += f.line_of(e) - f.line_of(s) + 1
        if f.region == cg.FEATURE and any(TESTY_FEATURE.search(x) for x in f.features): gated += f.nlines
    surface[n]['test_feature_lines'] = gated
    surface[n]['test_features'] = sorted(k for k in c.features if TESTY_FEATURE.search(k))

by_feature = collections.defaultdict(collections.Counter)  # feature -> crate -> gated production lines
for n, c in crates.items():
    for f in c.files.values():
        if f.region == cg.FEATURE:
            for x in f.features: by_feature[x][n] += f.nlines
        elif f.region == cg.PROD:
            for s0, e0, r, ff in f.ranges:
                if r == cg.FEATURE:
                    for x in ff: by_feature[x][n] += f.line_of(e0) - f.line_of(s0) + 1

agg = collections.defaultdict(lambda: dict(lines=0, methods=0, impls=0, files=set()))
for t in types:
    a = agg[(t['crate'], t['type'])]; a['lines'] += t['lines']; a['methods'] += t['methods']; a['impls'] += 1; a['files'].add(t['file'])
json.dump(dict(surface=surface, helpers=helpers, files=files,
               types=[dict(crate=k[0], type=k[1], lines=v['lines'], methods=v['methods'], impls=v['impls'], files=sorted(v['files'])) for k, v in agg.items()]),
          open(os.path.join(out, 'surface.json'), 'w'), indent=1)

tf = sum(s['free'] for s in surface.values()); tp = sum(s['pub'] for s in surface.values()); tu = sum(s['used'] for s in surface.values())
print(f"PUBLIC SURFACE (free items in production library code): {tf} items, {tp} pub ({100 * tp // max(tf, 1)}%), "
      f"{tu} named by another crate ({100 * tu // max(tp, 1)}% of pub)")
print(f"  {'crate':24} {'free':>5} {'pub':>5} {'pub%':>4} {'used':>5} {'used%':>5} {'unused_pub':>10}")
for n, s in sorted(surface.items(), key=lambda x: -x[1]['unused_pub']):
    if not s['free']: continue
    print(f"  {n:24} {s['free']:5} {s['pub']:5} {100 * s['pub'] // s['free']:3}% {s['used']:5} {100 * s['used'] // max(s['pub'], 1):4}% {s['unused_pub']:10}  {s['sample_unused'][:5]}")
print(f"\nTEST HELPERS IN PRODUCTION CODE: {len(helpers)} items")
by = collections.Counter(h['crate'] for h in helpers)
for n, k in by.most_common(): print(f"  {n:24} {k:3}  tf_lines={surface[n]['test_feature_lines']:5} test_features={surface[n]['test_features']}  e.g. {[h['item'] for h in helpers if h['crate'] == n][:6]}")
print("  crates with test-named features but no named helpers:")
for n, s in sorted(surface.items()):
    if n not in by and s['test_feature_lines']: print(f"  {n:24} tf_lines={s['test_feature_lines']:5} test_features={s['test_features']}")
print("\nFEATURE-GATED PRODUCTION LINES (feature: total; per crate):")
for x, cs in sorted(by_feature.items(), key=lambda kv: -sum(kv[1].values())):
    print(f"  {x:22} {sum(cs.values()):6}  " + ', '.join(f"{k.replace('rtdb-', '')}={v}" for k, v in cs.most_common()))
print("\nLARGEST FILES (production + feature lines):")
for f in sorted(files, key=lambda f: -f['prod'])[:30]: print(f"  {f['prod']:6} prod {f['test']:6} test  {f['file']}")
for lim in (1000, 2000, 3000, 5000): print(f"  files over {lim} production lines: {sum(1 for f in files if f['prod'] > lim)}")
print("\nLARGEST TYPES (lines across all impl blocks):")
for k, v in sorted(agg.items(), key=lambda x: -x[1]['lines'])[:30]:
    print(f"  {v['lines']:6} lines {v['methods']:4} fns {v['impls']:3} impls  {k[0]}::{k[1]}  {sorted(v['files'])[:2]}")
for lim in (500, 1000, 2000): print(f"  types over {lim} impl lines: {sum(1 for v in agg.values() if v['lines'] > lim)}")
