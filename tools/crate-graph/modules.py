"""modules.py META OUT: hub crates, hub modules and module sizes.

A consumer's reference `dep::X` is charged to the top-level module of `dep` that defines X: X itself when it is a
module, otherwise the module whose file declares `pub X`, or the module a crate-root `pub use m::..` re-exports it
from. Writes OUT/modules.json.
"""
import collections, json, os, re, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

meta_path, out = sys.argv[1], cg.out_dir(sys.argv[1:])
meta, root, crates = cg.load(meta_path)
names = set(crates)
lib_of = {c.lib_name: n for n, c in crates.items()}

where, tops, size, pubmods = {}, {}, {}, {}
for n, c in crates.items():
    w = {}; sz = collections.defaultdict(lambda: collections.Counter())
    for p in c.lib_files:
        f = c.files[p]; top = c.top.get(p, '<root>')
        for r, k in f.region_lines().items(): sz[top][r] += k
        if top == '<root>': continue
        for name, kind, is_pub, ctx, off in cg.declarations(f):
            if is_pub and ctx == 'module' and kind != 'mod': w.setdefault(name, top)
    tops[n] = set(t for t in c.top.values() if t != '<root>')
    rootf = [p for p in c.lib_files if c.top.get(p) == '<root>']
    pm = set()
    for p in rootf:
        code = c.files[p].code
        pm |= set(re.findall(r'(?m)^\s*pub\s+mod\s+(\w+)', code))
        for m in re.finditer(r'\bpub\s+use\s+([^;]+);', code):
            tree = m.group(1); first = tree.split('::')[0].strip().lstrip(':')
            leaves = [x.split(' as ')[-1].split('::')[-1].strip(' {}') for x in re.split(r'[,{]', tree)]
            target = first if first in tops[n] else (f"reexport:{lib_of[first]}" if first in lib_of else None)
            if not target: continue
            for leaf in leaves:
                if re.fullmatch(cg.IDENT, leaf or '') and leaf != first: w[leaf] = target
    where[n], size[n], pubmods[n] = w, sz, pm

use = collections.defaultdict(lambda: collections.defaultdict(set))  # dep -> module -> consumers
prod_use = collections.defaultdict(lambda: collections.defaultdict(set))
for n, c in crates.items():
    for dep, alias, kind, optional, target in cg.internal_deps(c.pkg, names):
        for f, off, region, ff, items in cg.references(c, alias):
            for it in items:
                mod = it if it in tops[dep] else where[dep].get(it, '<root>' if it == '<root>' else f'?{it}')
                if mod.startswith('?'): mod = '<root-item>'
                use[dep][mod].add(n)
                if region in (cg.PROD, cg.FEATURE, cg.BUILD): prod_use[dep][mod].add(n)

fanin = {n: len({m for d in use[n].values() for m in d}) for n in crates}
rows = []
for dep in crates:
    for mod, cons in use[dep].items():
        if mod in ('<root>', '<root-item>') or mod.startswith('reexport:'): continue
        loc = size[dep][mod]['prod'] + size[dep][mod]['feature']
        rows.append(dict(crate=dep, module=mod, consumers=sorted(cons), prod_consumers=sorted(prod_use[dep][mod]), prod_loc=loc))
json.dump(dict(hub_modules=rows, sizes={n: {m: dict(v) for m, v in s.items()} for n, s in size.items()}),
          open(os.path.join(out, 'modules.json'), 'w'), indent=1)

print("HUB CRATES (distinct consuming crates, any edge kind):")
for n in sorted(crates, key=lambda n: -fanin[n])[:15]:
    unused = sorted(m for m in pubmods[n] if m not in use[n])
    print(f"  {n:22} consumers={fanin[n]:2} modules={len(tops[n]):3} pub_mods={len(pubmods[n]):2} "
          f"modules_used_outside={len([m for m in use[n] if m in tops[n]]):3} pub_mods_unused_outside={unused}")
print("\nHUB MODULES (crate::module by distinct production consumers):")
for r in sorted(rows, key=lambda r: (-len(r['prod_consumers']), -len(r['consumers'])))[:30]:
    print(f"  {r['crate']}::{r['module']:24} prod={len(r['prod_consumers']):2} all={len(r['consumers']):2} loc={r['prod_loc']:6}  {','.join(x.replace('rtdb-', '') for x in r['prod_consumers'])[:140]}")
for n in sorted(crates, key=lambda n: -fanin[n])[:6]:
    print(f"\n=== {n}: module -> consumers")
    for mod, cons in sorted(use[n].items(), key=lambda x: -len(x[1]))[:25]:
        print(f"  {mod:28} {len(cons):3}  {','.join(sorted(x.replace('rtdb-', '') for x in cons))[:150]}")
print("\nLARGEST MODULES (production + feature lines):")
mods = [(n, m, v['prod'] + v['feature'], v['test']) for n, s in size.items() for m, v in s.items()]
for n, m, p, t in sorted(mods, key=lambda x: -x[2])[:40]:
    tot = sum(v['prod'] + v['feature'] for v in size[n].values())
    print(f"  {n}::{m:26} prod={p:6} test={t:6} share_of_crate_prod={100 * p // max(tot, 1):3}%")
print("\nMODULES NAMED multi* / *backup* / *journal* / *residen* / *tenure*:")
for n, m, p, t in sorted(mods):
    if re.search(r'multi|backup|journal|residen|tenure', m):
        print(f"  {n}::{m:26} prod={p:6} test={t:6}")
