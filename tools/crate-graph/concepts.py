"""concepts.py META OUT: how many crates each layer in dev/architecture/README.md is spread over.

A module takes the concept of the longest MODULES prefix that names it (a trailing `*` matches a name prefix);
a module no prefix names takes its crate's layer from ideal.py's MAP. Writes OUT/concepts.json.
"""
import collections, fnmatch, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg
import ideal

MODULES = {}
MULTI = set()
CONCEPTS = [*ideal.BANDS]


def module_paths(c):
    """{file: module path tuple} for a crate's library and binary files."""
    libdir = next((os.path.dirname(t['src_path']) for t in c.pkg['targets'] if set(t['kind']) & {'lib', 'proc-macro'}), None)
    bins = {os.path.normpath(t['src_path']): t['name'] for t in c.pkg['targets'] if 'bin' in t['kind']}
    out = {}
    for p in c.files:
        if p in c.lib_files and libdir:
            rel = os.path.splitext(os.path.relpath(p, libdir))[0].split(os.sep)
            if rel[-1] == 'mod': rel = rel[:-1]
            out[p] = () if rel == ['lib'] else tuple(rel)
        elif p in bins: out[p] = (f'<bin:{bins[p]}>',)
        else:
            rel = os.path.splitext(os.path.relpath(p, os.path.dirname(libdir or p)))[0].split(os.sep)
            out[p] = ('<other>',) + tuple(rel)
    return out


def concept_of(short, mod, band, modules):
    for k in range(len(mod), -1, -1):
        key = '::'.join((short,) + mod[:k])
        if key in modules: return modules[key]
        if k and any(fnmatch.fnmatchcase(key, pat) for pat in modules if pat.endswith('*') and pat.count('::') == key.count('::')):
            return next(modules[pat] for pat in modules if pat.endswith('*') and fnmatch.fnmatchcase(key, pat))
    return band


def spread(crates, bands, modules=MODULES):
    """{concept: {crate: production lines}}; test code and test targets are not counted."""
    out = collections.defaultdict(collections.Counter)
    for n, c in crates.items():
        short = n.replace('rtdb-', '')
        for p, mod in module_paths(c).items():
            f = c.files[p]
            if f.region in (cg.TEST, cg.BUILD): continue
            concept = concept_of(short, mod, bands.get(n, '?'), modules)
            per = [None] * (f.nlines + 1)
            for s, e, r, feats in f.ranges:
                for ln in range(f.line_of(s), f.line_of(e) + 1):
                    if r == cg.TEST: per[ln] = 'skip'
                    elif r == cg.FEATURE and 'multi' in feats and per[ln] is None: per[ln] = 'multi'
            file_multi = f.region == cg.FEATURE and 'multi' in f.features
            for ln in range(1, f.nlines + 1):
                if per[ln] == 'skip': continue
                out[concept][n] += 1
                if file_multi or per[ln] == 'multi' or n in MULTI: out['multi'][n] += 1
    return out


def main():
    meta_path, out = sys.argv[1], cg.out_dir(sys.argv[1:])
    _, _, crates = cg.load(meta_path)
    s = spread(crates, ideal.MAP)
    print('CONCEPT SPREAD (crates holding production lines of each concept; crates under 1% of the concept omitted from the count)')
    rows = {}
    for k in CONCEPTS:
        tot = sum(s[k].values())
        main_crates = {n: v for n, v in s[k].items() if v * 100 >= tot}
        rows[k] = dict(lines=tot, spread=len(main_crates), crates=dict(s[k].most_common()))
        print(f'  {k:8} spread {len(main_crates):2}  {tot:7} lines  ' +
              ', '.join(f'{n.replace("rtdb-", "")} {v}' for n, v in s[k].most_common(10)))
    json.dump(rows, open(os.path.join(out, 'concepts.json'), 'w'), indent=1)


if __name__ == '__main__':
    main()
