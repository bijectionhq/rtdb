"""concepts.py META OUT: how many crates each IDEAL §13 concept is spread over, tagged module by module.

A module takes the concept of the longest MODULES prefix that names it (a trailing `*` matches a name prefix, so
`tx::resolver::footprint_grant*` takes `footprint_grant_state` too); a module no prefix names takes its crate's band
from ideal.py's MAP, read as data so that ideal.py's report does not run. MODULES starts from crate-graph.md §7 and
is the table to edit as modules move. `multi` is not a §13 module but a concept the regroup has to place: code
behind `#[cfg(feature = "multi")]` and the MULTI crates, whatever their band. Writes OUT/concepts.json.
"""
import ast, collections, fnmatch, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

HERE = os.path.dirname(os.path.abspath(__file__))
MODULES = {
    # base
    'storage::io_region': 'base',
    # log
    'db::head': 'log', 'db::db_log': 'log', 'storage::log': 'log',
    **{f'kafka::{m}': 'log' for m in ('barrier', 'client', 'driver', 'sealed', 'tail', 'trim', 'topic_config', 'log_configuration')},
    # store
    'storage::reclaim::names': 'store', 'format::keys': 'store', 'format::generated': 'store',
    # keys
    'storage::sealing': 'keys', 'store::keys': 'keys', 'store::token_keys': 'keys', 'format::envelope': 'keys',
    # fold
    'maintenance::artefact': 'fold', 'maintenance::input': 'fold', 'node::ordered_index': 'fold',
    'types::owned_world': 'fold', 'types::owned_schema': 'fold', 'types::owned_changes': 'fold', 'types::fixed_range': 'fold',
    'storage::cow_pages': 'fold', 'storage::pack': 'fold', 'storage::read_tiers': 'fold', 'storage::publication_batch': 'fold',
    # writer
    'db': 'writer', 'store::objects': 'writer', 'types::placed_attempt': 'writer', 'types::assertion': 'writer',
    # erasure
    'storage::reclaim': 'erasure', 'db::domain::erasure': 'erasure', 'db::domain::erase_ledger': 'erasure',
    'db::domain::collection': 'erasure', 'db::multi::adapter_erase': 'erasure', 'db::multi::reclaim': 'erasure',
    'db::multi::erase_ledger': 'erasure', 'index::footprint': 'erasure', 'index::lineage_erasures': 'erasure',
    'maintenance::erase_mask': 'erasure', 'tx::resolver::footprint_grant*': 'erasure', 'kafka::erasure': 'erasure',
    # cell
    'multi': 'cell', 'db::multi::due': 'cell',
    # edge
    'multi::front': 'edge', 'multi::ingress': 'edge', 'multi::relay': 'edge',
    # serve
    'kafka::connect': 'serve', 'kafka::tls': 'serve', 'kafka::config': 'serve',
    # process
    **{f'multi::{m}': 'process' for m in ('process', 'worker', 'agent', 'control', 'handoff', 'lifecycle_api', '<bin:rtdb-multi>')},
    'node::backends': 'process', 'node::kafka_connect': 'process', 'node::postgres': 'process',
    # test
    'flight-sql::dst': 'test', 'logkeeper::testing': 'test', 'identity::fake': 'test', 'db::multi::log_cell': 'test',
    'db::multi::tests': 'test',
}
MULTI = {'rtdb-db', 'rtdb-multi', 'rtdb-directory', 'rtdb-identity', 'rtdb-logkeeper'}
CONCEPTS = ['base', 'log', 'store', 'keys', 'fold', 'writer', 'erasure', 'cell', 'edge', 'serve', 'process', 'test', 'multi']


def crate_bands(path=os.path.join(HERE, 'ideal.py')):
    tree = ast.parse(open(path).read())
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(t, 'id', None) == 'MAP' for t in node.targets):
            return {k: v[0] for k, v in ast.literal_eval(node.value).items()}
    raise SystemExit('concepts: no MAP in ideal.py')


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
    s = spread(crates, crate_bands())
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
