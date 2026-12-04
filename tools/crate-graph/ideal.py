"""ideal.py OUT: map every crate to an IDEAL §13 module and list the edges that point the wrong way.

§13 orders eight modules, each depending only on those above it: log, store, keys, fold, writer, erasure, cell,
edge. Additional bands place `base` above log (primitives with no RTDB concept), `serve` below edge (the node's
client protocols and session layer), and `backend` between `serve` and `process` for the object-store leaves
that the process plugs in. `process` and `test` are at the bottom. Within a band, `sub` orders crates that may depend on one
another. An edge A -> B is a band inversion when B's band is below A's, and a sub inversion when the band is the
same and B's sub is greater. The MAP is the proposal Phase 3 starts from; change it here, not in the report.

`ideal.py --check` (run by check.py before every push) is the ratchet: it fails on a crate MAP lacks, on an inversion
`inversions.allow` lacks, and on an allowlisted edge that is no longer an inversion, so the list only shrinks.
"""
import collections, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import graphlib

BANDS = ['base', 'log', 'store', 'keys', 'fold', 'writer', 'erasure', 'cell', 'edge', 'serve', 'backend', 'process', 'test']
MAP = {
    # crate: (band, sub, what it is)
    'rtdb-types': ('base', 0, 'foundation identities, errors, time, values and allocation budgets'),
    'rtdb-text': ('base', 0, 'tokenizer shared by search index and residual check'),
    'rtdb-affinity': ('base', 0, 'rendezvous ranking primitive used by the peer cache and the cell'),
    'rtdb-columnar': ('base', 1, 'Arrow columns, memory budget'),
    'rtdb-temporal': ('base', 1, 'bitemporal history resolution'),
    'rtdb-lineage': ('base', 1, 'database id, root digests, name rule'),
    'rtdb-identity': ('base', 1, 'node certificates; the log authenticates with them, so they sit above log'),
    'rtdb-java-date': ('base', 0, 'Java and Clojure compatibility: legacy date formatting, text and collections'),
    'rtdb-tls': ('base', 1, 'key stores'),
    'rtdb-observe': ('base', 1, 'observation vocabulary: metric rows, execution timers, trace spans and the traits that receive them'),
    'rtdb-trace': ('base', 1, 'opt-in runtime trace recording'),
    'rtdb-metrics': ('base', 2, 'the metric registry and logging'),
    'rtdb-logkeeper': ('log', 0, 'adapter over Logkeeper: head register, segments, seal'),
    'rtdb-log': ('log', 1, "one database's log: entries, seat, head install, witnessed time"),
    'rtdb-kafka': ('log', 1, 'Kafka log backend and its client stack: properties, providers, TLS, OAuth, HTTP'),
    'rtdb-directory': ('store', 0, 'conditional-put registers; route/name/member/due content is cell'),
    'rtdb-store': ('store', 0, 'byte-level reads, writes and provider observations'),
    'rtdb-storage': ('keys', 1, 'object store composition, I/O admission, and storage capabilities'),
    'rtdb-page-patch': ('keys', 0, 'page-preserving redaction and rebuilt summaries'),
    'rtdb-keys': ('keys', 0, 'lineage keyrings and unit ciphers'),
    'rtdb-store-remote': ('keys', 2, 'shared remote object transport and conditional publication'),
    'rtdb-cache': ('keys', 2, 'buffer pool and ciphertext disk and peer read adapters'),
    'rtdb-unit-store': ('keys', 2, 'opens and publishes sealed units over the object store'),
    'rtdb-crypt': ('keys', 2, 'key generations, envelopes, custody, tokens'),
    'rtdb-fold': ('fold', 0, 'pure fold decisions'),
    'rtdb-trie': ('base', 2, 'trie config, memory trie, persisted trie'),
    'rtdb-format': ('base', 3, 'file formats: keys, pages, catalog, IPC, envelopes'),
    'rtdb-index-io': ('fold', 2, 'passive page and artefact file adapters'),
    'rtdb-index-contract': ('fold', 2, 'passive index component contracts'),
    'rtdb-index-footprint': ('fold', 2, 'erased version and page locators'),
    'rtdb-index-ledger': ('fold', 2, 'erase ledger storage adapter and masking marks'),
    'rtdb-index-mask': ('fold', 2, 'lineage erase and revocation masks'),
    'rtdb-index-inventory': ('fold', 2, 'resident trie inventory and derived file membership'),
    'rtdb-index-pages': ('fold', 2, 'catalog images, paged table lives and admission'),
    'rtdb-index-catalog': ('fold', 2, 'table definitions, identities and statistics'),
    'rtdb-index-store': ('fold', 2, 'ordered Store reads, bounds and derived writes'),
    'rtdb-index-writer': ('fold', 2, 'folded Store writer claims and fences'),
    'rtdb-index-meta': ('fold', 2, 'fold metadata and its sub-folds'),
    'rtdb-index-artefact': ('fold', 2, 'artefact job and staged-file contracts'),
    'rtdb-index-live': ('fold', 2, 'immutable live row batches, addresses and lineage'),
    'rtdb-index-reader': ('fold', 4, 'Persisted scan sources, file reads, prefetch and retained batch times.'),
    'rtdb-index-snapshot': ('fold', 2, 'snapshot read custody and memo lifetimes'),
    'rtdb-index': ('fold', 2, 'catalog, fold meta, live index, snapshots'),
    'rtdb-plan': ('fold', 2, 'logical plan and catalog vocabulary'),
    'rtdb-xtql': ('fold', 3, 'XTQL front end'),
    'rtdb-expr': ('fold', 4, 'scalar expression kernels'),
    'rtdb-sql': ('fold', 4, 'SQL front end'),
    'rtdb-query-sort': ('fold', 4, 'Funded batch sorting, prefix selection and spill run merging.'),
    'rtdb-query-system': ('fold', 4, 'System-table definitions, catalog bindings and allocation bounds.'),
    'rtdb-query-scan': ('fold', 4, 'IID page planning and merge ordering for scans.'),
    'rtdb-query-accelerate': ('fold', 4, 'Candidate IID selections and passive search and ordered scan ports.'),
    'rtdb-query-set-keys': ('fold', 4, 'Scalar key comparison, equality hashes and insertion-ordered hash lookup.'),
    'rtdb-query-operators': ('fold', 4, 'Relational decorrelation, child rewrites and optimizer column identifiers.'),
    'rtdb-query-prepare': ('fold', 4, 'Funded compiled plan schemas, templates and admission caches.'),
    'rtdb-query-cursor': ('fold', 2, 'Funded rows and pages with passive cursor contracts and scan counters.'),
    'rtdb-query-explain': ('fold', 4, 'Funded logical plan descriptions and operator names.'),
    'rtdb-query-fragment': ('fold', 4, 'Delegated scan requests and funded Arrow IPC framing.'),
    'rtdb-query-functions': ('fold', 4, 'Typed SQL predicate comparison kernels.'),
    'rtdb-query-columnar': ('fold', 3, 'Arrow predicate masks, layout checks and funded float-vector packing and relayout.'),
    'rtdb-query-aggregate': ('fold', 4, 'Aggregate result typing, scalar reducers and percentile ranks.'),
    'rtdb-query': ('fold', 5, 'read: scans, operators, cursors'),
    'rtdb-ordered-index': ('fold', 6, 'ordered secondary-index replay, seek and inventory'),
    'rtdb-search': ('fold', 6, 'full-text search artefacts'),
    'rtdb-vector': ('fold', 6, 'vector search artefacts'),
    'rtdb-spatial': ('fold', 6, 'spatial artefacts'),
    'rtdb-maintenance': ('writer', 0, 'compaction, artefact lane, GC jobs'),
    'rtdb-tx': ('writer', 1, 'transaction admission and the resolution port'),
    'rtdb-resolve': ('writer', 2, 'SQL submission pre-check and transaction resolution'),
    'rtdb-writer': ('writer', 3, 'one database writer: admission, append, flush and replay'),
    'rtdb-erasure': ('erasure', 1, 'collection, disposal, erase planning, patching and audit'),
    'rtdb-reclaim': ('erasure', 0, 'reachability, authenticated ledger, disposal, erase decisions'),
    'rtdb-cell': ('cell', 0, 'names, routes, members, timers, lifecycle decisions and acts, peer protocol'),
    'rtdb-edge': ('edge', 0, 'SNI splice, client front, peer relay'),
    'rtdb-pg-codec': ('serve', 0, 'Postgres value codec'),
    'rtdb-adapter-server': ('serve', 2, 'adapter v1 Flight server and database routes'),
    'rtdb-adapter': ('serve', 0, 'adapter protocol over Flight'),
    'rtdb-auth': ('serve', 0, 'authentication and grants'),
    'rtdb-pg-source': ('serve', 0, 'Postgres CDC ingestion'),
    'rtdb-kafka-connect': ('serve', 0, 'Kafka Connect ingestion'),
    'rtdb-session': ('serve', 0, 'SQL session state and service ports'),
    'rtdb-node': ('serve', 1, 'database serving, sessions, read selection'),
    'rtdb-pgwire': ('serve', 2, 'pgwire server'),
    'rtdb-native-api': ('serve', 2, 'native database and administration protocol'),
    'rtdb-store-api': ('serve', 2, 'ordered Store protocol'),
    'rtdb-flight-wire': ('serve', 1, 'Flight Arrow IPC and transport status encoding'),
    'rtdb-flight-sql': ('serve', 2, 'Flight SQL server'),
    'rtdb-azure': ('backend', 0, 'Azure object store'),
    'rtdb-store-fs': ('backend', 0, 'filesystem object store'),
    'rtdb-gcs': ('backend', 0, 'GCS object store'),
    'rtdb-s3': ('backend', 0, 'S3 object store'),
    'rtdb-host': ('process', 0, 'shared node assembly, configuration and listener lifecycle'),
    'rtdb-multi': ('process', 1, 'Multi command-line process launcher'),
    'rtdb-ffi': ('process', 1, 'C ABI'),
    'rtdb-filesystem-observer': ('process', 1, 'filesystem source binary'),
    'rtdb-identity-issuer': ('process', 1, 'certificate issuance lambda'),
    'rtdb-conformance': ('test', 0, 'conformance harness'),
    'rtdb-testkit': ('test', 0, 'shared test fixtures'),
    'rtdb-e2e': ('test', 0, 'end-to-end harness'),
    'rtdb-simulation': ('test', 0, 'deterministic simulation inputs'),
}

ALLOW = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'inversions.allow')


def inversions(meta):
    """Every declared normal edge between workspace crates that points up the bands, as {(src, dst): kind}."""
    names = {p['name'] for p in meta['packages'] if p['id'] in set(meta['workspace_members'])}
    unmapped = sorted(names - set(MAP))
    found = {}
    rank = {n: (BANDS.index(b), s) for n, (b, s, _) in MAP.items()}
    for p in meta['packages']:
        src = p['name']
        if src not in names or src not in rank or MAP[src][0] == 'test':
            continue
        for d in p['dependencies']:
            dst = d['name']
            if d['kind'] not in (None, 'build') or dst not in names or dst not in rank:
                continue
            a, b = rank[src], rank[dst]
            if b[0] > a[0]:
                found[(src, dst)] = 'band'
            elif b[0] == a[0] and b[1] > a[1]:
                found[(src, dst)] = 'sub'
    return unmapped, found


def read_allow(path):
    allowed = set()
    for line in open(path):
        line = line.split('#', 1)[0].split()
        if line:
            allowed.add((line[0], line[1]))
    return allowed


def check(meta, allowed):
    """Problems: unmapped crates, inversions the allowlist lacks, and allowlist lines that are no longer inversions."""
    unmapped, found = inversions(meta)
    problems = [f"unmapped crate {n}: give it a band in tools/crate-graph/ideal.py" for n in unmapped]
    problems += [f"new {found[e]} inversion {e[0]} -> {e[1]} ({MAP[e[0]][0]} -> {MAP[e[1]][0]})" for e in sorted(set(found) - allowed)]
    problems += [f"{e[0]} -> {e[1]} is no longer an inversion: delete it from tools/crate-graph/inversions.allow" for e in sorted(allowed - set(found))]
    return problems


def check_main(meta):
    """The pre-push ratchet over a parsed `cargo metadata`; prints its findings and returns 1 when any."""
    problems = check(meta, read_allow(ALLOW))
    for p in problems:
        print('crate-graph:', p)
    return 1 if problems else 0


def self_test():
    def package(name, deps):
        return dict(id=name, name=name, dependencies=[dict(name=d, kind=k) for d, k in deps])
    meta = dict(workspace_members=['rtdb-types', 'rtdb-fold', 'rtdb-tx', 'rtdb-new'], packages=[
        package('rtdb-types', [('rtdb-fold', None)]),
        package('rtdb-fold', [('rtdb-types', None), ('rtdb-tx', 'dev')]),
        package('rtdb-tx', [('rtdb-fold', None)]),
        package('rtdb-new', [])])
    problems = check(meta, {('rtdb-types', 'rtdb-fold'), ('rtdb-tx', 'rtdb-fold')})
    assert problems == ['unmapped crate rtdb-new: give it a band in tools/crate-graph/ideal.py',
                        'rtdb-tx -> rtdb-fold is no longer an inversion: delete it from tools/crate-graph/inversions.allow'], problems
    meta['packages'][-1]['name'] = meta['workspace_members'][-1] = 'rtdb-text'
    meta['packages'][-1]['id'] = 'rtdb-text'
    meta['packages'][2]['dependencies'].append(dict(name='rtdb-text', kind=None))
    meta['packages'][1]['dependencies'].append(dict(name='rtdb-tx', kind=None))
    assert check(meta, {('rtdb-types', 'rtdb-fold')}) == ['new band inversion rtdb-fold -> rtdb-tx (fold -> writer)'], check(meta, {('rtdb-types', 'rtdb-fold')})
    print('ideal.py self-test: ok')


def report(out):
    C, E = graphlib.load(out)
    missing = sorted(set(C) - set(MAP))
    if missing: print("UNMAPPED crates:", missing)
    rank = {n: (BANDS.index(b), s) for n, (b, s, _) in MAP.items()}
    prod = {n: c['loc_regions'].get('prod', 0) + c['loc_regions'].get('feature', 0) for n, c in C.items()}

    print("MAPPING (band.sub, production lines):")
    for b in BANDS:
        ns = sorted((n for n in MAP if MAP[n][0] == b and n in C), key=lambda n: (MAP[n][1], n))
        print(f"  {b:8} {sum(prod[n] for n in ns):7}  " + ', '.join(f"{n.replace('rtdb-', '')}.{MAP[n][1]}" for n in ns))

    rows = []
    for k, e in E.items():
        if e['kind'] != 'normal' or e['src'] not in rank or e['dst'] not in rank: continue
        a, b = rank[e['src']], rank[e['dst']]
        if b[0] > a[0]: kind = 'band'
        elif b[0] == a[0] and b[1] > a[1]: kind = 'sub'
        else: continue
        if MAP[e['src']][0] == 'test': continue
        rows.append(dict(src=e['src'], dst=e['dst'], kind=kind, src_band=MAP[e['src']][0], dst_band=MAP[e['dst']][0],
                         gap=b[0] - a[0], prod=e['prod'], feature=e['feature'], test=e['test'], optional=e['optional'],
                         items=[i for i, _ in e['items']][:8]))
    json.dump(dict(map={n: list(v) for n, v in MAP.items()}, inversions=rows), open(os.path.join(out, 'ideal.json'), 'w'), indent=1)
    band = [r for r in rows if r['kind'] == 'band']
    print(f"\nBAND INVERSIONS: {len(band)} normal edges point to a band below their own "
          f"({sum(1 for r in band if r['prod'])} with production references, {sum(1 for r in band if not r['prod'] and r['feature'])} feature-only, "
          f"{sum(1 for r in band if not r['prod'] and not r['feature'])} with none)")
    for r in sorted(band, key=lambda r: (-r['gap'], r['src'], r['dst'])):
        print(f"  {r['src']:22} [{r['src_band']:7}] -> {r['dst']:18} [{r['dst_band']:7}] gap={r['gap']} prod={r['prod']:3} feat={r['feature']:3} test={r['test']:3}  {r['items'][:6]}")
    print("\nSUB INVERSIONS (same band, wrong order):")
    for r in sorted((r for r in rows if r['kind'] == 'sub'), key=lambda r: (r['src'], r['dst'])):
        print(f"  {r['src']:22} -> {r['dst']:18} [{r['src_band']}] prod={r['prod']:3} feat={r['feature']:3}  {r['items'][:6]}")
    pairs = collections.Counter((r['src_band'], r['dst_band']) for r in band)
    print("\nBAND PAIRS:", ', '.join(f"{a}->{b}: {k}" for (a, b), k in pairs.most_common()))


if __name__ == '__main__':
    if sys.argv[1:2] == ['--check']:
        import subprocess
        repo = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        meta = json.loads(subprocess.run(['cargo', 'metadata', '--no-deps', '--offline', '--format-version', '1'],
                                         cwd=os.path.join(repo, 'rust'), check=True, capture_output=True, text=True).stdout)
        sys.exit(check_main(meta))
    elif sys.argv[1:2] == ['--self-test']:
        self_test()
    else:
        report(sys.argv[1])
