"""ideal.py OUT: map every crate to an IDEAL §13 module and list the edges that point the wrong way.

§13 orders eight modules, each depending only on those above it: log, store, keys, fold, writer, erasure, cell,
edge. Three bands that §13 does not name are added so that every crate has a place: `base` above log (primitives
with no RTDB concept), `serve` below edge (the node's client protocols and session layer, which assemble the
modules), and `process` and `test` at the bottom. Within a band, `sub` orders crates that may depend on one
another. An edge A -> B is a band inversion when B's band is below A's, and a sub inversion when the band is the
same and B's sub is greater. The MAP is the proposal Phase 3 starts from; change it here, not in the report.
"""
import collections, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import graphlib

BANDS = ['base', 'log', 'store', 'keys', 'fold', 'writer', 'erasure', 'cell', 'edge', 'serve', 'process', 'test']
MAP = {
    # crate: (band, sub, what it is)
    'rtdb-types': ('base', 0, 'shared scalar and value vocabulary (and much that is not; see the report)'),
    'rtdb-text': ('base', 0, 'tokenizer shared by search index and residual check'),
    'rtdb-affinity': ('base', 0, 'rendezvous ranking primitive used by the peer cache and the cell'),
    'rtdb-columnar': ('base', 1, 'Arrow columns, memory budget'),
    'rtdb-temporal': ('base', 1, 'bitemporal history resolution'),
    'rtdb-lineage': ('base', 1, 'database id, root digests, name rule'),
    'rtdb-identity': ('base', 1, 'node certificates; the log authenticates with them, so they sit above log'),
    'rtdb-java-date': ('base', 1, 'legacy Java date formatting'),
    'rtdb-tls': ('base', 1, 'key stores'),
    'rtdb-metrics': ('base', 2, 'metrics and logging'),
    'rtdb-logkeeper': ('log', 0, 'adapter over Logkeeper: head register, segments, seal'),
    'rtdb-kafka': ('log', 1, 'classic Kafka log backend, plus Kafka Connect ingestion (two crates in one)'),
    'rtdb-directory': ('store', 0, 'conditional-put registers; route/name/member/due content is cell'),
    'rtdb-storage': ('store', 1, 'object store, caches, sealing, reclaim ledger, log pages'),
    'rtdb-store': ('store', 2, 'immutable database objects, writer GC, token keys'),
    'rtdb-s3': ('store', 2, 'S3 backend'),
    'rtdb-gcs': ('store', 2, 'GCS backend'),
    'rtdb-azure': ('store', 2, 'Azure backend'),
    'rtdb-crypt': ('keys', 0, 'key generations, envelopes, custody, tokens'),
    'rtdb-fold': ('fold', 0, 'pure fold decisions'),
    'rtdb-trie': ('fold', 0, 'trie config, memory trie, persisted trie'),
    'rtdb-format': ('fold', 1, 'file formats: keys, pages, catalog, IPC, envelopes'),
    'rtdb-index': ('fold', 2, 'catalog, fold meta, live index, snapshots'),
    'rtdb-plan': ('fold', 2, 'logical plan and catalog vocabulary'),
    'rtdb-xtql': ('fold', 3, 'XTQL front end'),
    'rtdb-expr': ('fold', 4, 'scalar expression kernels'),
    'rtdb-sql': ('fold', 4, 'SQL front end'),
    'rtdb-query': ('fold', 5, 'read: scans, operators, cursors'),
    'rtdb-search': ('fold', 6, 'full-text search artefacts'),
    'rtdb-vector': ('fold', 6, 'vector search artefacts'),
    'rtdb-spatial': ('fold', 6, 'spatial artefacts'),
    'rtdb-maintenance': ('writer', 0, 'compaction, artefact lane, GC jobs'),
    'rtdb-tx': ('writer', 1, 'admit and resolve transactions'),
    'rtdb-replication': ('writer', 2, 'sequence, append, flush, replay'),
    'rtdb-db': ('writer', 3, 'one database: head, domain, multi pipeline, fork, restore, erase'),
    'rtdb-reclaim': ('erasure', 0, 'reachability, ledger, disposal, erase decisions'),
    'rtdb-multi': ('cell', 0, 'cell lifecycle, agent, control; also edge (front, ingress, relay) and process'),
    'rtdb-pg-codec': ('serve', 0, 'Postgres value codec'),
    'rtdb-adapter': ('serve', 0, 'adapter protocol over Flight'),
    'rtdb-auth': ('serve', 0, 'authentication and grants'),
    'rtdb-pg-source': ('serve', 0, 'Postgres CDC ingestion'),
    'rtdb-node': ('serve', 1, 'database serving, sessions, read selection'),
    'rtdb-pgwire': ('serve', 2, 'pgwire server'),
    'rtdb-flight-sql': ('serve', 2, 'Flight SQL server'),
    'rtdb-server': ('process', 0, 'node process: config, CLI, standalone'),
    'rtdb-config': ('process', 1, 'config inventory tool'),
    'rtdb-ffi': ('process', 1, 'C ABI'),
    'rtdb-filesystem-observer': ('process', 1, 'filesystem source binary'),
    'rtdb-identity-issuer': ('process', 1, 'certificate issuance lambda'),
    'rtdb-conformance': ('test', 0, 'conformance harness'),
    'rtdb-e2e': ('test', 0, 'end-to-end harness'),
    'rtdb-simulation': ('test', 0, 'deterministic simulation inputs'),
}

out = sys.argv[1]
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
