"""Check and report the RTDB workspace boundaries in dev/architecture/README.md."""

from collections import Counter
import json
from pathlib import Path
import re
import subprocess
import sys
import tomllib

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cg
import meta_from_manifests
import production_features

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
ALLOW = HERE / 'inversions.allow'
CONSUMERS = HERE / 'external-consumers'
TARGET = REPO / 'dev/architecture/README.md'

BANDS = {
    'Foundation': 'arrow-ipc bounds budget buggify clock codec-derive columnar crypto domain effects format format-keys frame-evidence geometry guidance history index index-section index-witness ipc observe read-token recovery-proof register-schema run-plan scalar schema schema-vocab seal series sql-syntax storage-encoding text text-epochs typed-plan unit-contract value wire-build',
    'Data models and wire contracts': 'changes client-api read submit tx-contract wire',
    'Transport and security': 'auth identity identity-records net outbound trust',
    'Storage and log': 'blob cow-tree dr-recovery keys lineage local-log log read-tiers reclaim reclaim-ledger scratch served store token-issuer unit-store',
    'Index': 'catalog erase-ledger fold-contract fold-core fold-persisted typed-index',
    'Query engine': 'eval lang plan query query-scan sql sql-indexes xtql',
    'Write path': 'erasure file-rewrite gc maintenance tx tx-derive writer writer-index writer-retention dr-export',
    'Database serving': 'database adapter-feeds embedded',
    'Write resolution': 'resolve',
    'Control plane': 'cell-records cell-registers cell-membership cell cell-ingress cell-custody pool-feed',
    'Data plane': 'session',
    'Protocols': 'adapter-api adapter-server adapter-services client flight-sql grpc grpc-transport native-api operator-client pgwire',
    'Provider leaves': 'identity-aws keys-fs s3 store-fs telemetry',
    'Assembly': 'deploy deploy-config engine engine-memory ffi-core host host-config iam',
    'Artifacts': 'acceptance cli conformance ffi ffi-ephemeral ffi-sql identity-issuer sim testkit',
}
MAP = {f'rtdb-{crate}': band for band, crates in BANDS.items() for crate in crates.split()}
BAND_RANK = {band: number for number, band in enumerate(BANDS)}
# Neither of these two bands is above the other. They share a rank, and `USES` names every edge between them.
BAND_RANK['Storage and log'] = BAND_RANK['Transport and security']

# The passive bands: values, and the contracts and codecs over them. Every band above may take both.
PASSIVE = {'Foundation', 'Data models and wire contracts'}
BACKENDS = set(BANDS['Provider leaves'].split())
# The bands that assemble and ship a process. Everything below them is a library that takes its effects as values and ports.
ROOTS = {'Assembly', 'Artifacts'}
TEST_SUPPORT = {'guidance'}
TEST_ROOTS = {'acceptance', 'sim'}
PLUGINS = {'sql-indexes'}
QUERY_CORE = set(BANDS['Query engine'].split()) - {'sql', 'xtql'} - PLUGINS
PROTOCOL_CONTRACTS = {'adapter-api'}
PROTOCOL_CLIENTS = {'client', 'operator-client'}

EMBEDDED_USES = {
    'bijection-effects',
    'rtdb-client-api', 'rtdb-domain', 'rtdb-frame-evidence', 'rtdb-history', 'rtdb-scalar', 'rtdb-local-log', 'rtdb-log', 'rtdb-storage-encoding',
    'rtdb-query', 'rtdb-read', 'rtdb-schema', 'rtdb-changes', 'rtdb-submit', 'rtdb-value',
    'rtdb-arrow-ipc', 'rtdb-format',
    'rtdb-adapter-feeds', 'rtdb-blob', 'rtdb-budget', 'rtdb-catalog', 'rtdb-crypto', 'rtdb-effects',
    'rtdb-fold-core', 'rtdb-fold-persisted', 'rtdb-index', 'rtdb-index-witness', 'rtdb-keys', 'rtdb-reclaim-ledger',
    'rtdb-tx', 'rtdb-tx-contract', 'rtdb-unit-contract', 'rtdb-unit-store',
}
# The store of an embedded database: Logkeeper's local log, and the values and ports that it keeps.
LOCAL_LOG_USES = {
    'rtdb-effects', 'rtdb-log', 'rtdb-value', 'bijection-effects',
}
# What the C library takes above Foundation: the embedded composition with its wire contract and policies, and the engine,
# its database in memory, the session and the owner principal of its ephemeral database.
FFI_USES = {'adapter-api', 'blob', 'client-api', 'embedded', 'engine', 'engine-memory', 'session', 'trust'}
# A git source identifies a repository, not a package boundary.
SHARED_FOUNDATION = {
    'bijection-effects', 'bijection-geometry', 'bijection-outbound', 'bijection-object-store', 'bijection-sim-wire', 'dst-engine', 'fault-sites',
}
LOWER_LAYERS = {
    'Foundation': {'Foundation'},
    'Data models and wire contracts': {'Foundation'},
    'Transport and security': PASSIVE,
    'Storage and log': PASSIVE,
    'Index': PASSIVE | {'Storage and log'},
    'Write path': PASSIVE | {'Storage and log', 'Index'},
    'Query engine': PASSIVE | {'Index'},
    'Database serving': PASSIVE | {'Transport and security', 'Storage and log', 'Index', 'Write path'},
    'Write resolution': PASSIVE | {'Index'},
    'Control plane': PASSIVE | {'Transport and security', 'Storage and log', 'Index', 'Write path'},
    'Data plane': PASSIVE,
    'Protocols': PASSIVE,
    'Provider leaves': {'Foundation'},
    'Assembly': set(BANDS) - {'Assembly', 'Artifacts'},
    'Artifacts': set(BANDS) - {'Artifacts'},
}

# Named production dependencies narrower than an entire layer.
USES = {
    'pool-feed': '',
    'dr-export': '',
    'writer-retention': '',
    'writer-index': 'tx-derive',
    'cell-custody': 'pool-feed cell-membership cell-registers',
    'changes': 'read',  # Change pages and interest selections filter typed predicates and rows.
    'client-api': 'changes domain frame-evidence history index read schema series storage-encoding submit value',  # Database requests, answers and evidence.
    'cell-ingress': 'cell-records',
    'submit': 'read',  # Submissions carry typed guards and query witnesses.
    'tx-contract': 'read submit',  # A submission carries the typed request that it states.
    'catalog': 'fold-core',
    'erase-ledger': 'fold-core',
    'fold-contract': 'domain history storage-encoding value',
    'fold-persisted': 'catalog fold-contract fold-core erase-ledger typed-index',
    'identity': 'identity-records net',
    'identity-records': 'store',
    'trust': 'identity',  # A relay carries the peer proof.
    'identity-aws': 'blob identity identity-records net outbound',
    'outbound': 'net',
    'telemetry': 'net outbound',
    'store': 'blob',
    'keys': 'blob reclaim',
    'dr-recovery': 'keys log',  # A pool witness proves its tenure by the log.
    'reclaim': 'blob',  # Decisions alone, below key custody, the fork family and the ledger that act on them.
    'read-tiers': 'blob identity identity-records net',  # The peer cache serves over the member channels of the cell.
    'unit-contract': 'format-keys scalar storage-encoding value',
    'unit-store': 'blob dr-recovery keys lineage read-tiers reclaim scratch store',
    'token-issuer': 'keys',
    'lineage': '',
    'served': 'log',
    'reclaim-ledger': 'blob keys log reclaim store unit-store',
    's3': 'blob',
    'keys-fs': 'blob keys',
    'store-fs': 'blob',
    'erasure': 'file-rewrite gc',  # It carries out what collection decides.
    'maintenance': 'file-rewrite tx-derive',  # It derives the sections of the typed tables with the derivation of the write path.
    'writer': 'query writer-retention writer-index maintenance tx',  # Its read index scope and the adoption of bindings are judged there.
    'sql': 'lang plan',  # It plans a query of another language through the port of `plan`.
    'xtql': 'lang plan',
    'plan': 'lang',
    'eval': 'lang plan',
    'query-scan': 'unit-store plan',
    'tx': 'query tx-derive',  # The ordered predecessor supplies the write judge in query.
    'adapter-feeds': 'query',  # It supplies captured sections and change windows over persisted pages.
    'database': 'query adapter-feeds',
    'resolve': 'eval plan query sql tx unit-store',  # It implements the resolution port of the transaction layer over the query engine.
    'cell-registers': 'cell-records pool-feed',
    'cell-membership': 'cell-records cell-registers',
    'cell': 'pool-feed adapter-feeds cell-records cell-registers cell-membership database',
    'auth': 'outbound trust',
    'session': 'adapter-feeds database trust',
    'adapter-server': 'grpc-transport wire',
    'operator-client': 'cell-records cell-registers grpc-transport identity net',
    'adapter-services': 'operator-client query pool-feed cell-ingress adapter-feeds adapter-server cell-records cell-registers grpc identity identity-records log net trust',  # Peer relays carry NetStream; the cell ingress admits client certificates.
    'client': 'adapter-api client-api identity net outbound trust',  # Identity certifies the writers of a cell. Trust names the header that carries a capability chain. The channels of gRPC run over the network port.
    'flight-sql': 'grpc lang',
    'pgwire': 'net scratch',  # NetStream carries PostgreSQL and performs SSLRequest TLS upgrades. COPY input spools sealed.
    'grpc': 'grpc-transport net',  # Stream transport.
    'native-api': 'adapter-feeds grpc trust',
    'deploy': 'deploy-config host-config iam',  # A test holds the registers that a provider writes against the policy.
    'engine-memory': 'engine',
    'host': 'engine host-config',
    'ffi-core': 'engine engine-memory',
}
USES = {crate: set(deps.split()) for crate, deps in USES.items()}
UNIT_CONTRACT_INPUTS = {f'rtdb-{name}' for name in USES['unit-contract']} | {
    'base64', 'serde', 'serde_json', 'thiserror', 'uuid',
}
# A crate that only these crates may depend on, under every dependency kind. It holds functions that make a value which its
# consumer trusts, so an edge from any other crate would let that crate make one too.
EXCLUSIVE = {
    'client-api': {'client', 'embedded', 'ffi-core', 'sim'},
}
MODULE_REASON = 'The log adapter must not expose a physical module or let callers name it.'
# What the `rtdb` binary takes: the process that a document names, the acts of an operator and the policies, each behind the crate
# that owns it. Deployment handles Control's wire contract and produces the operator report.
CLI_USES = {'deploy', 'deploy-config', 'effects', 'host', 'iam', 'storage-encoding', 'value'}
# Everything that the simulation facade links. Another repository tests against it, so it exposes the client interface over the
# embedded database and nothing of a server. The cluster simulation beside it is a test, which takes any crate.
SIM_USES = {'client-api', 'domain', 'effects', 'embedded', 'read', 'schema', 'storage-encoding', 'submit', 'value'}
# Consumers name database requests, answers and storage evidence through the public client facade.
INTERNAL = {
    'rtdb-bounds', 'rtdb-budget', 'rtdb-changes', 'rtdb-conformance', 'rtdb-frame-evidence', 'rtdb-history',
    'rtdb-read', 'rtdb-series', 'rtdb-storage-encoding', 'rtdb-submit', 'rtdb-typed-index', 'rtdb-typed-plan',
}
PROTOCOL_SERVERS = set(BANDS['Protocols'].split()) - PROTOCOL_CONTRACTS - PROTOCOL_CLIENTS

# A storage feature may use these crates only in tests. Check its entire normal closure.
PRODUCTION_ONLY_BANS = {
    ('rtdb-writer-index', 'rtdb-tx'): 'Index staging takes validated submit frames and prepares publications through tx-derive. Only tests use the transaction head fixture.',
}
# These pairs also forbid indirect production links, independently of other bans on the same source.
TRANSITIVE_WORKSPACE_BANS = {
    **PRODUCTION_ONLY_BANS,
    ('rtdb-writer-index', 'rtdb-writer'): 'The staging directory acts on supplied pages and owns no writer seat.',
}
# Other edges forbidden under every dependency kind (normal, build and dev), to workspace and external crates alike.
# The layer rules alone would admit some of them (a dev edge, a named port, an external crate), so each is a rule of its
# own, listed under "Forbidden edges" in the target, and no allowlist entry exempts one.
FORBIDDEN = {
    ('rtdb-engine', 'rtdb-fold-persisted'): 'Maintenance constructs the typed projections that a process installs.',
    ('rtdb-engine-memory', 'rtdb-fold-persisted'): 'The writer opener stores the birth and the memory engine implements the due port.',
    ('rtdb-adapter-services', 'rtdb-fold-persisted'): 'Adapter services consume change evidence and fold refusals without opening a head.',
    **{(src, 'rtdb-fold-contract'): 'Fold evidence stays behind the database and storage ports of this layer.'
       for src in ('rtdb-cell-custody', 'rtdb-cell-records', 'rtdb-flight-sql', 'rtdb-gc',
                   'rtdb-native-api', 'rtdb-pgwire', 'rtdb-session')},
    ('rtdb-fold-core', 'rtdb-fold-contract'): 'Core decisions must remain independent of history and persisted head evidence.',
    **{('rtdb-fold-contract', dst): 'Fold evidence and obligations require no storage, execution or columnar codecs.'
       for dst in (
           'rtdb-arrow-ipc', 'rtdb-blob', 'rtdb-catalog', 'rtdb-columnar', 'rtdb-cow-tree', 'rtdb-erase-ledger',
           'rtdb-fold-persisted', 'rtdb-format', 'rtdb-index', 'rtdb-ipc', 'rtdb-keys', 'rtdb-log', 'rtdb-read',
           'rtdb-reclaim', 'rtdb-reclaim-ledger', 'rtdb-scratch', 'rtdb-store', 'rtdb-tx-contract', 'rtdb-typed-index', 'rtdb-unit-store',
           'arrow', 'arrow-arith', 'arrow-array', 'arrow-bit-utils', 'arrow-buffer', 'arrow-cast', 'arrow-cmp',
           'arrow-data', 'arrow-flight', 'arrow-ipc', 'arrow-ord', 'arrow-row', 'arrow-schema', 'arrow-select',
           'arrow-string', 'parquet',
       )},
    ('rtdb-adapter-feeds', 'rtdb-plan'): 'Feed readers disclose typed plan receipts without linking the relational planner.',
    ('rtdb-adapter-feeds', 'rtdb-erase-ledger'): 'Feeds use the domain refusal when the captured masks lack rows.',
    ('rtdb-host-config', 'rtdb-erase-ledger'): 'Configuration checks retirement policy in the domain without opening a ledger.',
    ('rtdb-iam', 'rtdb-keys'): 'Policy and custody share the domain key directories, purposes and wrapping contexts.',
    ('rtdb-typed-index', 'rtdb-read'): 'Query evaluates covered predicates over the postings that typed indexes produce.',
    **TRANSITIVE_WORKSPACE_BANS,
    ('rtdb-maintenance', 'rtdb-tx'): 'Maintenance derives typed sections through tx-derive without linking transaction admission or the query engine.',
    ('rtdb-deploy', 'rtdb-host'): 'Deployment builds process specifications and providers without linking host execution.',
    ('rtdb-deploy', 'rtdb-adapter-services'): 'Deployment dials Control through the operator client without linking server dispatch.',
    ('rtdb-dr-export', 'rtdb-unit-store'): 'Recovery export names sealed units without opening the unit store.',
    **{(src, 'rtdb-blob'): 'Storage names and refusals come from the unit contract without the provider port.'
       for src in ('rtdb-catalog', 'rtdb-dr-export', 'rtdb-file-rewrite', 'rtdb-query-scan', 'rtdb-token-issuer', 'rtdb-writer-index')},
    **{(src, 'rtdb-unit-contract'): 'Storage names and refusals stay behind the database and storage ports.'
       for src in ('rtdb-cell-custody', 'rtdb-cell-records', 'rtdb-fold-contract', 'rtdb-native-api', 'rtdb-pgwire')},
    **{('rtdb-unit-contract', dst): 'Unit names and collection decisions require no runtime, storage implementation or columnar codec.'
       for dst in (
           'rtdb-arrow-ipc', 'rtdb-blob', 'rtdb-budget', 'rtdb-columnar', 'rtdb-effects', 'rtdb-fold-persisted',
           'rtdb-format', 'rtdb-index', 'rtdb-index-section', 'rtdb-ipc', 'rtdb-keys', 'rtdb-log', 'rtdb-observe',
           'rtdb-read-tiers', 'rtdb-reclaim', 'rtdb-scratch', 'rtdb-store', 'rtdb-unit-store',
           'arrow', 'arrow-array', 'arrow-buffer', 'arrow-ipc', 'arrow-schema', 'memmap2', 'parquet', 'rustix', 'tokio', 'tokio-util',
       )},
    ('rtdb-unit-store', 'rtdb-index'): 'The decoded cache stores section runs and outlines without linking projection or routing.',
    ('rtdb-trust', 'rtdb-effects'): 'Certificate expiry uses the shared clock bound.',
    ('rtdb-served', 'rtdb-effects'): 'The clock library owns suspend-aware lease timing.',
    ('rtdb-s3', 'rtdb-identity-records'): 'The issuer binds its register port to the bounded S3 reader.',
    ('rtdb-lineage', 'rtdb-value'): 'The lineage contract needs only the scalar timestamp.',
    ('rtdb-adapter-server', 'rtdb-grpc'): 'Adapter dispatch consumes routed services and body budgets without listener admission.',
    ('rtdb-cell-ingress', 'rtdb-identity'): 'The cell dialer authenticates a pool member and supplies its relay proof with its stream.',
    ('rtdb-plan', 'rtdb-read'): 'Only the query engine lowers typed read requests to section page operators.',
    ('rtdb-client-api', 'rtdb-budget'): 'The database owns planning, execution and operator memory.',
    ('rtdb-client-api', 'rtdb-plan'): 'The database owns planning, execution and operator memory.',
    ('rtdb-client-api', 'rtdb-query'): 'The database owns planning, execution and operator memory.',
    ('rtdb-plan', 'rtdb-submit'): 'The query planner owns relational plans, not write submissions.',
    ('rtdb-gc', 'rtdb-fold-persisted'): 'Collection coverage receives the newest readable root from erasure without linking the persisted fold.',
    ('rtdb-cell-custody', 'rtdb-erasure'): 'The host reads successors for a pool without linking the erasure executor into custody.',
    ('rtdb-dr-export', 'rtdb-tx'): 'Exports read durable history through fold-persisted replay ports without linking the transaction or query engine.',
    ('rtdb-writer-retention', 'rtdb-tx'): 'Parked floor projection opens cold roots through fold-persisted without linking the transaction or query engine.',
    ('rtdb-resolve', 'rtdb-database'): 'Resolution implements a port of the transaction layer and cannot reach the database that calls it.',
    ('rtdb-iam', 'rtdb-dr-recovery'): 'Account policy names a witness key through the domain without linking the recovery path.',
    ('rtdb-cell-records', 'rtdb-store'): 'Sealed history reads the register schema without linking the object store client.',
    ('rtdb-cell-custody', 'rtdb-store'): 'Custody takes register types from the register schema, not from the object store client.',
    ('rtdb-format', 'rtdb-history'): 'A file format uses the shared encoding of ordered trees without linking history.',
    ('rtdb-cell-records', 'rtdb-history'): 'Sealed history uses the shared restore interval without linking the history of a database.',
    ('rtdb-fold-core', 'rtdb-history'): 'The fold uses the shared closure and erase values without linking history.',
    ('rtdb-read-token', 'rtdb-index'): 'A read token uses the shared token encoding without linking the index.',
    ('rtdb-plan', 'rtdb-schema'): 'The planner takes table names from the domain, not from the schema.',
    ('rtdb-erasure', 'rtdb-schema'): 'The erasure executor takes table names from the domain, not from the schema.',
    ('rtdb-guidance', 'rtdb-effects'): 'Test guidance owns its replay and does not reach the effects that it steers.',
    ('rtdb-token-issuer', 'rtdb-unit-store'): 'A token issuer seals tokens under the keys that it is given; the writer stores them.',
    ('rtdb-token-issuer', 'rtdb-store'): 'A token issuer seals tokens under the keys that it is given; the writer stores them.',
    ('rtdb-effects', 'rtdb-domain'): 'The effect ports share clock bounds without linking the domain rules that judge them.',
    ('rtdb-cell-custody', 'rtdb-fold-persisted'): 'The host builds what reads persisted history; custody keeps the logs and keys of a pool.',
    ('rtdb-cell-custody', 'rtdb-catalog'): 'The host builds what reads persisted history; custody keeps the logs and keys of a pool.',
    ('rtdb-cell-custody', 'rtdb-erase-ledger'): 'The host builds what reads persisted history; custody keeps the logs and keys of a pool.',
    ('rtdb-cell-custody', 'rtdb-unit-store'): 'The host builds what reads stored units; custody keeps the logs and keys of a pool.',
    ('rtdb-dr-recovery', 'rtdb-history'): 'A certified image takes the terms of a birth from the domain without linking history.',
    ('rtdb-cell-custody', 'rtdb-cell'): 'Custody implements pool contracts without depending on the lifecycle executor.',
    ('rtdb-pool-feed', 'rtdb-cell'): 'A subscription follows keeper evidence without access to control or lifecycle state.',
    ('rtdb-dr-export', 'rtdb-writer'): 'Exports read durable history through a private replay seat and cannot reach the serving writer.',
    ('rtdb-writer-retention', 'rtdb-writer'): 'Floor projection reads a captured prefix and cannot reach a live writer.',
    ('rtdb-cell-custody', 'rtdb-cell-ingress'): 'Custody implements pool ports and has no client listener.',
    ('rtdb-cell-ingress', 'rtdb-cell'): 'The ingress takes routed members and authenticated channels without control authority.',
    ('rtdb-adapter-api', 'rtdb-session'): 'The adapter API owns wire contracts and has no serving dependencies.',
    ('rtdb-adapter-api', 'rtdb-database'): 'The adapter API owns wire contracts and has no serving dependencies.',
    ('rtdb-operator-client', 'rtdb-adapter-api'): 'The operator dialer takes its messages and clients from wire without linking the data adapter.',
    ('rtdb-operator-client', 'rtdb-cell'): 'The operator client uses the shared admin records without linking Cell Control.',
    ('rtdb-adapter-api', 'rtdb-cell'): 'The adapter API owns wire contracts and has no serving dependencies.',
    ('rtdb-adapter-api', 'rtdb-cell-records'): 'The adapter API owns wire contracts and has no serving dependencies.',
    ('rtdb-adapter-api', 'rtdb-cell-membership'): 'The adapter API owns wire contracts and has no serving dependencies.',
    ('rtdb-adapter-server', 'rtdb-session'): 'The adapter uses placed database contracts.',
    ('rtdb-adapter-services', 'rtdb-session'): 'The adapter uses placed database contracts.',
    ('rtdb-adapter-server', 'rtdb-tx'): 'The adapter uses placed database contracts.',
    ('rtdb-adapter-services', 'rtdb-tx'): 'The adapter uses placed database contracts.',
    ('rtdb-embedded', 'hyper'): 'An application that embeds RTDB links no network client.',
    ('rtdb-embedded', 'rtdb-client'): 'An application that embeds RTDB links no network client.',
    ('rtdb-embedded', 'tonic'): 'An application that embeds RTDB links no network client.',
    ('rtdb-ffi', 'hyper'): 'An application that embeds RTDB links no network client.',
    ('rtdb-ffi-ephemeral', 'hyper'): 'An application that embeds RTDB links no network client.',
    ('rtdb-ffi-sql', 'hyper'): 'An application that embeds RTDB links no network client.',
    ('rtdb-ffi', 'rtdb-auth'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi-ephemeral', 'rtdb-auth'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi-sql', 'rtdb-auth'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi', 'rtdb-cell'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi-ephemeral', 'rtdb-cell'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi-sql', 'rtdb-cell'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi', 'rtdb-client'): 'An application that embeds RTDB links no network client.',
    ('rtdb-ffi-ephemeral', 'rtdb-client'): 'An application that embeds RTDB links no network client.',
    ('rtdb-ffi-sql', 'rtdb-client'): 'An application that embeds RTDB links no network client.',
    ('rtdb-ffi', 'rtdb-flight-sql'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi-ephemeral', 'rtdb-flight-sql'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi-sql', 'rtdb-flight-sql'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi', 'rtdb-grpc'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi-ephemeral', 'rtdb-grpc'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi-sql', 'rtdb-grpc'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi', 'rtdb-host'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi-ephemeral', 'rtdb-host'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi-sql', 'rtdb-host'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi', 'rtdb-outbound'): 'An application that embeds RTDB links no network client.',
    ('rtdb-ffi-ephemeral', 'rtdb-outbound'): 'An application that embeds RTDB links no network client.',
    ('rtdb-ffi-sql', 'rtdb-outbound'): 'An application that embeds RTDB links no network client.',
    ('rtdb-ffi', 'rtdb-pgwire'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi-ephemeral', 'rtdb-pgwire'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi-sql', 'rtdb-pgwire'): 'An application that embeds RTDB links no server, no cell and no account code.',
    ('rtdb-ffi', 'tonic'): 'An application that embeds RTDB links no network client.',
    ('rtdb-ffi-ephemeral', 'tonic'): 'An application that embeds RTDB links no network client.',
    ('rtdb-ffi-sql', 'tonic'): 'An application that embeds RTDB links no network client.',
    ('rtdb-flight-sql', 'rtdb-catalog'): "The session provides the protocol translator's read ports.",
    ('rtdb-flight-sql', 'rtdb-cow-tree'): "The session provides the protocol translator's read ports.",
    ('rtdb-flight-sql', 'rtdb-erase-ledger'): "The session provides the protocol translator's read ports.",
    ('rtdb-flight-sql', 'rtdb-file-rewrite'): "The session provides the protocol translator's read ports.",
    ('rtdb-flight-sql', 'rtdb-fold-persisted'): "The session provides the protocol translator's read ports.",
    ('rtdb-flight-sql', 'rtdb-store'): 'The database serving layer owns access to stored objects.',
    ('rtdb-native-api', 'rtdb-blob'): 'The database serving layer owns access to stored objects.',
    ('rtdb-native-api', 'rtdb-catalog'): "The session provides the protocol translator's read ports.",
    ('rtdb-native-api', 'rtdb-cow-tree'): "The session provides the protocol translator's read ports.",
    ('rtdb-native-api', 'rtdb-erase-ledger'): "The session provides the protocol translator's read ports.",
    ('rtdb-native-api', 'rtdb-fold-core'): "The session provides the protocol translator's read ports.",
    ('rtdb-native-api', 'rtdb-file-rewrite'): "The session provides the protocol translator's read ports.",
    ('rtdb-native-api', 'rtdb-fold-persisted'): "The session provides the protocol translator's read ports.",
    ('rtdb-native-api', 'rtdb-keys'): 'The database serving layer owns access to stored objects.',
    ('rtdb-native-api', 'rtdb-lineage'): 'The database serving layer owns access to stored objects.',
    ('rtdb-native-api', 'rtdb-log'): 'The database serving layer owns access to stored objects.',
    ('rtdb-native-api', 'rtdb-maintenance'): "The session provides the protocol translator's write ports.",
    ('rtdb-native-api', 'rtdb-plan'): "The session prepares and executes the protocol translator's statements.",
    ('rtdb-native-api', 'rtdb-query'): "The session prepares and executes the protocol translator's statements.",
    ('rtdb-native-api', 'rtdb-resolve'): "The session provides the protocol translator's write ports.",
    ('rtdb-native-api', 'rtdb-sql'): "The session prepares and executes the protocol translator's statements.",
    ('rtdb-native-api', 'rtdb-store'): 'The database serving layer owns access to stored objects.',
    ('rtdb-native-api', 'rtdb-tx'): "The session provides the protocol translator's write ports.",
    ('rtdb-native-api', 'rtdb-unit-store'): 'The database serving layer owns access to stored objects.',
    ('rtdb-native-api', 'rtdb-writer'): "The session provides the protocol translator's write ports.",
    ('rtdb-pgwire', 'rtdb-blob'): 'The database serving layer owns access to stored objects.',
    ('rtdb-pgwire', 'rtdb-catalog'): "The session provides the protocol translator's read ports.",
    ('rtdb-pgwire', 'rtdb-erase-ledger'): "The session provides the protocol translator's read ports.",
    ('rtdb-pgwire', 'rtdb-fold-core'): "The session provides the protocol translator's read ports.",
    ('rtdb-pgwire', 'rtdb-file-rewrite'): "The session provides the protocol translator's read ports.",
    ('rtdb-pgwire', 'rtdb-fold-persisted'): "The session provides the protocol translator's read ports.",
    ('rtdb-pgwire', 'rtdb-keys'): 'The database serving layer owns access to stored objects.',
    ('rtdb-pgwire', 'rtdb-lineage'): 'The database serving layer owns access to stored objects.',
    ('rtdb-pgwire', 'rtdb-log'): 'The database serving layer owns access to stored objects.',
    ('rtdb-pgwire', 'rtdb-maintenance'): "The session provides the protocol translator's write ports.",
    ('rtdb-pgwire', 'rtdb-plan'): "The session prepares and executes the protocol translator's statements.",
    ('rtdb-pgwire', 'rtdb-query'): "The session prepares and executes the protocol translator's statements.",
    ('rtdb-pgwire', 'rtdb-resolve'): "The session provides the protocol translator's write ports.",
    ('rtdb-pgwire', 'rtdb-sql'): "The session prepares and executes the protocol translator's statements.",
    ('rtdb-pgwire', 'rtdb-tx'): "The session provides the protocol translator's write ports.",
    ('rtdb-pgwire', 'rtdb-unit-store'): 'The database serving layer owns access to stored objects.',
    ('rtdb-pgwire', 'rtdb-writer'): "The session provides the protocol translator's write ports.",
    ('rtdb-cell-records', 'rtdb-bounds'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-changes'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-database'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-erasure'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-fold-persisted'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-lineage'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-reclaim-ledger'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-series'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-submit'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-tx'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-query'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-read'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-typed-plan'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-unit-store'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'rtdb-writer'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-cell-records', 'tokio'): 'Register schemas and records have no runtime.',
    ('rtdb-query', 'rustls'): 'A query opens no TLS connections.',
    ('rtdb-query', 'logkeeper-net'): 'Query readers take log evidence without a keeper transport.',
    ('rtdb-ffi', 'rustls'): 'The directory ABI needs only the embedded engine and its local journal.',
    ('rtdb-ffi', 'parquet'): 'The directory ABI needs only the embedded engine and its local journal.',
    ('rtdb-ffi', 'logkeeper-net'): 'The directory ABI needs only the embedded engine and its local journal.',
    ('rtdb-ffi', 'keyhome'): 'Only Logkeeper’s local journal supplies the directory keeper and its key home.',
    ('rtdb-ffi', 'logkeeper-keeper'): 'Only Logkeeper’s local journal supplies the directory keeper and its key home.',
    ('rtdb-ffi-sql', 'rtdb-engine-memory'): 'The directory ABI needs only the embedded engine and its local journal.',
    ('rtdb-ffi-sql', 'rtdb-session'): 'The directory ABI needs only the embedded engine and its local journal.',
    ('rtdb-ffi-sql', 'keyhome'): 'Only Logkeeper’s local journal supplies the directory keeper and its key home.',
    ('rtdb-ffi-sql', 'logkeeper-keeper'): 'Only Logkeeper’s local journal supplies the directory keeper and its key home.',
    ('rtdb-ffi-sql', 'parquet'): 'The directory ABI needs only the embedded engine and its local journal.',
    ('rtdb-cell-records', 'rustls'): 'The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane.',
    ('rtdb-sql-indexes', 'rtdb-store'): 'Section objects are reached only through the captured section ports.',
    ('rtdb-sql-indexes', 'tokio'): 'Runtime and file access go through ports the host implements.',
    ('rtdb-session', 'rtdb-auth'): 'A session runs for a principal that somebody else proved.',
    ('rtdb-session', 'rtdb-cell'): 'Session uses the database contract.',
    ('rtdb-session', 'rtdb-cell-records'): 'Session uses the database contract.',
    ('rtdb-session', 'rtdb-cell-membership'): 'Session uses the database contract.',
    ('rtdb-session', 'rtdb-fold-core'): "The database serving layer provides session's read and write ports.",
    ('rtdb-session', 'rtdb-catalog'): "The database serving layer provides session's read and write ports.",
    ('rtdb-session', 'rtdb-cow-tree'): "The database serving layer provides session's read and write ports.",
    ('rtdb-session', 'rtdb-erase-ledger'): "The database serving layer provides session's read and write ports.",
    ('rtdb-session', 'rtdb-file-rewrite'): "The database serving layer provides session's read and write ports.",
    ('rtdb-session', 'rtdb-fold-persisted'): "The database serving layer provides session's read and write ports.",
    ('rtdb-session', 'rtdb-store'): 'The database serving layer owns access to stored objects.',
    ('rtdb-session', 'rtdb-tx'): "The database serving layer provides session's read and write ports.",
    ('rtdb-session', 'rtdb-writer'): "The database serving layer provides session's read and write ports.",
}

# The libraries that another process links. Their forbidden edges bind everything that they link, through any crate of the
# workspace and any feature that such a crate enables, and not only the edges of their own manifests.
EMBEDDED_ARTIFACTS = ('rtdb-embedded', 'rtdb-ffi', 'rtdb-ffi-ephemeral', 'rtdb-ffi-sql')

# Only these ports remain when Band 2 is complete.
LOGKEEPER_PORTS = {
    'rtdb-log': {'logkeeper', 'logkeeper-contract', 'logkeeper-testkit'},
    'rtdb-local-log': {'logkeeper', 'logkeeper-local'},
    'rtdb-testkit': {'logkeeper-testkit'},
    'rtdb-sim': {'logkeeper-testkit'},
}
# Band 1 edges outside the designated ports, frozen by dependency kind. Remove each as its owner cuts over.
LOGKEEPER_BAND_ONE = {
    ('dev', 'rtdb-dr-recovery'): {'logkeeper-contract'},
    ('dev', 'rtdb-identity'): {'logkeeper-net'},
    ('normal', 'rtdb-deploy'): {'logkeeper', 'logkeeper-net'},
    ('normal', 'rtdb-frame-evidence'): {'logkeeper-contract', 'logkeeper-law'},
    ('normal', 'rtdb-identity'): {'logkeeper-contract', 'logkeeper-pki'},
}
# The documented list concerns the log contract. Key custody has one owner across all bands.
LOG_CONTRACT_QUARANTINE = {
    name for name, band in MAP.items() if band in {'Index', 'Write path', 'Query engine', 'Write resolution', 'Database serving', 'Data plane', 'Protocols'}
} | {'rtdb-auth', 'rtdb-cell-membership', 'rtdb-client-api', 'rtdb-history', 'rtdb-pool-feed', 'rtdb-trust'}
QUARANTINE_REASON = 'Logkeeper edges are limited to designated ports and the remaining Band 1 dependencies.'


def engine_package(name):
    return name in {'logkeeper', 'bijection-primitives'} or name.startswith('logkeeper-')


def quarantined(src, dst, kind):
    if dst == 'keyhome':
        return src != 'rtdb-keys' or kind != 'normal'
    if not engine_package(dst):
        return False
    if kind == 'build' or (src in LOG_CONTRACT_QUARANTINE and kind != 'dev'):
        return True
    return dst not in LOGKEEPER_PORTS.get(src, ()) and dst not in LOGKEEPER_BAND_ONE.get((kind, src), ())


def stale_logkeeper_edges(packages):
    remaining = {(kind, src, dst) for (kind, src), names in LOGKEEPER_BAND_ONE.items() for dst in names}
    declared = {(dep['kind'] or 'normal', src, dep['name']) for src, package in packages.items()
                for dep in package['dependencies'] if dep['name'] not in LOGKEEPER_PORTS.get(src, ())}
    return [f'{describe(edge)} no longer needs a Band 1 entry: remove it from LOGKEEPER_BAND_ONE'
            for edge in sorted(remaining - declared)]


def points_upward(src, dst):
    return BAND_RANK[MAP[src]] < BAND_RANK[MAP[dst]]


def permits(src_crate, dst_crate, kind):
    if src_crate == 'rtdb-unit-contract':
        return kind == 'normal' and dst_crate in UNIT_CONTRACT_INPUTS
    if src_crate == 'rtdb-fold-contract':
        return kind == 'normal' and dst_crate.removeprefix('rtdb-') in USES['fold-contract']
    if dst_crate == 'keyhome' or engine_package(dst_crate):
        return not quarantined(src_crate, dst_crate, kind)
    if src_crate == 'rtdb-conformance':
        return kind == 'normal' and dst_crate in {'rtdb-client-api', 'rtdb-schema', 'rtdb-value'}
    if dst_crate == 'rtdb-conformance':
        return kind == 'dev' and src_crate in {'rtdb-acceptance', 'rtdb-embedded', 'rtdb-testkit'}
    if src_crate == 'rtdb-acceptance' and dst_crate == 'rtdb-client-api':
        return kind == 'dev'
    # Only the local log opens a local Logkeeper installation. The keeper itself stays behind `logkeeper-local`, for tests as
    # well. The embedded composition joins the transaction fold to that log, so it takes the writer and the log.
    if src_crate == 'rtdb-local-log':
        return kind == 'normal' and dst_crate in LOCAL_LOG_USES
    if src_crate == 'rtdb-embedded':
        return (kind == 'normal' and dst_crate in EMBEDDED_USES
                or kind == 'dev' and dst_crate in {'bijection-effects', 'rtdb-effects', 'rtdb-guidance', 'rtdb-history', 'rtdb-tx-contract'})
    if dst_crate in SHARED_FOUNDATION:
        return True
    source, target = MAP[src_crate], MAP[dst_crate]
    src, dst = src_crate.removeprefix('rtdb-'), dst_crate.removeprefix('rtdb-')
    if src == 'client-api':
        return kind == 'normal' and dst in USES[src]
    if src == 'writer' and dst == 'read':
        return kind == 'dev'  # Writer tests construct typed predicates.
    if src == 'host' and dst == 'tx':
        return kind == 'dev'  # Integration tests construct transactions. Production reads replay counters from tx-contract.
    if src == 'host' and dst == 'erase-ledger':
        return kind == 'dev'  # Integration tests populate ledgers. Production only needs the domain policy.
    if src == 'tx-derive' and dst == 'query':
        return kind == 'dev'  # Derivation tests read their output through the query engine.
    if src == 'adapter-feeds' and dst == 'writer':
        return kind == 'dev'  # The answer-custody test installs stored token keys.
    if src == 's3' and dst == 'outbound':
        return kind == 'dev'  # Only the in-memory HTTPS origin for provider tests.
    if src == 'adapter-server':
        return dst in USES[src]  # Charged dispatch takes only bindings and transport.
    if src == 'deploy-config':
        return dst == 'value'  # Process documents remain independent of provider startup.
    if src == 'value':
        return kind == 'normal' and dst in {'codec-derive', 'scalar'}
    if src == 'storage-encoding':
        return kind == 'normal' and dst in {'scalar', 'value'}
    if src == 'scalar':
        return False  # Another repository links it alone, so it takes no crate of this one, for tests as well.
    if dst == 'ffi-core':
        return src in {'ffi', 'ffi-ephemeral', 'ffi-sql'} and kind == 'normal'
    if dst in {'ffi', 'ffi-ephemeral', 'ffi-sql'}:
        return False  # A C library is a leaf, for tests as well.
    if dst == 'local-log':
        return src == 'engine-memory' and kind == 'normal'  # The embedded composition is handled above.
    if dst == 'embedded':
        return (src in {'ffi-core', 'sim'} and kind == 'normal'
                or src in {'host', 'sim'} and kind == 'dev')
    if dst in TEST_SUPPORT:
        return kind == 'dev'
    if src in {'ffi', 'ffi-ephemeral', 'ffi-sql'} and kind != 'dev':
        return False  # Only the shared ABI assembly is admitted above.
    if src == 'ffi-core' and kind != 'dev':
        return target in PASSIVE or dst in FFI_USES
    if src == 'cli' and kind != 'dev':
        return dst in CLI_USES
    if src == 'testkit':
        return (kind == 'normal' and dst in {'auth', 'cell-registers', 'client', 'effects', 'host', 'log', 'net'}
                or kind == 'dev' and dst in {'domain', 'storage-encoding'})
    if src == 'sim' and kind != 'dev':
        return dst in SIM_USES
    if dst in EXCLUSIVE:
        return src in EXCLUSIVE[dst]
    if src == 'cell' and dst == 'keys-fs':
        return kind == 'dev'  # Regional recovery exercises real single-host custody.
    if src == 'erasure' and dst == 'writer-retention':
        return kind in {'normal', 'dev'}  # Collection reads standings, tests supply them in memory.
    if points_upward(src_crate, dst_crate):
        return False
    if dst in BACKENDS:
        return source in ROOTS
    if target == 'Artifacts':
        return src in TEST_ROOTS and kind == 'dev'
    if target == 'Assembly':
        return dst in USES.get(src, ()) or src in TEST_ROOTS and kind == 'dev'
    if kind == 'dev':
        return True
    if dst in USES.get(src, ()):
        return True
    if src == 'fold-core':
        return target == 'Foundation'
    if source == 'Query engine':
        if src in PLUGINS | {'query'}:
            return dst in QUERY_CORE | {'blob', 'keys', 'read-tiers', 'scratch', 'store', 'unit-store'} or target in LOWER_LAYERS[source]
        if src == 'query-scan':
            return target in LOWER_LAYERS[source]
        return target in PASSIVE
    if src == 'session':
        return target in PASSIVE or target == 'Query engine' and dst not in PLUGINS
    if src == 'grpc-transport':
        return target in PASSIVE
    if src in PROTOCOL_SERVERS:
        return dst in PROTOCOL_CONTRACTS | {'auth', 'cell', 'database', 'session'} or target in PASSIVE
    return target in LOWER_LAYERS[source]


def workspace(meta):
    members = set(meta['workspace_members'])
    return {p['name']: p for p in meta['packages'] if p['id'] in members}


def own_feature_toggle(src, dep):
    # A crate's dev-dependency on itself only turns on its own features (such as `test-support`) for its integration
    # tests, which Cargo builds against the library without `cfg(test)`. It is not an edge between crates, so no layer
    # rule applies to it; every edge between two different crates is still judged by `permits`.
    return dep['kind'] == 'dev' and dep['name'] == src


def from_logkeeper(dep):
    return (dep['name'] in SHARED_FOUNDATION or dep['name'] == 'keyhome' or engine_package(dep['name'])
            or re.search(r'/bijectionhq/(?:logkeeper|datum)(?:\.git)?(?:[?#]|$)', dep.get('source') or '', re.I) is not None)


# Only the owning feature may activate a port. Weak forwarding to an active port is fine.
OPTIONAL_PORTS = {
    **{('rtdb-grpc', dep): 'flight' for dep in (
        'arrow-array', 'arrow-buffer', 'arrow-flight', 'arrow-schema',
        'rtdb-arrow-ipc', 'rtdb-columnar', 'rtdb-ipc', 'rtdb-storage-encoding',
    )},
    **{('rtdb-sql-syntax', dep): 'parser' for dep in ('rtdb-budget', 'rtdb-schema-vocab', 'rtdb-value', 'stacker')},
    ('rtdb-lang', 'rtdb-sql-syntax'): 'eval',
    ('rtdb-auth', 'bytes'): 'oidc',
    ('rtdb-history', 'rtdb-schema'): 'replication',
    ('rtdb-history', 'bincode'): 'replication',
    ('rtdb-log', 'logkeeper-testkit'): 'test-support',
    ('rtdb-embedded', 'rtdb-tx-contract'): 'test-support',
    **{('rtdb-query', dep): 'persisted' for dep in production_features.RELATIONAL_ENGINE},
    **{('rtdb-query', dep): 'persisted' for dep in (
        'async-lock', 'num-bigint', 'num-rational', 'num-traits', 'rtdb-arrow-ipc', 'rtdb-scratch', 'serde_json',
    )},
}


def port_feature_problems(packages):
    problems = []
    for src, package in packages.items():
        if MAP.get(src) in ROOTS:
            continue
        for dep in package['dependencies']:
            dst = dep['name']
            standing = (src, dst) == ('rtdb-erasure', 'rtdb-writer-retention')
            if dep['kind'] == 'dev':
                if standing and set(dep.get('features', ())) != {'test-support'}:
                    problems.append('rtdb-erasure tests may request only rtdb-writer-retention/test-support')
                continue
            if owner := OPTIONAL_PORTS.get((src, dst)):
                alias = dep.get('rename') or dst
                owners = {key for key, items in package.get('features', {}).items()
                          if any(item == f'dep:{alias}' or item.startswith(f'{alias}/') for item in items)}
                if not dep.get('optional') or owners != {owner}:
                    problems.append(f'{src} must keep {dst} behind {owner}')
            if dst not in {'rtdb-grpc', 'rtdb-log'} and not standing:
                continue
            alias = dep.get('rename') or dep['name']
            requested = set(dep.get('features', ()))
            requested.update(item.split('/', 1)[1] for feature, items in package.get('features', {}).items()
                             for item in items if item.startswith((f'{alias}/', f'{alias}?/'))
                             if not (src == 'rtdb-local-log' and feature == 'verus' and item == f'{alias}/verus'))
            if dst == 'rtdb-grpc':
                if 'flight' in requested and src not in {'rtdb-flight-sql', 'rtdb-native-api'}:
                    problems.append(f'{src} enables rtdb-grpc/flight outside a Flight service')
            elif standing:
                if 'standing' not in dep.get('features', ()) or requested - {'standing', 'verus'}:
                    problems.append('rtdb-erasure may use only the standing port of rtdb-writer-retention')
            elif src == 'rtdb-local-log' and requested:
                problems.append('rtdb-local-log must use the default rtdb-log port')
            elif 'stream' in requested:
                problems.append(f'{src} enables rtdb-log/stream outside a process root')
    return problems


def unlisted_upstream(dep):
    name = dep['name']
    return (from_logkeeper(dep) and name not in SHARED_FOUNDATION
            and name != 'keyhome' and not engine_package(name))


def inversions(packages):
    return quarantined_edges(packages) | {(dep['kind'] or 'normal', src, dep['name'])
            for src, package in packages.items() if src in MAP
            for dep in package['dependencies']
            if (dep['name'] in packages and dep['name'] in MAP
                or dep['name'] == 'keyhome' or engine_package(dep['name'])
                or src == 'rtdb-unit-contract'
                or src in {'rtdb-embedded', 'rtdb-local-log'} and from_logkeeper(dep))
            if not own_feature_toggle(src, dep) and not permits(src, dep['name'], dep['kind'] or 'normal')}


def external_features(packages, by_id, nodes, workspace_ids):
    """Cargo resolves the union of workspace features. Exclude only optional edges inactive for this root."""
    graph = dict(packages)
    versions = {}
    for pid, package in by_id.items():
        if pid not in workspace_ids:
            versions.setdefault(package['name'], []).append(pid)
    optional = {}
    for name, ids in versions.items():
        if name in packages:
            continue
        deps = []
        for pid in ids:
            package = by_id[pid]
            for edge in nodes.get(pid, {}).get('deps', ()):
                child = edge['pkg']
                if child not in by_id:
                    continue
                target = by_id[child]['name']
                # Cargo lists a crate's own test dependencies in its manifest even when the
                # resolved edge is exclusively normal. They cannot enable features for a consumer.
                kinds = {dk.get('kind') for dk in edge.get('dep_kinds', ())}
                matches = [d for d in package.get('dependencies', ())
                           if d['name'] == target and (not kinds or d.get('kind') in kinds)]
                if len(ids) == len(matches) == 1 and matches[0].get('kind') is None and 'features' in package:
                    dep = matches[0]
                    deps.append(dep)
                    if dep.get('optional'):
                        optional[pid, child] = (name, dep.get('rename') or target)
                else:
                    # Multiple versions, target-specific declarations or incomplete metadata. Keep
                    # the resolved edge and conservatively request every feature on its destination.
                    deps.append(dict(name=target, kind=None, features=tuple(by_id[child].get('features', ()))))
        graph[name] = dict(features=by_id[ids[0]].get('features', {}), dependencies=deps)
    return graph, optional


def journal_sources():
    """Only the packages at the workspace pins can implement the local journal."""
    deps = tomllib.loads((REPO / 'Cargo.toml').read_text())['workspace']['dependencies']
    keeper = deps['logkeeper-local']['rev']
    datum = deps['keyhome']['rev']
    logkeeper = f'git+https://github.com/bijectionhq/logkeeper.git?rev={keeper}#{keeper}'
    return {
        'logkeeper-local': logkeeper,
        'logkeeper-keeper': logkeeper,
        'logkeeper-segment-keys': logkeeper,
        'keyhome': f'git+https://github.com/bijectionhq/datum.git?rev={datum}#{datum}',
    }


def owned_external_paths(src):
    """External implementation paths, starting at the workspace crate that owns the port."""
    if src in {'rtdb-ffi', 'rtdb-ffi-sql'}:
        journal = ('rtdb-local-log', 'logkeeper-local')
        return {journal + ('logkeeper-keeper',), journal + ('keyhome',),
                journal + ('logkeeper-segment-keys', 'keyhome')}
    return set()


def forbidden_edges(packages, meta=None):
    found = {(dep['kind'] or 'normal', src, dep['name'])
             for src, package in packages.items()
             for dep in package['dependencies'] if (src, dep['name']) in FORBIDDEN
             if dep['kind'] != 'dev' or (src, dep['name']) not in PRODUCTION_ONLY_BANS}
    contracts = {*EMBEDDED_ARTIFACTS, 'rtdb-client-api', 'rtdb-fold-contract', 'rtdb-unit-contract'}
    transitive = {(src, dst) for src, dst in FORBIDDEN
                  if src in contracts or dst not in MAP or (src, dst) in TRANSITIVE_WORKSPACE_BANS}
    roots = {src for src, _ in transitive}
    linked = {src: production_features.closure(packages, src).reached for src in roots & packages.keys()}
    found |= {('normal', src, dst) for src, dst in transitive if src in linked and dst in linked[src]}
    if not meta or not meta.get('resolve'):
        return found
    workspace_ids = set(meta.get('workspace_members', ()))
    by_id = {pkg['id']: pkg for pkg in meta.get('packages', ())}
    nodes = {node['id']: node for node in meta['resolve'].get('nodes', ())}
    graph, optional = external_features(packages, by_id, nodes, workspace_ids)
    journal = journal_sources()
    for src, package in packages.items():
        forbidden_external = {dst for s, dst in FORBIDDEN if s == src and dst not in MAP}
        if not forbidden_external:
            continue
        dep_kinds = {}
        for dep in package['dependencies']:
            dep_kinds.setdefault(dep['name'], set()).add(dep['kind'] or 'normal')
        edges = [(src, edge['pkg'], {dk.get('kind') or 'normal' for dk in edge.get('dep_kinds', ())})
                 for edge in nodes.get(package.get('id'), {}).get('deps', ())]
        # Follow external dependencies of reachable workspace crates even when the banned library is several hops away.
        for name in linked.get(src, set()) & packages.keys() - {src}:
            edges += [(name, edge['pkg'], {'normal'}) for edge in nodes.get(packages[name].get('id'), {}).get('deps', ())
                      if by_id.get(edge['pkg'], {}).get('name') in linked[src]
                      and any(dk.get('kind') is None for dk in edge.get('dep_kinds', [{}]))]
        starts = {}
        for owner, dep_id, kinds in edges:
            if dep_id in workspace_ids or dep_id not in by_id:
                continue
            kinds = kinds or dep_kinds.get(by_id[dep_id]['name']) or {'normal'}
            for kind in kinds:
                starts.setdefault(kind, set()).add((owner, dep_id))
        for kind, roots_for_kind in starts.items():
            # Dev and build dependencies can request features of their own. They do not
            # enable every optional dependency that some other workspace member uses.
            extra = [dep for dep in package['dependencies'] if dep['kind'] == kind]
            links = production_features.closure(graph, src, extra_dependencies=extra)
            paths = owned_external_paths(src) if kind == 'normal' else set()
            prefixes = {path[:i] for path in paths for i in range(1, len(path))}
            # A package reached through its owner and through a second consumer must be checked twice.
            queue = [(pid, (owner,)) for owner, pid in roots_for_kind]
            seen = set()
            while queue:
                cur, prefix = queue.pop()
                cur_name = by_id[cur]['name']
                path = ()
                if prefix in prefixes and cur_name in journal and by_id[cur].get('source') == journal[cur_name]:
                    path = prefix + (cur_name,)
                if (cur, path) in seen:
                    continue
                seen.add((cur, path))
                if cur_name in forbidden_external and path not in paths:
                    found.add((kind, src, cur_name))
                for child in nodes.get(cur, {}).get('deps', ()):
                    cid = child['pkg']
                    edge = optional.get((cur, cid))
                    if edge and cur_name in links.reached and edge not in links.active:
                        continue
                    if cid not in workspace_ids and cid in by_id:
                        normal = {dk.get('kind') for dk in child.get('dep_kinds', ())} == {None}
                        queue.append((cid, path if normal else ()))
    return found


def quarantined_edges(packages):
    return {(dep['kind'] or 'normal', src, dep['name'])
            for src, package in packages.items()
            for dep in package['dependencies']
            if unlisted_upstream(dep) or quarantined(src, dep['name'], dep['kind'] or 'normal')}


# These modules consume their inputs without reaching back into their owner.
# Include test imports here too, as for the forbidden crate edges.
MODULE_INPUTS = {
    'rtdb-query': {'operators': 'arrow-array arrow-buffer arrow-schema async-lock async-trait bijection-effects '
                                'num-bigint num-rational num-traits rtdb-arrow-ipc rtdb-budget rtdb-buggify '
                                'rtdb-columnar rtdb-effects rtdb-eval rtdb-format rtdb-ipc rtdb-keys rtdb-lang '
                                'rtdb-observe rtdb-plan rtdb-scalar rtdb-schema-vocab rtdb-scratch '
                                'rtdb-storage-encoding rtdb-value serde_json stacker tokio tokio-util'},
    'rtdb-cell-records': {
        'head_look': 'rtdb-domain rtdb-storage-encoding rtdb-value serde serde_json',
        'seal_history': 'rtdb-register-schema rtdb-storage-encoding rtdb-value',
    },
    'rtdb-pgwire': {'codec': 'arrow-array arrow-buffer arrow-schema base64 bigdecimal bytes half num-bigint num-traits '
                             'rtdb-arrow-ipc rtdb-budget rtdb-columnar rtdb-ipc rtdb-scalar rtdb-storage-encoding '
                             'rtdb-value serde serde_json uuid'},
    'rtdb-grpc': {'flight': 'arrow-array arrow-buffer arrow-flight arrow-ipc arrow-schema bytes rtdb-arrow-ipc '
                            'rtdb-budget rtdb-columnar rtdb-ipc rtdb-storage-encoding rtdb-tx-contract rtdb-value '
                            'rtdb-wire tokio tonic'},
    'rtdb-sql-syntax': {'ident': ''},
    'rtdb-embedded': {'journal/contract': 'rtdb-scalar'},
    'rtdb-writer': {
        'restore_plan': 'rtdb-run-plan',
        'record_payload': 'bijection-effects bytes lz4_flex parking_lot rtdb-unit-contract rtdb-effects rtdb-frame-evidence '
                          'rtdb-keys rtdb-storage-encoding rtdb-value tokio uuid zeroize',
        'flush_cut': 'arrow-array bytes futures rtdb-unit-contract rtdb-budget rtdb-buggify rtdb-catalog rtdb-domain '
                     'rtdb-fold-core rtdb-fold-persisted rtdb-format rtdb-format-keys rtdb-index rtdb-ipc rtdb-keys '
                     'rtdb-scratch rtdb-storage-encoding rtdb-store rtdb-unit-store rtdb-value tokio tokio-util tracing uuid',
    },
    'rtdb-cell': {'cell_bridge': 'async-trait rtdb-cell-registers rtdb-domain rtdb-register-schema '
                                 'rtdb-storage-encoding rtdb-tx-contract rtdb-value uuid'},
    'rtdb-deploy': {'aws_dr': 'async-trait aws-sdk-dynamodb aws-sdk-kms rtdb-domain rtdb-value'},
}


def module_input_violations(owner, package, crate, repo):
    for folder, inputs in MODULE_INPUTS.get(owner, {}).items():
        root = crate / 'src' / folder
        allowed = set(inputs.split())
        banned = {(dep['name'], cg.ref_pattern((dep.get('rename') or dep['name']).replace('-', '_')))
                  for dep in package.get('dependencies', ()) if dep['name'] not in allowed}
        for source in root.rglob('*.rs'):
            path = source.relative_to(repo.resolve()).as_posix()
            code = cg.blank(source.read_text(encoding='utf-8'))
            for name, pattern in banned:
                if pattern.search(code):
                    yield 'module', path, name
            # A parent path may climb as far as the module root, including from inline tests.
            depth = len(source.relative_to(root).parts) - (source.name == 'mod.rs')
            inline = [(a, b) for a, b, kind, _ in cg.blocks(code) if kind == 'mod']
            for ref in re.finditer(r'\bcrate\s*::|(?:\bsuper\s*::\s*)+', code):
                if ref[0].startswith('crate') or ref[0].count('super') > depth + sum(a < ref.start() < b for a, b in inline):
                    yield 'module', path, owner


def module_uses(packages, repo):
    """Keep internal module boundaries and the physical log facade closed, including in tests."""
    found = set()
    declaration = re.compile(r'\bpub\s+mod\s+physical\b')
    reference = re.compile(r'\brtdb_log\s*::\s*(?:\{[^;]*?\b)?physical\b')
    for name, package in packages.items():
        crate = Path(package['manifest_path']).parent.resolve()
        found.update(module_input_violations(name, package, crate, repo))
        pattern = declaration if name == 'rtdb-log' else reference
        for source in crate.rglob('*.rs'):
            raw = source.read_text(encoding='utf-8')
            if pattern.search(raw) and pattern.search(cg.blank(raw)):
                found.add(('module', source.resolve().relative_to(repo.resolve()).as_posix(), 'rtdb-log::physical'))
    return found


def outright_reason(entry):
    """Why no allowlist entry can exempt this edge, or None if one can."""
    kind, src, dst = entry
    if kind == 'module':
        return (MODULE_REASON if dst == 'rtdb-log::physical'
                else 'The module may use only its declared inputs and its own implementation.')
    if reason := FORBIDDEN.get((src, dst)):
        return reason
    if quarantined(src, dst, kind):
        if dst == 'keyhome':
            return 'Only rtdb-keys may take a normal dependency on keyhome. Build and test edges are forbidden.'
        return QUARANTINE_REASON
    if 'rtdb-conformance' in (src, dst) and not permits(src, dst, kind):
        return 'Only RTDB tests may drive the public database contract through rtdb-conformance.'
    return None


PATH_ATTR = re.compile(r'#\s*\[\s*(?:path\s*=|cfg_attr\s*\()')
ATTRIBUTE = re.compile(r'\s*#\s*\[')
INLINE_MODULE = re.compile(r'\bmod\s+(?:r#)?(' + cg.IDENT + r')\s*\{')
MODULE_ITEM = re.compile(r'\s*(?:pub(?:\s*\([^)]*\))?\s+)?(?:unsafe\s+)?' + INLINE_MODULE.pattern)
PATH_VALUE = re.compile(r'\bpath\s*=\s*(?:r(?P<hashes>\#*)"(?P<raw>.*?)"(?P=hashes)|(?P<cooked>' + cg.STRING.pattern + r'))', re.S)
PATH_ESCAPE = re.compile(r'\\(?:x([0-9a-fA-F]{2})|u\{([0-9a-fA-F_]+)\}|\n[ \t\r\n]*|(.))')
ESCAPED_CHAR = {'n': '\n', 'r': '\r', 't': '\t', '0': '\0', '"': '"', "'": "'", '\\': '\\'}


def decode_escape(match):
    byte, unicode, escaped = match.groups()
    if byte or unicode:
        return chr(int(byte or unicode.replace('_', ''), 16))
    return ESCAPED_CHAR[escaped] if escaped else ''


def module_paths(source, raw, target_root):
    code = cg.blank(raw)
    attrs = cg.blank(raw, keep_strings=True)
    inline = [(m.end() - 1, cg.match_close(code, m.end() - 1), m[1]) for m in INLINE_MODULE.finditer(code)]
    overrides = {}
    declarations = []
    for attr in PATH_ATTR.finditer(code):
        bracket = code.index('[', attr.start())
        end = cg.match_close(code, bracket, '[', ']')
        paths = {v['raw'] if v['raw'] is not None else PATH_ESCAPE.sub(decode_escape, v['cooked'][1:-1])
                 for v in PATH_VALUE.finditer(attrs, bracket + 1, end) if code[v.start():v.start() + 4] == 'path'}
        if not paths:
            continue
        declarations.append((attr.start(), paths))
        following = end + 1
        while trailing := ATTRIBUTE.match(code, following):
            following = cg.match_close(code, trailing.end() - 1, '[', ']') + 1
        item = MODULE_ITEM.match(code, following)
        if item:
            dirs = overrides.setdefault(item.end() - 1, set())
            dirs.update(paths)
            if not re.match(r'#\s*\[\s*path\b', attr.group()):
                dirs.add(None)

    for offset, paths in declarations:
        bases = {source.parent}
        outermost = True
        for start, end, module in inline:
            if start < offset < end:
                # The first implicit inline directory in a non-root foo.rs starts at foo/.
                implicit = Path(source.stem, module) if outermost and not target_root else Path(module)
                bases = {base / (path if path is not None else implicit)
                         for base in bases for path in overrides.get(start, {None})}
                outermost = False
        yield from ((base / path).resolve() for base in bases for path in paths)


def path_inversions(packages, repo):
    found = set()
    for package in packages.values():
        crate = Path(package['manifest_path']).parent.resolve()
        roots = {Path(t['src_path']).resolve() for t in package['targets']}
        for source in crate.rglob('*.rs'):
            raw = source.read_text(encoding='utf-8')
            if not re.search(r'\bpath\s*=', raw):
                continue
            for dest in module_paths(source, raw, source.name == 'mod.rs' or source.resolve() in roots):
                if not dest.is_relative_to(crate):
                    found.add(('path', source.relative_to(repo).as_posix(),
                               dest.relative_to(repo).as_posix() if dest.is_relative_to(repo) else str(dest)))
    return found


CLIMBING_PATH = re.compile(r'(?:\.\./)+[^"\s;]*')


def build_script_escapes(packages, repo):
    """The paths in a build script that lead into the directory of another crate. A crate that needs the proto files of
    another names it in `links`, and reads the directory which that crate publishes."""
    crates = {Path(package['manifest_path']).parent.resolve(): name for name, package in packages.items()}
    found = set()
    for package in packages.values():
        crate = Path(package['manifest_path']).parent.resolve()
        for target in package['targets']:
            if 'custom-build' not in target['kind']:
                continue
            script = Path(target['src_path'])
            for climb in CLIMBING_PATH.findall(cg.blank(script.read_text(encoding='utf-8'), keep_strings=True)):
                dest = (crate / climb).resolve()
                if any(place in crates and place != crate for place in (dest, *dest.parents)):
                    found.add(('path', script.resolve().relative_to(repo.resolve()).as_posix(), dest.relative_to(repo.resolve()).as_posix()))
    return found


def read_allow(path):
    allowed = {}
    for number, line in enumerate(path.read_text().splitlines(), 1):
        entry, _, annotation = line.partition('#')
        if not entry.strip():
            continue
        key = tuple(entry.split())
        lane, _, reason = annotation.strip().partition(' ')
        if len(key) != 3 or key[0] not in {'normal', 'build', 'dev', 'path'} or not re.fullmatch(r'cut-[a-z-]+', lane) or not reason.strip():
            raise ValueError(f'{path}:{number}: expected KIND SRC DST # LANE REASON')
        if key in allowed:
            raise ValueError(f'{path}:{number}: duplicate allowlist entry')
        allowed[key] = (lane, reason)
    return allowed


def describe(entry):
    kind, src, dst = entry
    return f'{kind} {src} -> {dst}'


def check(packages, found, allowed):
    quarantine = quarantined_edges(packages)
    problems = [f'unmapped crate {n}: assign it a layer in ideal.py' for n in sorted(set(packages) - MAP.keys())]
    problems += [f'mapped crate {n} is absent from the workspace' for n in sorted(MAP.keys() - set(packages))]
    problems += [f'forbidden {describe(e)}' + (f': {reason}' if (reason := outright_reason(e)) else '')
                 for e in sorted(found - allowed.keys())]
    problems += [f'{describe(e)} is forbidden outright: remove it from inversions.allow'
                 for e in sorted(allowed) if outright_reason(e) or e in quarantine]
    problems += [f'{describe(e)} is no longer a violation: remove it from the target and inversions.allow'
                 for e in sorted(allowed.keys() - found)]
    return problems


# Cargo ignores build metadata in requirements. Partial requirements such as =1.2 still admit multiple releases.
EXACT_VERSION = re.compile(r'=\s*(\d+\.\d+\.\d+(?:-[\w.-]+)?)(?:\+[\w.-]+)?')


def check_lock_edges(packages, locked):
    """Compare member versions, direct names and exact pins. Cargo resolves ranges and features."""
    local = {pkg['name']: pkg for pkg in locked if 'source' not in pkg}
    versions = {}
    for pkg in locked:
        versions.setdefault(pkg['name'], set()).add(pkg['version'].partition('+')[0])
    problems = [f'Cargo.lock lacks workspace package {name}' for name in sorted(packages.keys() - local.keys())]
    problems += [f'Cargo.lock retains removed workspace package {name}' for name in sorted(local.keys() - packages.keys())]
    for name in sorted(packages.keys() & local.keys()):
        version = packages[name]['version']
        if local[name]['version'] != version:
            problems.append(f"Cargo.lock lists {name} {local[name]['version']}, expected {version}")
        # Cargo records a package once across dependency kinds, including dev edges to the crate itself.
        declared = {dep['name'] for dep in packages[name]['dependencies']}
        recorded = {}
        for ref in local[name].get('dependencies', ()):
            dep, *suffix = ref.split()
            # A bare reference names the only locked version. Qualified references select this member's version.
            selected = {suffix[0].partition('+')[0]} if suffix else versions.get(dep, ())
            recorded.setdefault(dep, set()).update(selected)
        problems += [f'Cargo.lock lacks {name} -> {dep}' for dep in sorted(declared - recorded.keys())]
        problems += [f'Cargo.lock retains undeclared {name} -> {dep}' for dep in sorted(recorded.keys() - declared)]
        pins = {(dep['name'], match[1]) for dep in packages[name]['dependencies']
                if (match := EXACT_VERSION.fullmatch(dep.get('req', '').strip()))}
        for dep, pin in sorted(pins):
            if recorded.get(dep) and pin not in recorded[dep]:
                actual = ', '.join(sorted(recorded[dep]))
                problems.append(f'Cargo.lock selects {name} -> {dep} {actual}, expected ={pin}')
    return problems


def check_lock_references(locked):
    """A pin can be current on the package but stale in a dependent's source-qualified reference."""
    targets = Counter()
    local = Counter()
    for package in locked:
        name = package['name']
        versioned = f"{name} {package['version']}"
        targets[name] += 1
        targets[versioned] += 1
        if source := package.get('source'):
            # Cargo records the resolved Git commit only on the package, not in references to it.
            targets[f"{versioned} ({source.partition('#')[0]})"] += 1
        else:
            # A path package has no source suffix even when a registry publishes the same version.
            local[versioned] += 1
    problems = []
    for package in locked:
        for dep in package.get('dependencies', ()):
            matches = local.get(dep, targets[dep])
            if matches != 1:
                problems.append(f"Cargo.lock {package['name']} -> {dep} matches {matches} packages")
    return problems


def check_lock_pins(dependencies, locked):
    """A pin change can leave every dependency name intact, including those of transitive packages."""
    by_name, by_repo = {}, {}
    problems = []
    for alias, dep in dependencies.items():
        if not isinstance(dep, dict) or 'git' not in dep or 'rev' not in dep:
            continue
        repo, rev = 'git+' + dep['git'], dep['rev']
        source = f'{repo}?rev={rev}#{rev}'
        by_name[dep.get('package', alias)] = source
        if by_repo.setdefault(repo, source) != source:
            problems.append(f'Cargo.toml pins {alias} to a different revision of {repo}')
    for package in locked:
        name, source = package['name'], package.get('source', '')
        repo = source.partition('#')[0].partition('?')[0]
        expected = by_name.get(name) or by_repo.get(repo)
        if expected and source != expected:
            problems.append(f'Cargo.lock selects {source or "a local path"} for {name}, expected {expected}')
    return problems


def check_doc(target, allowed):
    section = None
    layers = []
    listed = {}
    forbidden = {}
    quarantined = set()
    violations = {}
    problems = []
    for line in target.splitlines():
        if line.startswith('## '):
            section = line[3:]
            heading = re.fullmatch(r'(\d+)\. (.+)', section)
            if heading:
                number, section = heading.groups()
                layers.append((int(number), section))
        if line.startswith('**Crates.**'):
            for name in re.findall(r'`(rtdb-[\w-]+)`', line):
                if name in listed:
                    problems.append(f'{name} is listed twice in {TARGET.name}')
                listed[name] = section
        if section == 'Forbidden edges':
            forbidden_row = re.fullmatch(r'\| `(rtdb-[\w-]+)` \| `([\w-]+)` \| (\S.*) \|', line)
            if forbidden_row:
                src, dst, reason = forbidden_row.groups()
                forbidden[(src, dst)] = reason
        if section == 'Logkeeper quarantine' and line.startswith('**Quarantined crates.**'):
            quarantined.update(re.findall(r'`(rtdb-[\w-]+)`', line))
        row = re.fullmatch(r'\| (normal|build|dev|path) \| `([^`]+)` \| `([^`]+)` \| `([^`]+)` \| (.+) \|', line)
        if row and section == 'Known violations':
            kind, src, dst, lane, reason = row.groups()
            key = (kind, src, dst)
            if key in violations:
                problems.append(f'{describe(key)} is listed twice in {TARGET.name}')
            violations[key] = (lane, reason)
    if layers != list(enumerate(BANDS, 1)):
        problems.append(f'layer order differs between {TARGET.name} and ideal.py')
    for src, dst in sorted(FORBIDDEN.keys() | forbidden.keys()):
        if FORBIDDEN.get((src, dst)) != forbidden.get((src, dst)):
            problems.append(f'forbidden {src} -> {dst} differs between {TARGET.name} and ideal.py')
    for name in sorted(LOG_CONTRACT_QUARANTINE ^ quarantined):
        problems.append(f'the Logkeeper quarantine of {name} differs between {TARGET.name} and ideal.py')
    for name in sorted(MAP.keys() | listed.keys()):
        if MAP.get(name) != listed.get(name):
            problems.append(f'{name} has a different layer in {TARGET.name} and ideal.py')
    for key in sorted(allowed.keys() | violations.keys()):
        if allowed.get(key) != violations.get(key):
            problems.append(f'{describe(key)} differs between {TARGET.name} and inversions.allow')
    return problems


def check_internal(target, consumers):
    """Hold other repositories, as far as `external-consumers` lists them, to the facades over the internal crates."""
    listed = set()
    section = None
    for line in target.splitlines():
        if line.startswith('## '):
            section = line[3:]
        if section == 'Internal crates' and line.startswith('**Internal to RTDB.**'):
            listed.update(re.findall(r'`(rtdb-[\w-]+)`', line))
    rows = {tuple(line.split('\t')[:2]) for line in consumers.splitlines() if line.strip() and not line.startswith('#')}
    used = {row for row in rows if row[0] in INTERNAL}
    problems = [f'internal {name} differs between {TARGET.name} and ideal.py' for name in sorted(INTERNAL ^ listed)]
    problems += [f'{repo} uses {name}, which is internal to RTDB: use the public RTDB client or embedded API'
                 for name, repo in sorted(used)]
    return problems


def check_conformance_manifest(manifest):
    if manifest['package'].get('publish') is False:
        return []
    return ['rtdb-conformance must explicitly set publish = false']


def check_value_surface(source):
    """Keep engine modules and the answer limit out of the public value crate, even without a new edge."""
    wire_modules = {
        'canonical', 'codec', 'database', 'ending', 'epoch_timestamp', 'error', 'errors', 'foreign', 'framing',
        'interval_step', 'lawful_keys', 'model', 'outcome', 'record_field', 'time', 'timestamp', 'timestamp_order',
        'valid_time',
    }
    declarations = re.findall(r'\b(?:mod|const)\s+(?:r#)?(\w+)', cg.blank(source))
    return [f'rtdb-value declares internal {name}' for name in sorted(set(declarations) - wire_modules)]


def resolved_metadata():
    return json.loads(subprocess.check_output(
        ['cargo', 'metadata', '--locked', '--format-version', '1'],
        cwd=REPO, text=True,
    ))


def declaration_problems(packages, locked):
    import third_party  # it reads the deciding crates of `purity`, which imports this module
    return check_lock_edges(packages, locked) + third_party.check(packages)


def check_main(meta=None):
    locked = tomllib.loads((REPO / 'Cargo.lock').read_text())['package']
    dependencies = tomllib.loads((REPO / 'Cargo.toml').read_text())['workspace']['dependencies']
    preflight = check_lock_pins(dependencies, locked) + check_lock_references(locked)
    if meta is None:
        # A stale lockfile prevents Cargo from returning even the direct declarations.
        preflight += declaration_problems(workspace(meta_from_manifests.metadata(REPO)), locked)
    for problem in preflight:
        print('crate-graph:', problem)
    if meta is None:
        if preflight:
            return 1
        meta = resolved_metadata()
    packages = workspace(meta)
    allowed = read_allow(ALLOW)
    found = inversions(packages) | forbidden_edges(packages, meta) | path_inversions(packages, REPO) | build_script_escapes(packages, REPO) | module_uses(packages, REPO)
    target = TARGET.read_text()
    problems = (check(packages, found, allowed) + check_doc(target, allowed) + check_internal(target, CONSUMERS.read_text())
                + check_conformance_manifest(tomllib.loads((REPO / 'rust/crates/conformance/Cargo.toml').read_text()))
                + check_value_surface((REPO / 'rust/crates/value/src/lib.rs').read_text())
                + declaration_problems(packages, locked) + stale_logkeeper_edges(packages)
                + port_feature_problems(packages))
    for problem in problems:
        print('crate-graph:', problem)
    return int(bool(preflight or problems))


if __name__ == '__main__':
    if not sys.argv[1:] or sys.argv[1:] == ['--check']:
        sys.exit(check_main())
    if sys.argv[1:] == ['--self-test']:
        sys.exit(subprocess.call([sys.executable, '-I', '-B', str(HERE / 'tools/test_ideal.py')]))
    if len(sys.argv) == 3 and sys.argv[1] == '--meta':
        meta_path = sys.argv[2]
        meta = json.load(sys.stdin) if meta_path == '-' else json.loads(Path(meta_path).read_text())
        sys.exit(check_main(meta))
    sys.exit('usage: ideal.py [--check | --meta FILE | --self-test]')
