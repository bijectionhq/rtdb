"""purity.py: ambient-effect guard for RTDB's pure crates, and clock guard for all below the roots.

Production code in PURE crates (the passive bands, Index, Query engine and Write resolution,
minus test support, `rtdb-effects` and the build-script helper `rtdb-wire-build`) may not reach the async runtime, the file system, the
network, a thread sleep, a spawned thread, the process environment, a child
process, or ambient randomness.

The DECIDING crates draw no ambient randomness and hold no hash map or hash set: a walk of one is in a
random order in each process, and their results reach log bytes, page names,
answers and replayed decisions. A lookup may stay hashed in a file that allows
`clippy::disallowed_types` with a reason. Clippy checks the scope of each allowance.

No crate below the roots may start a Tokio timer or read an OS clock, except the `CLOCK_READERS`:
time arrives as data or through the runtime port (`WallClock`, `Monotonic`). Which
clock a decision may use is enforced by types and is not checked here. A listed
reader that no longer reads a clock is itself a violation. The same crates draw every identity from the `Entropy` port
and start every task with `rtdb_effects::task::spawn`: only `rtdb-effects` names the runtime's own `spawn`.
HOST_ASSEMBLY names the two port constructors that bind a client or a dedicated executor to the host. Test code (`#[test]`, `#[cfg(test)]`,
`tests/`/`benches/`/`examples/`, `build.rs`) and test-only features are exempt.

usage:
  purity.py [--meta META] [--repo REPO] (--check | --print)
  purity.py --selftest
"""
import argparse
import collections
import os
import re
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg
import ideal

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
TEST_FEATURES = {'dst', 'testing', 'test-util', 'test-support', 'test-fixtures'}
PURE = {
    name
    for name, band in ideal.MAP.items()
    if band in ideal.PASSIVE | {'Index', 'Query engine', 'Write resolution'}
} - {'rtdb-effects', 'rtdb-wire-build'} - {f'rtdb-{name}' for name in ideal.TEST_SUPPORT}

HASH_ALLOWANCE = re.compile(
    r'#!?\s*\[\s*allow\s*\(\s*clippy::disallowed_types\s*,\s*reason\s*=\s*"[^"]+"\s*,?\s*\)\s*\]'
)

# The crates below the roots that still read an OS clock in production, and what each one reads it for.
CLOCK_READERS = {
    'rtdb-effects': 'implements the runtime port',
}
BELOW_ROOTS = {name for name, band in ideal.MAP.items() if band not in ideal.ROOTS}
# A split inherits deterministic ordering and the third-party ledger unless it only
# implements transport, host effects, test guidance or a build-time helper.
NON_DECIDING = {f'rtdb-{name}' for name in (
    'effects', 'guidance', 'net', 'outbound',
    's3', 'store-fs', 'telemetry', 'wire-build',
)}
DECIDING = BELOW_ROOTS - NON_DECIDING
# Only these storage implementations resolve paths (local log, log memory media,
# disk tiers, spill files and staged artefacts). The blob port may borrow an open File.
FILELESS_STORAGE = {name for name, band in ideal.MAP.items() if band == 'Storage and log'} - {
    'rtdb-local-log', 'rtdb-log', 'rtdb-read-tiers', 'rtdb-scratch', 'rtdb-unit-store',
}
CLOCKLESS = BELOW_ROOTS - set(CLOCK_READERS)
SCANNED = PURE | CLOCKLESS | DECIDING | {'rtdb-deploy'}
# The one crate below the roots that may reach the runtime's `spawn` and an ambient source of identities.
PORTS = {'rtdb-effects'}

# Only these individual constructors assemble host ports below the roots. The SDK opens a real
# connection, and the embedded log dispatches on its private runtime even inside another runtime.
HOST_ASSEMBLY = {
    ('rtdb-client', 'rust/crates/client/src/connections.rs'): re.compile(
        r'pub fn system\(\) -> Self \{\s*let effects = (rtdb_effects::system)::effects\(\);'
    ),
    ('rtdb-local-log', 'rust/crates/local-log/src/client.rs'): re.compile(
        r'let executor = \{\s*let _entered = runtime.enter\(\);\s*(rtdb_effects::system)::monotonic\(\)\s*\}'
    ),
}

# Address values are also in core::net. A mixed import still reaches the network API.
ADDRESS_TYPE = r'(?:IpAddr|Ipv[46]Addr|SocketAddr(?:V[46])?)\b'
ADDRESS_ONLY = re.compile(
    rf'\s*::\s*(?:{ADDRESS_TYPE}|\{{\s*{ADDRESS_TYPE}(?:\s*,\s*{ADDRESS_TYPE})*\s*,?\s*\}})'
)

EFFECTS = {
    # Before `runtime`, which matches the same path.
    'timer': re.compile(
        r'\b(?:use\s+)?tokio\s*::\s*(?:\{[^;]*?\b)?time\s*::\s*(?:\{[^}]*?\b)?(?:sleep(?:_until)?|timeout(?:_at)?|interval(?:_at)?)\b'
    ),
    'task_port': re.compile(r'\brtdb_effects\s*::\s*(?:\{[^;]*?\b)?task\b'),
    'runtime_access': re.compile(r'\bHandle\s*::\s*(?:try_)?current\b|\.\s*spawn(?:_local|_blocking)\s*\('),
    # A bare method can also be the injected task port, a JoinSet or a scoped thread.
    'spawn_method': re.compile(r'\.\s*spawn\s*\('),
    'spawn': re.compile(r'\btokio\s*::\s*(?:task\s*::\s*)?spawn(?:_local|_blocking)?\b|\buse\s+tokio\s*::[^;]*\bspawn(?:_local|_blocking)?\b'),
    'host_effects': re.compile(
        r'\b(?:rtdb_effects\s*::\s*(?:\{[^;]*?\b)?system|(?:logkeeper|bijection)_effects\s*::\s*(?:\{[^;]*?\b)?Host)\b'
    ),
    'identity': re.compile(r'\bUuid\s*::\s*(?:new_v[1467]|now_v[67])\b|\bSystemRandom\b'),
    'tokio_fs': re.compile(r'\b(?:use\s+)?tokio\s*::\s*(?:\{[^;]*?\b)?fs\b'),
    'runtime': re.compile(
        r'(?<![A-Za-z0-9_])tokio\s*::|\buse\s+tokio\b|\b(?:async_std|smol)\s*::'
    ),
    'fs': re.compile(
        r'\bstd\s*::\s*fs\b|\buse\s+std\s*::\s*\{[^}]*\bfs\b|\bFile\s*::\s*(?:open|create|options)\b'
    ),
    'net': re.compile(
        r'\bstd\s*::\s*net\b|\buse\s+std\s*::\s*\{[^}]*\bnet\b|\b(?:TcpStream|TcpListener|UdpSocket)\s*::'
    ),
    'sleep': re.compile(r'\bthread\s*::\s*sleep\b'),
    'thread': re.compile(r'\bthread\s*::\s*(?:spawn|Builder)\b'),
    'env': re.compile(
        r'\bstd\s*::\s*env\s*::\s*(?:var|vars|var_os|args|current_dir|temp_dir)\b|\benv\s*::\s*var(?:_os)?\s*\('
    ),
    'process': re.compile(r'\bstd\s*::\s*process\s*::\s*(?:Command|exit)\b'),
    'random': re.compile(
        r'\b(?:thread_rng|OsRng|getrandom|random_uuid_bytes|fill_random_bytes)\b|\brand\s*::\s*(?:random|rng)\b'
    ),
    'clock': re.compile(
        r'\b\w*(?:Instant|SystemTime)\s*::\s*now\b|\b(?:Utc|Local)\s*::\s*now\b|'
        r'\bUNIX_EPOCH\s*\.\s*elapsed\b|\bclock_gettime\b'
    ),
    'hash_order': re.compile(r'\b(?:Hash(?:Map|Set)|RandomState)\b'),
}

ALL = re.compile('|'.join(f'(?P<{k}>{rx.pattern})' for k, rx in EFFECTS.items()))
HINT = re.compile(
    r'rtdb_effects|logkeeper_effects|bijection_effects|system|Host|tokio|async_std|smol|std\s*::\s*(?:fs|net|env|process)|\{[^}]*\b(?:fs|net)\b|'
    r'File\s*::|Tcp|Udp|sleep|timeout|interval|random_uuid_bytes|fill_random_bytes|spawn|Handle|thread|rng|OsRng|getrandom|rand\s*::|env\s*::|'
    r'::\s*now\b|UNIX_EPOCH|clock_gettime|(?:Hash(?:Map|Set)|RandomState)|n[eo]w_v[1467]|SystemRandom'
)


def is_test_region(region, feats):
    return region in (cg.TEST, cg.BUILD) or bool(set(feats) & TEST_FEATURES)


def forbidden(crate_name):
    """The kinds of effect that production code of `crate_name` may not reach."""
    kinds = set(EFFECTS) - {'clock', 'hash_order'} if crate_name in PURE else set()
    if crate_name in BELOW_ROOTS - PORTS:
        kinds |= {'spawn', 'identity', 'runtime_access', 'host_effects'}
    if crate_name in FILELESS_STORAGE:
        kinds |= {'fs', 'tokio_fs'}
    if crate_name in DECIDING:
        kinds |= {'hash_order', 'random'}
    if crate_name in PURE or crate_name in CLOCKLESS or crate_name in DECIDING:
        kinds |= {'clock', 'timer'}
    return kinds


def matches(code):
    spans = []
    for h in HINT.finditer(code):
        lo, hi = max(0, h.start() - 300), min(len(code), h.end() + 50)
        if spans and lo <= spans[-1][1]:
            spans[-1][1] = max(spans[-1][1], hi)
        else:
            spans.append([lo, hi])
    for lo, hi in spans:
        yield from ALL.finditer(code, lo, hi)


def publication_barrier(code, match):
    """The local publication module imports fs and opens directories for sync on the caller's task."""
    if match.group().startswith('use ') and re.match(r'\s*::\s*\{\s*self\s*,\s*File\s*,\s*OpenOptions\s*\}', code[match.end():]):
        return True
    if not re.fullmatch(r'File\s*::\s*(?:open|options)', match.group()):
        return False
    sync = re.search(r'\bfn\s+sync_directory\s*\(', code)
    return sync is not None and sync.start() < match.start() < cg.item_end(code, sync.start())


def check_file(crate_name, rel_path, source_file):
    """Return a list of (crate_name, rel_path, line, kind, snippet) violations."""
    rel = rel_path.replace(os.sep, '/')
    kinds = forbidden(crate_name)
    # These modules retain tighter effect boundaries than their surrounding crates.
    if rel.startswith(('rust/crates/embedded/src/journal/contract/', 'rust/crates/pgwire/src/codec/')):
        kinds.update(EFFECTS)
    elif rel.startswith('rust/crates/writer/src/record_payload/'):
        kinds.update({'fs', 'tokio_fs'})
    elif rel.startswith('rust/crates/deploy/src/aws_dr/'):
        kinds.update({'spawn', 'identity', 'runtime_access', 'host_effects', 'hash_order', 'random', 'clock', 'timer'})
    if 'hash_order' in kinds and HASH_ALLOWANCE.search(source_file.attrs):
        kinds.discard('hash_order')
    if not kinds:
        return []
    if is_test_region(source_file.region, source_file.features):
        return []

    violations = []
    port = HOST_ASSEMBLY.get((crate_name, rel))
    assembly = port.search(source_file.code) if port else None
    for m in matches(source_file.code):
        if m.lastgroup not in kinds:
            continue
        if m.lastgroup == 'host_effects' and assembly and assembly.span(1) == m.span():
            continue
        if crate_name == 'rtdb-blob' and m.lastgroup == 'fs' and re.match(r'\s*::\s*File\s*[,;]', source_file.code[m.end():]):
            continue
        if (crate_name == 'rtdb-blob' and rel == 'rust/crates/blob/src/durable.rs'
                and m.lastgroup == 'fs' and publication_barrier(source_file.code, m)):
            continue
        if m.lastgroup == 'net' and ADDRESS_ONLY.match(source_file.code, m.end()):
            continue
        region, feats = source_file.region_at(m.start())
        if is_test_region(region, feats):
            continue
        kind = m.lastgroup
        line = source_file.line_of(m.start())
        snippet = m.group(0).replace('\n', ' ').strip()
        violations.append((crate_name, rel, line, kind, snippet))
    return violations


def reads_clock(source_file):
    return any(
        m.lastgroup == 'clock' and not is_test_region(*source_file.region_at(m.start()))
        for m in matches(source_file.code)
    )


def scan(root, crates):
    violations = []
    for name in sorted(CLOCK_READERS):
        c = crates.get(name)
        if c and not any(reads_clock(source) for source in c.files.values()):
            violations.append((name, os.path.relpath(__file__, root), 0, 'clock', 'CLOCK_READERS entry reads no clock'))
    for name in sorted(SCANNED):
        c = crates.get(name)
        if not c:
            continue
        for path in sorted(c.files):
            rel = os.path.relpath(path, root)
            violations.extend(check_file(name, rel, c.files[path]))
    return violations


def _check_snippet(crate_name, rel_path, source, region=cg.PROD, features=()):
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, 'sample.rs')
        with open(path, 'w') as fh:
            fh.write(source)
        sf = cg.SourceFile(path, region, features)
    return check_file(crate_name, rel_path, sf)


def selftest():
    mutants = [
        ('journal port reaching the runtime', 'rtdb-embedded', 'rust/crates/embedded/src/journal/contract/mod.rs',
         'use tokio::sync::Mutex;', 'runtime'),
        ('frame payload opening a file', 'rtdb-writer', 'rust/crates/writer/src/record_payload/mod.rs',
         'use std::fs::File;', 'fs'),
        ('witness adapter reading the clock', 'rtdb-deploy', 'rust/crates/deploy/src/aws_dr/witness_registers.rs',
         'fn now() { SystemTime::now(); }', 'clock'),
        (
            'writer spawning outside the seam',
            'rtdb-writer',
            'rust/crates/writer/src/lib.rs',
            'pub fn leak() { drop(tokio::task::spawn(async {})); }\n',
            'spawn',
        ),
        (
            'store naming an object by itself',
            'rtdb-store-fs',
            'rust/crates/store-fs/src/lib.rs',
            'pub fn leak() -> uuid::Uuid { uuid::Uuid::new_v4() }\n',
            'identity',
        ),
        (
            'identity holding the source of the library',
            'rtdb-identity',
            'rust/crates/identity/src/key.rs',
            'pub fn leak() { let _ = aws_lc_rs::rand::SystemRandom::new(); }\n',
            'identity',
        ),
        (
            'pure crate reading std::env::var',
            'rtdb-value',
            'rust/crates/value/src/lib.rs',
            'pub fn leak() -> Option<String> { std::env::var("HOME").ok() }\n',
            'env',
        ),
        (
            'pure crate opening std::fs::File',
            'rtdb-format',
            'rust/crates/format/src/lib.rs',
            'use std::fs::File;\npub fn leak(p: &str) { let _ = File::open(p); }\n',
            'fs',
        ),
        (
            'pure crate spawning a thread',
            'rtdb-query',
            'rust/crates/query/src/lib.rs',
            'pub fn leak() { let _ = std::thread::spawn(|| {}); }\n',
            'thread',
        ),
        (
            'pure crate sleeping a thread',
            'rtdb-plan',
            'rust/crates/plan/src/lib.rs',
            'pub fn leak() { std::thread::sleep(std::time::Duration::from_millis(1)); }\n',
            'sleep',
        ),
        (
            'pure crate spawning a tokio task',
            'rtdb-sql',
            'rust/crates/sql/src/lib.rs',
            'pub fn leak() { let _ = tokio::spawn(async {}); }\n',
            'spawn',
        ),
        (
            'pure crate calling rand::thread_rng',
            'rtdb-sql-indexes',
            'rust/crates/sql-indexes/src/lib.rs',
            'pub fn leak() { let _ = rand::thread_rng(); }\n',
            'random',
        ),
        (
            'pure crate opening std::net::TcpStream',
            'rtdb-columnar',
            'rust/crates/columnar/src/lib.rs',
            'pub fn leak() { let _ = std::net::TcpStream::connect("127.0.0.1:80"); }\n',
            'net',
        ),
        (
            'deciding crate walking a hash map',
            'rtdb-index',
            'rust/crates/index/src/lib.rs',
            'use imbl::HashMap;\npub fn leak(m: &HashMap<u8, u8>) -> Vec<u8> { m.keys().copied().collect() }\n',
            'hash_order',
        ),
        (
            'write-path crate allowing a hash set without a reason',
            'rtdb-tx',
            'rust/crates/tx/src/replay.rs',
            '#[allow(clippy::disallowed_types)]\npub struct Emitted(std::collections::HashSet<u8>);\n',
            'hash_order',
        ),
        (
            'pure crate spawning a child process',
            'rtdb-fold-core',
            'rust/crates/fold-core/src/lib.rs',
            'pub fn leak() { let _ = std::process::Command::new("sh"); }\n',
            'process',
        ),
        (
            'write-path crate reading std::time::Instant',
            'rtdb-writer',
            'rust/crates/writer/src/lib.rs',
            'use std::time::Instant as StdInstant;\npub fn leak() { let _ = StdInstant::now(); }\n',
            'clock',
        ),
        (
            'storage crate reading the runtime clock',
            'rtdb-reclaim-ledger',
            'rust/crates/reclaim-ledger/src/lib.rs',
            'pub fn leak() { let _ = tokio::time::Instant::now(); }\n',
            'clock',
        ),
        (
            'index crate reading std::time::SystemTime',
            'rtdb-catalog',
            'rust/crates/catalog/src/lib.rs',
            'pub fn leak() { let _ = std::time::SystemTime::now(); }\n',
            'clock',
        ),
        (
            'control-plane crate reading the epoch clock without now()',
            'rtdb-cell-membership',
            'rust/crates/cell-membership/src/lib.rs',
            'pub fn leak() { let _ = std::time::UNIX_EPOCH.elapsed(); }\n',
            'clock',
        ),
        (
            'data-plane crate reading chrono',
            'rtdb-session',
            'rust/crates/session/src/lib.rs',
            'pub fn leak() { let _ = chrono::Utc::now(); }\n',
            'clock',
        ),
    ]

    for source in ('rtdb_effects::task::spawn(work)', 'use rtdb_effects::{task::TaskGroup, plan};'):
        mutants.append((source, 'rtdb-fold-persisted', 'src/lib.rs', source, 'task_port'))
    for crate in ('rtdb-recovery-proof', 'rtdb-cell', 'rtdb-net'):
        for method in ('sleep', 'sleep_until', 'timeout', 'timeout_at', 'interval', 'interval_at'):
            mutants.append((f'{crate} uses {method}', crate, 'src/lib.rs', f'tokio::time::{method}(d);', 'timer'))
        mutants.append(('timer import', crate, 'src/lib.rs', 'use tokio::time::{Duration, timeout as wait};', 'timer'))
        mutants.append(('nested timer import', crate, 'src/lib.rs', 'use tokio::{sync::Notify, time::sleep};', 'timer'))
    for crate in ('rtdb-value', 'rtdb-trust'):
        for source in ('rand_core::OsRng', 'getrandom::fill(buf)', 'rtdb_effects::entropy::random_uuid_bytes()',
                       'use rtdb_effects::entropy::{fill_random_bytes as fill, uuid_from};'):
            mutants.append((source, crate, 'src/lib.rs', source, 'random'))
    mutants.append(('PostgreSQL codec opens a file', 'rtdb-pgwire', 'rust/crates/pgwire/src/codec/mod.rs',
                    'std::fs::File::open(path);', 'fs'))
    mutants.append(('executor method', 'rtdb-query', 'src/lib.rs', 'executor.spawn(work)', 'spawn_method'))
    mutants.append(('mixed address and listener import', 'rtdb-domain', 'src/lib.rs',
                    'use std::{fmt, net::{SocketAddr, TcpListener}};', 'net'))

    for source in ('tokio::task::spawn_blocking(f)', 'use tokio::task::{spawn_local, yield_now};'):
        mutants.append((source, 'rtdb-cell-registers', 'src/lib.rs', source, 'spawn'))
    mutants.append(('runtime handle', 'rtdb-unit-store', 'src/lib.rs', 'Handle::current()', 'runtime_access'))
    mutants.append(('pin release captures the ambient runtime', 'rtdb-client', 'rust/crates/client/src/database/pins.rs',
                    'tokio::runtime::Handle::try_current()', 'runtime_access'))
    mutants.append(('runtime probe', 'rtdb-blob', 'src/object.rs', 'tokio::runtime::Handle::try_current()', 'runtime_access'))
    for source, kind in [('std::fs::read(path)', 'fs'), ('tokio::fs::read(path).await', 'tokio_fs'),
                         ('use tokio::{sync, fs};', 'tokio_fs'), ('File::open(path)', 'fs')]:
        for crate in ('rtdb-blob', 'rtdb-keys', 'rtdb-dr-recovery', 'rtdb-store'):
            mutants.append((source, crate, 'src/object.rs', source, kind))
    for crate in ('rtdb-dr-recovery', 'rtdb-cell', 'rtdb-store-fs', 'rtdb-client', 'rtdb-local-log'):
        for source in ('rtdb_effects::system::entropy()', 'use rtdb_effects::{Effects, system as os};',
                       'logkeeper_effects::Host::new()', 'use logkeeper_effects::{Entropy, Host};',
                       'bijection_effects::Host::new()', 'use bijection_effects::{Entropy, Host};'):
            mutants.append((source, crate, 'src/lib.rs', source, 'host_effects'))
    durable = 'rust/crates/blob/src/durable.rs'
    directory_sync = 'fn sync_directory(path: &Path) { File::open(path); }'
    mutants += [
        ('directory open outside publication', 'rtdb-blob', 'rust/crates/blob/src/upload.rs', directory_sync, 'fs'),
        ('second open after sync', 'rtdb-blob', durable, directory_sync + ' fn load() { File::open(path); }', 'fs'),
        ('creation during sync', 'rtdb-blob', durable, directory_sync.replace('open', 'create'), 'fs'),
        ('async publication', 'rtdb-blob', durable, 'tokio::fs::read(path)', 'tokio_fs'),
    ]
    constructors = [
        ('rtdb-client', 'rust/crates/client/src/connections.rs',
         'pub fn system() -> Self { let effects = rtdb_effects::system::effects(); Self(effects) }'),
        ('rtdb-local-log', 'rust/crates/local-log/src/client.rs',
         'let executor = { let _entered = runtime.enter(); rtdb_effects::system::monotonic() };'),
    ]
    for crate, path, source in constructors:
        mutants.append(('second host draw', crate, path, source + ' rtdb_effects::system::entropy()', 'host_effects'))
    for crate in ('rtdb-unit-store', 'rtdb-cell-records'):
        mutants.append(('random hasher', crate, 'src/lib.rs', 'RandomState::new()', 'hash_order'))

    positives = [
        ('host port', 'rtdb-effects', 'src/system.rs', 'logkeeper_effects::Host::new()', cg.PROD, ()),
        ('test helper', 'rtdb-store', 'src/lib.rs',
         '#[cfg(any(test, feature = "test-support"))] fn helper() { rtdb_effects::system::monotonic(); }', cg.PROD, ()),
        ('directory sync', 'rtdb-blob', durable, 'use std::{fs::{self, File, OpenOptions}}; ' + directory_sync, cg.PROD, ()),
        ('Windows directory sync', 'rtdb-blob', durable, directory_sync.replace('open(path)', 'options()'), cg.PROD, ()),
        ('borrowed file', 'rtdb-blob', 'src/profile.rs', 'use std::fs::File;', cg.PROD, ()),

        ('address group', 'rtdb-domain', 'src/lib.rs', 'use std::{fmt, net::{SocketAddr, SocketAddrV6}};', cg.PROD, ()),
        ('address value', 'rtdb-domain', 'src/lib.rs', 'fn parse(addr: std::net::IpAddr) {}', cg.PROD, ()),
        ('injected timer', 'rtdb-database', 'src/lib.rs', 'clock.sleep_until(deadline).await;', cg.PROD, ()),
        ('runtime timer port', 'rtdb-effects', 'src/lib.rs', 'tokio::time::sleep(delay).await;', cg.PROD, ()),
        (
            'pure crate #[test] function',
            'rtdb-value',
            'rust/crates/value/src/lib.rs',
            '#[test]\nfn t() { let _ = std::fs::File::open("x"); }\n',
            cg.PROD,
            (),
        ),
        (
            'pure crate #[cfg(test)] block',
            'rtdb-value',
            'rust/crates/value/src/lib.rs',
            (
                '#[cfg(test)]\nmod tests {\n    fn t() {\n'
                '        let _ = std::env::var("X");\n'
                '        let _ = std::fs::File::open("x");\n'
                '        let _ = std::thread::spawn(|| {});\n'
                '        let _ = tokio::spawn(async {});\n'
                '        let _ = rand::thread_rng();\n'
                '    }\n}\n'
            ),
            cg.PROD,
            (),
        ),
        (
            'pure crate #[cfg(feature = "testing")] helper',
            'rtdb-query',
            'rust/crates/query/src/lib.rs',
            '#[cfg(feature = "testing")]\npub fn helper() { let _ = std::env::var("X"); let _ = tokio::spawn(async {}); }\n',
            cg.PROD,
            (),
        ),
        (
            'pure crate integration test target',
            'rtdb-sql',
            'rust/crates/sql/tests/it.rs',
            'fn t() { let _ = std::fs::File::open("x"); let _ = rand::thread_rng(); }\n',
            cg.TEST,
            (),
        ),
        (
            'crate outside DECIDING holding a hash map',
            'rtdb-net',
            'rust/crates/net/src/lib.rs',
            'use std::collections::HashMap;\npub fn count(m: &HashMap<u8, u8>) -> usize { m.len() }\n',
            cg.PROD,
            (),
        ),
        (
            'deciding crate allowing a hashed lookup with a reason',
            'rtdb-query-operators',
            'rust/crates/query-operators/src/keys/batch.rs',
            '#![allow(clippy::disallowed_types, reason = "never walked")]\nuse std::collections::HashMap;\n',
            cg.PROD,
            (),
        ),
        (
            'rtdb-effects excluded from PURE',
            'rtdb-effects',
            'rust/crates/effects/src/deterministic.rs',
            'pub fn run() { let _ = tokio::runtime::Builder::new_current_thread(); }\n',
            cg.PROD,
            (),
        ),
        (
            'non-pure root crate allowed to read env and spawn',
            'rtdb-host',
            'rust/crates/host/src/lib.rs',
            'pub fn boot() { let _ = std::env::var("X"); let _ = tokio::spawn(async {}); }\n',
            cg.PROD,
            (),
        ),
        (
            'reads through the runtime port, and an order that is no clock',
            'rtdb-writer',
            'rust/crates/writer/src/lib.rs',
            'pub fn ok(m: &dyn Monotonic) { let _ = m.now(); let _ = HeldSince::now(m); let _ = Observed::now(); }\n',
            cg.PROD,
            (),
        ),
        (
            'storage crate may use the async runtime',
            'rtdb-reclaim-ledger',
            'rust/crates/reclaim-ledger/src/lib.rs',
            'pub fn ok() { let _ = tokio::sync::Notify::new(); }\n',
            cg.PROD,
            (),
        ),
        (
            'clock read in a test of a clockless crate',
            'rtdb-writer',
            'rust/crates/writer/src/lib.rs',
            '#[cfg(test)]\nmod tests {\n    fn t() { let _ = std::time::Instant::now(); }\n}\n',
            cg.PROD,
            (),
        ),
        (
            'the one place that starts a task',
            'rtdb-effects',
            'rust/crates/effects/src/task.rs',
            'pub fn ok() { let _ = tokio::spawn(async {}); }\n',
            cg.PROD,
            (),
        ),
        (
            'listed clock reader',
            'rtdb-effects',
            'rust/crates/effects/src/system.rs',
            'pub fn ok() { let _ = tokio::time::Instant::now(); }\n',
            cg.PROD,
            (),
        ),
        (
            'comment mentioning ambient effects in pure crate',
            'rtdb-value',
            'rust/crates/value/src/lib.rs',
            '// Pure crates never call std::env::var, File::open, std::thread::spawn, tokio::spawn, or rand::thread_rng.\npub fn ok() {}\n',
            cg.PROD,
            (),
        ),
    ]

    for crate, path, source in constructors:
        positives.append(('host constructor', crate, path, source, cg.PROD, ()))

    failures = []
    # Each split inherits both constraints, even if a future change moves it to another band.
    for crate in (
        'rtdb-cell-ingress', 'rtdb-cell-custody', 'rtdb-pool-feed', 'rtdb-dr-export',
        'rtdb-writer-index', 'rtdb-writer-retention', 'rtdb-writer',
    ):
        if crate not in DECIDING or crate not in CLOCKLESS:
            failures.append(f'{crate} must remain deciding and clockless')

    for label, crate_name, rel_path, source, expected_kind in mutants:
        hits = _check_snippet(crate_name, rel_path, source)
        if not any(kind == expected_kind for _, _, _, kind, _ in hits):
            failures.append(f'mutant survived ({expected_kind}): {label} -> {hits}')

    for label, crate_name, rel_path, source, region, feats in positives:
        hits = _check_snippet(crate_name, rel_path, source, region=region, features=feats)
        if hits:
            failures.append(f'false positive on {label}: {hits}')

    if failures:
        for msg in failures:
            print(f'purity selftest: {msg}', file=sys.stderr)
        return 1

    print(f'purity: selftest passed ({len(mutants)} mutants killed, {len(positives)} controls clean)')
    return 0


def main(argv=None, loaded=None):
    ap = argparse.ArgumentParser(
        prog='purity.py',
        description='Ambient-effect guard for pure RTDB crates, and clock guard for every crate below the roots.',
    )
    ap.add_argument('--meta', help='path to cargo metadata JSON')
    ap.add_argument('--repo', default=REPO)
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument('--check', action='store_true', help='exit 1 on any forbidden production effect')
    mode.add_argument('--print', action='store_true', help='print a summary of the forbidden effects')
    mode.add_argument('--selftest', action='store_true', help='run built-in mutant and control checks')
    args = ap.parse_args(argv)

    if args.selftest:
        return selftest()

    if loaded is None:
        _, root, crates = cg.load(args.meta or cg.workspace_meta(args.repo))
    else:
        root, crates = loaded

    violations = scan(root, crates)
    if args.print:
        by_kind = collections.Counter(kind for _, _, _, kind, _ in violations)
        by_crate = collections.Counter(crate for crate, _, _, _, _ in violations)
        print(
            f'PURITY: {len(violations)} forbidden effects in {len(SCANNED)} crates: '
            + ', '.join(f'{k} {by_kind[k]}' for k in EFFECTS if by_kind[k])
        )
        if by_crate:
            print('  by crate: ' + ', '.join(f'{c} {k}' for c, k in by_crate.most_common()))
        for crate, rel, line, kind, snippet in violations:
            print(f'  {rel}:{line}: {kind} in {crate} ({snippet})')
        return 0

    if violations:
        for crate, rel, line, kind, snippet in violations:
            print(
                f'purity: {rel}:{line}: forbidden {kind} effect in {crate} ({snippet})',
                file=sys.stderr,
            )
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
