"""purity.py: zero-allowance ambient-effect guard for RTDB's pure crates.

Production code in PURE crates (the Foundation, Index, and Query engine bands,
minus `rtdb-effects`) may not reach the async runtime, the file system, the
network, a thread sleep, a spawned thread, the process environment, a child
process, or ambient randomness.

Clock and pacing distinctions are enforced by types (`Witnessed`, `SystemTime`,
`WallClock`, `Monotonic`) and are not checked here. Test code (`#[test]`, `#[cfg(test)]`,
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
TEST_FEATURES = {'dst', 'testing', 'test-util', 'test-support'}
PURE = {
    name
    for name, band in ideal.MAP.items()
    if band in {'Foundation', 'Index', 'Query engine'}
} - {'rtdb-effects'}

EFFECTS = {
    'runtime': re.compile(
        r'(?<![A-Za-z0-9_])tokio\s*::|\buse\s+tokio\b|\b(?:async_std|smol)\s*::'
    ),
    'fs': re.compile(
        r'\bstd\s*::\s*fs\b|\buse\s+std\s*::\s*\{[^}]*\bfs\b|\bFile\s*::\s*(?:open|create)\b'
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
        r'\b(?:thread_rng|OsRng|getrandom)\b|\brand\s*::\s*(?:random|rng)\b'
    ),
}

ALL = re.compile('|'.join(f'(?P<{k}>{rx.pattern})' for k, rx in EFFECTS.items()))
HINT = re.compile(
    r'tokio|async_std|smol|std\s*::\s*(?:fs|net|env|process)|\{[^}]*\b(?:fs|net)\b|'
    r'File\s*::|Tcp|Udp|sleep|thread|rng|OsRng|getrandom|rand\s*::|env\s*::'
)


def is_test_region(region, feats):
    return region in (cg.TEST, cg.BUILD) or bool(set(feats) & TEST_FEATURES)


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


def check_file(crate_name, rel_path, source_file):
    """Return a list of (crate_name, rel_path, line, kind, snippet) violations."""
    if crate_name not in PURE:
        return []
    if is_test_region(source_file.region, source_file.features):
        return []

    rel = rel_path.replace(os.sep, '/')
    violations = []
    for m in matches(source_file.code):
        region, feats = source_file.region_at(m.start())
        if is_test_region(region, feats):
            continue
        kind = m.lastgroup
        line = source_file.line_of(m.start())
        snippet = m.group(0).replace('\n', ' ').strip()
        violations.append((crate_name, rel, line, kind, snippet))
    return violations


def scan(root, crates):
    violations = []
    for name in sorted(PURE):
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
            'runtime',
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
            'pure crate spawning a child process',
            'rtdb-fold-core',
            'rust/crates/fold-core/src/lib.rs',
            'pub fn leak() { let _ = std::process::Command::new("sh"); }\n',
            'process',
        ),
    ]

    positives = [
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
            'comment mentioning ambient effects in pure crate',
            'rtdb-value',
            'rust/crates/value/src/lib.rs',
            '// Pure crates never call std::env::var, File::open, std::thread::spawn, tokio::spawn, or rand::thread_rng.\npub fn ok() {}\n',
            cg.PROD,
            (),
        ),
    ]

    failures = []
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
        description='Zero-allowance ambient-effect guard for pure RTDB crates.',
    )
    ap.add_argument('--meta', help='path to cargo metadata JSON')
    ap.add_argument('--repo', default=REPO)
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument('--check', action='store_true', help='exit 1 on any production ambient effect in PURE')
    mode.add_argument('--print', action='store_true', help='print ambient-effect summary for PURE crates')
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
            f'PURITY: {len(violations)} ambient effects in {len(PURE)} pure crates: '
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
                f'purity: {rel}:{line}: forbidden {kind} effect in pure crate {crate} ({snippet})',
                file=sys.stderr,
            )
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
