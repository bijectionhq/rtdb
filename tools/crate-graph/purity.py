"""purity.py: effects in the crates IDEAL §13 wants pure, and clock reads in the kernel, serving and adapter crates.

usage: purity.py [--meta META] [--allow PATH] [--pacing-allow PATH] (--print | --write | --write-moves | --check)

purity  In the PURE crates (the base, value and compatibility primitives, columnar, format and trie, the fold, plan,
        expr, sql, xtql, query and the side indexes), production code may not reach the runtime, the file system,
        the network, the clock, a sleep, a thread, the environment or ambient randomness (EFFECTS).
clock   In the kernel and adapter crates, production code may not read the node's
        clock: deadlines and holds take witnessed time, and drift_micros is an ordering hint only.
pacing  In the same crates, each read of the runtime clock, `tokio::time::Instant::now`, which tests and the simulator
        pause and advance. Only pacing may read it; dev/doc/clock-audit.md says what each read paces, and
        `runtime-clock.allow` holds the counts, so a new read is recorded and reviewed like a node-clock read.
The serving crates and the database writer, erasure and cell crates use injected clock ports.
They cannot add entries to either clock allowlist.
Test code and the test-only features are skipped. `purity.allow` (and `runtime-clock.allow` for pacing) holds today's
counts, one `check<TAB>file<TAB>kind<TAB>count` per line; `--check` fails when a file has more of a kind than it lists, and reports the counts that fell, which
`--write` records. After moving files, `--write-moves` re-records the allowlist only if no crate's total of any kind
rose, so a move cannot launder a new effect. A crate directory that is gone, and whose allowlisted files all reappear at
the same paths under one other crate directory, counts as renamed to it.
"""
import argparse, collections, os, re, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
TEST_FEATURES = {'dst', 'testing', 'test-util', 'test-support'}
PURE = ['rtdb-index-catalog', 'rtdb-index-writer', 'rtdb-base', 'rtdb-types', 'rtdb-text', 'rtdb-affinity', 'rtdb-temporal', 'rtdb-lineage', 'rtdb-java-date', 'rtdb-observe', 'rtdb-columnar',
        'rtdb-format', 'rtdb-trie', 'rtdb-fold', 'rtdb-plan', 'rtdb-expr', 'rtdb-sql', 'rtdb-xtql', 'rtdb-query',
        'rtdb-query-aggregate',
        'rtdb-query-columnar',
        'rtdb-query-functions',
        'rtdb-query-cursor',
        'rtdb-query-operators',
        'rtdb-query-set-keys',
        'rtdb-query-accelerate',
        'rtdb-query-scan',
        'rtdb-query-system',
        'rtdb-search', 'rtdb-vector', 'rtdb-spatial', 'rtdb-resolve']
# The kernel crates of the log, store, keys, fold, writer, erasure and cell bands that are not in PURE (whose clock
# reads the purity check already counts). The backend leaves (s3, gcs, azure, kafka, pg-source) may read the node's
# clock for retries and backoff, and are not here.
KERNEL = ['rtdb-logkeeper', 'rtdb-directory', 'rtdb-storage', 'rtdb-crypt', 'rtdb-index', 'rtdb-index-snapshot', 'rtdb-index-live', 'rtdb-index-artefact', 'rtdb-index-meta', 'rtdb-index-mask', 'rtdb-index-io',
          'rtdb-ordered-index', 'rtdb-maintenance', 'rtdb-tx', 'rtdb-writer', 'rtdb-log', 'rtdb-reclaim', 'rtdb-erasure', 'rtdb-host', 'rtdb-cell', 'rtdb-edge']
INJECTED = {
    'rtdb-node', 'rtdb-cell', 'rtdb-multi', 'rtdb-flight-sql', 'rtdb-pgwire', 'rtdb-host',
    'rtdb-edge', 'rtdb-tx', 'rtdb-writer', 'rtdb-erasure',
}
CLOCK_CHECKED = set(KERNEL) | INJECTED | {'rtdb-adapter'}
INJECTED_DIRS = {name.removeprefix('rtdb-') for name in INJECTED} - {'host'} | {'multi-cli'}
CLOCK_COMPOSITION = {
    'rust/crates/node/src/runtime_clock.rs': 'process_clock',
    'rust/crates/multi-cli/src/main.rs': 'run',
}
TEST_ITEM = re.compile(r'#\s*\[\s*(?:tokio\s*::\s*)?test(?:\([^\]]*\))?\s*\]')
CLOCK_ALIAS = re.compile(r'\b(Instant|SystemTime|Utc|Local|OffsetDateTime|SystemClock|ProcessClock)\s+as\s+(\w+)')
CLOCK = re.compile(r'\b(?<!tokio::time::)(?:SystemTime|Instant|Utc|Local)\s*::\s*now\b|\bOffsetDateTime\s*::\s*now_(?:utc|local)\b')
EFFECTS = {
    'runtime': re.compile(r'(?<![A-Za-z0-9_])tokio\s*::|\buse\s+tokio\b|\b(?:async_std|smol)\s*::'),
    'fs': re.compile(r'\bstd\s*::\s*fs\b|\buse\s+std\s*::\s*\{[^}]*\bfs\b|\bFile\s*::\s*(?:open|create)\b'),
    'net': re.compile(r'\bstd\s*::\s*net\b|\buse\s+std\s*::\s*\{[^}]*\bnet\b|\b(?:TcpStream|TcpListener|UdpSocket)\s*::'),
    'clock': CLOCK,
    'sleep': re.compile(r'\bthread\s*::\s*sleep\b'),
    'thread': re.compile(r'\bthread\s*::\s*(?:spawn|Builder)\b'),
    'env': re.compile(r'\bstd\s*::\s*env\s*::\s*(?:var|vars|var_os|args|current_dir|temp_dir)\b|\benv\s*::\s*var(?:_os)?\s*\('),
    'process': re.compile(r'\bstd\s*::\s*process\s*::\s*(?:Command|exit)\b'),
    'random': re.compile(r'\b(?:thread_rng|OsRng|getrandom)\b|\brand\s*::\s*(?:random|rng)\b'),
}

ALL = re.compile('|'.join(f'(?P<{k}>{rx.pattern})' for k, rx in EFFECTS.items()))
PACING = re.compile(r'\btokio\s*::\s*time\s*::\s*Instant\s*::\s*now\b')
KERNEL_CLOCKS = re.compile(f'(?P<pacing>{PACING.pattern})|(?P<clock>{CLOCK.pattern})')

# Every match of ALL contains a match of HINT and starts at most 300 characters before it, so ALL only has to run
# around HINT's matches; a whole-file scan with ALL is ten times slower.
HINT = re.compile(r'tokio|async_std|smol|std\s*::\s*(?:fs|net|env|process)|\{[^}]*\b(?:fs|net)\b|File\s*::|Tcp|Udp|'
                  r'::\s*now|sleep|thread|rng|OsRng|getrandom|rand\s*::|env\s*::')


def matches(rx, code):
    spans = []
    for h in HINT.finditer(code):
        lo, hi = max(0, h.start() - 300), min(len(code), h.end() + 50)
        if spans and lo <= spans[-1][1]: spans[-1][1] = max(spans[-1][1], hi)
        else: spans.append([lo, hi])
    for lo, hi in spans:
        yield from rx.finditer(code, lo, hi)


def injected_clock_reads(file, path):
    clocks = {kind: {kind} for kind in ('Instant', 'SystemTime', 'Utc', 'Local', 'OffsetDateTime', 'SystemClock', 'ProcessClock')}
    for kind, alias in CLOCK_ALIAS.findall(file.code):
        clocks[kind].add(alias)

    def names(*kinds):
        return '(?:' + '|'.join(sorted(set().union(*(clocks[kind] for kind in kinds)))) + ')'

    elapsed = r'\.\s*elapsed\s*\('
    monotonic = rf'\b{names("Instant")}\s*::\s*now\b|{elapsed}'
    wall = (rf'\b{names("SystemTime", "Utc", "Local")}\s*::\s*now\b'
            rf'|\b{names("OffsetDateTime")}\s*::\s*now_(?:utc|local)\b'
            rf'|\b{names("SystemClock")}\s*\.\s*(?:now|unix_millis|query_instant|monotonic_micros)\b'
            rf'|\b(?:new|now)\s*\(\s*&?\s*(?:\w+\s*::\s*)*{names("SystemClock")}\b'
            r'|\bprocess_monotonic_micros\s*\(')
    source = rf'\b{names("ProcessClock")}\b|\bprocess_clock\s*\('
    pattern = re.compile(f'(?P<pacing>{monotonic}|{source})|(?P<clock>{wall})')
    tests = [(m.start(), cg.item_end(file.code, m.end())) for m in TEST_ITEM.finditer(file.code)]
    injection = CLOCK_COMPOSITION.get(path)
    body = re.search(rf'\bfn\s+{injection}\s*\([^{{]*\{{', file.code) if injection else None
    end = cg.match_close(file.code, body.end() - 1, '{', '}') if body else 0
    for hit in pattern.finditer(file.code):
        if any(start <= hit.start() < stop for start, stop in tests):
            continue
        if body and body.start() <= hit.start() < end and re.fullmatch(source, hit.group()):
            continue
        yield hit


def counts(crates, repo):
    """{(check, file, kind): (count, [line numbers])} over production code."""
    out = collections.defaultdict(lambda: [0, []])
    for n in sorted(set(PURE) | set(CLOCK_CHECKED)):
        c = crates.get(n)
        if not c: continue
        for p, f in sorted(c.files.items()):
            if f.region in (cg.TEST, cg.BUILD) or set(f.features) & TEST_FEATURES: continue
            rel = os.path.relpath(p, repo)
            rx = ALL if n in PURE else KERNEL_CLOCKS
            sites = injected_clock_reads(f, rel) if n in INJECTED else matches(rx, f.code)
            for m in sites:
                region, feats = f.region_at(m.start())
                if region in (cg.TEST, cg.BUILD) or set(feats) & TEST_FEATURES: continue
                kind = m.lastgroup
                hits = (([('purity', kind)] if n in PURE else []) + ([('clock', 'clock')] if n in CLOCK_CHECKED and kind == 'clock' else [])
                        + ([('pacing', 'runtime-clock')] if n in CLOCK_CHECKED and kind == 'pacing' else []))
                for check, k in hits:
                    e = out[(check, rel, k)]; e[0] += 1; e[1].append(f.line_of(m.start()))
    return dict(out)


def read_allow(*paths):
    allowed = {}
    for path in paths:
        if not os.path.exists(path): continue
        for line in open(path):
            if line.startswith('#') or not line.strip(): continue
            check, f, kind, k = line.rstrip('\n').split('\t')
            allowed[(check, f, kind)] = int(k)
    return allowed


def totals(found):
    t = collections.Counter()
    for (check, _, kind), (k, _) in found.items(): t[check] += k; t[f'{check}.{kind}'] += k
    return t


def renamed_crates(before, after, repo):
    """{old crate directory: new} for each allowlisted crate directory that is gone and whose files all reappear, at
    the same path inside the crate, under exactly one directory the allowlist did not name."""
    out, was, now = {}, {f.split('/')[2] for f in before}, {f.split('/')[2] for f in after}
    for old in was - now:
        if os.path.exists(os.path.join(repo, 'rust', 'crates', old)): continue
        inner = {f.split('/', 3)[3] for f in before if f.split('/')[2] == old}
        homes = {c for c in now - was
                 if inner <= {f.split('/', 3)[3] for f in after if f.split('/')[2] == c}}
        if len(homes) == 1: out[old] = homes.pop()
    return out


def main(argv=None, loaded=None):
    ap = argparse.ArgumentParser(prog='purity.py')
    ap.add_argument('--meta'); ap.add_argument('--repo', default=REPO)
    ap.add_argument('--allow', default=os.path.join(HERE, 'purity.allow'))
    ap.add_argument('--pacing-allow')
    mode = ap.add_mutually_exclusive_group(required=True)
    for x in ('--print', '--write', '--write-moves', '--check'): mode.add_argument(x, action='store_true')
    a = ap.parse_args(argv)
    pacing_allow = a.pacing_allow or os.path.join(os.path.dirname(a.allow), 'runtime-clock.allow')
    if loaded is None: loaded = cg.load(a.meta or cg.workspace_meta(a.repo))[1:]
    found = counts(loaded[1], a.repo)
    t = totals(found)
    if a.print:
        print(f"PURITY: {t['purity']} effects in {len(PURE)} pure crates: " +
              ', '.join(f'{k} {t["purity." + k]}' for k in EFFECTS if t['purity.' + k]))
        by_crate = collections.Counter()
        for (check, f, kind), (k, _) in found.items():
            if check == 'purity': by_crate[f.split('/')[2]] += k
        print('  by crate: ' + ', '.join(f'{c} {k}' for c, k in by_crate.most_common()))
        print(f"CLOCK: {t['clock']} reads of the node's clock in {len(CLOCK_CHECKED)} clock-checked crates")
        by_crate = collections.Counter()
        for (check, f, kind), (k, _) in found.items():
            if check == 'clock': by_crate[f.split('/')[2]] += k
        print('  by crate: ' + ', '.join(f'{c} {k}' for c, k in by_crate.most_common()))
        print(f"RUNTIME CLOCK (pacing): {t['pacing']} reads of tokio's clock in {len(CLOCK_CHECKED)} clock-checked crates")
        by_crate = collections.Counter()
        for (check, f, kind), (k, _) in found.items():
            if check == 'pacing': by_crate[f.split('/')[2]] += k
        print('  by crate: ' + ', '.join(f'{c} {k}' for c, k in by_crate.most_common()))
        for check in ('purity', 'clock', 'pacing'):
            print(f'\n{check.upper()} sites:')
            for (c, f, kind), (k, lines) in sorted(found.items()):
                if c == check: print(f'  {f} {kind} {k}: lines {", ".join(map(str, lines[:12]))}')
        return 0
    injected = {key for key in found if key[1].split('/')[2] in INJECTED_DIRS}
    if injected and (a.write or a.write_moves):
        for _, path, kind in sorted(injected):
            print(f'purity: {path}: {kind} must use the injected host clock')
        return 1
    if a.write_moves:
        allowed = read_allow(a.allow, pacing_allow)
        renamed = renamed_crates({f for _, f, _ in allowed}, {f for _, f, _ in found}, a.repo)
        def per_crate(entries, renamed={}):
            t = collections.Counter()
            for (check, f, kind), k in entries:
                c = f.split('/')[2]
                t[(check, renamed.get(c, c), kind)] += k
            return t
        before = per_crate(allowed.items(), renamed)
        after = per_crate((key, k) for key, (k, _) in found.items())
        rose = sorted((key, before[key], k) for key, k in after.items() if k > before[key])
        if rose:
            for (check, crate, kind), b, k in rose: print(f'purity: {check} {kind} in {crate} rose from {b} to {k}; a move may not add one')
            return 1
    if a.write or a.write_moves:
        with open(a.allow, 'w') as out:
            out.write('# Effects in pure crates and node-clock reads in kernel crates that predate purity.py --check.\n'
                      '# check<TAB>file<TAB>kind<TAB>count; counts only fall. Regenerate with purity.py --write.\n')
            for key, (k, _) in sorted(found.items()):
                if key[0] != 'pacing': out.write('\t'.join(key) + f'\t{k}\n')
        with open(pacing_allow, 'w') as out:
            out.write('# Runtime-clock (tokio::time::Instant::now) reads in kernel crates, each pacing work or cutting a lease short;\n'
                      '# dev/doc/clock-audit.md says which. check<TAB>file<TAB>kind<TAB>count; counts only fall. Regenerate with purity.py --write.\n')
            for key, (k, _) in sorted(found.items()):
                if key[0] == 'pacing': out.write('\t'.join(key) + f'\t{k}\n')
        print(f"purity: allowlisted {t['purity']} effects, {t['clock']} clock reads and {t['pacing']} runtime-clock reads"); return 0
    allowed = read_allow(a.allow, pacing_allow)
    over = sorted((key, k, lines) for key, (k, lines) in found.items() if key in injected or k > allowed.get(key, 0))
    fell = sum(k - found.get(key, (0,))[0] for key, k in allowed.items() if found.get(key, (0,))[0] < k)
    if fell: print(f'purity: {fell} allowlisted effects or clock reads are gone; lower purity.allow with purity.py --write')
    if not over: return 0
    for (check, f, kind), k, lines in over:
        if (check, f, kind) in injected:
            print(f'purity: {f}: {k} ambient {kind} reads; use the injected host clock (lines {", ".join(map(str, lines))})')
            continue
        scope = 'an adapter crate' if f.startswith('rust/crates/adapter/') else 'a kernel crate'
        what = (f'{kind} effect in a pure crate' if check == 'purity'
                else f"read of the runtime clock in {scope}; pacing or a lease only, recorded in dev/doc/clock-audit.md" if check == 'pacing'
                else f"read of the node's clock in {scope}; use witnessed time")
        print(f'purity: {f}: {k - allowed.get((check, f, kind), 0)} new {what} (lines {", ".join(map(str, lines))})')
    return 1


if __name__ == '__main__':
    sys.exit(main())
