"""stalerefs.py: references from the prose and proof trees to paths, crates and modules that no longer exist.

usage: stalerefs.py [--meta META] [--repo REPO] (--print | --count | --check)

Scans the tracked files under SCOPES, except the dated records under ARCHIVE_ROOTS and deregistered
Verus harnesses, which cite the tree as it stood when they were written.
A reference is stale when it does not resolve:
  path     a token whose first segment is a top-level entry of the repository (`rust/crates/log/src/head.rs`,
           `dev/doc/gc.allium`), or `crates/...` (read as `rust/crates/...`), or a `./` or `../` link resolved from
           the referring file; a `:line` or `#anchor` suffix is dropped, and tokens with glob or template characters
           are skipped
  module   `rtdb_<crate>::a::b`: the crate must be a workspace crate, each leading segment that is not a module of it
           must be an item some file of that crate declares or re-exports, and resolution stops at the first item
Each distinct (referring file, stale reference) pair counts once.
`--check` fails above the committed count in `stale-refs.baseline`.
`--count` prints the current count for lowering the baseline after a sweep.
"""
import argparse, ast, collections, hashlib, json, os, re, subprocess, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
BASELINE = 'tools/crate-graph/stale-refs.baseline'
SCOPES = ['verification', 'spec', 'dev/architecture', 'docs']
ARCHIVE_ROOTS = ('dev/architecture/archive/', 'verification/kernel/', 'verification/results/', 'verification/rtdb/evidence/')
TEXT = re.compile(r'\.(md|mdx|adoc|allium|txt|json|cfg|lean|tla|rs|toml|yaml|yml|sh|py|java|clj|kts|astro|ts|mjs|edn)$')
PATH = re.compile(r'(?<![\w./@$:-])((?:\.{1,2}/)+[\w.-]+(?:/[\w.@+-]+)*/?|[A-Za-z0-9_][\w.-]*(?:/[\w.@+-]+)+/?)')
SKIP = re.compile(r'[*{}<>$%|\\]|\.\.\.|^\d')
GENERATED = ('rust/target', 'target/', 'build/', 'node_modules', '.gradle', '/.astro/')
LINK_SUFFIXES = ('', '.md', '.mdx', '.adoc', '.astro', '.ts', '.js', '/index.md', '/index.mdx')
MODREF = re.compile(r'\brtdb_([a-z][a-z0-9_]*)((?:::[A-Za-z_][A-Za-z0-9_]*)+)')
DECLARED = re.compile(rf'\b(?:fn|struct|enum|trait|type|const(?!\s+(?:unsafe\s+)?fn\b)|static|mod|union|macro_rules!)\s+({cg.IDENT})|\bas\s+({cg.IDENT})\s*[;,}}]')
PINNED_PROJECTIONS = {}
BIJECTION_PROJECTIONS = set()
# Paths in the Logkeeper repository's layout: its pinned Lake dependency and the vendored link runner's default package.
LOGKEEPER_PATHS = {
    'verification/logkeeper_sources.py': {'contracts/iam.json', 'verification/rtdb/.lake/packages/logkeeper'},
    'verification/rtdb/lakefile.lean': {'verification/lean'},
    'verification/rtdb/lake-manifest.json': {'verification/lean'},
    'verification/rtdb/link/vendor/run.py': {'verification/lean'},
}
IN_PLACE = ('verification/in_place.json', 'verification/in_place_verified.json')
VERIFIED = IN_PLACE[1]
# A dependency area selects contracts from the export that Logkeeper publishes at the pinned revision.
LOGKEEPER_EXPORT = 'contracts/foreign_contracts.json'
DEPENDENCY_AREA = re.compile(r'verification/rtdb/dependencies/[^/]+/area\.json')
RELATIVE_BASES = {
    # gate.py runs the oracle with the Lake project as its working directory.
    'verification/rtdb/oracle/Main.lean': 'verification/rtdb',
}


def tracked(repo):
    out = subprocess.run(['git', 'ls-files', '-z', '--'] + SCOPES, cwd=repo, capture_output=True, check=True).stdout
    files = [p for p in out.decode().split('\0') if p and TEXT.search(p) and not p.startswith(ARCHIVE_ROOTS)]
    area_prefix = 'verification/verus/'
    archives = {
        os.path.dirname(p) + '/' for p in files
        if p.startswith(area_prefix) and p.endswith('/proof.rs')
        and p.count('/') == 3 and not os.path.isfile(os.path.join(repo, os.path.dirname(p), 'area.json'))
    }
    return sorted(p for p in files if not p.startswith(tuple(archives)))


def crate_index(crates):
    """{lib name: (module tuples, declared and re-exported names)} for the workspace crates."""
    idx = {}
    for n, c in crates.items():
        libdir = next((os.path.dirname(t['src_path']) for t in c.pkg['targets'] if 'lib' in t['kind'] or 'proc-macro' in t['kind']), None)
        mods, names = {()}, set()
        for p, f in c.files.items():
            if libdir and p.startswith(libdir + os.sep):
                rel = os.path.splitext(os.path.relpath(p, libdir))[0].split(os.sep)
                if rel[-1] == 'mod': rel = rel[:-1]
                if rel != ['lib']: mods.add(tuple(rel))
            for m in DECLARED.finditer(f.code): names.add(m.group(1) or m.group(2))
            for u in re.finditer(r'\bpub(?:\s*\([^)]*\))?\s+use\s+([^;]*);', f.code): names.update(re.findall(cg.IDENT, u.group(1)))
        mods |= {m[:k] for m in mods for k in range(len(m))}
        idx[c.lib_name] = (mods, names)
    return idx


def module_stale(lib, segs, idx, known_modules):
    lib = f'rtdb_{lib}'
    if lib not in idx:
        return lib not in known_modules  # a module named like a crate, e.g. rtdb_types::rtdb_v1 cited as rtdb_v1::Basis
    mods, names = idx[lib]
    cur = ()
    for s in segs:
        if cur + (s,) in mods: cur += (s,); continue
        return s not in names
    return False


def without_fixture_code(rel, text):
    """The verification runners construct deliberately missing paths in temporary fixtures."""
    if not rel.startswith('verification/') or not rel.endswith('.py'):
        return text
    if rel.endswith(('/selftest.py', '_selftest.py')):
        return ''
    try:
        tree = ast.parse(text, filename=rel)
    except SyntaxError:
        return text
    lines = text.splitlines(keepends=True)
    for node in ast.walk(tree):
        test_class = isinstance(node, ast.ClassDef) and any(
            (isinstance(base, ast.Attribute) and base.attr == 'TestCase')
            or (rel.startswith('verification/rtdb/shell_tests/')
                and isinstance(base, ast.Name) and base.id == 'ShellCase')
            for base in node.bases)
        test_function = isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and (
            node.name.endswith('_selftest') or node.name.startswith('test_'))
        if test_class or test_function:
            lines[node.lineno - 1:node.end_lineno] = ['\n'] * (node.end_lineno - node.lineno + 1)
    return ''.join(lines)


def mounted_sources(rel, text):
    """verification/run.py mounts the selected Logkeeper modules beside the dependency harness."""
    if not DEPENDENCY_AREA.fullmatch(rel):
        return set()
    try:
        sources = json.loads(text).get('logkeeper_sources', [])
    except (ValueError, AttributeError):
        return set()
    if not isinstance(sources, list):
        return set()
    return {os.path.join(os.path.dirname(rel), os.path.basename(source))
            for source in sources if isinstance(source, str)
            and re.fullmatch(r'(?:law|contract|proto)/src/[a-z][a-z0-9_]*\.rs', source)}


def without_void_records(repo, rel, text):
    """A proof record names the functions of the crate as its run read it, and it counts only while the crate keeps that source."""
    if rel != VERIFIED:
        return text
    try:
        kept = json.loads(text)
        crates = kept.get('crates', {})
        kept['crates'] = {crate: run for crate, run in crates.items() if run['source'] == crate_source(repo, crate)}
    except (ValueError, AttributeError, KeyError, TypeError):
        return text
    return json.dumps(kept)


def crate_source(repo, crate):
    """The digest that `verification/in_place.py` records, over every file of the crate, committed or not."""
    listed = subprocess.run(['git', 'ls-files', '-z', '--cached', '--others', '--exclude-standard', '--', crate],
                            cwd=repo, text=True, capture_output=True, check=True).stdout
    files = {}
    for file in filter(None, listed.split('\0')):
        path = os.path.join(repo, file)
        if os.path.isfile(path):
            with open(path, 'rb') as src: files[file] = hashlib.sha256(src.read()).hexdigest()
    return hashlib.sha256(json.dumps(sorted(files.items())).encode()).hexdigest()


def lean_outputs(rel, text):
    if not rel.startswith('verification/cases/') or not rel.endswith('.json'):
        return set()
    try:
        cases = json.loads(text)
    except ValueError:
        return set()
    defaults = cases.get('defaults', {})
    outputs = set()
    for case in cases.get('cases', []):
        if case.get('tool', defaults.get('tool')) != 'lean':
            continue
        args = case.get('args', defaults.get('args', []))
        outputs.update(output for flag, output in zip(args, args[1:])
                       if flag == '-o' and output.endswith('.olean'))
    return outputs


def without_shell_patterns(rel, text):
    if not rel.startswith('verification/rtdb/shells/') or not rel.endswith('.json'):
        return text
    try:
        manifest = json.loads(text)
    except json.JSONDecodeError:
        return text
    for check in manifest.get('checks', ()):
        # The shell gate resolves its glob patterns and matches its regexes against source.
        for key in ('paths', 'exclude', 'require', 'forbid'):
            check.pop(key, None)
    return json.dumps(manifest)


def scan(repo, crates):
    idx = crate_index(crates)
    known_modules = {m[-1] for mods, _ in idx.values() for m in mods if m and m[-1].startswith('rtdb_')}
    top = set(os.listdir(repo))
    stale = collections.defaultdict(set)
    exists = {}
    pinned = {}
    def ok(p):
        p = os.path.normpath(p)
        if p not in exists: exists[p] = os.path.exists(p)
        return exists[p]
    def exists_in_revision(revision, path):
        spec = f'{revision}:{path}'
        if spec not in pinned:
            pinned[spec] = subprocess.run(
                ['git', 'cat-file', '-e', spec], cwd=repo, capture_output=True).returncode == 0
        return pinned[spec]
    for rel in tracked(repo):
        try: text = open(os.path.join(repo, rel), errors='ignore').read()
        except OSError: continue
        base = os.path.dirname(os.path.join(repo, rel))
        if rel in RELATIVE_BASES:
            base = os.path.join(repo, RELATIVE_BASES[rel])
        outputs = lean_outputs(rel, text) | mounted_sources(rel, text)
        text = without_fixture_code(rel, text)
        text = without_shell_patterns(rel, text)
        text = without_void_records(repo, rel, text)
        for m in PATH.finditer(text):
            tok = m.group(1).rstrip('.,:;)')
            tok = re.split(r'[#:]', tok)[0]
            if not tok or SKIP.search(tok) or any(g in tok for g in GENERATED): continue
            if tok in outputs or text[m.end():m.end() + 1] == '{': continue
            if text[max(0, m.start() - 8):m.start()].endswith(('://', 'www.')): continue
            first = tok.split('/')[0]
            if first in ('.', '..'):
                # a docs-site link may name a page without its extension, relative to the page's own URL
                stem = re.sub(r'\.html$', '', tok.rstrip('/'))
                bases = (base, os.path.splitext(os.path.join(repo, rel))[0])
                if not any(ok(os.path.join(b, stem) + x) for b in bases for x in LINK_SUFFIXES): stale[rel].add(tok)
            elif first in top and first != 'src':
                if first == tok.rstrip('/') or tok.rstrip('/') in LOGKEEPER_PATHS.get(rel, ()): continue
                if tok == LOGKEEPER_EXPORT and DEPENDENCY_AREA.fullmatch(rel): continue
                revision = PINNED_PROJECTIONS.get(rel)
                if tok.startswith('rust/crates/') and revision and exists_in_revision(revision, tok): continue
                if not ok(os.path.join(repo, tok)): stale[rel].add(tok)
            elif first == 'crates':
                if rel in BIJECTION_PROJECTIONS: continue
                if not ok(os.path.join(repo, 'rust', tok)): stale[rel].add(tok)
        # Verus identifies an inherent or trait implementation by an ordinal.
        # Resolve the method against the crate instead of treating "impl" as its name.
        if rel in IN_PLACE:
            text = re.sub(r'::impl&%[0-9]+::', '::', text)
        for m in MODREF.finditer(text):
            segs = m.group(2).split('::')[1:]
            if module_stale(m.group(1), segs, idx, known_modules): stale[rel].add(f'rtdb_{m.group(1)}{m.group(2)}')
    return {k: sorted(v) for k, v in sorted(stale.items())}


def parse_baseline(value, source):
    value = value.strip()
    if not re.fullmatch(r'[0-9]+', value):
        raise ValueError(f'{source} must contain a non-negative integer')
    return int(value)


def check(repo, stale):
    try:
        with open(os.path.join(repo, BASELINE), encoding='utf-8') as src:
            baseline = parse_baseline(src.read(), BASELINE)
        for revision in ('HEAD', 'refs/remotes/origin/main'):
            source = f'{revision}:{BASELINE}'
            previous = subprocess.run(['git', 'show', source], cwd=repo, capture_output=True, text=True)
            if previous.returncode == 0:
                ceiling = parse_baseline(previous.stdout, source)
                if baseline > ceiling:
                    print(f'stalerefs: baseline increased from {ceiling} to {baseline} against {revision}')
                    return 1
    except (OSError, ValueError) as e:
        print(f'stalerefs: {e}')
        return 1

    count = sum(map(len, stale.values()))
    if count > baseline:
        print(f'stalerefs: {count} stale references exceed baseline {baseline} (+{count - baseline}):')
        for file, refs in stale.items():
            for ref in refs:
                print(f'  {file}: {ref}')
        return 1
    if count < baseline:
        print(f'stalerefs: {count} stale references (baseline {baseline}); lower {BASELINE} to {count}')
    return 0


def main(argv=None, loaded=None):
    ap = argparse.ArgumentParser(prog='stalerefs.py')
    ap.add_argument('--meta'); ap.add_argument('--repo', default=REPO)
    mode = ap.add_mutually_exclusive_group(required=True)
    for x in ('--print', '--check', '--count'): mode.add_argument(x, action='store_true')
    a = ap.parse_args(argv)
    if loaded is None: loaded = cg.load(a.meta or cg.workspace_meta(a.repo))[1:]
    stale = scan(a.repo, loaded[1])
    if a.check:
        return check(a.repo, stale)
    if a.count:
        print(sum(map(len, stale.values())))
        return 0
    targets = collections.Counter('/'.join(r.split('/')[:3]) if '/' in r else r.split('::')[0]
                                  for refs in stale.values() for r in refs)
    print(f'{targets.total()} stale references in {len(stale)} files')
    print('most-cited missing targets:', ', '.join(f'{t} {k}' for t, k in targets.most_common(15)))
    for f, rs in stale.items():
        print(f'\n{f} ({len(rs)})')
        for r in rs: print(f'  {r}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
