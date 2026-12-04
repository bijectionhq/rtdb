"""stalerefs.py: references from the prose and proof trees to paths, crates and modules that no longer exist.

usage: stalerefs.py [--meta META] [--allow PATH] (--print | --write | --write-moves | --check)

Scans the tracked files under SCOPES, except the dated records under ARCHIVE_ROOTS (the same roots
verification/rtdb/check_retired_names.py treats as history), which cite the tree as it stood when they were written.
A reference is stale when it does not resolve:
  path     a token whose first segment is a top-level entry of the repository (`rust/crates/log/src/head.rs`,
           `dev/doc/gc.allium`), or `crates/...` (read as `rust/crates/...`), or a `./` or `../` link resolved from
           the referring file; a `:line` or `#anchor` suffix is dropped, and tokens with glob or template characters
           are skipped
  module   `rtdb_<crate>::a::b`: the crate must be a workspace crate, each leading segment that is not a module of it
           must be an item some file of that crate declares or re-exports, and resolution stops at the first item
`--check` fails on a stale reference the allowlist (`stale-refs.allow`, one `file<TAB>reference` per line) does not
name, and prints how many allowlisted ones now resolve; `--write` rewrites the allowlist to today's stale references.
`--write-moves` rewrites it only if no reference is cited more often than before, whichever file cites it, so a moved
file is re-recorded without admitting a new stale reference.
"""
import argparse, collections, os, re, subprocess, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
SCOPES = ['verification', 'bindings', 'allium', 'dev/doc', 'docs']
ARCHIVE_ROOTS = ('verification/kernel/', 'verification/results/', 'verification/rtdb/evidence/')
TEXT = re.compile(r'\.(md|mdx|adoc|allium|txt|json|cfg|lean|tla|rs|toml|yaml|yml|sh|py|java|clj|kts|astro|ts|mjs|edn)$')
PATH = re.compile(r'(?<![\w./@:-])((?:\.{1,2}/)+[\w.-]+(?:/[\w.@+-]+)*/?|[A-Za-z0-9_][\w.-]*(?:/[\w.@+-]+)+/?)')
SKIP = re.compile(r'[*{}<>$%|\\]|\.\.\.|^\d')
GENERATED = ('rust/target', 'target/', 'build/', 'node_modules', '.gradle')
LINK_SUFFIXES = ('', '.md', '.mdx', '.adoc', '.astro', '.ts', '.js', '/index.md', '/index.mdx')
MODREF = re.compile(r'\brtdb_([a-z][a-z0-9_]*)((?:::[A-Za-z_][A-Za-z0-9_]*)+)')
DECLARED = re.compile(rf'\b(?:fn|struct|enum|trait|type|const|static|mod|union|macro_rules!)\s+({cg.IDENT})|\bas\s+({cg.IDENT})\s*[;,}}]')


def tracked(repo):
    out = subprocess.run(['git', 'ls-files', '-z', '--'] + SCOPES, cwd=repo, capture_output=True, check=True).stdout
    return sorted(p for p in out.decode().split('\0') if p and TEXT.search(p) and not p.startswith(ARCHIVE_ROOTS))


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


def scan(repo, crates):
    idx = crate_index(crates)
    known_modules = {m[-1] for mods, _ in idx.values() for m in mods if m and m[-1].startswith('rtdb_')}
    top = set(os.listdir(repo))
    stale = collections.defaultdict(set)
    exists = {}
    def ok(p):
        p = os.path.normpath(p)
        if p not in exists: exists[p] = os.path.exists(p)
        return exists[p]
    for rel in tracked(repo):
        try: text = open(os.path.join(repo, rel), errors='ignore').read()
        except OSError: continue
        base = os.path.dirname(os.path.join(repo, rel))
        for m in PATH.finditer(text):
            tok = m.group(1).rstrip('.,:;)')
            tok = re.split(r'[#:]', tok)[0]
            if not tok or SKIP.search(tok) or any(g in tok for g in GENERATED): continue
            if text[max(0, m.start() - 8):m.start()].endswith(('://', 'www.')): continue
            first = tok.split('/')[0]
            if first in ('.', '..'):
                # a docs-site link may name a page without its extension, relative to the page's own URL
                stem = re.sub(r'\.html$', '', tok.rstrip('/'))
                bases = (base, os.path.splitext(os.path.join(repo, rel))[0])
                if not any(ok(os.path.join(b, stem) + x) for b in bases for x in LINK_SUFFIXES): stale[rel].add(tok)
            elif first in top and first != 'src':
                if first == tok.rstrip('/'): continue
                if not ok(os.path.join(repo, tok)): stale[rel].add(tok)
            elif first == 'crates':
                if not ok(os.path.join(repo, 'rust', tok)): stale[rel].add(tok)
        for m in MODREF.finditer(text):
            segs = m.group(2).split('::')[1:]
            if module_stale(m.group(1), segs, idx, known_modules): stale[rel].add(f'rtdb_{m.group(1)}{m.group(2)}')
    return {k: sorted(v) for k, v in sorted(stale.items())}


def read_allow(path):
    allowed = set()
    if os.path.exists(path):
        for line in open(path):
            line = line.rstrip('\n')
            if line and not line.startswith('#') and '\t' in line: allowed.add(tuple(line.split('\t', 1)))
    return allowed


def main(argv=None, loaded=None):
    ap = argparse.ArgumentParser(prog='stalerefs.py')
    ap.add_argument('--meta'); ap.add_argument('--repo', default=REPO)
    ap.add_argument('--allow', default=os.path.join(HERE, 'stale-refs.allow'))
    mode = ap.add_mutually_exclusive_group(required=True)
    for x in ('--print', '--write', '--write-moves', '--check', '--count'): mode.add_argument(x, action='store_true')
    a = ap.parse_args(argv)
    if loaded is None: loaded = cg.load(a.meta or cg.workspace_meta(a.repo))[1:]
    stale = scan(a.repo, loaded[1])
    pairs = {(f, r) for f, rs in stale.items() for r in rs}
    if a.count:
        print(len(pairs)); return 0
    if a.print:
        targets = collections.Counter('/'.join(r.split('/')[:3]) if '/' in r else r.split('::')[0] for _, r in pairs)
        print(f'{len(pairs)} stale references in {len(stale)} files')
        print('most-cited missing targets:', ', '.join(f'{t} {k}' for t, k in targets.most_common(15)))
        for f, rs in stale.items():
            print(f'\n{f} ({len(rs)})')
            for r in rs: print(f'  {r}')
        return 0
    if a.write_moves:
        before = collections.Counter(r for _, r in read_allow(a.allow))
        after = collections.Counter(r for _, r in pairs)
        rose = sorted(r for r, k in after.items() if k > before[r])
        if rose:
            print(f'stalerefs: {len(rose)} stale references are cited more often than before; a move may not add one:')
            for r in rose: print(f'  {r}')
            return 1
    if a.write or a.write_moves:
        with open(a.allow, 'w') as out:
            out.write('# Stale references that predate tools/crate-graph/stalerefs.py --check: file<TAB>reference.\n'
                      '# Fix them down; regenerate with stalerefs.py --write once some resolve.\n')
            for f, r in sorted(pairs): out.write(f'{f}\t{r}\n')
        print(f'stalerefs: allowlisted {len(pairs)} stale references in {len(stale)} files'); return 0
    allowed = read_allow(a.allow)
    new = sorted(pairs - allowed)
    fixed = allowed - pairs
    if fixed: print(f'stalerefs: {len(fixed)} allowlisted references now resolve; shrink the allowlist with stalerefs.py --write')
    if not new: return 0
    print(f'stalerefs: {len(new)} new references to paths, crates or modules that do not exist:')
    for f, r in new: print(f'  {f}: {r}')
    return 1


if __name__ == '__main__':
    sys.exit(main())
