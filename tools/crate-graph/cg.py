"""Shared loader for the crate-graph scripts: the workspace from `cargo metadata --no-deps`, and each crate's
source split into regions (prod, feature-gated, test, build) by walking the module tree from every target root.

Nothing is compiled. A region is decided by `#[cfg(..)]` on a `mod` declaration, on an inline item, or `#![cfg(..)]`
at the top of a file: a cfg naming `test` is test, one naming `feature` is feature (with its feature names),
and anything under `not(..)` or naming neither is prod.
"""
import json, os, re, sys
from bisect import bisect_right

IDENT = r'[A-Za-z_][A-Za-z0-9_]*'
PROD, FEATURE, TEST, BUILD = 'prod', 'feature', 'test', 'build'
RANK = {PROD: 0, FEATURE: 1, TEST: 2, BUILD: 3}


BLANK_TOKEN = re.compile(r'//|/\*|(?<![A-Za-z0-9_])b?r(#*)"|"|\'')
STRING = re.compile(r'"(?:[^"\\]|\\.)*"', re.S)
CHAR = re.compile(r"'(?:\\.[^']*|[^'\\])'")
NOT_NL = re.compile(r'[^\n]')
COMMENT_EDGE = re.compile(r'/\*|\*/')


def blank(src, keep_strings=False):
    """Replace comments (and string contents unless keep_strings) with spaces, preserving every offset."""
    out, pos, i, n = [], 0, 0, len(src)
    def wipe(a, b):
        nonlocal pos
        out.append(src[pos:a]); out.append(NOT_NL.sub(' ', src[a:b])); pos = b
    while True:
        m = BLANK_TOKEN.search(src, i)
        if not m: break
        s, t = m.start(), m.group(0)
        if t == '//':
            j = src.find('\n', s); j = n if j < 0 else j
            wipe(s, j); i = j
        elif t == '/*':
            depth, j = 1, s + 2
            while depth:
                e = COMMENT_EDGE.search(src, j)
                if not e: j = n; break
                depth += 1 if e.group(0) == '/*' else -1; j = e.end()
            wipe(s, j); i = j
        elif t == '"':
            e = STRING.match(src, s)
            j = e.end() - 1 if e else n
            if not keep_strings: wipe(s + 1, j)
            i = j + 1
        elif t == "'":
            e = CHAR.match(src, s, min(s + 12, n))
            if e:
                if not keep_strings: wipe(s + 1, e.end() - 1)
                i = e.end()
            else:
                i = s + 1
        else:
            hashes = m.group(1); start = m.end(); end = src.find('"' + hashes, start)
            end = n if end < 0 else end
            if not keep_strings: wipe(start, end)
            i = end + 1 + len(hashes)
    out.append(src[pos:])
    return ''.join(out)


def strip_not(expr):
    while True:
        m = re.search(r'\bnot\s*\(', expr)
        if not m: return expr
        depth, j = 0, m.end() - 1
        for j in range(m.end() - 1, len(expr)):
            if expr[j] == '(': depth += 1
            elif expr[j] == ')':
                depth -= 1
                if depth == 0: break
        expr = expr[:m.start()] + expr[j + 1:]


def classify_cfg(expr):
    """(region, features) for the text inside #[cfg(...)]; whatever sits under not(..) is ignored."""
    e = strip_not(expr)
    feats = tuple(re.findall(r'feature\s*=\s*"([^"]+)"', e))
    has_test = re.search(r'\btest\b', e)
    if has_test and not feats: return TEST, ()
    m = re.match(r'\s*all\s*\((.*)\)\s*$', e, re.S)
    if m and has_test:
        depth, tok, args = 0, '', []
        for ch in m.group(1):
            if ch == '(': depth += 1
            elif ch == ')': depth -= 1
            if ch == ',' and depth == 0: args.append(tok.strip()); tok = ''; continue
            tok += ch
        args.append(tok.strip())
        if 'test' in args: return TEST, ()
    if feats: return FEATURE, feats
    return PROD, ()


def match_close(code, i, open_ch='{', close_ch='}'):
    depth = 0
    for j in range(i, len(code)):
        ch = code[j]
        if ch == open_ch: depth += 1
        elif ch == close_ch:
            depth -= 1
            if depth == 0: return j
    return len(code) - 1


def item_end(code, i):
    """End offset of the item at i, bounded by its enclosing block for cfg on fields."""
    depth = 0
    for j in range(i, len(code)):
        ch = code[j]
        if ch in '([': depth += 1
        elif ch in ')]': depth -= 1
        elif depth <= 0 and ch in ';}': return j
        elif depth <= 0 and ch == '{': return match_close(code, j)
    return len(code) - 1


REGION_ATTR = re.compile(r'#\s*\[\s*(?:(?P<cfg>cfg\s*\()|(?:tokio\s*::\s*)?test\s*(?:\([^\]]*\)\s*)?\])')
INNER_CFG = re.compile(r'#!\s*\[\s*cfg\s*\(')
MOD_DECL = re.compile(rf'((?:#\s*\[[^\]]*\]\s*)*)(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+({IDENT})\s*;')
HAS_MOD_DECL = re.compile(rf'\bmod\s+{IDENT}\s*;')
PATH_ATTR = re.compile(r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]')


class SourceFile:
    def __init__(self, path, region, features):
        self.path = path
        raw = open(path, errors='ignore').read()
        self.code = blank(raw)
        self.attrs = blank(raw, keep_strings=True)
        self.region, self.features = region, tuple(features)
        self.line_starts = [0] + [m.end() for m in re.finditer('\n', self.code)]
        self.nlines = len(self.line_starts)
        m = INNER_CFG.search(self.code[:4000])
        if m and self.region == PROD:
            r, f = classify_cfg(self.attrs[m.end():match_close(self.attrs, m.end() - 1, '(', ')')])
            if r != PROD: self.region, self.features = r, f
        self.ranges = []  # (start, end, region, features)
        for m in REGION_ATTR.finditer(self.code):
            if m['cfg']:
                close = match_close(self.code, m.end() - 1, '(', ')')
                r, f = classify_cfg(self.attrs[m.end():close])
                if r == PROD:
                    continue
                j = self.code.find(']', close) + 1
            else:
                r, f = TEST, ()
                j = m.end()
            while True:  # skip further attributes on the same item
                k = re.match(r'\s*#\s*\[', self.code[j:j + 200])
                if not k: break
                j = match_close(self.code, j + k.end() - 1, '[', ']') + 1
            self.ranges.append((m.start(), item_end(self.code, j), r, f))

    def line_of(self, off):
        return bisect_right(self.line_starts, off)

    def region_at(self, off):
        best, feats = self.region, self.features
        if RANK[best] >= RANK[TEST]: return best, feats
        for s, e, r, f in self.ranges:
            if s <= off <= e and RANK[r] > RANK[best]: best, feats = r, f
        return best, feats

    def region_lines(self):
        """Lines per region in this file (blank lines included)."""
        per = [RANK[self.region]] * (self.nlines + 1)
        names = {}
        for s, e, r, f in self.ranges:
            for ln in range(self.line_of(s), self.line_of(e) + 1):
                if RANK[r] > per[ln]: per[ln] = RANK[r]
        inv = {v: k for k, v in RANK.items()}
        out = {}
        for ln in range(1, self.nlines + 1):
            out[inv[per[ln]]] = out.get(inv[per[ln]], 0) + 1
        return out


def combine(parent, pfeats, child, cfeats):
    return (parent, pfeats) if RANK[parent] >= RANK[child] else (child, cfeats)


class Crate:
    def __init__(self, pkg, root):
        self.name = pkg['name']
        self.dir = os.path.dirname(pkg['manifest_path'])
        self.rel = os.path.relpath(self.dir, root)
        self.pkg = pkg
        lib = [t for t in pkg['targets'] if set(t['kind']) & {'lib', 'rlib', 'cdylib', 'staticlib', 'proc-macro'}]
        self.lib_name = (lib[0]['name'] if lib else self.name).replace('-', '_')
        self.has_lib = bool(lib)
        self.bins = [t['name'] for t in pkg['targets'] if 'bin' in t['kind']]
        self.features = pkg.get('features', {})
        self.files = {}  # path -> SourceFile
        self.lib_files = set()
        self.top = {}  # lib file path -> top-level module name ('<root>' for the crate root file)
        for t in pkg['targets']:
            kind = set(t['kind'])
            if kind & {'test', 'bench', 'example'}: region = TEST
            elif 'custom-build' in kind: region = BUILD
            else: region = PROD
            self._walk(t['src_path'], region, (), True, t is (lib[0] if lib else None), '<root>')

    def _walk(self, path, region, feats, is_root, in_lib, top):
        path = os.path.normpath(path)
        if not os.path.exists(path): return
        if path in self.files:
            f = self.files[path]
            if RANK[region] < RANK[f.region]:  # reached again from a stronger (more production) root
                f.region, f.features = region, feats
            else: return
        else:
            f = SourceFile(path, region, feats)
            self.files[path] = f
        if in_lib: self.lib_files.add(path); self.top.setdefault(path, top)
        base = os.path.dirname(path)
        stem = os.path.splitext(os.path.basename(path))[0]
        mod_dir = base if is_root or stem == 'mod' else os.path.join(base, stem)
        depth, seen = 0, 0
        for m in (MOD_DECL.finditer(f.code) if HAS_MOD_DECL.search(f.code) else ()):
            # skip declarations inside an inline module or fn body: depth of braces before m
            depth += f.code.count('{', seen, m.start()) - f.code.count('}', seen, m.start()); seen = m.start()
            if depth: continue
            attrs = f.attrs[m.start(1):m.end(1)]
            r, ff = f.region_at(m.start(2))
            for c in re.finditer(r'cfg\s*\((.*?)\)\s*\]', attrs, re.S):
                cr, cf = classify_cfg(c.group(1))
                r, ff = combine(r, ff, cr, cf)
            p = PATH_ATTR.search(attrs)
            name = m.group(2)
            cands = [os.path.join(base, p.group(1))] if p else [os.path.join(mod_dir, name + '.rs'), os.path.join(mod_dir, name, 'mod.rs')]
            for c in cands:
                if os.path.exists(c):
                    self._walk(c, r, ff, False, in_lib, name if is_root and in_lib else top); break

    def lines(self, region=None, lib_only=False):
        tot = 0
        for p, f in self.files.items():
            if lib_only and p not in self.lib_files: continue
            rl = f.region_lines()
            tot += sum(rl.values()) if region is None else rl.get(region, 0)
        return tot


def load(meta_path):
    if isinstance(meta_path, dict):
        meta = meta_path
    elif meta_path == '-':
        meta = json.load(sys.stdin)
    else:
        with open(meta_path) as stream:
            meta = json.load(stream)
    root = meta['workspace_root']
    members = set(meta['workspace_members'])
    crates = {p['name']: Crate(p, root) for p in meta['packages'] if p['id'] in members}
    return meta, root, crates


def workspace_meta(repo):
    """Path of a fresh `cargo metadata --no-deps --offline` for the workspace at repo root."""
    import subprocess
    path = os.path.join(repo, 'target', 'crate-graph', 'workspace-meta.json')
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as out:
        subprocess.run(['cargo', 'metadata', '--no-deps', '--offline', '--format-version', '1'],
                       cwd=repo, stdout=out, check=True)
    return path


def internal_deps(pkg, names):
    """[(dep_name, alias, kind, optional, target)] for workspace deps."""
    out = []
    for d in pkg['dependencies']:
        if d['name'] not in names: continue
        alias = (d.get('rename') or d['name']).replace('-', '_')
        out.append((d['name'], alias, d['kind'] or 'normal', d.get('optional', False), d.get('target')))
    return out


def ref_pattern(alias):
    return re.compile(rf'(?<![A-Za-z0-9_:])(?:::)?{re.escape(alias)}\s*::\s*(\{{|{IDENT})|\buse\s+{re.escape(alias)}\s*(?:;|as\b)|\bextern\s+crate\s+{re.escape(alias)}\b')


def braced_items(code, open_at):
    """Top-level names in a `{a, b::c, d::{..}}` use tree starting at the `{`."""
    close = match_close(code, open_at)
    body, depth, tok, items = code[open_at + 1:close], 0, '', []
    for ch in body:
        if ch == '{': depth += 1; continue
        if ch == '}': depth -= 1; continue
        if depth: continue
        if ch == ',': items.append(tok); tok = ''; continue
        tok += ch
    items.append(tok)
    out = []
    for it in items:
        it = it.strip().split('::')[0].split(' as ')[0].strip()
        if re.fullmatch(IDENT, it) and it != 'self': out.append(it)
        elif it == 'self': out.append('<root>')
    return out


def references(crate, alias):
    """Yield (file, offset, region, features, top_items) for every reference to `alias` in a crate's source."""
    pat = ref_pattern(alias)
    for path, f in crate.files.items():
        for m in pat.finditer(f.code):
            region, feats = f.region_at(m.start())
            g = m.group(1)
            if g == '{': items = braced_items(f.code, m.end(1) - 1)
            elif g: items = [g]
            else: items = ['<root>']
            yield f, m.start(), region, feats, items


def out_dir(argv):
    d = argv[1] if len(argv) > 1 else os.environ.get('CRATE_GRAPH_OUT', '.')
    os.makedirs(d, exist_ok=True)
    return d


DECL = re.compile(rf'(?<![A-Za-z0-9_])(pub(?:\s*\([^)]*\))?\s+)?(?:(?:default|async|const|unsafe|extern\s*(?:"[^"]*")?)\s+)*'
                  rf'(fn|struct|enum|trait|type|const|static|union|mod|macro_rules!)\s*({IDENT})')
HEADER_KIND = [('impl', re.compile(r'(?<![A-Za-z0-9_])impl\b')), ('trait', re.compile(r'(?<![A-Za-z0-9_])trait\b')),
               ('mod', re.compile(r'(?<![A-Za-z0-9_])mod\b')), ('item', re.compile(r'(?<![A-Za-z0-9_])(struct|enum|union)\b'))]


def blocks(code):
    """[(open, close, kind, header)] for every brace block, kind in impl/trait/mod/item/other."""
    res, stack, last = [], [], 0
    for m in re.finditer(r'[{};]', code):
        ch = m.group(0)
        if ch == '{':
            header = code[last:m.start()]
            kind = 'other'
            h = header.strip()
            for k, rx in HEADER_KIND:
                if rx.search(h) and not re.search(r'[=(]\s*$', h):
                    kind = k; break
            if kind != 'other' and re.search(r'\bfn\b', h): kind = 'other'
            stack.append((m.start(), kind, h)); last = m.end()
        elif ch == '}':
            if stack:
                o, k, h = stack.pop(); res.append((o, m.start(), k, h))
            last = m.end()
        else:
            last = m.end()
    return sorted(res)


def declarations(f):
    """[(name, kind, is_pub, context, offset)] for a SourceFile: context is module (free item), impl, trait or local."""
    events = []
    for o, c, k, h in blocks(f.code):
        events.append((o, 0, k)); events.append((c, 2, k))
    for m in DECL.finditer(f.code):
        events.append((m.start(), 1, m))
    events.sort(key=lambda e: (e[0], e[1]))
    stack, out = [], []
    for off, typ, x in events:
        if typ == 0: stack.append(x)
        elif typ == 2:
            if stack: stack.pop()
        else:
            ctx = 'module'
            for k in stack:
                if k in ('impl', 'trait'): ctx = k
                elif k in ('other', 'item') and ctx == 'module': ctx = 'local'
            vis = x.group(1)
            out.append((x.group(3), x.group(2).rstrip('!'), bool(vis) and '(' not in vis, ctx, off))
    return out
