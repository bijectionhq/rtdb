#!/usr/bin/env python3
"""deadmods: find dead top-level Rust modules (and orphan files) across a Cargo workspace,
from source only (no compilation).

usage: deadmods.py <cargo-metadata.json> [--json out.json] [--extra-root DIR ...] [--api-root PKG ...] [--skip-dir DIR ...] [--proof-bindings bindings.json]
  --api-root PKG: treat PKG's public API as an additional production root.
  Production roots include external-consumers and root-entrypoints.allow by default.
  Verification shell files with a require match are proof roots by default, alongside registered Verus functions.
  --skip-dir DIR: don't judge packages under DIR (vendored third-party code); their references still count.

Model
- A node is (crate, top-level module) or (crate, ROOT), where ROOT is the code in lib.rs/main.rs
  outside module declarations.
- Edges come from resolved paths in a node's code:
    crate::m::.., super::.. (resolved to the crate root), <dep_crate>::m::.., `use` trees of those,
    names re-exported at a crate root (`pub use m::X [as Y]`, `pub use m::*`) used via crate::X / dep::X,
    and `name!` for #[macro_export] macros.
  Plus reverse edges for impls: `impl [Trait for] Type` in module B where Type is defined in module A
  (same crate) gives A -> B, so an impl lives exactly when its type lives.
- Roots (live by construction):
    every bin target's root and its modules' references, build scripts, the crate root of any crate
    with a bin/cdylib/staticlib target, modules carrying #[no_mangle] / #[export_name] / #[wasm_bindgen] /
    #[ctor] / inventory::submit! / linkme. Literal Rust includes are edges from their callers.
  External consumers in tools/crate-graph/external-consumers root a crate's public API, like --api-root.
  Declared process and harness entrypoints in root-entrypoints.allow root their own modules and re-exports.
  Test roots (test targets, benches, examples, #[cfg(test)] modules) are traversed separately, so a
  module reachable only from tests is reported TEST-ONLY rather than LIVE.
- Registered Verus functions, verification shell require matches, and resolved verification bindings supply separate proof reach.
  Reviewed source inputs and legacy harness includes are diagnostics.
- A crate ROOT is live when a live node references the crate (any path through it).
Orphans: .rs files under a package's src/ with no production or registered proof mount.

The analysis over-approximates liveness on purpose (names, not types): it can miss dead code, it
should not call live code dead. Trait-object/generic dispatch is covered by the impl edges; method
calls on values are covered because the type's module must be live for a value to exist.
"""
import hashlib, json, os, re, sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import root_entrypoints  # noqa: E402

# ---------------------------------------------------------------- lexer
PATH_ATTR = re.compile(r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]')

def strip(src):
    """Like strip_raw, but keeps #[path = "..."] targets as #[path = @@target@@]."""
    src = PATH_ATTR.sub(lambda m: '#[path = @@' + m.group(1).replace(' ', '%20') + '@@]', src)
    return strip_raw(src)

def strip_raw(src):
    """Remove comments and the contents of string/char literals; keep newlines and token layout."""
    out, i, n = [], 0, len(src)
    while i < n:
        c = src[i]
        if c == '/' and i + 1 < n and src[i + 1] == '/':
            j = src.find('\n', i)
            i = n if j < 0 else j
            continue
        if c == '/' and i + 1 < n and src[i + 1] == '*':
            depth, i = 1, i + 2
            while i < n and depth:
                if src.startswith('/*', i): depth += 1; i += 2
                elif src.startswith('*/', i): depth -= 1; i += 2
                else:
                    if src[i] == '\n': out.append('\n')
                    i += 1
            continue
        m = re.match(r'b?r(#*)"', src[i:i + 70]) if c in 'rb' and (i == 0 or not (src[i - 1].isalnum() or src[i - 1] == '_')) else None
        if m:
            end = '"' + m.group(1)
            j = src.find(end, i + m.end())
            j = n if j < 0 else j + len(end)
            out.append('""' + '\n' * src.count('\n', i, j))
            i = j
            continue
        if c == '"' or (c == 'b' and i + 1 < n and src[i + 1] == '"' and (i == 0 or not (src[i - 1].isalnum() or src[i - 1] == '_'))):
            i += 2 if c == 'b' else 1
            nl = 0
            while i < n and src[i] != '"':
                if src[i] == '\\':
                    i += 1
                    if i < n and src[i] == '\n': nl += 1
                elif src[i] == '\n': nl += 1
                i += 1
            out.append('""' + '\n' * nl)
            i += 1
            continue
        if c == "'":
            m = re.match(r"'(\\.|\\u\{[0-9a-fA-F]+\}|[^\\'\n])'", src[i:i + 12])
            if m:
                out.append("' '")
                i += m.end()
                continue
        out.append(c)
        i += 1
    return ''.join(out)

def raw_strings_paths(src):
    """#[path = "..."] and include*!("...") targets (read before stripping)."""
    paths = re.findall(r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]', src)
    incs = re.findall(r'\binclude(?:_str|_bytes)?!\s*\(\s*(?:concat!\s*\(\s*env!\s*\(\s*"CARGO_MANIFEST_DIR"\s*\)\s*,\s*)?"([^"]+)"', src)
    return paths, incs

# ---------------------------------------------------------------- module tree
MOD_RE = re.compile(r'((?:#\s*\[[^\]]*\]\s*)*)(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*(;|\{)')

def block_end(s, i):
    depth = 0
    while i < len(s):
        if s[i] == '{': depth += 1
        elif s[i] == '}':
            depth -= 1
            if depth == 0: return i + 1
        i += 1
    return len(s)

def mask_spans(text, spans):
    masked = list(text)
    for start, end in spans:
        for pos in range(start, end):
            if masked[pos] != '\n': masked[pos] = ' '
    return ''.join(masked)

def ghost_spans(text):
    """Recognize common Verus-only attributes, items and proof blocks."""
    for match in re.finditer(r'\b(?:verus|proof)!\s*\{', text):
        yield match.start(), block_end(text, match.end() - 1)
    for match in re.finditer(r'#\s*\[\s*cfg_attr\s*\(\s*verus_keep_ghost\b', text):
        level, end = 1, match.end()
        while end < len(text) and level:
            if text[end] == '[': level += 1
            elif text[end] == ']': level -= 1
            end += 1
        yield match.start(), end
    for match in re.finditer(r'#\s*\[\s*cfg\s*\(\s*verus_keep_ghost\s*\)\s*\]', text):
        body = match.end()
        while attr := re.match(r'\s*#\s*\[[^\]]*\]', text[body:]):
            body += attr.end()
        if text[:match.start()].rstrip().endswith(('(', ',')):
            depth = 0
            for end in range(body, len(text)):
                token = text[end]
                if depth == 0 and token in ',)]':
                    yield match.start(), end
                    break
                depth += (token in '([{<') - (token in ')]}>')
            else:
                yield match.start(), len(text)
            continue
        semi, brace = text.find(';', body), text.find('{', body)
        if semi >= 0 and (brace < 0 or semi < brace):
            yield match.start(), semi + 1
        elif brace >= 0:
            end = block_end(text, brace)
            if re.match(r'\s*(?:pub(?:\s*\([^)]*\))?\s+)?use\b', text[body:brace]):
                semi = text.find(';', end)
                if semi >= 0: end = semi + 1
            yield match.start(), end

def production_text(text):
    return mask_spans(text, ghost_spans(text))

SOURCE_EDGE = re.compile(
    r'#\s*\[\s*path\s*=\s*"(?P<path>[^"]+)"\s*\]'
    r'|\b(?P<macro>include(?:_str|_bytes)?)!\s*\(\s*'
    r'(?P<manifest>concat!\s*\(\s*env!\s*\(\s*"CARGO_MANIFEST_DIR"\s*\)\s*,\s*)?'
    r'"(?P<input>[^"]+)"'
)

def literal_source_edges(raw, file):
    """Separate literal includes from text that only spells an include."""
    stripped = strip(raw)
    ghosts = list(ghost_spans(stripped))
    for match in SOURCE_EDGE.finditer(raw):
        start = len(strip(raw[:match.start()]))
        kind = match['macro'] or 'path'
        token = match['macro'] or '#[path = @@'
        if not stripped.startswith(token, start): continue
        base = os.path.dirname(file)
        relative = match['path'] or match['input']
        if match['manifest']:
            while not os.path.isfile(os.path.join(base, 'Cargo.toml')):
                parent = os.path.dirname(base)
                if parent == base: break
                base = parent
            relative = relative.lstrip('/')
        yield kind, os.path.normpath(os.path.join(base, relative)), any(a <= start < b for a, b in ghosts)

def proof_source(root, file):
    relative = os.path.relpath(file, root)
    return relative == 'verification' or relative.startswith('verification' + os.sep)


def repository_root(workspace_root):
    workspace = Path(workspace_root).resolve()
    return workspace.parent if workspace.name == 'rust' else workspace


def external_api_roots(repo):
    registry = repo / 'tools/crate-graph/external-consumers'
    if not registry.is_file():
        return set()
    crates = set()
    for number, line in enumerate(registry.read_text(encoding='utf-8').splitlines(), 1):
        if not line.strip() or line.lstrip().startswith('#'):
            continue
        fields = line.split('\t')
        if len(fields) != 3 or any(not field.strip() for field in fields):
            raise ValueError(f'{registry}:{number}: expected crate, consuming repository, and usage')
        crates.add(fields[0])
    return crates


def declared_entrypoints(repo):
    registry = repo / 'tools/crate-graph/root-entrypoints.allow'
    entries = defaultdict(set)
    if registry.is_file():
        for crate, source, item in root_entrypoints.allowlist(registry):
            entries[crate, os.path.realpath(repo / source)].add(item)
    return entries


def shell_proof_files(repo):
    """Find files matched by at least one required expression in a shell check.

    Mirror shell_gate.py's repository-contained globs and re.MULTILINE searches of raw file text.
    Use only paths and require for reach and leave empty-glob diagnostics to the gate.
    """
    def matching(pattern):
        path = Path(pattern)
        if path.is_absolute() or '..' in path.parts:
            raise ValueError(f'shell path must stay in the repository: {pattern}')
        return {path for path in repo.glob(pattern) if path.is_file() and path.resolve().is_relative_to(repo)}

    files = set()
    for manifest in sorted(repo.glob('verification/rtdb/shells/*.json')):
        for check in json.loads(manifest.read_text(encoding='utf-8'))['checks']:
            required = check.get('require')
            if not required:
                continue
            expressions = [re.compile(expression, re.MULTILINE) for expression in required.values()]
            paths = set().union(*(matching(pattern) for pattern in check['paths']))
            for path in paths:
                source = path.read_text()
                if any(regex.search(source) for regex in expressions):
                    files.add(os.path.realpath(path))
    return files


def registered_proof_functions(workspace_root):
    """Production definitions named by a registered Verus area's requirements or controls."""
    workspace = Path(workspace_root).resolve()
    repo = repository_root(workspace)
    functions = defaultdict(set)
    for path in sorted(repo.glob('verification/verus/*/area.json')):
        with path.open(encoding='utf-8') as stream:
            area = json.load(stream)
        bindings = [(file, name.rsplit('::', 1)[-1]) for name, file in area.get('required_functions', {}).items()]
        bindings.extend((expectation['file'], expectation['function'])
                        for control in area.get('controls', {}).values()
                        for expectation in control.get('expect', [])
                        if 'file' in expectation and 'function' in expectation)
        for file, name in bindings:
            source = (repo / file).resolve()
            if source.is_relative_to(workspace) and source.is_file():
                functions[str(source)].add(name)
    return functions

def declared_proof_inputs(root):
    """Read declared model and review inputs as diagnostics, never as reach."""
    root = os.path.realpath(root)
    base = os.path.join(root, 'verification', 'verus')
    entries, issues = [], []
    try:
        areas = sorted(os.listdir(base))
    except FileNotFoundError:
        return entries, issues
    except OSError as error:
        return entries, [f'verification/verus: {error}']
    for area in areas:
        source = f'verification/verus/{area}/area.json'
        manifest = os.path.join(root, source)
        if not os.path.realpath(manifest).startswith(root + os.sep):
            issues.append(f'{source}: proof declaration escapes the workspace')
            continue
        try:
            with open(manifest, encoding='utf-8') as stream:
                declaration = json.load(stream)
        except (FileNotFoundError, NotADirectoryError):
            continue
        except (OSError, ValueError) as error:
            issues.append(f'{source}: {error}')
            continue
        if not isinstance(declaration, dict):
            issues.append(f'{source}: expected a proof area object')
            continue
        for field, role in (('model_modules', 'model_module'), ('review_sources', 'review_source')):
            groups = declaration.get(field, [])
            if not isinstance(groups, list):
                issues.append(f'{source}: {field} must be a list')
                continue
            for group in groups:
                targets = None
                if isinstance(group, dict):
                    targets = [group.get('source')] if role == 'model_module' else group.get('files')
                if not isinstance(targets, list):
                    issues.append(f'{source}: invalid {role} declaration')
                    continue
                for target in targets:
                    if (not isinstance(target, str) or not target or os.path.isabs(target)
                            or os.path.normpath(target) != target or '\\' in target or '\0' in target):
                        issues.append(f'{source}: invalid {role} target {target!r}')
                        continue
                    file = os.path.realpath(os.path.join(root, target))
                    if not file.startswith(root + os.sep):
                        issues.append(f'{source}: {role} target escapes the workspace: {target}')
                        continue
                    entries.append({'source': source, 'target': target, 'role': role,
                                    'missing': not os.path.isfile(file)})
    return entries, issues

def binding_index(root, filename):
    """Read export from stack source proofs bindings and check source provenance."""
    rows, issues = defaultdict(list), []
    if filename is None:
        return rows, ['Contract resolution unavailable; supply --proof-bindings for structured proof reach']
    with open(filename, encoding='utf-8') as stream:
        records = json.load(stream)
    digests = {}
    for row in records:
        location = row.get('file')
        if row.get('status') != 'source-resolved' or not location:
            issues.append(f"{row['id']}: {row['status']}")
            continue
        file = os.path.realpath(os.path.join(root, location))
        if not file.startswith(os.path.realpath(root) + os.sep):
            issues.append(f"{row['id']}: binding file escapes workspace")
            continue
        if file not in digests:
            try:
                with open(file, 'rb') as stream:
                    digests[file] = hashlib.sha256(stream.read()).hexdigest()
            except OSError:
                digests[file] = None
        if digests[file] is None or digests[file] != row.get('file_sha256'):
            issues.append(f"{row['id']}: binding source differs from inventory")
            continue
        rows[file].append({
            'contract': f"{row['id']}@{row['revision']}",
            'role': row['role'],
            'item': row['locator']['item'],
            'line': row['line'],
            'consumers': row.get('consumers', {}),
        })
    return rows, issues

def mod_decls(raw, stripped):
    """Top-level (depth 0 within this file) mod declarations: (name, attrs, inline_span or None)."""
    res, depth, i = [], 0, 0
    # walk stripped text tracking brace depth; find `mod` decls at depth 0
    for m in MOD_RE.finditer(stripped):
        pre = stripped[:m.start()]
        if pre.count('{') - pre.count('}') != 0:
            continue
        attrs = m.group(1)
        if m.group(3) == '{':
            res.append((m.group(2), attrs, (m.end() - 1, block_end(stripped, m.end() - 1)), m.start()))
        else:
            res.append((m.group(2), attrs, None, m.start()))
    return res

def path_attr(attrs, raw_slice):
    m = re.search(r'path\s*=\s*@@(.+?)@@', raw_slice)
    return m.group(1).replace('%20', ' ') if m else None

class Crate:
    def __init__(self, name, pkg):
        self.name, self.pkg = name, pkg
        self.root_file = None
        self.modules = {}        # top module -> list of files
        self.inline = {}         # top module -> text (inline mod in root)
        self.root_text = ''      # root file text outside top-level mod blocks
        self.cfg_test = set()    # top modules gated by cfg(test)
        self.files = set()       # every file reached through mod tree
        self.kind = set()

def follow_decls(raw, st, base, moddir, files, seen, in_inline=False, verification_root=None):
    """Follow mod declarations at depth 0 of `st` (a file, or an inline block body when in_inline).
    Rust rules: #[path] outside inline blocks is relative to the declaring file's directory (`base`);
    inside inline blocks it is relative to the inline module's directory (`moddir`). A file loaded through
    #[path] owns its directory like a mod.rs file."""
    for name, attrs, inline, pos in mod_decls(raw, st):
        if inline:
            body = st[inline[0] + 1:inline[1] - 1]
            follow_decls(body, body, base, os.path.join(moddir, name), files, seen, True, verification_root)
            continue
        p = path_attr(attrs, attrs)
        if p:
            f = os.path.normpath(os.path.join(moddir if in_inline else base, p))
            collect_tree(f, files, seen, owns_dir=True, verification_root=verification_root)
            continue
        for c in (os.path.join(moddir, name + '.rs'), os.path.join(moddir, name, 'mod.rs')):
            if os.path.isfile(c):
                collect_tree(c, files, seen, verification_root=verification_root)
                break

def collect_tree(path, files, seen, owns_dir=False, verification_root=None):
    """Follow mod declarations from file `path`, adding every reached file to `files`."""
    if (path in seen or not os.path.isfile(path)
            or verification_root is not None and proof_source(verification_root, os.path.realpath(path))):
        return
    seen.add(path)
    files.add(path)
    raw = open(path, errors='ignore').read()
    st = strip(raw)
    base = os.path.dirname(path)
    stem = os.path.splitext(os.path.basename(path))[0]
    owned = owns_dir or stem == 'mod'
    follow_decls(raw, st, base, base if owned else os.path.join(base, stem), files, seen,
                 verification_root=verification_root)

# ---------------------------------------------------------------- references
IDENT = r'[A-Za-z_][A-Za-z0-9_]*'
PATH_RE = re.compile(rf'(?<![A-Za-z0-9_:])((?:{IDENT}::)+(?:{IDENT}|\{{))')

def use_trees(st):
    """Expand `use` trees into flat paths."""
    out = []
    for m in re.finditer(r'\buse\s+', st):
        j = m.end(); depth = 0; k = j
        while k < len(st):
            if st[k] == '{': depth += 1
            elif st[k] == '}': depth -= 1
            elif st[k] == ';' and depth == 0: break
            k += 1
        out.extend(expand(st[j:k].replace(' ', '').replace('\n', '').replace('\t', '')))
    return out

def expand(t, prefix=''):
    t = t.strip()
    if not t: return []
    if t.startswith('::'): t = t[2:]
    i = t.find('{')
    if i < 0:
        t = re.sub(r'\bas\b.*', '', t) if ' as ' in t else t.split('as')[0] if re.search(r'[A-Za-z0-9_]as[A-Z_a-z]', t) is None and False else t
        t = t.split(' as ')[0]
        return [prefix + t]
    head = t[:i]
    body = t[i + 1:t.rfind('}')]
    parts, depth, cur = [], 0, ''
    for ch in body:
        if ch == '{': depth += 1
        if ch == '}': depth -= 1
        if ch == ',' and depth == 0: parts.append(cur); cur = ''
        else: cur += ch
    parts.append(cur)
    res = []
    for p in parts:
        p = p.strip()
        if not p: continue
        if p == 'self': res.append(prefix + head.rstrip(':')); continue
        res.extend(expand(p, prefix + head))
    return res

def paths_in(st):
    st = re.sub(r'(?<![A-Za-z0-9_])::(?=[A-Za-z_])', ' ', st)
    ps = [m.group(1).rstrip('{').rstrip(':') for m in PATH_RE.finditer(st)]
    ps += use_trees(st)
    return ps

# ---------------------------------------------------------------- analysis
def analyze(meta, extra_roots=(), api_roots=(), skip_dirs=(), proof_bindings=None):
    pk = {p['id']: p for p in meta['packages']}
    ws = [pk[i] for i in meta['workspace_members']]
    root_dir = meta.get('workspace_root', '')
    repo = repository_root(root_dir)
    api_roots = set(api_roots) | external_api_roots(repo)
    entrypoints = declared_entrypoints(repo)
    shell_files = shell_proof_files(repo)
    proof_files = registered_proof_functions(root_dir).keys() | shell_files
    bindings, binding_issues = binding_index(root_dir, proof_bindings)
    declared_inputs, input_issues = declared_proof_inputs(root_dir)
    binding_issues.extend(input_issues)
    crates = {}
    lib_of = {}       # package name -> crate ident
    skip = [os.path.normpath(os.path.join(root_dir, d)) + os.sep for d in skip_dirs]
    ws = [p for p in ws if not any(p['manifest_path'].startswith(x) for x in skip)]
    for p in ws:
        for t in p['targets']:
            k = set(t['kind'])
            if k & {'lib', 'rlib', 'proc-macro', 'cdylib', 'staticlib'}:
                ident = t['name'].replace('-', '_')
                c = Crate(ident, p['name']); c.root_file = t['src_path']; c.kind = k
                crates[ident] = c; lib_of[p['name']] = ident
    # dependency aliases per package: alias ident -> crate ident
    alias = {}
    for p in ws:
        a = {}
        for d in p['dependencies']:
            if d['name'] in lib_of:
                a[(d.get('rename') or d['name']).replace('-', '_')] = lib_of[d['name']]
        if p['name'] in lib_of: a[lib_of[p['name']]] = lib_of[p['name']]
        alias[p['name']] = a

    # build each lib crate's module tree
    for c in crates.values():
        raw = open(c.root_file, errors='ignore').read(); st = production_text(strip(raw))
        base = os.path.dirname(c.root_file)
        keep = list(st)
        for name, attrs, inline, pos in mod_decls(raw, st):
            if 'cfg(test)' in attrs.replace(' ', '') or re.search(r'cfg\(\s*test\s*\)', attrs):
                c.cfg_test.add(name)
            if inline:
                c.inline[name] = st[inline[0]:inline[1]]
                for q in range(inline[0], inline[1]): keep[q] = ' ' if keep[q] != '\n' else '\n'
                body = st[inline[0] + 1:inline[1] - 1]
                files = set()
                follow_decls(body, body, base, os.path.join(base, name), files, set(), verification_root=root_dir)
                c.modules[name] = sorted(files)
                c.files |= files
                continue
            rawslice = raw[pos:pos + 400]
            p = path_attr(attrs, attrs)
            files = set()
            if p:
                collect_tree(os.path.normpath(os.path.join(base, p)), files, set(), owns_dir=True, verification_root=root_dir)
            else:
                for f in (os.path.join(base, name + '.rs'), os.path.join(base, name, 'mod.rs')):
                    if os.path.isfile(f):
                        collect_tree(f, files, set(), verification_root=root_dir); break
            c.modules[name] = sorted(files)
            c.files |= files
        c.root_text = ''.join(keep)
        c.root_scan = re.sub(r'\bpub(?:\s*\([^)]*\))?\s+use\s+[^;]*;', ' ', c.root_text)
        c.files.add(c.root_file)

    # file -> (crate, module)
    owner = {}
    for c in crates.values():
        for m, fs in c.modules.items():
            for f in fs: owner[f] = (c.name, m)
        owner[c.root_file] = (c.name, 'ROOT')

    text = {}
    def T(f):
        if f not in text:
            text[f] = production_text(strip(open(f, errors='ignore').read()))
        return text[f]

    # top-level item names per module
    ITEM = re.compile(rf'^(?:pub(?:\s*\([^)]*\))?\s+)?(?:(?:async|const|unsafe|extern\s+"[^"]*")\s+)*(?:fn|struct|enum|trait|type|const|static|union|macro_rules!)\s+({IDENT})', re.M)
    defs = defaultdict(lambda: defaultdict(set))  # crate -> name -> {module}
    macros = defaultdict(dict)                     # crate -> macro -> module
    for c in crates.values():
        for m, fs in list(c.modules.items()) + [('ROOT', [c.root_file])]:
            for f in fs:
                s = T(f) if m != 'ROOT' else c.root_text
                for it in ITEM.finditer(s):
                    defs[c.name][it.group(1)].add(m)
                for mm in re.finditer(rf'#\s*\[\s*macro_export[^\]]*\]\s*macro_rules!\s*({IDENT})', open(f, errors='ignore').read()):
                    macros[c.name][mm.group(1)] = m
        for m, s in c.inline.items():
            for it in ITEM.finditer(s): defs[c.name][it.group(1)].add(m)

    # root re-exports: crate -> exported name -> module
    reexp = defaultdict(dict)
    globs = defaultdict(set)
    for c in crates.values():
        for p in use_trees(c.root_text):
            segs = [x for x in p.split('::') if x]
            if not segs: continue
            if segs[0] in ('crate', 'self'): segs = segs[1:]
            if not segs: continue
            if segs[0] in c.modules or segs[0] in c.inline:
                last = segs[-1]
                if last == '*': globs[c.name].add(segs[0]); continue
                reexp[c.name][last] = segs[0]
        for mm in re.finditer(rf'\bpub\s+use\s+[^;]*\bas\s+({IDENT})', c.root_text):
            pass
        for mm in re.finditer(rf'\buse\s+(?:crate::|self::)?({IDENT})::[^;]*?\bas\s+({IDENT})\s*[;,}}]', c.root_text):
            if mm.group(1) in c.modules: reexp[c.name][mm.group(2)] = mm.group(1)
        for g in globs[c.name]:
            for name, ms in defs[c.name].items():
                if g in ms: reexp[c.name].setdefault(name, g)

    def resolve(cr, mod, file, path, aliases):
        """Map a path to a set of (crate, module) targets."""
        segs = [s for s in path.split('::') if s]
        if not segs: return set()
        c = crates.get(cr)
        if c is None:
            if segs[0] in aliases:
                cr = '@none'
            else:
                return set()
        if segs[0] == 'super' and file is not None:
            # depth of file within its top module
            if mod == 'ROOT': return set()
            rel_files = c.modules.get(mod, [])
            depth = 0
            f = file
            base = os.path.dirname(c.root_file)
            relp = os.path.relpath(f, base)
            parts = relp.split(os.sep)
            stem = os.path.splitext(parts[-1])[0]
            depth = len(parts) - (1 if stem == 'mod' else 0)
            ups = 0
            while ups < len(segs) and segs[ups] == 'super': ups += 1
            if ups >= depth:
                rest = segs[ups:]
                return resolve(cr, mod, None, '::'.join(['crate'] + rest), aliases) if rest else {(cr, 'ROOT')}
            return set()
        if segs[0] == 'crate':
            if len(segs) == 1: return {(cr, 'ROOT')}
            s1 = segs[1]
            if s1 in c.modules or s1 in c.inline: return {(cr, s1)}
            if s1 in reexp[cr]: return {(cr, reexp[cr][s1])}
            if s1 in macros[cr]: return {(cr, macros[cr][s1])}
            return {(cr, 'ROOT')}
        if segs[0] in aliases and (segs[0] != cr or file is None and mod == '@bin'):
            dc = aliases[segs[0]]
            out = {(dc, 'ROOT')}
            if len(segs) > 1:
                s1 = segs[1]
                d = crates[dc]
                if s1 in d.modules or s1 in d.inline: out.add((dc, s1))
                elif s1 in reexp[dc]: out.add((dc, reexp[dc][s1]))
                elif s1 in macros[dc]: out.add((dc, macros[dc][s1]))
            return out
        if c is not None and mod == 'ROOT' and (segs[0] in c.modules or segs[0] in c.inline):
            return {(cr, segs[0])}
        return set()

    edges = defaultdict(set)
    def scan(cr, mod, file, s, aliases, node):
        for p in paths_in(s):
            for t in resolve(cr, mod, file, p, aliases):
                if t != node: edges[node].add(t)
        # bare names re-exported by the crate itself or brought by `use dep::X` are handled via paths;
        # macro calls name! for exported macros of deps and self
        for mm in re.finditer(rf'\b({IDENT})!', s):
            nm = mm.group(1)
            for dc in set(aliases.values()) | {cr}:
                if nm in macros[dc]:
                    t = (dc, macros[dc][nm])
                    if t != node: edges[node].add(t)
        # impl reverse edges (same crate)
        if cr in crates:
            for mm in re.finditer(rf'\bimpl\b(?:\s*<[^{{;]*?>)?\s+(?:[^{{;]*?\bfor\s+)?(?:{IDENT}::)*({IDENT})', s):
                ty = mm.group(1)
                for m2 in defs[cr].get(ty, ()):
                    if (cr, m2) != node: edges[(cr, m2)].add(node)

    LIVE_ATTR = re.compile(r'#\s*\[\s*(?:no_mangle|unsafe\s*\(\s*no_mangle|export_name|wasm_bindgen|ctor|used)\b|inventory::submit!|linkme::|#\s*\[\s*(?:tokio::main|test)\b')
    roots, test_roots, proof_roots = set(), set(), set()
    pkg_by_name = {p['name']: p for p in ws}
    for c in crates.values():
        aliases = alias[c.pkg]
        scan(c.name, 'ROOT', c.root_file, c.root_scan, aliases, (c.name, 'ROOT'))
        for m, fs in c.modules.items():
            for f in fs:
                s = T(f)
                scan(c.name, m, f, s, aliases, (c.name, m))
                if LIVE_ATTR.search(open(f, errors='ignore').read()) and m not in c.cfg_test:
                    if re.search(r'#\s*\[\s*(?:no_mangle|unsafe\s*\(\s*no_mangle|export_name|wasm_bindgen|ctor|used)\b|inventory::submit!|linkme::', open(f, errors='ignore').read()):
                        roots.add((c.name, m))
        for m, s in c.inline.items():
            scan(c.name, m, None, s, aliases, (c.name, m))
        for m in c.cfg_test:
            test_roots.add((c.name, m))
        if c.kind & {'cdylib', 'staticlib', 'proc-macro'} or c.pkg in api_roots:
            roots.add((c.name, 'ROOT'))
        if c.pkg in api_roots:
            pub = set(re.findall(rf'\bpub\s+mod\s+({IDENT})', c.root_text)) | {m for m in reexp[c.name].values()}
            for m in pub: roots.add((c.name, m))
        if os.path.realpath(c.root_file) in shell_files:
            proof_roots.update((c.name, m) for m in c.inline)
        for m, files in [*c.modules.items(), ('ROOT', [c.root_file])]:
            for f in files:
                source = os.path.realpath(f)
                if source in proof_files:
                    proof_roots.add((c.name, m))
                for item in entrypoints.get((c.pkg, source), ()):
                    scope, _, declaration = item.rpartition(' > ')
                    kind, name = declaration.split(' ', 1)
                    declaring_mod = m
                    if m == 'ROOT' and scope.startswith('mod '):
                        declaring_mod = scope.split(' > ', 1)[0].removeprefix('mod ')
                    roots.add((c.name, declaring_mod))
                    if kind == 'mod' and declaring_mod == 'ROOT':
                        roots.add((c.name, name))
                    elif kind == 'use':
                        path = name.split(' as ', 1)[0].removeprefix('::')
                        if declaring_mod == 'ROOT':
                            path = path.removeprefix('self::')
                        roots.update(resolve(c.name, declaring_mod, f, path, aliases))

    # bin / build / test / bench / example targets
    target_nodes = {}
    for p in ws:
        aliases = alias[p['name']]
        for t in p['targets']:
            k = set(t['kind'])
            if k & {'lib', 'rlib', 'proc-macro', 'cdylib', 'staticlib'}: continue
            node = ('@' + p['name'], t['name'] + ':' + '/'.join(sorted(k)))
            files = set(); collect_tree(t['src_path'], files, set(), owns_dir=True, verification_root=root_dir)
            for f in files:
                target_nodes.setdefault(f, set()).add(node)
                s = production_text(strip(open(f, errors='ignore').read()))
                for pth in paths_in(s):
                    segs = [x for x in pth.split('::') if x]
                    if segs and segs[0] in aliases:
                        for tt in resolve('@bin', '@bin', None, pth, aliases): edges[node].add(tt)
                for mm in re.finditer(rf'\b({IDENT})!', s):
                    for dc in set(aliases.values()):
                        if mm.group(1) in macros[dc]: edges[node].add((dc, macros[dc][mm.group(1)]))
            (test_roots if k & {'test', 'bench', 'example'} else roots).add(node)

    member_dirs = [os.path.dirname(p['manifest_path']) + os.sep for p in ws]
    all_alias = {c.name: c.name for c in crates.values()}
    for p in ws:
        for d in p['dependencies']:
            if d.get('rename') and d['name'] in lib_of: all_alias[d['rename'].replace('-', '_')] = lib_of[d['name']]
    ext_node = ('@external', 'non-workspace rust')
    for d in [os.path.join(root_dir, x) for x in ('external', 'tools', 'services', 'crates', 'npm-packages')] + list(extra_roots):
        for r, ds, fs in os.walk(d):
            ds[:] = [x for x in ds if x not in ('target', 'node_modules', '.git', 'dist')]
            if any((r + os.sep).startswith(m) for m in member_dirs): continue
            for fn in fs:
                if not fn.endswith('.rs'): continue
                file = os.path.join(r, fn)
                if proof_source(root_dir, os.path.realpath(file)): continue
                s2 = production_text(strip(open(file, errors='ignore').read()))
                for pth in paths_in(s2):
                    segs = [x for x in pth.split('::') if x]
                    if segs and segs[0] in all_alias:
                        for tt in resolve('@bin', '@bin', None, pth, all_alias): edges[ext_node].add(tt)
    roots.add(ext_node)

    legacy, reverse = [], []
    production_includes = defaultdict(set)
    module_bindings = defaultdict(list)
    for file, rows in bindings.items():
        if file not in owner: continue
        node = owner[file]
        module_bindings[node].extend(rows)
        if any(row['role'] == 'verified' and row['consumers'].get('areas') for row in rows):
            proof_roots.add(node)
    scan_dirs = [os.path.join(root_dir, d) for d in ('crates', 'services', 'external', 'verification', 'tools', 'npm-packages', 'vendor')] + list(extra_roots)
    for d in scan_dirs:
        for r, ds, fs in os.walk(d):
            ds[:] = [x for x in ds if x not in ('target', 'node_modules', '.git', 'dist')]
            for fn in fs:
                if not fn.endswith('.rs'): continue
                fp = os.path.join(r, fn)
                try: raw = open(fp, errors='ignore').read()
                except OSError: continue
                is_proof = proof_source(root_dir, os.path.realpath(fp))
                for role, target, ghost in literal_source_edges(raw, fp):
                    entry = {'source': os.path.relpath(fp, root_dir),
                             'target': os.path.relpath(target, root_dir), 'role': role,
                             'missing': not os.path.exists(target), 'ghost': ghost}
                    if is_proof:
                        if os.path.realpath(target).startswith(os.path.realpath(root_dir) + os.sep) and not proof_source(root_dir, target):
                            legacy.append(entry)
                        continue
                    nodes = target_nodes.get(fp, set())
                    if fp in owner:
                        nodes = nodes | {owner[fp]}
                    if proof_source(root_dir, os.path.realpath(target)):
                        if nodes: reverse.append(entry)
                        continue
                    if ghost or not nodes: continue
                    for node in nodes:
                        production_includes[target].add(node)
                        if target in owner and role in ('path', 'include'):
                            edges[node].add(owner[target])

    def reach(start):
        seen = set(start); st = list(start)
        while st:
            n = st.pop()
            # a live crate module makes its crate ROOT live
            if n[0] in crates and n[1] != 'ROOT':
                pass
            for t in edges.get(n, ()):
                if t not in seen: seen.add(t); st.append(t)
        return seen
    live = reach(roots)
    live_t = reach(test_roots)
    live_p = reach(proof_roots)
    global WHY
    def why(target):
        for label, start in (('live', roots), ('test', test_roots), ('proof', proof_roots)):
            par = {r: None for r in start}; st = list(par)
            while st:
                n = st.pop(0)
                if n == target: break
                for t in edges.get(n, ()):
                    if t not in par: par[t] = n; st.append(t)
            if target in par:
                chain = [target]
                while par[chain[-1]] is not None: chain.append(par[chain[-1]])
                return [('[' + label + ']', '')] + list(reversed(chain))
        return None
    WHY = why

    # orphans
    orphans = []
    for p in ws:
        src = os.path.join(os.path.dirname(p['manifest_path']), 'src')
        reached = set()
        for t in p['targets']:
            collect_tree(t['src_path'], reached, set(), owns_dir=True, verification_root=root_dir)
        for r, ds, fs in os.walk(src):
            for fn in fs:
                fp = os.path.join(r, fn)
                if fn.endswith('.rs') and fp not in reached and fp not in owner and not any(fp == os.path.normpath(x) for x in ()):
                    orphans.append(fp)
    orphans = [f for f in orphans if os.path.realpath(f) not in proof_files and not production_includes.get(f, set()) & live]

    report = {'dead': [], 'test_only': [], 'proof_only': [], 'orphans': sorted(orphans),
              'legacy_proof_includes': legacy, 'reverse_proof_inputs': reverse,
              'declared_proof_inputs': declared_inputs, 'binding_issues': binding_issues,
              'orphan_bindings': {os.path.relpath(f, root_dir): bindings[f] for f in orphans if f in bindings}}
    for c in crates.values():
        for m in sorted(set(c.modules) | set(c.inline)):
            if m in c.cfg_test: continue
            node = (c.name, m)
            lines = sum(open(f, errors='ignore').read().count('\n') for f in c.modules.get(m, []))
            files = [os.path.relpath(f, root_dir) for f in c.modules.get(m, [])]
            if node in live: continue
            entry = {'crate': c.pkg, 'module': m, 'lines': lines, 'files': files,
                     'test_reachable': node in live_t, 'proof_reachable': node in live_p,
                     'bindings': module_bindings[node],
                     'referenced_by': sorted({f'{a[0]}::{a[1]}' for a, ts in edges.items() if node in ts})}
            report['test_only' if node in live_t else 'proof_only' if node in live_p else 'dead'].append(entry)
    return report

def main():
    a = sys.argv[1:]
    if not a: print(__doc__); sys.exit(2)
    meta = json.load(open(a[0]))
    out = a[a.index('--json') + 1] if '--json' in a else None
    extra = [a[i + 1] for i, x in enumerate(a) if x == '--extra-root']
    api = [a[i + 1] for i, x in enumerate(a) if x == '--api-root']
    skipd = [a[i + 1] for i, x in enumerate(a) if x == '--skip-dir']
    bindings = a[a.index('--proof-bindings') + 1] if '--proof-bindings' in a else None
    rep = analyze(meta, extra, api, skipd, bindings)
    for i, x in enumerate(a):
        if x == '--why':
            cr, md = a[i + 1].split('::')
            ch = WHY((cr.replace('-', '_'), md))
            print(f"WHY {a[i + 1]}: " + (' -> '.join(f'{n[0]}::{n[1]}' for n in ch) if ch else 'unreachable'))
    if out: json.dump(rep, open(out, 'w'), indent=1)
    print(f"DEAD top-level modules: {len(rep['dead'])} ({sum(d['lines'] for d in rep['dead'])} lines)")
    for d in sorted(rep['dead'], key=lambda d: (d['crate'], d['module'])):
        print(f"  {d['crate']}::{d['module']}  ({d['lines']} lines)" + (f"  only from dead: {', '.join(d['referenced_by'][:4])}" if d['referenced_by'] else ''))
    print(f"TEST-ONLY top-level modules: {len(rep['test_only'])}")
    for d in rep['test_only']: print(f"  {d['crate']}::{d['module']}  ({d['lines']} lines)")
    print(f"PROOF-ONLY top-level modules: {len(rep['proof_only'])}")
    for d in rep['proof_only']: print(f"  {d['crate']}::{d['module']}  ({d['lines']} lines)")
    print(f"ORPHAN files (no mod/path/include reaches them): {len(rep['orphans'])}")
    for f in rep['orphans']: print('  ' + os.path.relpath(f, meta.get('workspace_root', '')))
    for issue in rep['binding_issues']: print('  ' + issue)
    if rep['declared_proof_inputs']:
        print(f"Declared model and review inputs: {len(rep['declared_proof_inputs'])}")
    for kind in ('legacy_proof_includes', 'reverse_proof_inputs'):
        for edge in rep[kind]:
            print(f"  {kind}: {edge['source']} -> {edge['target']}" + (' (missing)' if edge['missing'] else ''))

if __name__ == '__main__':
    main()
