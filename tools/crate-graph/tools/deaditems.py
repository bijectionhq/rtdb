#!/usr/bin/env python3
"""deaditems: find dead module-level items (fn, struct, enum, trait, type, const, static, union, macro_rules!)
inside a Cargo workspace, from source only (no compilation). Companion to deadmods.py (whole modules).

usage: deaditems.py <cargo-metadata.json> [--json out.json] [--skip-dir DIR ...] [--crate PKG ...] [--min-lines N] [--api-root PKG ...] [--proof-bindings bindings.json]
  --api-root PKG: treat PKG's public API as an additional production root.
  Production roots include external-consumers and root-entrypoints.allow by default.
  Verification shell files with a require match are proof roots by default, alongside registered Verus functions.

Model
- Items are column-0 definitions in every file reached through each workspace crate's module tree
  (inline module bodies included). An item's body runs to the next column-0 item or attribute.
- A use of an item is any occurrence of its name as a word in stripped code (comments and string contents
  removed) other than: its own definition, its own body, `impl ... Name` headers and their bodies (an impl of a
  type is not a use of it), and `pub use` re-export lines (a re-export is not a use).
- Production, test and proof roots are traversed independently. Uses inside an item only
  contribute to the reach of roots that reach that item.
- External consumers in tools/crate-graph/external-consumers root a crate's public API, like --api-root.
  Declared process and harness entrypoints in root-entrypoints.allow root their listed declarations.
- Production and test references are source heuristics.
  Registered Verus functions, verification shell require matches, and exact declarations in the resolver inventory establish proof reach.
  Reviewed sources and legacy includes are diagnostics.
  Unresolved ghost occurrences are diagnostics.
- Always live: main, #[test]/#[bench] fns, #[no_mangle]/#[export_name]/#[wasm_bindgen]/#[ctor] items,
  #[proc_macro*] fns and items in vendored or skipped packages.
  Names shorter than 3 characters, and trait-method-like names that also appear as `.name(` method calls, are
  treated as used by method syntax when the item is a fn inside an impl-free position (conservative).
Reasoning is by name, so homonyms keep each other alive: it can miss dead items, it should not call live
items dead.
"""
import json, os, re, sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from deadmods import (binding_index, collect_tree, declared_entrypoints, declared_proof_inputs, external_api_roots,
                      ghost_spans, literal_source_edges, mask_spans, proof_source, registered_proof_functions,
                      repository_root, shell_proof_files, strip)  # noqa: E402
from root_entrypoints import publication  # noqa: E402

IDENT = r'[A-Za-z_][A-Za-z0-9_]*'
ITEM_START = re.compile(rf'^(?:pub(?:\s*\([^)]*\))?\s+)?(?:(?:default|async|const|unsafe|extern\s*(?:"[^"]*")?)\s+)*'
                        rf'(fn|struct|enum|trait|type|const|static|union|macro_rules!|impl|mod|use|extern\s+crate)(?:\b|(?<=!))\s*({IDENT})?', re.M)
ATTR_LINE = re.compile(r'^#!?\[', re.M)
# A column-0 macro invocation (`name! {`, `path::name!(`) ends the previous item's body; its tokens are roots.
MACRO_CALL = re.compile(rf'^(?!macro_rules!)(?:{IDENT}::)*{IDENT}!\s*[({{\[]', re.M)
ALWAYS_LIVE_ATTR = re.compile(r'#\s*\[\s*(?:test|bench|no_mangle|unsafe\s*\(\s*no_mangle|export_name|wasm_bindgen|ctor|proc_macro\w*|tokio::test|rstest|test_case|async_test|used)\b')
# Macros whose string arguments are format strings: any of their string literals may capture `{NAME}`.
FORMAT_MACRO = re.compile(
    r'\b(?P<name>format|format_args|format_args_nl|print|println|eprint|eprintln|panic|todo|unimplemented|unreachable'
    r'|write|writeln|ensure|bail|anyhow|format_err|assert|assert_eq|assert_ne|debug_assert|debug_assert_eq'
    r'|debug_assert_ne|error|warn|info|debug|trace|event)!\s*(?P<open>[([{])'
)
MACRO_STRING = re.compile(r'"(?:\\[\s\S]|[^"\\])*"|r(?P<hashes>#*)"(?s:.*?)"(?P=hashes)')
CLOSE = {'(': ')', '[': ']', '{': '}'}

def macro_arguments(raw, start, opener):
    """The raw text of a macro's balanced argument list from its opening delimiter, skipping string literals."""
    depth, i, n = 0, start, len(raw)
    while i < n:
        literal = MACRO_STRING.match(raw, i) if raw[i] in '"r' and (raw[i] == '"' or i == 0 or not (raw[i - 1].isalnum() or raw[i - 1] == '_')) else None
        if literal:
            i = literal.end(); continue
        c = raw[i]
        if c in '([{': depth += 1
        elif c in ')]}':
            depth -= 1
            if depth == 0: return raw[start:i + 1]
        i += 1
    return raw[start:]
FORMAT_CAPTURE = re.compile(rf'(?<!\{{)\{{({IDENT})(?::[^}}]*)?\}}')
SOURCE_READER = re.compile(r'\bpub\s+(?:const|static|fn|struct|enum|type|trait)\s+(' + IDENT + r')\s*[:(<{=;]')
STRING_ATTRIBUTE = re.compile(r'#\s*\[[^\]]*"[^"]*"[^\]]*\]')
STRING_VALUE = re.compile(r'"((?:\\.|[^"\\])*)"')

def literal_uses(raw, stripped):
    """Format captures and registered attribute names can refer to Rust items."""
    for match in FORMAT_MACRO.finditer(raw):
        captured = [name for literal in MACRO_STRING.finditer(macro_arguments(raw, match.start('open'), match['open']))
                    for name in FORMAT_CAPTURE.findall(literal.group())]
        if not captured: continue
        pos = len(strip(raw[:match.start()]))
        if stripped.startswith(match['name'] + '!', pos):
            for name in captured:
                yield name, pos
    for match in STRING_ATTRIBUTE.finditer(raw):
        pos = len(strip(raw[:match.start()]))
        if stripped.startswith('#', pos):
            for value in STRING_VALUE.findall(match.group()):
                for name in re.findall(IDENT, value):
                    yield name, pos

def is_test_path(path):
    b = os.path.basename(path)
    return ('/tests/' in path or '/benches/' in path or '/examples/' in path or b == 'tests.rs'
            or b.endswith('_tests.rs') or b.startswith('test_') or '/tests.rs' in path or '/testing/' in path
            or b == 'testing.rs')

def cfg_test_spans(st):
    """Spans of `#[cfg(test)] mod x { ... }` and `#[cfg(test)] <item> { ... }` blocks in stripped text."""
    spans = []
    for m in re.finditer(r'#\s*\[\s*cfg\s*\(\s*(?:all\s*\(\s*)?test\b[^\]]*\]', st):
        i = st.find('{', m.end()); semi = st.find(';', m.end())
        if i < 0 or (0 <= semi < i): continue
        d = 0; j = i
        while j < len(st):
            if st[j] == '{': d += 1
            elif st[j] == '}':
                d -= 1
                if d == 0: break
            j += 1
        spans.append((m.start(), j + 1))
    return spans

def analyze(meta, skip_dirs=(), only=(), min_lines=0, api_roots=(), proof_bindings=None):
    pk = {p['id']: p for p in meta['packages']}
    root = meta.get('workspace_root', '')
    repo = repository_root(root)
    api_roots = set(api_roots) | external_api_roots(repo)
    entrypoints = declared_entrypoints(repo)
    bindings, binding_issues = binding_index(root, proof_bindings)
    registered_proofs = registered_proof_functions(root)
    shell_files = shell_proof_files(repo)
    declared_inputs, input_issues = declared_proof_inputs(root)
    binding_issues.extend(input_issues)
    skip = [os.path.normpath(os.path.join(root, d)) + os.sep for d in skip_dirs]
    ws = [pk[i] for i in meta['workspace_members']]
    judged = [p for p in ws if not any(p['manifest_path'].startswith(x) for x in skip)]
    # files per package, with test classification of whole files (test targets, cfg(test) mods)
    files = {}   # path -> (pkg, kind) kind in prod/test
    for p in ws:
        for t in p['targets']:
            reached = set(); collect_tree(t['src_path'], reached, set(), owns_dir=True, verification_root=root)
            k = 'test' if set(t['kind']) & {'test', 'bench', 'example'} else 'prod'
            for f in reached:
                kk = 'test' if (k == 'test' or is_test_path(f)) else 'prod'
                if f not in files or files[f][1] == 'test': files[f] = (p['name'], kk)
    # files under cfg(test) file-backed modules
    for f, (pn, k) in list(files.items()):
        raw = open(f, errors='ignore').read()
        for m in re.finditer(rf'#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]\s*(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+({IDENT})\s*;', raw):
            base = os.path.dirname(f); stem = os.path.splitext(os.path.basename(f))[0]
            d = base if stem in ('lib', 'main', 'mod') else os.path.join(base, stem)
            sub = set()
            for c in (os.path.join(d, m.group(1) + '.rs'), os.path.join(d, m.group(1), 'mod.rs')):
                if os.path.isfile(c): collect_tree(c, sub, set(), verification_root=root); break
            for s2 in sub:
                if s2 in files: files[s2] = (files[s2][0], 'test')
    judged_names = {p['name'] for p in judged}

    text = {f: strip(open(f, errors='ignore').read()) for f in files}
    aliases = {p['name']: {(d.get('rename') or d['name']).replace('-', '_'): d['name']
                           for d in p['dependencies']} for p in ws}
    entrypoint_items, entrypoint_methods = defaultdict(set), defaultdict(set)
    entrypoint_refs = set()
    for f, (pn, _) in files.items():
        declared = entrypoints.get((pn, os.path.realpath(f)))
        if not declared:
            continue
        with open(f, errors='ignore') as stream:
            raw = stream.read()
        for item, line, glob in publication(raw):
            if item not in declared or glob:
                continue
            *scope, declaration = item.split(' > ')
            kind, name = declaration.split(' ', 1)
            if kind == 'use':
                path = name.split(' as ', 1)[0].removeprefix('::').split('::')
                target_crate = aliases[pn].get(path[0], pn) if len(path) > 1 else pn
                entrypoint_refs.add((target_crate, path[-1]))
            elif any(part.startswith('impl') for part in scope):
                entrypoint_methods[f].add(line)
            else:
                entrypoint_items[f].add((line, kind, name))

    # usage corpus: workspace files + non-workspace rust (tools/external/verification) + build files
    extra = {}
    legacy, reverse = [], []
    for d in ('verification', 'external', 'tools', 'services', 'crates', 'npm-packages'):
        for r, ds, fs in os.walk(os.path.join(root, d)):
            ds[:] = [x for x in ds if x not in ('target', 'node_modules', '.git', 'dist')]
            for fn in fs:
                fp = os.path.join(r, fn)
                if d == 'tools' and fn.endswith(('.go', '.py')):
                    # A tool that reads Rust source by pattern (`^pub const NAME: ...`) uses NAME.
                    read = SOURCE_READER.findall(open(fp, errors='ignore').read())
                    if read: extra[fp] = ('ext', ' '.join(read))
                    continue
                if not fn.endswith('.rs'): continue
                is_proof = proof_source(root, os.path.realpath(fp))
                raw = open(fp, errors='ignore').read()
                for role, target, ghost in literal_source_edges(raw, fp):
                    target_is_proof = proof_source(root, os.path.realpath(target))
                    if is_proof and not target_is_proof or fp in files and target_is_proof:
                        edge = {'source': os.path.relpath(fp, root), 'target': os.path.relpath(target, root),
                                'role': role, 'missing': not os.path.exists(target), 'ghost': ghost}
                        (legacy if is_proof else reverse).append(edge)
                if fp not in files and not is_proof:
                    extra[fp] = ('test' if is_test_path(fp) else 'ext', strip(raw))

    # items
    items = []   # dict(name, kind, file, start, end, pkg, live_attr, test_ctx)
    for f, (pn, fk) in files.items():
        st = text[f]
        ghosts = list(ghost_spans(st))
        starts = sorted([(m.start(), m) for m in ITEM_START.finditer(st)] + [(m.start(), None) for m in ATTR_LINE.finditer(st)]
                        + [(m.start(), False) for m in MACRO_CALL.finditer(st)], key=lambda x: x[0])
        tspans = cfg_test_spans(st)
        for idx, (pos, m) in enumerate(starts):
            if not m: continue
            if any(a <= pos < b for a, b in ghosts): continue
            kind, name = m.group(1), m.group(2)
            if kind in ('impl', 'mod', 'use') or kind.startswith('extern') or not name: continue
            end = starts[idx + 1][0] if idx + 1 < len(starts) else len(st)
            # attributes directly above
            j = pos; k = idx - 1
            while k >= 0 and starts[k][1] is None and st[starts[k][0]:pos].count('\n') <= 40:
                j = starts[k][0]; k -= 1
            attrs = st[j:pos]
            in_test = fk == 'test' or any(a <= pos < b for a, b in tspans)
            line = st[:pos].count('\n') + 1
            public_api = (pn in api_roots and st[pos:pos + 4] == 'pub '
                          or (line, kind, name) in entrypoint_items.get(f, ()))
            items.append(dict(name=name, kind=kind.rstrip('!'), file=f, start=j, end=end, pkg=pn,
                              live_attr=bool(ALWAYS_LIVE_ATTR.search(attrs)) or name == 'main' or public_api, test_ctx=in_test,
                              line=line, lines=st[pos:end].count('\n') + 1))

    # occurrences per name: list of (file, pos, ctx)
    names = {it['name'] for it in items}
    occ = defaultdict(list)
    unresolved_ghost = set()
    word = re.compile(rf'\b({IDENT})\b')
    def ctx_of(f, pos, tspans):
        if f in files:
            if files[f][1] == 'test' or any(a <= pos < b for a, b in tspans): return 'test'
            return 'prod'
        return extra[f][0]
    for f, st in list(text.items()) + [(f, s) for f, (k, s) in extra.items()]:
        tspans = cfg_test_spans(st)
        ghosts = list(ghost_spans(st))
        for a, b in ghosts:
            unresolved_ghost.update(word.findall(st[a:b]))
        st = mask_spans(st, ghosts)
        # blank pub use lines and impl headers
        masked = re.sub(r'\bpub\s+use\s+[^;]*;', lambda m: m.group(0) if re.search(r'\bas\b', m.group(0)) else ' ' * len(m.group(0)), st)
        impl_heads = [(m.start(), m.end()) for m in re.finditer(r'(?m)^[ \t]*(?:(?:unsafe|default)\s+)*\bimpl\b[^{;]*\{', masked)]
        for m in word.finditer(masked):
            if m.group(1) in names:
                occ[m.group(1)].append((f, m.start(), ctx_of(f, m.start(), tspans),
                                        any(a <= m.start() < b for a, b in impl_heads)))
        with open(f, errors='ignore') as stream:
            raw = stream.read()
        for name, pos in literal_uses(raw, masked):
            if name in names:
                occ[name].append((f, pos, ctx_of(f, pos, tspans), False))
    # impl bodies of a type: occurrences inside `impl ... Name ... { }` belong to Name itself
    impl_of = defaultdict(list)  # file -> [(start, end, typename)]
    for f, st in text.items():
        for m in re.finditer(rf'(?m)^[ \t]*(?:(?:unsafe|default)\s+)*\bimpl\b(?:\s*<[^{{;]*?>)?\s+(?:[^{{;]*?\bfor\s+)?(?:{IDENT}::)*({IDENT})[^{{;]*\{{', st):
            i = m.end() - 1; d = 0; j = i
            while j < len(st):
                if st[j] == '{': d += 1
                elif st[j] == '}':
                    d -= 1
                    if d == 0: break
                j += 1
            impl_of[f].append((m.start(), j + 1, m.group(1)))
            if f in entrypoint_methods:
                first, last = st.count('\n', 0, m.start()) + 1, st.count('\n', 0, j) + 1
                if any(first <= line <= last for line in entrypoint_methods[f]):
                    entrypoint_refs.add((files[f][0], m.group(1)))

    import bisect
    def owner_item(f, pos, by_file):
        lst = by_file.get(f)
        if not lst: return None
        k = bisect.bisect_right(starts_of[f], pos) - 1
        if k >= 0 and lst[k]['start'] <= pos < lst[k]['end']: return lst[k]
        return None
    by_file = defaultdict(list)
    for it in items: by_file[it['file']].append(it)
    for f in by_file: by_file[f].sort(key=lambda it: it['start'])
    starts_of = {f: [it['start'] for it in lst] for f, lst in by_file.items()}

    prod_roots, test_roots, proof_roots = set(), set(), set()
    prod_edges, test_edges = defaultdict(set), defaultdict(set)
    definitions = defaultdict(list)
    attached = set()
    for it in items:
        key = id(it)
        definitions[it['name']].append(it)
        if it['test_ctx']:
            test_roots.add(key)
        elif it['live_attr'] or it['pkg'] not in judged_names or (it['pkg'], it['name']) in entrypoint_refs:
            prod_roots.add(key)
        rows = [row for row in bindings.get(it['file'], ())
                if row['line'] == it['line'] and row['item'].rsplit('::', 1)[-1] == it['name']]
        it['bindings'] = rows
        attached.update(row['contract'] for row in rows)
        if any(row['role'] == 'verified' and row['consumers'].get('areas') for row in rows):
            proof_roots.add(key)
        file = os.path.realpath(it['file'])
        if file in shell_files or it['name'] in registered_proofs.get(file, ()):
            proof_roots.add(key)
        for f, pos, ctx, in_head in occ[it['name']]:
            if in_head and it['kind'] != 'trait': continue
            if f == it['file'] and it['start'] <= pos < it['end']: continue
            if any(a <= pos < b and t == it['name'] for a, b, t in impl_of.get(f, ())): continue
            origin = owner_item(f, pos, by_file)
            if ctx == 'test' or origin is not None and origin['test_ctx']:
                roots, edges = test_roots, test_edges
            else:
                roots, edges = prod_roots, prod_edges
            if origin is None:
                roots.add(key)
            else:
                edges[id(origin)].add(key)

    def reachable(roots, *graphs):
        seen = set(roots)
        pending = list(roots)
        while pending:
            head = pending.pop()
            for graph in graphs:
                for target in graph.get(head, ()):
                    if target not in seen:
                        seen.add(target)
                        pending.append(target)
        return seen

    prod = reachable(prod_roots, prod_edges)
    tests = reachable(test_roots, prod_edges, test_edges)
    proof = reachable(proof_roots, prod_edges)
    for rows in bindings.values():
        for row in rows:
            if row['contract'] not in attached:
                binding_issues.append(f"{row['contract']}: source item is outside the detector's definition grammar")
    rep = {'dead': [], 'test_only': [], 'proof_only': [], 'binding_issues': binding_issues,
           'unresolved_ghost_names': sorted(unresolved_ghost & names),
           'ambiguous_item_names': sorted(name for name, items in definitions.items() if len(items) > 1),
           'legacy_proof_includes': legacy, 'reverse_proof_inputs': reverse,
           'declared_proof_inputs': declared_inputs}
    for it in items:
        key = id(it)
        if (key in prod or it['test_ctx'] or it['pkg'] not in judged_names
                or it['lines'] < min_lines or (only and it['pkg'] not in only)):
            continue
        s = 'test_only' if key in tests else 'proof_only' if key in proof else 'dead'
        rep[s].append({'crate': it['pkg'], 'item': it['name'], 'kind': it['kind'], 'lines': it['lines'],
                       'at': f"{os.path.relpath(it['file'], root)}:{it['line']}", 'bindings': it['bindings'],
                       'test_reachable': key in tests, 'proof_reachable': key in proof})
    return rep

def main():
    a = sys.argv[1:]
    if not a: print(__doc__); sys.exit(2)
    meta = json.load(open(a[0]))
    skipd = [a[i + 1] for i, x in enumerate(a) if x == '--skip-dir']
    only = [a[i + 1] for i, x in enumerate(a) if x == '--crate']
    ml = int(a[a.index('--min-lines') + 1]) if '--min-lines' in a else 0
    api = [a[i + 1] for i, x in enumerate(a) if x == '--api-root']
    bindings = a[a.index('--proof-bindings') + 1] if '--proof-bindings' in a else None
    rep = analyze(meta, skipd, only, ml, api, bindings)
    if '--json' in a: json.dump(rep, open(a[a.index('--json') + 1], 'w'), indent=1)
    for k, title in (('dead', 'DEAD items'), ('test_only', 'TEST-ONLY items'), ('proof_only', 'PROOF-ONLY items')):
        xs = sorted(rep[k], key=lambda d: (d['crate'], d['at']))
        print(f"{title}: {len(xs)} ({sum(d['lines'] for d in xs)} lines)")
        for d in xs: print(f"  {d['crate']}  {d['kind']} {d['item']}  ({d['lines']} lines)  {d['at']}")
    for issue in rep['binding_issues']: print('  ' + issue)
    if rep['declared_proof_inputs']:
        print(f"Declared model and review inputs: {len(rep['declared_proof_inputs'])}")
    if rep['unresolved_ghost_names']:
        print(f"Unresolved ghost names: {len(rep['unresolved_ghost_names'])}")
    for kind in ('legacy_proof_includes', 'reverse_proof_inputs'):
        for edge in rep[kind]:
            print(f"  {kind}: {edge['source']} -> {edge['target']}" + (' (missing)' if edge['missing'] else ''))

if __name__ == '__main__':
    main()
