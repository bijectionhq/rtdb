"""persisted.py: the names RTDB writes into durable state or puts on the wire, and a check that none of them changes
without a FORMAT_VERSION bump.

usage: persisted.py [--meta META] [--snapshot PATH] [--format-version-file PATH] (--print | --write | --check)

Extracted from production source (test code, test targets and the test crates are skipped):
  serde.*      container `rename`, `tag`, `content`, `rename_all`; field `rename`; the wire tag and aliases of every
               variant of a serialized enum that is not `untagged`
  proto.*      message, enum, enum value, field (with its number) and rpc names from the `.proto` files under the
               workspace (the vendored Google registry protos are third-party and skipped)
  prost.tag    `#[prost(.., tag = "N")]` members of Rust-side prost types, keyed by type, tag and wire kind
  key.prefix   the leading `segment/` of object-key literals in key builders and matchers
  metric       dotted metric names in the metrics crate and in files that build `CatalogMetric`s
  error.code   namespaced `rtdb…/code` anomaly codes

Names are keyed by the name itself (with its owning type for serde and prost), never by file, so moving code does
not change the snapshot. `--check` fails when a snapshot name is gone, unless FORMAT_VERSION (rtdb_format) is above
the snapshot's, in which case it regenerates the snapshot; new names pass and are printed. A name that was never
really persisted (a variant only ever encoded positionally, say) is dropped with `--write`, and the commit says why.
"""
import argparse, json, os, re, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
TEST_CRATES = {'rtdb-acceptance', 'rtdb-e2e', 'rtdb-simulation', 'rtdb-testkit'}
TEST_FEATURES = {'dst', 'testing', 'test-util', 'test-support'}
IDENT = cg.IDENT

def skipped(f, off):
    region, feats = f.region_at(off)
    return region in (cg.TEST, cg.BUILD) or bool(set(feats) & TEST_FEATURES)


# serde --------------------------------------------------------------------------------------------------------------

ITEM = re.compile(rf'(?<![A-Za-z0-9_])(enum|struct)\s+({IDENT})')
VIS = re.compile(r'pub(?:\s*\([^)]*\))?\s+$')


def item_start(code, at):
    """Offset of the item whose `enum`/`struct` keyword is at `at`, its visibility included."""
    v = VIS.search(code, max(0, at - 40), at)
    return v.start() if v else at
SERDE_KV = re.compile(r'\b(rename_all|rename|tag|content|alias)\s*=\s*"([^"]*)"')


def attrs_before(code, at):
    """[(start, end)] of the outer attributes directly above the item starting at `at`, nearest last."""
    out, i = [], at
    while True:
        j = i - 1
        while j >= 0 and code[j].isspace(): j -= 1
        if j < 0 or code[j] != ']': return out[::-1]
        depth, k = 0, j
        while k >= 0:
            if code[k] == ']': depth += 1
            elif code[k] == '[':
                depth -= 1
                if depth == 0: break
            k -= 1
        h = k - 1
        while h >= 0 and code[h].isspace(): h -= 1
        if h < 0 or code[h] != '#': return out[::-1]
        out.append((h, j + 1)); i = h


def serde_args(attr_texts):
    """(key/value pairs, flags) from every `serde(..)` in the attribute texts."""
    kv, flags = [], set()
    for t in attr_texts:
        m = re.match(r'#\s*\[\s*serde\s*\((.*)\)\s*\]\s*$', t, re.S)
        if not m: continue
        body = m.group(1)
        kv += SERDE_KV.findall(body)
        flags |= set(re.findall(r'\b(untagged|transparent|skip|skip_serializing|skip_deserializing|other)\b(?!\s*[=(_])', body))
    return kv, flags


def split_words(name):
    if '_' in name or name.islower(): return [w for w in name.split('_') if w]
    return re.findall(r'[A-Z]+(?![a-z])|[A-Z][a-z0-9]*|[a-z0-9]+', name)


def case(name, rule, variant):
    """serde's `rename_all` for a variant (PascalCase) or a field (snake_case) name."""
    if rule is None: return name
    if variant:
        snake = re.sub(r'(?<!^)([A-Z])', r'_\1', name).lower()
        pascal = name
    else:
        snake = name
        pascal = ''.join(w[:1].upper() + w[1:] for w in name.split('_'))
    return {'lowercase': name.lower(), 'UPPERCASE': name.upper(), 'PascalCase': pascal,
            'camelCase': pascal[:1].lower() + pascal[1:], 'snake_case': snake, 'SCREAMING_SNAKE_CASE': snake.upper(),
            'kebab-case': snake.replace('_', '-'), 'SCREAMING-KEBAB-CASE': snake.replace('_', '-').upper()}.get(rule, name)


def top_level_parts(code, a, b):
    """[(start, end)] of the comma-separated parts of code[a:b] at bracket depth 0."""
    parts, depth, s = [], 0, a
    for i in range(a, b):
        ch = code[i]
        if ch in '([{': depth += 1
        elif ch in ')]}': depth -= 1
        elif ch == ',' and depth == 0: parts.append((s, i)); s = i + 1
    parts.append((s, b))
    return parts


def member(f, s, e):
    """(name, [attribute texts], name offset) for one variant or field declared in code[s:e]."""
    code, attrs, i, texts = f.code, f.attrs, s, []
    while True:
        while i < e and code[i].isspace(): i += 1
        if code.startswith('#', i) and '[' in code[i:i + 3]:
            k = code.index('[', i); close = cg.match_close(code, k, '[', ']')
            texts.append(attrs[i:close + 1]); i = close + 1; continue
        break
    m = re.compile(rf'(?:pub(?:\s*\([^)]*\))?\s+)?({IDENT})').match(code, i, e)
    return (m.group(1), texts, m.start(1)) if m else (None, texts, i)


def serde_names(f, add):
    code = f.code
    for m in ITEM.finditer(code):
        if skipped(f, m.start()): continue
        spans = attrs_before(code, item_start(code, m.start()))
        texts = [f.attrs[a:b] for a, b in spans]
        derives = ' '.join(re.sub(r'\s+', '', t) for t in texts if re.match(r'#\s*\[\s*derive', t))
        if not re.search(r'\b(Serialize|Deserialize)\b', derives): continue
        kind, name = m.group(1), m.group(2)
        kv, flags = serde_args(texts)
        rule = None
        for k, v in kv:
            if k == 'rename_all': rule = v; add('serde.rename_all', f'{name}={v}')
            elif k in ('rename', 'tag', 'content'): add(f'serde.{k}', f'{name}={v}')
        j = m.end()
        while j < len(code) and code[j] not in '{(;': j += 1
        if j >= len(code) or code[j] == ';': continue
        close = cg.match_close(code, j, code[j], '}' if code[j] == '{' else ')')
        if code[j] == '(': continue  # tuple struct: positional
        for s, e in top_level_parts(code, j + 1, close):
            mname, mtexts, _ = member(f, s, e)
            if not mname: continue
            mkv, mflags = serde_args(mtexts)
            if mflags & {'skip', 'skip_serializing', 'skip_deserializing'}: continue
            wire = next((v for k, v in mkv if k == 'rename'), None)
            if kind == 'enum':
                if 'untagged' in flags: continue
                add('serde.variant', f'{name}::{wire or case(mname, rule, True)}')
                for k, v in mkv:
                    if k == 'alias': add('serde.alias', f'{name}::{v}')
            else:
                if wire: add('serde.field', f'{name}.{wire}')
                for k, v in mkv:
                    if k == 'alias': add('serde.alias', f'{name}.{v}')


# prost (Rust side) --------------------------------------------------------------------------------------------------

PROST = re.compile(r'#\s*\[\s*prost\s*\(([^\]]*)\)\s*\]')


def prost_names(f, add):
    code = f.code
    for m in ITEM.finditer(code):
        if skipped(f, m.start()): continue
        texts = [f.attrs[a:b] for a, b in attrs_before(code, item_start(code, m.start()))]
        derives = ' '.join(t for t in texts if re.match(r'#\s*\[\s*derive', t))
        if not re.search(r'\b(Message|Oneof|Enumeration)\b', derives): continue
        j = m.end()
        while j < len(code) and code[j] not in '{(;': j += 1
        if j >= len(code) or code[j] != '{': continue
        close = cg.match_close(code, j)
        for s, e in top_level_parts(code, j + 1, close):
            mname, mtexts, _ = member(f, s, e)
            for t in mtexts:
                p = PROST.match(t)
                if not p: continue
                body = p.group(1)
                tags = re.search(r'\btags?\s*=\s*"([^"]*)"', body)
                wire = re.sub(r'\s+', '', re.sub(r'\btags?\s*=\s*"[^"]*"', '', body)).strip(',')
                for tag in (tags.group(1).replace(' ', '').split(',') if tags else []):
                    add('prost.tag', f'{m.group(2)}#{tag}={wire}')


# literals: key prefixes, metrics, error codes -----------------------------------------------------------------------

LITERAL = re.compile(r'"((?:[^"\\]|\\.)*)"')
KEY_CONTEXT = re.compile(r'(?:format!\(|strip_prefix\(|starts_with\(|ObjectKey::new\(|:\s*&(?:\'static\s+)?str\s*=\s*|'
                         r'push_str\(|split_once\()\s*$')
KEY_PREFIX = re.compile(r'(~?[a-z][a-z0-9_-]*)/')
# Path-shaped literals that are not object keys: test names, AWS ARN segments, time-zone paths, SQL function names.
NOT_KEYS = {'a', 'ab', 'alias', 'application', 'assumed-role', 'first', 'key', 'new', 'other', 'outside', 'position',
            'posix', 'prefix', 'role', 'rtdb', 'second', 'subdir', 'sun', 'test', 'xt', 'xtdb', 'zoneinfo'}
METRIC = re.compile(r'[a-z][a-z0-9_]*(?:\.[a-z0-9_]+)+')
ERROR_CODE = re.compile(r'rtdb(?:\.[a-z0-9_-]+)*/[a-z0-9][a-z0-9._-]*')


def metric_file(crate, f):
    if crate.name == 'rtdb-metrics': return '/logging' not in f.path
    return 'CatalogMetric' in f.code or bool(re.search(r'metric|prometheus|observer', os.path.basename(f.path)))


def literal_names(crate, f, add):
    is_metric = metric_file(crate, f)
    for m in LITERAL.finditer(f.attrs):
        if f.code[m.start() + 1:m.end() - 1].strip(): continue  # not a string literal (blanking leaves only spaces)
        if skipped(f, m.start()): continue
        s = m.group(1)
        if ERROR_CODE.fullmatch(s): add('error.code', s); continue
        if is_metric and METRIC.fullmatch(s) and not re.search(r'target\s*:\s*$', f.code[max(0, m.start() - 20):m.start()]):
            add('metric', s); continue
        p = KEY_PREFIX.match(s)
        if p and p.group(1) not in NOT_KEYS and KEY_CONTEXT.search(f.code[max(0, m.start() - 40):m.start()]):
            add('key.prefix', p.group(1) + '/')


# proto files --------------------------------------------------------------------------------------------------------

PROTO_TOKEN = re.compile(r'"(?:[^"\\]|\\.)*"|[A-Za-z_][A-Za-z0-9_.]*|-?\d+|[{}();=<>,\[\]]')


def proto_names(path, add):
    src = re.sub(r'//[^\n]*|/\*.*?\*/', ' ', open(path).read(), flags=re.S)
    toks = PROTO_TOKEN.findall(src)
    pkg, stack, i = '', [], 0
    scope = lambda: '.'.join(([pkg] if pkg else []) + [n for n, _ in stack if n])
    while i < len(toks):
        t = toks[i]
        if t == 'package': pkg = toks[i + 1]; i += 3; continue
        if t in ('syntax', 'import', 'option', 'reserved', 'extensions', 'edition'):
            while i < len(toks) and toks[i] != ';': i += 1
            i += 1; continue
        if t in ('message', 'enum', 'service', 'oneof', 'extend') and i + 2 < len(toks) and toks[i + 2] == '{':
            name = toks[i + 1]
            if t in ('message', 'enum', 'service'):
                full = f'{scope()}.{name}' if scope() else name
                add(f'proto.{t}', full)
                stack.append((name, t))
            else:
                stack.append(('', 'oneof' if t == 'oneof' else 'extend'))
            i += 3; continue
        if t == '}':
            if stack: stack.pop()
            i += 1; continue
        if t == 'rpc':
            add('proto.rpc', f'{scope()}.{toks[i + 1]}'); i += 2
            while i < len(toks) and toks[i] not in (';', '{'): i += 1
            if i < len(toks) and toks[i] == '{': i = i + toks[i:].index('}')
            i += 1; continue
        # a field `[label] type name = N [..];`, a map field, or an enum value `NAME = N [..];`
        j = i
        while j < len(toks) and toks[j] not in (';', '{', '}'): j += 1
        stmt = toks[i:j]
        if '=' in stmt:
            eq = stmt.index('=')
            name, num = stmt[eq - 1], stmt[eq + 1] if eq + 1 < len(stmt) else '?'
            kind = next((k for _, k in reversed(stack) if k in ('message', 'enum')), None)
            if kind == 'enum': add('proto.value', f'{scope()}.{name}={num}')
            elif kind == 'message': add('proto.field', f'{scope()}.{name}={num}')
        i = j + 1 if j < len(toks) and toks[j] == ';' else max(j, i + 1)


def proto_files(root):
    out = []
    for d, subdirs, files in os.walk(root):
        subdirs[:] = sorted(s for s in subdirs if s not in ('target', 'vendor', 'node_modules', '.git', 'tools', 'verification'))
        if f'{os.sep}google' in d[len(root):]: continue
        out += [os.path.join(d, x) for x in sorted(files) if x.endswith('.proto')]
    return out


# driver -------------------------------------------------------------------------------------------------------------

def extract(root, crates):
    names = {}
    def add(kind, name): names.setdefault(kind, set()).add(name)
    for n, c in sorted(crates.items()):
        if n in TEST_CRATES: continue
        for f in c.files.values():
            if f.region in (cg.TEST, cg.BUILD) or set(f.features) & TEST_FEATURES: continue
            serde_names(f, add)
            prost_names(f, add)
            literal_names(c, f, add)
    for p in proto_files(root):
        proto_names(p, add)
    return {k: sorted(v) for k, v in sorted(names.items())}


def format_version(path):
    m = re.search(r'pub\s+const\s+FORMAT_VERSION\s*:\s*u32\s*=\s*(\d+)\s*;', open(path).read())
    if not m: sys.exit(f'persisted: no FORMAT_VERSION in {path}')
    return int(m.group(1))


def main(argv=None, loaded=None):
    """`loaded` is (workspace root, crates) when the caller has already run cg.load."""
    ap = argparse.ArgumentParser(prog='persisted.py')
    ap.add_argument('--meta')
    ap.add_argument('--snapshot', default=os.path.join(HERE, 'persisted-names.json'))
    ap.add_argument('--format-version-file', default=os.path.join(REPO, 'rust/crates/format/src/format_floor.rs'))
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument('--print', action='store_true')
    mode.add_argument('--write', action='store_true')
    mode.add_argument('--check', action='store_true')
    a = ap.parse_args(argv)
    if loaded is None:
        _, root, crates = cg.load(a.meta or cg.workspace_meta(REPO))
        loaded = (root, crates)
    names, version = extract(*loaded), format_version(a.format_version_file)
    snapshot = dict(format_version=version, names=names)
    def write():
        with open(a.snapshot, 'w') as out:
            json.dump(snapshot, out, indent=1); out.write('\n')
    if a.print:
        for k, v in names.items():
            print(f'{k}: {len(v)}')
            for x in v: print(f'  {x}')
        return 0
    if a.write:
        write(); print(f'persisted: wrote {sum(map(len, names.values()))} names at FORMAT_VERSION {version}'); return 0
    old = json.load(open(a.snapshot))
    gone = sorted((k, x) for k, v in old['names'].items() for x in sorted(set(v) - set(names.get(k, ()))))
    new = sorted((k, x) for k, v in names.items() for x in sorted(set(v) - set(old['names'].get(k, ()))))
    for k, x in new: print(f'persisted: new {k} {x}')
    if new: print('persisted: record the new names with tools/crate-graph/persisted.py --write')
    if not gone: return 0
    if version > old['format_version']:
        write()
        print(f'persisted: FORMAT_VERSION {old["format_version"]} -> {version} accepts {len(gone)} changed names; '
              f'{os.path.relpath(a.snapshot, REPO)} regenerated, commit it')
        return 0
    print(f'persisted: {len(gone)} persisted names changed or disappeared without a FORMAT_VERSION bump '
          f'(still {version}):')
    for k, x in gone: print(f'  {k} {x}')
    print('Raise FORMAT_VERSION in rust/crates/format/src/format_floor.rs, or, if a name was never persisted, '
          'drop it with tools/crate-graph/persisted.py --write and say why in the commit.')
    return 1


if __name__ == '__main__':
    sys.exit(main())
