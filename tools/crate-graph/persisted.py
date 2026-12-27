"""persisted.py: the names RTDB writes into durable state or puts on the wire, and a check that none of them
disappears or changes silently.

usage: persisted.py [--meta META] [--snapshot PATH] [--reason REASON | --reasons FILE] (--print | --write | --check)

Extracted from production source (test code, test targets and the test crates are skipped):
  serde.*      container `rename`, `tag`, `content`, `rename_all`; field `rename`; the wire tag and aliases of every
               variant of a serialized enum that is not `untagged`
  proto.*      message, enum, enum value, field (with its number) and rpc names from the `.proto` files under the
               workspace (the vendored Google registry protos are third-party and skipped)
  prost.tag    `#[prost(.., tag = "N")]` members of Rust-side prost types, keyed by type, tag and wire kind
  key.prefix   the leading `segment/` of object-key literals in key builders and matchers, and a segment that names a key
               family, a scoped directory or a collection kind by itself
  metric       dotted metric names in the metrics crate and in files that build `CatalogMetric`s
  error.code   namespaced `rtdb…/code` anomaly codes
  wire.literal frozen idle-owner ALPN and RPC path
  External namespaces and formats are recorded against their exact dependency revision. Of the names that
  `logkeeper-persisted.json` lists, only those of formats that RTDB decodes itself or shares a store or an endpoint with are
  names of RTDB. LOGKEEPER_OWN names the rest: a keeper alone reads and writes them, so a new version of one is a
  deployment matter of Logkeeper and no change of an RTDB format.

Names are keyed by the name itself (with its owning type for serde and prost), never by file, so moving code does
not change the snapshot. Under the per-family schema model (Pass B §3.3, X5), `--check` fails when a snapshot name
disappears or changes unless:
  (a) its owning `Schema` family's `SchemaId` changed, no current family admits the previous ID, and the
      admission and frame-reading code refuses superseded IDs as `BehindSchema`, or
  (b) for `proto.field` / `proto.value`, BOTH the old number AND the old name are added to `reserved`, or
  (c) for metric names, error codes, or intentional non-schema retirements, the commit records the change in the
      snapshot via `--write --reason "<why>"` and states the reason in the commit. Names that go for different
      reasons are recorded by `--write --reasons FILE`: a JSON list of {"names": [..], "reason": ".."} that gives every
      dropped name exactly one reason.
New names pass and are printed; `--write` records them.
"""
import argparse, hashlib, json, os, re, sys, tomllib
from pathlib import Path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
TEST_CRATES = {'rtdb-acceptance'}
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


SERDE_KV = re.compile(r'\b(rename_all|rename|tag|content|alias|into|from|try_from)\s*=\s*"([^"]*)"')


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


CFG_ATTR = re.compile(r'#\s*\[\s*cfg_attr\s*\(')


def applied(attr_texts):
    """The attribute texts with every `cfg_attr` of a shipped build replaced by the attributes that it applies.

    A verified type hides its derives from Verus by `cfg_attr(not(verus_keep_ghost), ..)`, and every other build has them."""
    out = []
    for t in attr_texts:
        m = CFG_ATTR.match(t)
        if not m: out.append(t); continue
        close = cg.match_close(t, m.end() - 1, '(', ')')
        (s, e), *rest = top_level_parts(t, m.end(), close)
        given = re.sub(r'\s+', '', t[s:e])
        if given in ('test', 'verus_keep_ghost') or any(f'feature="{x}"' in given for x in TEST_FEATURES): continue
        out += applied([f'#[{t[a:b].strip()}]' for a, b in rest if t[a:b].strip()])
    return out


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
    return (m.group(1), applied(texts), m.start(1)) if m else (None, applied(texts), i)


def serde_names(f, add):
    code = f.code
    derived = []
    for m in ITEM.finditer(code):
        if skipped(f, m.start()): continue
        spans = attrs_before(code, item_start(code, m.start()))
        texts = applied([f.attrs[a:b] for a, b in spans])
        derives = ' '.join(re.sub(r'\s+', '', t) for t in texts if re.match(r'#\s*\[\s*derive', t))
        directions = set(re.findall(r'\b(Serialize|Deserialize)\b', derives))
        if directions:
            derived.append((m, texts, directions))

    both_directions = {'Serialize', 'Deserialize'}
    local_wire_types = {m.group(2) for m, _, directions in derived if directions == both_directions}
    for m, texts, directions in derived:
        kind, name = m.group(1), m.group(2)
        kv, flags = serde_args(texts)
        attrs = dict(kv)
        wire = attrs.get('into')
        # Both derived directions use the same local wire type, whose names are scanned here.
        if directions == both_directions and wire in local_wire_types and wire != name and wire == attrs.get('from', attrs.get('try_from')):
            continue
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
        texts = applied([f.attrs[a:b] for a, b in attrs_before(code, item_start(code, m.start()))])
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
# A key segment that stands alone: the directory of a scoped path, the component that names a key family, or the name of
# a kind in the table of `collection_kinds!`.
KEY_SEGMENT = re.compile(r'~?[a-z][a-z0-9_-]*')
SEGMENT_CONTEXT = re.compile(r'(?:\bScopedObjectPath::new\(|\bnamed\(\s*(?:root|group)\s*,)\s*$')
COLLECTION_KIND = re.compile(r'\s*=>\s*(?:Swept|Settled|Kept)\b')
# Path-shaped literals that are not object keys: test names, AWS ARN segments, time-zone paths, SQL function names.
NOT_KEYS = {'a', 'ab', 'alias', 'application', 'assumed-role', 'first', 'key', 'new', 'other', 'outside', 'position',
            'posix', 'prefix', 'role', 'rtdb', 'second', 'subdir', 'sun', 'test', 'xt', 'xtdb', 'zoneinfo'}
METRIC = re.compile(r'[a-z][a-z0-9_]*(?:\.[a-z0-9_]+)+')
FROZEN_WIRE = re.compile(r'\bconst IDLE_OWNER_(?:ALPN|TIME_PATH)\s*:\s*&str\s*=\s*$')
ERROR_CODE = re.compile(r'rtdb(?:\.[a-z0-9_-]+)*/[a-z0-9][a-z0-9._-]*')


def metric_file(crate, f):
    if crate.name == 'rtdb-telemetry' and '/metrics/' in f.path or crate.name == 'rtdb-host' and '/meters/' in f.path: return True
    return 'CatalogMetric' in f.code or bool(re.search(r'metric|prometheus|observer', os.path.basename(f.path)))


def literal_names(crate, f, add):
    is_metric = metric_file(crate, f)
    for m in LITERAL.finditer(f.attrs):
        if f.code[m.start() + 1:m.end() - 1].strip(): continue  # not a string literal (blanking leaves only spaces)
        if skipped(f, m.start()): continue
        s = m.group(1)
        if FROZEN_WIRE.search(f.code[max(0, m.start() - 100):m.start()]): add('wire.literal', s)
        if ERROR_CODE.fullmatch(s): add('error.code', s); continue
        if is_metric and METRIC.fullmatch(s) and not re.search(r'target\s*:\s*$', f.code[max(0, m.start() - 20):m.start()]):
            add('metric', s); continue
        p = KEY_PREFIX.match(s)
        if p and p.group(1) not in NOT_KEYS and KEY_CONTEXT.search(f.code[max(0, m.start() - 40):m.start()]):
            add('key.prefix', p.group(1) + '/')
        elif KEY_SEGMENT.fullmatch(s) and (SEGMENT_CONTEXT.search(f.code[max(0, m.start() - 60):m.start()])
                                           or COLLECTION_KIND.match(f.code, m.end())):
            add('key.prefix', s + '/')


# proto files --------------------------------------------------------------------------------------------------------

PROTO_TOKEN = re.compile(r'"(?:[^"\\]|\\.)*"|\'(?:[^\'\\]|\\.)*\'|[A-Za-z_][A-Za-z0-9_.]*|-?\d+|[{}();=<>,\[\]]')
PROTO_INT = re.compile(r'-?\d+')
PROTO_IDENT = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')
PROTO_IMPORT_RE = re.compile(r'^\s*import\s+(?:(?:public|weak)\s+)?"([^"]+)"\s*;', re.M)
PROTO_PKG_RE = re.compile(r'^\s*package\s+([A-Za-z0-9_.]+)\s*;', re.M)


def parse_reserved(stmt, bucket):
    """Record reserved number ranges and reserved field/value names from a proto `reserved ...;` statement."""
    k = 0
    while k < len(stmt):
        tok = stmt[k]
        if tok == ',':
            k += 1
            continue
        if tok[0] in ('"', "'"):
            bucket['names'].add(tok.strip('"\''))
            k += 1
            continue
        if PROTO_INT.fullmatch(tok):
            lo = int(tok)
            if k + 2 < len(stmt) and stmt[k + 1] == 'to':
                hi_tok = stmt[k + 2]
                hi = 536870911 if hi_tok == 'max' else (int(hi_tok) if PROTO_INT.fullmatch(hi_tok) else lo)
                k += 3
            else:
                hi = lo
                k += 1
            bucket['numbers'].append((lo, hi))
            continue
        if PROTO_IDENT.fullmatch(tok) and tok not in ('to', 'max'):
            bucket['names'].add(tok)
        k += 1


def proto_names(path, add, reserved):
    src = re.sub(r'//[^\n]*|/\*.*?\*/', ' ', open(path, encoding='utf-8').read(), flags=re.S)
    toks = PROTO_TOKEN.findall(src)
    pkg, stack, i = '', [], 0
    scope = lambda: '.'.join(([pkg] if pkg else []) + [n for n, _ in stack if n])
    while i < len(toks):
        t = toks[i]
        if t == 'package': pkg = toks[i + 1]; i += 3; continue
        if t == 'reserved':
            j = i + 1
            while j < len(toks) and toks[j] != ';': j += 1
            kind = next((k for _, k in reversed(stack) if k in ('message', 'enum')), None)
            if kind is not None:
                bucket = reserved.setdefault(scope(), {'numbers': [], 'names': set()})
                parse_reserved(toks[i + 1:j], bucket)
            i = j + 1; continue
        if t in ('syntax', 'import', 'option', 'extensions', 'edition'):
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


def proto_reserved(reserved, kind, entry):
    """Rule (b): a removed `proto.field` or `proto.value` is accepted iff BOTH its number and name are `reserved`."""
    if kind not in ('proto.field', 'proto.value') or '=' not in entry:
        return False
    lhs, num_s = entry.rsplit('=', 1)
    if '.' not in lhs or not PROTO_INT.fullmatch(num_s):
        return False
    scope, field_name = lhs.rsplit('.', 1)
    num = int(num_s)
    bucket = reserved.get(scope)
    if not bucket:
        return False
    return any(lo <= num <= hi for lo, hi in bucket['numbers']) and field_name in bucket['names']


# per-family Schema / SchemaId extraction ----------------------------------------------------------------------------

BUILD_FAMILY_RE = re.compile(r'\(\s*"([A-Z0-9_]+)"\s*,\s*"([^"]+\.proto)"\s*,\s*"([A-Za-z_]\w*)"\s*\)')
# A family's include directories: its own as a literal, and those that another crate publishes as `imported("rtdb-<crate>")?`.
BUILD_PROTO_IMPORT = re.compile(r'imported\("rtdb-([a-z0-9-]+)"\)\?')
BUILD_PROTO_INCLUDES_RE = re.compile(r'\.load_fds\([^,]+,\s*&\[([^\]]+)\]\s*\)')
IMPL_SCHEMA_RE = re.compile(rf'\bimpl\s+(?:[A-Za-z0-9_:]+::)?Schema\s+for\s+({IDENT})\s*\{{')
CONST_NAME_RE = re.compile(r'\bconst\s+NAME\s*:\s*&\s*\'static\s+str\s*=\s*([^;]+);')
CONST_ID_RE = re.compile(r'\bconst\s+ID\s*:\s*(?:[A-Za-z0-9_:]+::)?SchemaId\s*=\s*((?:"(?:[^"\\]|\\.)*"|[^";])+);')
BYTE_ESCAPE = r'''\\(?:[nrt0"'\\]|x[0-9a-fA-F]{2})'''
BYTE_STRING_ID_RE = re.compile(r'SchemaId\s*\(\s*\*\s*b"((?:[\x20-\x21\x23-\x5b\x5d-\x7e]|' + BYTE_ESCAPE + r')*)"\s*\)')


def proto_fingerprint(include_dirs, rel_path, seen=None):
    """Collect normalized source for a proto and its transitive descriptor imports."""
    if seen is None:
        seen = {}
    if rel_path in seen:
        return seen
    for include_dir in include_dirs:
        full = os.path.join(include_dir, rel_path)
        if os.path.isfile(full):
            break
    else:
        raise ValueError(f'protobuf import {rel_path!r} is absent from {include_dirs}')
    with open(full, encoding='utf-8') as source:
        raw = source.read()
    stripped = re.sub(r'//[^\n]*|/\*.*?\*/', ' ', raw, flags=re.S)
    seen[rel_path] = ' '.join(PROTO_TOKEN.findall(stripped))
    for dep in PROTO_IMPORT_RE.findall(stripped):
        proto_fingerprint(include_dirs, dep, seen)
    return seen


def build_schema_symbols(crate_dir):
    """Map build.rs family symbols `SYM_NAME` / `SYM_ID` to (fq_name, proto_hash)."""
    build_rs = os.path.join(crate_dir, 'build.rs')
    if not os.path.isfile(build_rs):
        return {}, {}
    text = open(build_rs, encoding='utf-8').read()
    families = BUILD_FAMILY_RE.findall(text)
    if not families:
        return {}, {}
    includes = BUILD_PROTO_INCLUDES_RE.search(text)
    if not includes:
        raise ValueError(f'{build_rs}: schema families require literal load_fds include directories')
    # Resolve named imports in declaration order without executing build.rs.
    bindings = dict(re.findall(rf'\blet\s+({IDENT})\s*=\s*(imported\("rtdb-[a-z0-9-]+"\)\?)\s*;', text[:includes.start()]))
    include_dirs = []
    for entry in includes[1].rstrip().rstrip(',').split(','):
        entry = entry.strip()
        imported = BUILD_PROTO_IMPORT.fullmatch(bindings.get(entry, entry))
        local = re.fullmatch(r'"([^"./]+)"(?:\.into\(\))?', entry)
        if imported:
            include_dirs.append(os.path.join(os.path.dirname(crate_dir), imported[1], 'proto'))
        elif local:
            include_dirs.append(os.path.join(crate_dir, local[1]))
        else:
            raise ValueError(f'{build_rs}: unresolved load_fds include directory {entry!r}')
    names, ids = {}, {}
    for sym, rel, message in families:
        full = next((os.path.join(d, rel) for d in include_dirs if os.path.isfile(os.path.join(d, rel))), None)
        if not full:
            raise ValueError(f'{build_rs}: missing schema family source {rel!r}')
        raw = open(full, encoding='utf-8').read()
        pkg_m = PROTO_PKG_RE.search(raw)
        if not pkg_m:
            continue
        fq = f'{pkg_m.group(1)}.{message}'
        parts = proto_fingerprint(include_dirs, rel)
        h = hashlib.sha256()
        for k in sorted(parts):
            h.update(k.encode('utf-8'))
            h.update(b'\0')
            h.update(parts[k].encode('utf-8'))
            h.update(b'\0')
        fp = f'proto:{h.hexdigest()}'
        names[f'{sym}_NAME'] = fq
        ids[f'{sym}_ID'] = (fq, fp)
    return names, ids


def resolve_schema_id(expr, build_ids):
    expr = expr.strip()
    symbol = re.fullmatch(rf'(?:{IDENT}\s*::\s*)*({IDENT})', expr)
    if symbol and symbol.group(1) in build_ids:
        return build_ids[symbol.group(1)]
    literal = BYTE_STRING_ID_RE.fullmatch(expr)
    if literal:
        escapes = {'n': '\n', 'r': '\r', 't': '\t', '0': '\0'}
        value = re.sub(BYTE_ESCAPE, lambda m: chr(int(m[0][2:], 16)) if m[0][1] == 'x'
                       else escapes.get(m[0][1], m[0][1]), literal[1]).encode('latin-1')
        if len(value) == 32:
            return None, f'bytes:{value.hex()}'
    return None, f'expr:{expr}'


def extract_schemas(crates):
    schemas = {}
    for n, c in sorted(crates.items()):
        if n in TEST_CRATES: continue
        build_names, build_ids = build_schema_symbols(c.dir)
        for f in c.files.values():
            if f.region in (cg.TEST, cg.BUILD) or set(f.features) & TEST_FEATURES: continue
            for m in IMPL_SCHEMA_RE.finditer(f.code):
                if skipped(f, m.start()): continue
                ty = m.group(1)
                close = cg.match_close(f.code, m.end() - 1)
                body = f.attrs[m.end() - 1:close + 1]
                name_m = CONST_NAME_RE.search(body)
                id_m = CONST_ID_RE.search(body)
                if not name_m or not id_m:
                    continue
                name_expr = name_m.group(1).strip()
                lit = re.fullmatch(r'"((?:[^"\\]|\\.)*)"', name_expr)
                if lit:
                    family_name = lit.group(1)
                else:
                    sym = re.sub(r'\s+', '', name_expr).split('::')[-1]
                    family_name = build_names.get(sym, f'{c.name}::{ty}')
                proto_scope, schema_id = resolve_schema_id(id_m.group(1), build_ids)
                entry = {
                    'crate': c.name,
                    'type': ty,
                    'schema_id': schema_id,
                }
                if proto_scope is not None:
                    entry['proto_scope'] = proto_scope
                schemas[family_name] = entry
    return dict(sorted(schemas.items()))


def rust_body(source, declaration):
    """Return a whitespace-normalized body for a uniquely matched Rust declaration."""
    header = ''.join(declaration.split()) + '{'
    if source.count(header) != 1:
        return ''
    start = source.index(header) + len(header) - 1
    return source[start + 1:cg.match_close(source, start)]


def current_id_only(root):
    """Recognize the admission and frame-reading paths that refuse a superseded identity."""
    def read(rel):
        path = os.path.join(root, 'rust', 'crates', rel)
        if not os.path.isfile(path):
            return ''
        with open(path, encoding='utf-8') as f:
            return ''.join(cg.blank(f.read()).split())

    admission = read('history/src/admission.rs')
    framing = read('value/src/schema.rs')
    inventory = rust_body(admission, 'impl SchemaInventory')
    admitted = rust_body(admission, 'impl AdmittedSchemas')
    snapshots = rust_body(admission, 'impl Register<SchemaInventory> for AdmittedSchemas')
    frames = rust_body(framing, 'impl Framed')
    frame = read('value/src/schema/frame.rs')
    refusal = rust_body(framing, 'pub fn behind_schema(family: &str, schema: SchemaId) -> Anomaly')
    if not refusal.startswith('Anomaly::from_code(crate::errors::BEHIND_SCHEMA,'):
        return False
    # Only the recognized current-ID-only path can confer the schema exception.
    checks = (
        (inventory, 'pub fn add<S: Schema>(&mut self) -> Result<()>', 'self.insert::<S>(false)'),
        (inventory, 'pub fn add_lazy<S: Schema>(&mut self) -> Result<()>', 'self.insert::<S>(true)'),
        (inventory, 'fn insert<S: Schema>(&mut self, lazy: bool) -> Result<()>', '''
            let MapEntry::Vacant(slot) = self.families.entry(S::NAME) else {
                return Err(Anomaly::from_code(crate::errors::DUPLICATE_CLAIM, format!("", S::NAME)));
            };
            slot.insert(FamilySchemas { write: S::ID, lazy });
            Ok(())
        '''),
        (inventory, 'pub fn reads(&self, family: &str, id: SchemaId) -> bool',
         'self.families.get(family).is_some_and(|schemas| schemas.write == id)'),
        (inventory, 'pub fn require_reads(&self, admission: &SchemaAdmitted) -> Result<()>', '''
            for (family, schema) in admission.schemas() {
                if !self.reads(family, schema) {
                    return Err(behind_schema(family, schema));
                }
            }
            Ok(())
        '''),
        (admitted, 'pub fn apply(&self, admission: SchemaAdmitted, inventory: &SchemaInventory) -> Result<Self>', '''
            inventory.require_reads(&self.0)?;
            inventory.require_reads(&admission)?;
            let mut admitted = self.clone();
            Arc::make_mut(&mut admitted.0).0.extend(admission.0);
            Ok(admitted)
        '''),
        (snapshots, 'fn fold(&self, section: &Section, inventory: &SchemaInventory) -> Result<Self>',
         'self.apply(section.decode()?, inventory)'),
        (snapshots, 'fn restore(snapshot: &Section, inventory: &SchemaInventory) -> Result<Self>', '''
            let admitted = snapshot.decode()?;
            inventory.require_reads(&admitted)?;
            Ok(Self(Arc::new(admitted)))
        '''),
        (frames, 'pub fn decode<T: Schema>(&self) -> Result<T>', '''
            use frame::Mismatch;
            match self.open_as(T::NAME, T::ID) {
                Ok(bytes) => T::try_decode(bytes),
                Err(Mismatch::Family) => Err(Anomaly::from_code(crate::errors::WRONG_FAMILY, format!("", T::NAME, self.family(),))),
                Err(Mismatch::Schema) => Err(behind_schema(self.family(), self.schema())),
            }
        '''),
        (frame, 'pub fn family(&self) -> &str', 'self.family.as_str()'),
        (frame, 'pub fn schema(&self) -> SchemaId', 'self.schema'),
        (frame, 'pub fn bytes(&self) -> &[u8]', 'self.bytes.as_slice()'),
        (frame, 'pub(super) fn open_as(&self, family: &str, schema: SchemaId) -> Result<&[u8], Mismatch>', '''
            if self.family() != family { return Err(Mismatch::Family); }
            if self.schema.0 != schema.0 { return Err(Mismatch::Schema); }
            #[cfg(verus_keep_ghost)]
            proof! { assert(self.schema.0 =~= schema.0); }
            Ok(self.bytes())
        '''),
    )
    return all(rust_body(source, declaration) == ''.join(body.split()) for source, declaration, body in checks)


def schema_evolved(old_schemas, cur_schemas, retired_ids, kind, entry):
    """Rule (a) requires a replacement identity and a verified refusal of the previous identity."""
    if not retired_ids:
        return False
    candidates = []
    if kind.startswith('serde.') or kind == 'prost.tag':
        ty = re.split(r'::|[.=#]', entry, maxsplit=1)[0]
        for fam, old_meta in old_schemas.items():
            cur_meta = cur_schemas.get(fam)
            if cur_meta and old_meta.get('type') == ty and cur_meta.get('type') == ty:
                candidates.append((old_meta, cur_meta))
    elif kind.startswith('proto.'):
        lhs = entry.rsplit('=', 1)[0]
        for fam, old_meta in old_schemas.items():
            cur_meta = cur_schemas.get(fam)
            scope = old_meta.get('proto_scope')
            if cur_meta and scope and (lhs == scope or lhs.startswith(scope + '.')):
                candidates.append((old_meta, cur_meta))
    else:
        return False
    for old_meta, cur_meta in candidates:
        old_id = old_meta.get('schema_id')
        if old_id in retired_ids and cur_meta.get('schema_id') != old_id:
            return True
    return False


# driver -------------------------------------------------------------------------------------------------------------

# The version of a keeper's own disk, and the version byte between Logkeeper's client and its keepers. No RTDB code reads or
# writes either: RTDB links Logkeeper's client, and the pin moves both ends together.
LOGKEEPER_OWN = frozenset({'logkeeper STORE_VERSION', 'logkeeper segment wire'})


def shared_with_logkeeper(name):
    return name.partition('=')[0] not in LOGKEEPER_OWN


def external_names(root, add):
    path = Path(root) / 'tools/crate-graph/logkeeper-persisted.json'
    if not path.is_file():
        return
    record = json.loads(path.read_text(encoding='utf-8'))
    manifest = tomllib.loads((Path(root) / 'Cargo.toml').read_text(encoding='utf-8'))
    if record['revision'] != manifest['workspace']['dependencies']['logkeeper']['rev']:
        raise ValueError('Logkeeper persisted names must record the active pin')
    for kind, names in record['names'].items():
        for name in filter(shared_with_logkeeper, names):
            add(kind, name)


def extract(root, crates):
    names, reserved = {}, {}
    def add(kind, name): names.setdefault(kind, set()).add(name)
    for n, c in sorted(crates.items()):
        if n in TEST_CRATES: continue
        for f in c.files.values():
            if f.region in (cg.TEST, cg.BUILD) or set(f.features) & TEST_FEATURES: continue
            serde_names(f, add)
            prost_names(f, add)
            literal_names(c, f, add)
    for p in proto_files(root):
        proto_names(p, add, reserved)
    external_names(root, add)
    schemas = extract_schemas(crates)
    return {k: sorted(v) for k, v in sorted(names.items())}, schemas, reserved


def classify_gone(gone, old_schemas, cur_schemas, reserved, root):
    current_ids = {meta['schema_id'] for meta in cur_schemas.values()}
    retired_ids = set()
    if gone and all(i.startswith(('proto:', 'bytes:')) for i in current_ids) and current_id_only(root):
        previous_ids = {meta.get('schema_id', '') for meta in old_schemas.values()}
        retired_ids = {i for i in previous_ids - current_ids if i.startswith(('proto:', 'bytes:'))}
    accepted_schema, accepted_reserved, rejected = [], [], []
    for k, x in gone:
        if schema_evolved(old_schemas, cur_schemas, retired_ids, k, x):
            accepted_schema.append((k, x))
        elif proto_reserved(reserved, k, x):
            accepted_reserved.append((k, x))
        else:
            rejected.append((k, x))
    return accepted_schema, accepted_reserved, rejected


def grouped_reasons(path, dropped):
    """(entries, complaints): the stated groups, and each dropped name without one reason or stated name that is not dropped."""
    entries = json.load(open(path, encoding='utf-8'))
    stated = [x for e in entries for x in e['names']]
    complaints = [f'no reason for {x}' for x in sorted(set(dropped) - set(stated))]
    complaints += [f'{x} is not dropped' for x in sorted(set(stated) - set(dropped))]
    complaints += [f'two reasons for {x}' for x in sorted({x for x in stated if stated.count(x) > 1})]
    complaints += [f'an empty reason for {e["names"]}' for e in entries if not e['reason'].strip()]
    return [dict(names=sorted(e['names']), reason=e['reason'].strip()) for e in entries], complaints


def main(argv=None, loaded=None):
    """`loaded` is (workspace root, crates) when the caller has already run cg.load."""
    ap = argparse.ArgumentParser(prog='persisted.py')
    ap.add_argument('--meta', help='workspace metadata file, or - for stdin')
    ap.add_argument('--snapshot', default=os.path.join(HERE, 'persisted-names.json'))
    ap.add_argument('--reason', help='Stated reason when --write removes or renames names not covered by schema/reserved')
    ap.add_argument('--reasons', help='JSON list of {"names": [..], "reason": ".."} that covers every dropped name once')
    ap.add_argument('--json', action='store_true', help='emit rejected disappearances in --check mode')
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument('--print', action='store_true')
    mode.add_argument('--write', action='store_true')
    mode.add_argument('--check', action='store_true')
    a = ap.parse_args(argv)
    if a.json and not a.check:
        ap.error('--json requires --check')
    if a.reasons and (a.reason or not a.write):
        ap.error('--reasons requires --write and excludes --reason')
    if loaded is None:
        _, root, crates = cg.load(a.meta or cg.workspace_meta(REPO))
        loaded = (root, crates)
    root, crates = loaded
    names, schemas, reserved = extract(root, crates)

    def write(renames):
        snapshot = dict(schemas=schemas, names=names, renames=renames)
        with open(a.snapshot, 'w', encoding='utf-8') as out:
            json.dump(snapshot, out, indent=1)
            out.write('\n')

    if a.print:
        for k, v in names.items():
            print(f'{k}: {len(v)}')
            for x in v: print(f'  {x}')
        return 0

    if a.write:
        renames = []
        if os.path.isfile(a.snapshot):
            old = json.load(open(a.snapshot, encoding='utf-8'))
            renames = list(old.get('renames', []))
            gone = sorted((k, x) for k, v in old['names'].items() for x in sorted(set(v) - set(names.get(k, ()))))
            _, _, unaccepted = classify_gone(gone, old.get('schemas', {}), schemas, reserved, root)
            dropped = [f'{k} {x}' for k, x in unaccepted]
            if a.reasons:
                entries, complaints = grouped_reasons(a.reasons, dropped)
                if complaints:
                    print('persisted: --reasons does not match the dropped names:')
                    for c in complaints: print(f'  {c}')
                    return 1
                renames += entries
            elif dropped:
                reason = (a.reason or '').strip()
                if not reason:
                    print(f'persisted: --write drops {len(dropped)} names without a schema evolution or proto reserved:')
                    for x in dropped: print(f'  {x}')
                    print('Pass --reason "<why>" to record the rename or retirement in the snapshot.')
                    return 1
                renames.append({'names': dropped, 'reason': reason})
        write(renames)
        print(f'persisted: wrote {sum(map(len, names.values()))} names across {len(schemas)} schema families')
        return 0

    old = json.load(open(a.snapshot, encoding='utf-8'))
    gone = sorted((k, x) for k, v in old['names'].items() for x in sorted(set(v) - set(names.get(k, ()))))
    if not a.json:
        new = sorted((k, x) for k, v in names.items() for x in sorted(set(v) - set(old['names'].get(k, ()))))
        for k, x in new: print(f'persisted: new {k} {x}')
        if new: print('persisted: record the new names with tools/crate-graph/persisted.py --write')
    if not gone:
        if a.json:
            print('[]')
        return 0
    accepted_schema, accepted_reserved, rejected = classify_gone(gone, old.get('schemas', {}), schemas, reserved, root)
    if a.json:
        print(json.dumps([f'persisted: {k} {x} changed or disappeared' for k, x in rejected]))
        return int(bool(rejected))
    if rejected:
        print(f'persisted: {len(rejected)} persisted names changed or disappeared without schema evolution, '
              f'proto reservation, or recorded rename:')
        for k, x in rejected:
            print(f'  {k} {x}')
        print('To evolve a persisted name: (a) change its owning Schema family ID and refuse the old ID as BehindSchema, '
              '(b) for proto fields/values add BOTH the old number and name to `reserved`, or '
              '(c) for metrics/error codes record the rename with tools/crate-graph/persisted.py --write --reason "<why>".')
        return 1
    print(f'persisted: {len(accepted_schema)} schema-evolved and {len(accepted_reserved)} proto-reserved names accepted; '
          f'update {os.path.relpath(a.snapshot, REPO)} with tools/crate-graph/persisted.py --write')
    return 0


if __name__ == '__main__':
    sys.exit(main())
