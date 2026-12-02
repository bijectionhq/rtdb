"""Check the exact released FactClosePolicy JSON projections and decimal boundary."""

import argparse
import ast
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tomllib

from branch_index_store_put import ROOT, require_in_order, section


RTDB = 'rust/crates/tx/src/transact/address_close.rs'
BIJECTION = 'crates/store/src/address_epochs/fact_policy.rs'
VENDOR = 'vendor/serde_json/src/ser.rs'
ALLOCATION = 'vendor/serde_json/src/allocation.rs'
FIELDS = {
    'hold_window_micros': ('i64', '.holdWindow'),
    'canonical_label': ('String', '.canonicalLabel'),
    'covering_member_tags': ('Vec<String>', '.coveringTags'),
    'audit': ('Option<FactCloseAudit>', '.audit'),
}
ARRAY = 'fn begin_array_value<W>(&mut self, writer: &mut W, first: bool)'
ALLOCATION_ARM = '''    #[cfg(feature = "std")]
    if crate::allocation::active() {
        let mut writer = crate::allocation::Writer::new();
        let result = {call}(&mut writer, value);
        return writer.finish(result);
    }
'''
SHA256_SOURCES = ('src/lib.rs', 'src/core_api.rs', 'src/sha256.rs', 'src/sha256/soft.rs')
ESCAPE_TABLE = r'static ESCAPE: \[u8; 256\] = \[([\s\S]*?)\];'


def exact_archives(cache, bijection, out):
    rtdb_lock = tomllib.loads((ROOT / 'rust/Cargo.lock').read_text())
    bijection_lock = tomllib.loads((bijection / 'Cargo.lock').read_text())
    manifest = tomllib.loads((bijection / 'Cargo.toml').read_text())
    vendor = tomllib.loads((bijection / 'vendor/serde_json/Cargo.toml').read_text())
    if (manifest['patch']['crates-io']['serde_json']['path'] != 'vendor/serde_json'
            or vendor['package']['version'] != '1.0.151'):
        raise ValueError('The selected Bijection serde_json source changed')
    vendor_lock, = (pkg for pkg in bijection_lock['package'] if pkg['name'] == 'serde_json')
    native_json, = (pkg for pkg in rtdb_lock['package'] if pkg['name'] == 'serde_json')
    if native_json['version'] != '1.0.154':
        raise ValueError('The selected native serde_json lock entry changed')
    if 'itoa' not in vendor_lock['dependencies'] or 'itoa' not in native_json['dependencies']:
        raise ValueError('The selected serde_json decimal owners changed')
    if vendor_lock['version'] != '1.0.151' or 'source' in vendor_lock:
        raise ValueError('The selected Bijection serde_json lock entry is not the Git-owned workspace source')
    dependencies = (
        ('rtdb', rtdb_lock, 'serde_json', '1.0.154', ('src/ser.rs',)),
        ('rtdb', rtdb_lock, 'itoa', '1.0.19', ('src/lib.rs',)),
        ('bijection', bijection_lock, 'itoa', '1.0.18', ('src/lib.rs',)),
        ('rtdb', rtdb_lock, 'serde_derive', '1.0.229', ('src/ser.rs',)),
        ('bijection', bijection_lock, 'serde_derive', '1.0.229', ()),
        ('rtdb', rtdb_lock, 'serde_core', '1.0.229', ('src/ser/impls.rs', 'src/ser/mod.rs')),
        ('bijection', bijection_lock, 'serde_core', '1.0.229', ()),
        ('rtdb', rtdb_lock, 'sha2', '0.10.9', SHA256_SOURCES),
        ('bijection', bijection_lock, 'sha2', '0.10.8', SHA256_SOURCES),
    )
    native = next(pkg for pkg in rtdb_lock['package'] if pkg['name'] == 'rtdb-tx')
    world = next(pkg for pkg in bijection_lock['package'] if pkg['name'] == 'bijection-store')
    for owner, digest in ((native, 'sha2 0.10.9'), (world, 'sha2 0.10.8')):
        if 'serde_json' not in owner['dependencies'] or digest not in owner['dependencies']:
            raise ValueError(f'The selected {owner["name"]} codec/digest dependencies changed')
    sources = {}
    receipt = ['repository\tcrate\tversion\tsha256']
    for repo, lock, name, version, files in dependencies:
        package, = (pkg for pkg in lock['package'] if pkg['name'] == name and (name != 'sha2' or pkg['version'] == version))
        if package['version'] != version:
            raise ValueError(f'{repo} release dependency changed: {name}')
        archive = cache / f'{name}-{version}.crate'
        if hashlib.sha256(archive.read_bytes()).hexdigest() != package['checksum']:
            raise ValueError(f'{repo} release archive differs from Cargo.lock: {archive.name}')
        receipt.append(f"{repo}\t{name}\t{version}\t{package['checksum']}")
        with tarfile.open(archive, 'r:gz') as package_files:
            for filename in files:
                stream = package_files.extractfile(f'{name}-{version}/{filename}')
                if stream is None:
                    raise ValueError(f'Missing exact package input: {filename}')
                sources[repo, name, filename] = stream.read().decode().replace('\r\n', '\n')
    (out / 'dependencies.tsv').write_text('\n'.join(receipt) + '\n')
    digest_sources = ['path\trelation']
    for filename in SHA256_SOURCES:
        identical = sources['rtdb', 'sha2', filename] == sources['bijection', 'sha2', filename]
        digest_sources.append(f'{filename}\t{"identical" if identical else "different"}')
    (out / 'sha2-sources.tsv').write_text('\n'.join(digest_sources) + '\n')
    return sources


def suffix_literal(contents):
    return list(ast.literal_eval('b"' + contents + '"'))


def normalized_itoa(source):
    source = re.sub(r'^#!\[doc\(html_root_url = "[^"]+"\)\]\n', '', source, flags=re.M)
    for literal in ("b'-'", "b'0' + last"):
        source = source.replace(f'unsafe {{ buf.get_unchecked_mut(offset).write({literal}) }}',
                                f'buf[offset].write({literal})')
    source = re.sub(r'buf\.get_unchecked_mut\((offset \+ [0-3])\)', r'buf[\1]', source)
    return re.sub(r'\s+', '', source)


def array_first(source):
    return section(source, ARRAY, '/// Called after every array value.')


def normalized_json(source):
    selected = source[source.index('/// A structure for serializing Rust values into JSON.'):]
    raw_value = "#[cfg(feature = \"raw_value\")]\nimpl<'a, W: io::Write, F: Formatter> ser::Serializer for RawValueStrEmitter"
    selected = selected.replace(section(selected, raw_value, '/// Represents a character escape code'), '')
    for name in ('to_writer', 'to_writer_pretty'):
        selected = selected.replace(ALLOCATION_ARM.replace('{call}', name), '')
    selected = re.sub(ESCAPE_TABLE, 'static ESCAPE_TABLE_BYTES', selected)
    array = array_first(selected)
    selected = selected.replace(array, re.sub(r'writer\.write_all\(b"[^"]+"\)', 'ARRAY_SEPARATOR_BYTES', array), 1)
    return selected


def profile(definition, formatter, keeps_bytes):
    fields = re.findall(r'^ +([a-z_]+): ([^,]+),$', definition, re.M)
    borrowed = {"&'a str": 'String', "&'a [String]": 'Vec<String>', "Option<&'a FactCloseAudit>": 'Option<FactCloseAudit>'}
    fields = [(name, borrowed.get(kind, kind)) for name, kind in fields]
    if {name: kind for name, kind in fields} != {name: kind for name, (kind, _) in FIELDS.items()}:
        raise ValueError('The policy must retain the four typed fields')
    overrides = re.findall(r'#\[serde[^\n]*', definition)
    if overrides not in (['#[serde(skip_serializing_if = "Option::is_none")]'],
                         ['#[serde(default, skip_serializing_if = "Option::is_none")]']):
        raise ValueError('Only the absent audit may be omitted')
    if not re.search(r'#\[serde\((?:default, )?skip_serializing_if = "Option::is_none"\)\]\n +audit:', definition):
        raise ValueError('The omission attribute must belong to the audit')
    field_names = ', '.join(FIELDS[name][1] for name, _ in fields)
    delimited = suffix_literal(re.search(r'writer\.write_all\(b"([^"]+)"\)', array_first(formatter))[1])
    table_source = re.search(ESCAPE_TABLE, formatter)[1]
    codes = {'__': 0}
    codes.update({key: ast.literal_eval("b'" + val + "'")[0]
                  for key, val in re.findall(r"^const ([A-Z]{2}): u8 = b'((?:\\.|[^'])+)';", formatter, re.M)})
    entries = re.sub(r'//[^\n]*', '', table_source).replace(',', ' ').split()
    if len(entries) != 256 or any(token not in codes for token in entries):
        raise ValueError('The selected string table needs exactly 256 known entries')
    escape = [codes[token] for token in entries]
    if any(escape[byte] for byte in range(128, 256)):
        raise ValueError('Any escaped non-ASCII byte would change UTF-8 slicing')
    hex_digits = list(re.search(r'static HEX_DIGITS: \[u8; 16\] = \*b"([^"]+)";', formatter)[1].encode())
    return f'⟨[{field_names}], {escape}, {hex_digits}, {delimited}, {keeps_bytes}⟩'


def lower(files, crates):
    rtdb, bijection = files['rtdb-policy'], files['bijection-policy']
    formatter_rtdb, formatter_bijection = files['rtdb-json'], files['bijection-json']
    for policy in (rtdb, bijection):
        require_in_order(policy, '#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]',
                         '#[serde(deny_unknown_fields)]', 'pub struct FactClosePolicy {')
        audit = section(policy, 'struct FactCloseAudit {', '}')
        if re.findall(r'^ +(?:pub )?([a-z_]+): ([^,]+),$', audit, re.M) != [
            ('id', 'String'), ('destruction_label', 'Option<String>'),
        ] or '#[serde' in audit:
            raise ValueError('The audit schema must emit its exact ID and optional destruction audience')
    rtdb_wire = section(rtdb, "struct Wire<'a> {", '}')
    require_in_order(rtdb, 'serde_json::to_vec(&Wire {', 'hold_window_micros: self.hold_window_micros',
                     'canonical_label: &self.canonical_label', 'covering_member_tags: &self.covering_member_tags',
                     'audit: self.audit.as_ref()')
    require_in_order(bijection, 'pub fn encode(', 'serde_json::to_vec(self)')
    require_in_order(rtdb, 'pub fn decode(bytes: &[u8])', 'serde_json::from_slice(bytes)', 'policy.check()?',
                     'policy.encode().as_slice() != bytes', 'self.hold_window_micros <= 0',
                     'self.canonical_label.is_empty()', 'self.covering_member_tags.iter().any(String::is_empty)',
                     'self.covering_member_tags.windows(2).any(|pair| pair[0] >= pair[1])')
    require_in_order(bijection, 'pub fn commitment(', 'Sha256::new()', 'digest.update(b"',
                     'digest.update(self.encode())', 'fn check_shape(',
                     'self.hold_window_micros > 0 && !self.canonical_label.is_empty()',
                     'self.covering_member_tags.iter().all(|tag| !tag.is_empty())',
                     'self.covering_member_tags.windows(2).all(|pair| pair[0] < pair[1])')
    domain = suffix_literal(re.search(r'digest\.update\(b"([^"]+)"\)', bijection)[1])
    require_in_order(crates['rtdb', 'serde_derive', 'src/ser.rs'], 'fn serialize_struct_visitor(',
                     'for field in fields', 'field.attrs.name().serialize_name()', 'serialize_field(')
    require_in_order(crates['rtdb', 'serde_core', 'src/ser/impls.rs'], 'macro_rules! seq_impl',
                     'serializer.collect_seq(self)', 'Vec<T>')
    require_in_order(crates['rtdb', 'serde_core', 'src/ser/mod.rs'], 'fn collect_seq<I>', 'iter.into_iter()',
                     'self.serialize_seq(iterator_len_hint(&iter))', 'iter.try_for_each(|item| serializer.serialize_element(&item))')
    for formatter in (formatter_rtdb, formatter_bijection):
        require_in_order(formatter, 'Serializer::with_formatter(writer, CompactFormatter)', 'fn serialize_i64(', '.write_i64(',
                         'fn serialize_str(', 'format_escaped_str(', 'fn serialize_seq(', '.begin_array(',
                         'fn serialize_struct(', 'self.serialize_map(Some(len))',
                         'fn write_i64', 'let mut buffer = itoa::Buffer::new();', 'let s = buffer.format(value);',
                         'writer.write_all(s.as_bytes())')
        require_in_order(formatter, 'fn begin_string', 'fn end_string', 'fn write_string_fragment',
                         'writer.write_all(fragment.as_bytes())', 'fn write_char_escape',
                         'AsciiControl(byte)', 'HEX_DIGITS[(byte >> 4) as usize]', 'HEX_DIGITS[(byte & 0xF) as usize]',
                         'writer.write_all(&[b\'\\\\\', escape_char])', 'pub struct CompactFormatter;', 'impl Formatter for CompactFormatter {}',
                         'fn format_escaped_str_contents', 'ESCAPE[byte as usize]', 'if escape == 0',
                         'formatter.write_string_fragment(writer, string_run)', 'formatter.write_char_escape(writer, char_escape)')
    if normalized_json(formatter_rtdb) != normalized_json(formatter_bijection):
        raise ValueError('Unexpected source difference in the selected compact JSON path')
    allocation_arm = ALLOCATION_ARM.replace('{call}', 'to_writer')
    if formatter_bijection.count(allocation_arm) != 1:
        raise ValueError('The optional successful Bijection writer path changed')
    allocation = files['allocation']
    require_in_order(allocation, 'struct Writer', 'bytes: Vec<u8>', 'fn new()', 'bytes: Vec::new()',
                     'fn finish(', 'if let Some(error) = self.error', 'result?;', 'impl std::io::Write for Writer',
                     'if let Err(error) = grow(&mut self.bytes, bytes.len())',
                     'self.bytes.extend_from_slice(bytes);', 'Ok(bytes.len())')
    admitted_output = {'self.bytes': 'true', 'Vec::new()': 'false'}[
        re.search(r'result\?;\n        Ok\(([^\n]+)\)', allocation)[1]]
    require_in_order(formatter_rtdb, 'pub fn to_vec<T>', 'let mut writer = Vec::with_capacity(128);',
                     'tri!(to_writer(&mut writer, value));', 'Ok(writer)')
    old_int = crates['bijection', 'itoa', 'src/lib.rs']
    new_int = crates['rtdb', 'itoa', 'src/lib.rs']
    if normalized_itoa(old_int) != normalized_itoa(new_int):
        raise ValueError('The decimal releases differ beyond the checked destination-index substitutions')
    require_in_order(new_int, 'pub fn format<I: Integer>', 'i.write(unsafe { &mut *buf_ptr })',
                     '$Signed::MAX.ilog10() as usize + 2', 'self.unsigned_abs()', 'if self < 0',
                     'impl_Integer!(i64, u64)', 'macro_rules! impl_Unsigned', 'let mut offset = buf.len()',
                     'while mem::size_of::<Self>() > 1', 'offset -= 4', 'let scale: Self =',
                     'let quad = remain % scale;', 'remain /= scale;', 'buf.get_unchecked_mut(offset + 3)',
                     'if remain > 9', 'offset -= 2', 'if remain != 0 || self == 0', 'offset -= 1',
                     "buf.get_unchecked_mut(offset).write(b'0' + last)", 'impl_Unsigned!(u64)')
    threshold = int(re.search(r'remain\s*> (\d+)\s*\.try_into', new_int)[1])
    scale = int(re.search(r'let scale: Self = ([\d_]+)', new_int)[1].replace('_', ''))
    names = '\n'.join(f'  | {variant} => {list(field.encode())}' for field, (_, variant) in FIELDS.items())
    return f'''
def fieldName : Field → List Nat\n{names}

def rtdbProfile : Profile := {profile(rtdb_wire, formatter_rtdb, 'true')}
def bijectionProfile : Profile := {profile(section(bijection, 'pub struct FactClosePolicy {', '}'), formatter_bijection, admitted_output)}
def auditIdKey : List Nat := {list(b'id')}
def auditDestructionLabelKey : List Nat := {list(b'destruction_label')}
def policyDomain : List Nat := {domain}
def decimalScale : Nat := {scale}
def quadThreshold : Nat := {threshold}
'''


EXACT_JSON = (br'{"hold_window_micros":600,"canonical_label":"A\n\"\\\u0001' + 'é'.encode()
              + br'","covering_member_tags":["g/a","g/b"],"audit":{"id":"a1","destruction_label":null}}')
WITHOUT_AUDIT = EXACT_JSON[:EXACT_JSON.index(b',"audit"')] + b'}'
FIXTURE = f"""
def examplePolicy : Policy := ⟨600, [65, 10, 34, 92, 1, 195, 169], [[103, 47, 97], [103, 47, 98]], some ([97, 49], none)⟩
def decimalFixture (value : Nat) : List Nat := if value = 600 then [54, 48, 48] else []
def exactJson : List Nat := {list(EXACT_JSON)}
def jsonWithoutAudit : List Nat := {list(WITHOUT_AUDIT)}
"""

WITNESSES = {
    'the_released_profiles_emit_the_same_exact_synthetic_policy': '''
theorem the_released_profiles_emit_the_same_exact_synthetic_policy :
    output rtdbProfile decimalFixture examplePolicy = exactJson ∧
    output bijectionProfile decimalFixture examplePolicy = exactJson := by decide
''',
    'utf8_bytes_pass_through_each_selected_string_path': '''
theorem utf8_bytes_pass_through_each_selected_string_path :
    quote rtdbProfile [195, 169] = [34, 195, 169, 34] ∧
    quote bijectionProfile [195, 169] = [34, 195, 169, 34] := by decide
''',
    'absent_audit_is_omitted_by_both_wire_encoders': '''
theorem absent_audit_is_omitted_by_both_wire_encoders :
    output rtdbProfile decimalFixture { examplePolicy with audit := none } = jsonWithoutAudit ∧
    output bijectionProfile decimalFixture { examplePolicy with audit := none } = jsonWithoutAudit := by decide
''',
}


def main():
    if os.environ.get('BIJECTION_LOCAL_EXECUTION') != 'owner-authorized':
        raise SystemExit('Local formal execution requires owner authorization')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lean', required=True)
    parser.add_argument('--crate-cache', required=True, type=Path)
    parser.add_argument('--bijection', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    crates = exact_archives(args.crate_cache, args.bijection, args.output)
    files = {
        'rtdb-policy': (ROOT / RTDB).read_text(),
        'bijection-policy': (args.bijection / BIJECTION).read_text(),
        'rtdb-json': crates['rtdb', 'serde_json', 'src/ser.rs'],
        'bijection-json': (args.bijection / VENDOR).read_text(),
        'allocation': (args.bijection / ALLOCATION).read_text(),
    }
    array = array_first(files['bijection-json'])
    fields = "            hold_window_micros: i64,\n            canonical_label: &'a str,"
    controls = {
        'swap_declared_fields': ('rtdb-policy', fields, "            canonical_label: &'a str,\n            hold_window_micros: i64,"),
        'change_the_newline_escape': ('rtdb-json', 'BB, TT, NN, UU, FF, RR', 'BB, TT, UU, UU, FF, RR'),
        'change_the_tag_array_separator': ('bijection-json', array, array.replace('write_all(b",")', 'write_all(b";")')),
        'discard_the_admitted_writer_output': ('allocation', 'result?;\n        Ok(self.bytes)', 'result?;\n        Ok(Vec::new())'),
    }
    template = Path(__file__).with_name('FactClosePolicyJson.lean.in').read_text()
    declarations = [*re.findall(r'^theorem (\w+)', template, re.M), *WITNESSES]
    witness = 'the_released_profiles_emit_the_same_exact_synthetic_policy'
    for name, control in {'baseline': None, **controls}.items():
        evidence = args.output / name
        evidence.mkdir(parents=True, exist_ok=True)
        changed = files.copy()
        if control:
            filename, old, new = control
            if changed[filename].count(old) != 1:
                raise ValueError(f'{name} needs exactly one source expression')
            changed[filename] = changed[filename].replace(old, new)
            (evidence / f'{filename}.rs').write_text(changed[filename])
        lowered = template.replace('-- insert source projections', lower(changed, crates))
        if control:
            lowered = (lowered[:lowered.index('-- begin universal theorems')] + FIXTURE + WITNESSES[witness]
                       + '\nend FactClosePolicyJson\n')
        else:
            audit = '\n'.join(f'#print axioms {declaration}' for declaration in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lean = evidence / 'FactClosePolicyJson.lean'
        lean.write_text(lowered)
        result = subprocess.run([args.lean, '-DwarningAsError=true', lean], text=True, capture_output=True)
        diagnostics = result.stdout + result.stderr
        (evidence / 'lean.log').write_text(diagnostics)
        if control:
            errors = re.findall(r':(\d+):\d+: error: (.*)', diagnostics)
            line = lowered[:lowered.index(f'theorem {witness}')].count('\n') + 1
            if (result.returncode != 1 or len(errors) != 1 or int(errors[0][0]) < line
                    or not errors[0][1].startswith('Tactic `decide` proved that the proposition') or 'is false' not in diagnostics):
                raise ValueError(f'{name} did not reject {witness}:\n{diagnostics}')
        else:
            names = re.findall(r"^'FactClosePolicyJson\.(\w+)' ", diagnostics, re.M)
            if result.returncode != 0 or names != declarations or 'sorryAx' in diagnostics:
                raise ValueError(f'baseline theorem checking failed:\n{diagnostics}')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
