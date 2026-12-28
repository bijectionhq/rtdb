"""error_codes.py: who may name the error codes of another crate.

A crate declares the codes it raises in its own `errors` module. Production code may read `other_crate::errors` only
where the owner is in a lower band than the reader. Inside one band the owner has to be a base of that band: its codes
are the vocabulary of the crates above it, and `VOCABULARY` names it with its readers and the reason. A crate that raises
a code of a neighbour that is no such base declares a code of its own, or the code moves to the band below both.

No crate reads the codes of a higher band. An entry of `VOCABULARY` that no code uses any more is itself a violation, so
the list only names what is there. Test code may name the code that it expects.

Reads sources and manifests alone, and starts no process.

usage:
  error_codes.py [--meta META | --repo REPO] (--check | --print)
  error_codes.py --selftest
"""
import argparse
import os
import re
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg
import ideal
import meta_from_manifests

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
TEST_FEATURES = {'dst', 'testing', 'test-util', 'test-support'}

# Owner -> (readers of the same band, why its codes are theirs too).
VOCABULARY = {
    'rtdb-budget': (('rtdb-columnar',),
        'the refusals of the memory budget that a page is charged to'),
    'rtdb-catalog': (('rtdb-fold-persisted',),
        'the rows, manifests and placement of the catalog that the persisted fold installs'),
    'rtdb-cell-registers': (('rtdb-cell', 'rtdb-cell-custody', 'rtdb-cell-membership'),
        'the refusals defined by the pool register protocols'),
    'rtdb-columnar': (('rtdb-format', 'rtdb-ipc'),
        'the shape of a batch that the storage formats encode'),
    'rtdb-file-rewrite': (('rtdb-maintenance',),
        'the two rewrite incidents that maintenance reports in its logs and metrics'),
    'rtdb-fold-core': (('rtdb-fold-persisted',),
        'the erasure rule that the persisted fold applies to its reads'),
    'rtdb-gc': (('rtdb-erasure',),
        'the disposal and coverage decisions that the erasure executor applies'),
    'rtdb-head-look': (('rtdb-cell', 'rtdb-cell-registers'),
        'the identity of the database that a head names'),
    'rtdb-history': (('rtdb-frame-evidence',),
        'the refusals of a history that evidence from a log fails to extend'),
    'rtdb-identity-records': (('rtdb-identity',),
        'the INVALID_CERTIFICATE refusal shared by certificate records and their validation'),
    'rtdb-index': (('rtdb-text-epochs',),
        'the sections that text statistics decode'),
    'rtdb-ipc': (('rtdb-format',),
        'the IPC reader that classifies malformed batches and failed reads of stored pages'),
    'rtdb-keys': (('rtdb-dr-recovery',),
        'the custody of keys'),
    'rtdb-lang': (('rtdb-eval', 'rtdb-plan', 'rtdb-query', 'rtdb-query-operators', 'rtdb-sql', 'rtdb-xtql'),
        'the functions, casts and types of the query languages'),
    'rtdb-net': (('rtdb-identity',),
        'the dial that a member handshake makes'),
    'rtdb-plan': (('rtdb-eval', 'rtdb-query', 'rtdb-sql', 'rtdb-xtql'),
        'the names, statements and parameters of a plan'),
    'rtdb-schema-vocab': (('rtdb-format',),
        'the event data validity rules that the storage codecs report'),
    'rtdb-store': (('rtdb-unit-store',),
        'the keys and races of a register'),
    'rtdb-trust': (('rtdb-auth',),
        'the names of principals that authentication admits'),
    'rtdb-tx': (('rtdb-writer',),
        'the refusals of the decision that the writer runs'),
    'rtdb-typed-model': (('rtdb-client-api',),
        'the refusals of a typed request'),
    'rtdb-value': (('rtdb-columnar', 'rtdb-domain', 'rtdb-index', 'rtdb-ipc', 'rtdb-seal', 'rtdb-storage-encoding'),
        'the values, names and encodings that every crate above holds'),
    'rtdb-writer-index': (('rtdb-writer',),
        'the staging stock whose exhaustion suspends publication'),
    'rtdb-writer-retention': (('rtdb-writer',),
        'the missing root that recovery classifies when following a genesis'),
}

READ = re.compile(r'(?<![A-Za-z0-9_:])(?:::\s*)?(rtdb_[a-z0-9_]+)\s*::\s*(?:[a-z][a-z0-9_]*\s*::\s*)*(errors\b|\{)')


def reads(name, source):
    """[(owner, line)] for each read of another crate's `errors` in the production code of one file."""
    if 'errors' not in source.code or source.region in (cg.TEST, cg.BUILD) or set(source.features) & TEST_FEATURES:
        return []
    found = []
    for match in READ.finditer(source.code):
        owner = match.group(1).replace('_', '-')
        if owner == name:
            continue
        if match.group(2) == '{' and 'errors' not in cg.braced_items(source.code, match.end(2) - 1):
            continue
        region, features = source.region_at(match.start())
        if region in (cg.TEST, cg.BUILD) or set(features) & TEST_FEATURES:
            continue
        found.append((owner, source.line_of(match.start())))
    return found


def verdict(reader, owner, vocabulary=VOCABULARY):
    """Why `reader` may not name the codes of `owner`, or None."""
    if reader not in ideal.MAP or owner not in ideal.MAP:
        return None
    below, above = ideal.BAND_RANK[ideal.MAP[owner]], ideal.BAND_RANK[ideal.MAP[reader]]
    if below < above:
        return None
    if below > above:
        return f'{owner} is in the higher band {ideal.MAP[owner]}'
    readers, _ = vocabulary.get(owner, ((), ''))
    return None if reader in readers else f'{owner} is a sibling in {ideal.MAP[owner]}, and VOCABULARY does not name the pair'


def scan(root, crates, vocabulary=VOCABULARY):
    violations, used = [], set()
    for name in sorted(crates):
        for path in sorted(crates[name].files):
            for owner, line in reads(name, crates[name].files[path]):
                why = verdict(name, owner, vocabulary)
                if why:
                    violations.append(f'{os.path.relpath(path, root)}:{line}: {name} reads {owner}\'s errors: {why}')
                elif name in ideal.MAP and owner in ideal.MAP and ideal.MAP[name] == ideal.MAP[owner]:
                    used.add((owner, name))
    for owner, (readers, reason) in sorted(vocabulary.items()):
        if not reason:
            violations.append(f'VOCABULARY gives no reason for {owner}')
        for reader in sorted(readers):
            if owner in ideal.MAP and reader in ideal.MAP and ideal.MAP[owner] != ideal.MAP[reader]:
                violations.append(f'VOCABULARY pairs {owner} with {reader} of another band')
            elif (owner, reader) not in used:
                violations.append(f'VOCABULARY names {reader} as a reader of {owner}, and it reads none of its codes')
    return violations, used


def selftest():
    vocabulary = {'rtdb-plan': (('rtdb-sql',), 'the plan')}
    cases = [
        ('a lower band', 'rtdb-query', 'fn f() { g(rtdb_columnar::errors::X) }\n', 0),
        ('a declared base', 'rtdb-sql', 'use rtdb_plan::{errors::SQL_ERROR, Expr};\n', 0),
        ('a sibling', 'rtdb-fold-persisted', 'fn f() { g(rtdb_erase_ledger::errors::X) }\n', 1),
        ('a nested error module', 'rtdb-catalog', 'use rtdb_writer::task::errors::X;', 1),
        ('a sibling in a use tree', 'rtdb-fold-persisted', 'use rtdb_erase_ledger::{\n    Ledger,\n    errors::{X, Y},\n};\n', 1),
        ('an undeclared reader of a base', 'rtdb-query', 'use rtdb_plan::errors;\n', 1),
        ('a higher band', 'rtdb-catalog', 'fn f() { g(::rtdb_writer::errors::X) }\n', 1),
        ('a test', 'rtdb-catalog', '#[cfg(test)]\nmod tests {\n    fn f() { g(rtdb_writer::errors::X) }\n}\n', 0),
        ('a comment', 'rtdb-catalog', '// rtdb_writer::errors::X\n', 0),
        ('its own codes', 'rtdb-catalog', 'fn f() { g(rtdb_catalog::errors::X) }\n', 0),
        ('another item', 'rtdb-catalog', 'use rtdb_writer::{Desk, desk::errors_of};\n', 0),
    ]
    failed = 0
    for title, crate, text, expected in cases:
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'sample.rs')
            with open(path, 'w') as stream:
                stream.write(text)
            source = cg.SourceFile(path, cg.PROD, ())
            found = sum(verdict(crate, owner, vocabulary) is not None for owner, _ in reads(crate, source))
        if found != expected:
            print(f'error_codes selftest: {title}: {found} refused, expected {expected}', file=sys.stderr)
            failed = 1
    stale, _ = scan('.', {}, vocabulary)
    if len(stale) != 1:
        print('error_codes selftest: a stale entry passes', file=sys.stderr)
        failed = 1
    print('error_codes selftest: ' + ('failed' if failed else f'{len(cases) + 1} cases hold'))
    return failed


def main(argv=None, loaded=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    source = parser.add_mutually_exclusive_group()
    source.add_argument('--repo', default=REPO)
    source.add_argument('--meta', help='workspace metadata file, or - for stdin')
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--check', action='store_true', help='exit 1 on a read that the rule refuses')
    mode.add_argument('--print', action='store_true', help='print each pair of one band that reads codes')
    mode.add_argument('--selftest', action='store_true', help='run the built-in cases')
    args = parser.parse_args(argv)
    if args.selftest:
        return selftest()
    if loaded is None:
        from pathlib import Path
        _, root, crates = cg.load(args.meta or meta_from_manifests.metadata(Path(args.repo)))
    else:
        root, crates = loaded
    violations, used = scan(root, crates)
    if args.print:
        for owner, reader in sorted(used):
            print(f'{ideal.MAP[owner]}: {reader} reads {owner}')
    for violation in violations:
        print(f'error-codes: {violation}', file=sys.stderr)
    return int(bool(violations)) if args.check else 0


if __name__ == '__main__':
    sys.exit(main())
