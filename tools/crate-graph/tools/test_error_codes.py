#!/usr/bin/env python3
"""Fixture tests for error_codes.py: python3 -I test_error_codes.py (prints PASS or FAIL)."""
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import cg
import error_codes


def make_crates(root: Path, files_by_crate: dict[str, dict[str, str]]):
    crates = {}
    for crate_name, files in files_by_crate.items():
        loaded = {}
        for rel, content in files.items():
            path = root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
            loaded[str(path)] = cg.SourceFile(str(path), cg.PROD, ())
        crates[crate_name] = type('FakeCrate', (), {'files': loaded})()
    return crates


def run_decl(files_by_crate):
    with tempfile.TemporaryDirectory(prefix='error-codes-fixture-') as d:
        root = Path(d)
        crates = make_crates(root, files_by_crate)
        return error_codes.scan_declarations(str(root), crates)


checks = []

# 1. Cross-crate divergent Kind collision (deploy vs deploy-config secret-ref).
v = run_decl({
    'rtdb-deploy-config': {
        'rust/crates/deploy-config/src/secret.rs': (
            'pub const INVALID_SECRET_REF: Code = '
            'Code::new("rtdb.deploy/secret-ref", Kind::Incorrect(IncorrectKind::Invalid));\n'
        ),
    },
    'rtdb-deploy': {
        'rust/crates/deploy/src/errors.rs': (
            'pub const SECRET_FILE_UNREADABLE: Code = '
            'Code::new("rtdb.deploy/secret-ref", Kind::Unavailable(UnavailableKind::Unavailable));\n'
        ),
    },
})
checks.append((
    'cross-crate divergent Kind collision fails',
    len(v) == 1 and 'divergent Kinds' in v[0] and 'rtdb.deploy/secret-ref' in v[0],
    v,
))

# 2. Intra-crate divergent Kind collision (deploy log-tier).
v = run_decl({
    'rtdb-deploy': {
        'rust/crates/deploy/src/errors.rs': (
            'pub const LOG_TIER_INVALID: Code = '
            'Code::new("rtdb.deploy/log-tier", Kind::Incorrect(IncorrectKind::Invalid));\n'
            'pub const LOG_TIER: Code = '
            'Code::new("rtdb.deploy/log-tier", Kind::Unavailable(UnavailableKind::Unavailable));\n'
        ),
    },
})
checks.append((
    'intra-crate divergent Kind collision fails',
    len(v) == 1 and 'divergent Kinds' in v[0] and 'rtdb.deploy/log-tier' in v[0],
    v,
))

# 3. Duplicate code string across crates with identical Kind.
v = run_decl({
    'rtdb-typed-model': {
        'rust/crates/typed-model/src/errors.rs': (
            'pub const UNKNOWN_TABLE: Code = public::TABLE.named("rtdb/unknown-table");\n'
        ),
    },
    'rtdb-tx': {
        'rust/crates/tx/src/errors.rs': (
            'pub const UNKNOWN_TABLE: Code = public::TABLE.named("rtdb/unknown-table");\n'
        ),
    },
})
checks.append((
    'duplicate code string across crates fails',
    len(v) == 1 and 'declared 2 times' in v[0] and 'rtdb/unknown-table' in v[0],
    v,
))

# 4. Inline .named("...") outside errors.rs colliding with another crate's errors.rs.
v = run_decl({
    'rtdb-series': {
        'rust/crates/series/src/series_query.rs': (
            'fn bad(m: &str) -> Anomaly {\n'
            '    Anomaly::from_code(public::INVALID_PREDICATE.named("rtdb.adapter/invalid-predicate"), m)\n'
            '}\n'
        ),
    },
    'rtdb-typed-model': {
        'rust/crates/typed-model/src/errors.rs': (
            'pub const INVALID_PREDICATE: Code = public::INVALID_PREDICATE.named("rtdb.adapter/invalid-predicate");\n'
        ),
    },
})
checks.append((
    'inline .named() outside errors.rs colliding with errors.rs fails',
    len(v) == 1 and 'declared 2 times' in v[0] and 'series_query.rs' in v[0],
    v,
))

# 5. Code struct literal colliding with Code::new across crates.
v = run_decl({
    'rtdb-frame-evidence': {
        'rust/crates/frame-evidence/src/errors.rs': (
            'pub const VERSION_UNMAPPED: Code = Code { detail: None, name: "rtdb/version-unmapped", '
            'kind: Kind::Fault(FaultKind::Internal) };\n'
        ),
    },
    'rtdb-tx': {
        'rust/crates/tx/src/errors.rs': (
            'pub const VERSION_UNMAPPED: Code = Code::new("rtdb/version-unmapped", Kind::Fault(FaultKind::Internal));\n'
        ),
    },
})
checks.append((
    'Code struct literal colliding with Code::new fails',
    len(v) == 1 and 'declared 2 times' in v[0] and 'rtdb/version-unmapped' in v[0],
    v,
))

# 6. Divergent Code::new vs public::*.named on same code string fails as divergent Kind.
v = run_decl({
    'rtdb-a': {
        'rust/crates/a/src/errors.rs': (
            'pub const FOO: Code = Code::new("rtdb.test/foo", Kind::Incorrect(IncorrectKind::Invalid));\n'
        ),
    },
    'rtdb-b': {
        'rust/crates/b/src/errors.rs': (
            'pub const FOO: Code = public::INVALID_PREDICATE.named("rtdb.test/foo");\n'
        ),
    },
})
checks.append((
    'Code::new vs public::*.named on same code fails as divergent Kinds',
    len(v) == 1 and 'divergent Kinds' in v[0] and 'rtdb.test/foo' in v[0],
    v,
))

# 7. Clean single owner + re-export/alias + test-only code + commented code all pass.
v = run_decl({
    'rtdb-series': {
        'rust/crates/series/src/errors.rs': (
            'pub const INVALID_PREDICATE: Code = public::INVALID_PREDICATE.named("rtdb.adapter/invalid-predicate");\n'
        ),
        'rust/crates/series/src/series_query.rs': (
            'fn bad(m: &str) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_PREDICATE, m) }\n'
            '// public::INVALID_PREDICATE.named("rtdb.adapter/invalid-predicate")\n'
            '#[cfg(test)]\n'
            'mod tests {\n'
            '    const T: Code = Code::new("rtdb.adapter/invalid-predicate", Kind::Fault(FaultKind::Internal));\n'
            '}\n'
        ),
    },
    'rtdb-typed-model': {
        'rust/crates/typed-model/src/errors.rs': (
            'pub const INVALID_PREDICATE: Code = rtdb_series::errors::INVALID_PREDICATE;\n'
        ),
    },
})
checks.append((
    'single owner with alias, comment, and #[cfg(test)] passes',
    v == [],
    v,
))

# 8. Built-in selftest passes.
rc = error_codes.selftest()
checks.append(('built-in selftest passes', rc == 0, rc))

failed = [(name, detail) for name, ok, detail in checks if not ok]
for name, detail in failed:
    print('FAIL:', name, detail)
print('FAIL' if failed else f'PASS ({len(checks)} cases)')
sys.exit(1 if failed else 0)
