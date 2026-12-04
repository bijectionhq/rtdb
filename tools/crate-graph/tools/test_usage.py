"""Fixture for the normal-edge hygiene counts in usage.txt."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile


def package(root, name, source, dependencies=(), features=None):
    lib = root / name / 'src' / 'lib.rs'
    lib.parent.mkdir(parents=True)
    lib.write_text(source)
    return {
        'name': name, 'id': name, 'manifest_path': str(lib.parent.parent / 'Cargo.toml'),
        'dependencies': list(dependencies), 'features': features or {},
        'targets': [{'kind': ['lib'], 'name': name.replace('-', '_'), 'src_path': str(lib)}],
    }


with tempfile.TemporaryDirectory(prefix='usage-fixture-') as directory:
    root = Path(directory)
    source = '''
#[cfg(feature = "adapters")]
fn open() { required::open(); optional::open(); }
#[cfg(test)]
fn check() { fixture::check(); }
'''
    dependencies = [
        {'name': name, 'kind': None, 'optional': name in ('optional', 'unreferenced')}
        for name in ('required', 'optional', 'fixture', 'unreferenced')
    ]
    packages = [package(root, 'app', source, dependencies, {'adapters': ['dep:optional']})]
    packages.extend(package(root, dep['name'], '') for dep in dependencies)
    meta = root / 'meta.json'
    meta.write_text(json.dumps({
        'workspace_root': str(root), 'workspace_members': [pkg['id'] for pkg in packages], 'packages': packages,
    }))
    usage = Path(__file__).resolve().parents[1] / 'usage.py'
    report = subprocess.check_output([sys.executable, '-I', '-B', str(usage), str(meta), str(root)], text=True)
    assert report.splitlines()[0] == (
        'internal normal edges: 4; used in production 0, feature-only 1, test-only 1, unused 1; optional feature-gated 1'
    ), report
    edges = json.loads((root / 'edges.json').read_text())
    assert edges['app->optional:normal']['features'] == {'adapters': 1}, edges

print('PASS')
