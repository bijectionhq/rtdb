#!/usr/bin/env python3
"""Fixture test for trend.py: python3 -I test_trend.py (prints PASS or FAIL)."""
import json, subprocess, sys, tempfile
from pathlib import Path
here = Path(__file__).resolve().parent
script = here.parent / 'trend.py'

with tempfile.TemporaryDirectory(prefix='trend-fixture-') as d:
    out = Path(d) / 'out'; out.mkdir()
    crate = lambda deps: {'normal_int': {x: {'optional': False} for x in deps}, 'features': {}}
    (out / 'crates.json').write_text(json.dumps({'a': crate(['b']), 'b': crate(['c']), 'c': crate([])}))
    (out / 'edges.json').write_text(json.dumps({
        'a b': dict(src='a', dst='b', kind='normal', prod=3, feature=0, build=0),
        'b c': dict(src='b', dst='c', kind='normal', prod=0, feature=0, build=0)}))
    (out / 'ideal.json').write_text(json.dumps({'inversions': [{'kind': 'band'}, {'kind': 'sub'}]}))
    (out / 'deadmods.json').write_text(json.dumps({'dead': [{}, {}, {}]}))
    (out / 'concepts.json').write_text(json.dumps({'multi': {'spread': 8}, 'erasure': {'spread': 7}}))
    (out / 'stalerefs.txt').write_text('771 stale references in 206 files\n')
    (out / 'purity.txt').write_text('PURITY: 122 ambient effects in 18 pure crates: runtime 100, fs 22\n')
    trend = Path(d) / 'trend.jsonl'
    run = lambda *a: subprocess.run([sys.executable, '-I', '-B', str(script), '--file', str(trend), *a], capture_output=True, text=True)
    run('--append', str(out)); r = run('--append', str(out))
    rows = [json.loads(l) for l in trend.read_text().splitlines()]
    table = run().stdout
want = dict(max_depth=2, band_inversions=1, unused_edges=1, dead_modules=3, concept_spread={'multi': 8, 'erasure': 7},
            stale_refs=771, purity_violations=122)
checks = [
    ('one line per commit, re-measuring replaces it', r.returncode == 0 and len(rows) == 1, r.stderr),
    ('the line holds exactly the current headline numbers',
     rows and {k: v for k, v in rows[0].items() if k not in {'sha', 'date'}} == want, rows),
    ('the table prints the curve', 'spread.multi' in table and '771' in table, table),
]
failed = [(n, x) for n, ok, x in checks if not ok]
for n, x in failed: print('FAIL:', n, x)
print('FAIL' if failed else 'PASS')
sys.exit(1 if failed else 0)
