"""trend.py: the crate-graph headline numbers over time, one JSON line per measured commit in trend.jsonl.

usage: trend.py --append OUT [--sha SHA]   add (or replace) the line for SHA (default HEAD) from run.sh's OUT
       trend.py [--last N]                  print the curve as a table, oldest first
"""
import argparse, json, os, re, subprocess, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import graphlib

HERE = os.path.dirname(os.path.abspath(__file__))
TREND = os.path.join(HERE, 'trend.jsonl')
COLUMNS = [('depth', 'max_depth'), ('inv', 'band_inversions'), ('unused', 'unused_edges'), ('deadmod', 'dead_modules'),
           ('stale', 'stale_refs'), ('pure', 'purity_violations'), ('clock', 'clock_violations')]


def measure(out):
    C, E = graphlib.load(out)
    G, _ = graphlib.graphs(C)
    m = graphlib.Metrics(G)
    ideal = json.load(open(os.path.join(out, 'ideal.json')))
    dead = json.load(open(os.path.join(out, 'deadmods.json')))
    concepts = json.load(open(os.path.join(out, 'concepts.json')))
    first = lambda name, rx: int(re.search(rx, open(os.path.join(out, name)).read()).group(1))
    return dict(
        max_depth=max(m.depth(n) for n in C),
        band_inversions=sum(1 for r in ideal['inversions'] if r['kind'] == 'band'),
        unused_edges=sum(1 for e in E.values() if e['kind'] == 'normal' and not (e['prod'] + e['feature'] + e['build'])),
        dead_modules=len(dead['dead']),
        concept_spread={k: v['spread'] for k, v in concepts.items()},
        stale_refs=first('stalerefs.txt', r'(\d+) stale references'),
        purity_violations=first('purity.txt', r'PURITY: (\d+) effects'),
        clock_violations=first('purity.txt', r'CLOCK: (\d+) reads'))


def git(*args):
    return subprocess.run(['git'] + list(args), cwd=HERE, capture_output=True, text=True, check=True).stdout.strip()


def load(path):
    return [json.loads(l) for l in open(path)] if os.path.exists(path) else []


def main():
    ap = argparse.ArgumentParser(prog='trend.py')
    ap.add_argument('--append', metavar='OUT'); ap.add_argument('--sha'); ap.add_argument('--last', type=int)
    ap.add_argument('--file', default=TREND)
    a = ap.parse_args()
    rows = load(a.file)
    if a.append:
        sha = git('rev-parse', a.sha or 'HEAD')
        row = dict(sha=sha[:10], date=git('show', '-s', '--format=%cs', sha), **measure(a.append))
        rows = [r for r in rows if r['sha'] != row['sha']] + [row]
        with open(a.file, 'w') as f:
            for r in rows: f.write(json.dumps(r, sort_keys=True) + '\n')
        print(f'trend: {row["sha"]} ' + ' '.join(f'{c}={row[k]}' for c, k in COLUMNS))
        return 0
    rows = rows[-a.last:] if a.last else rows
    concepts = sorted({k for r in rows for k in r.get('concept_spread', {})})
    head = ['sha', 'date'] + [c for c, _ in COLUMNS] + [f'spread.{k}' for k in concepts]
    table = [[r['sha'], r['date']] + [str(r.get(k, '')) for _, k in COLUMNS] +
             [str(r.get('concept_spread', {}).get(k, '')) for k in concepts] for r in rows]
    widths = [max(len(x) for x in col) for col in zip(head, *table)]
    for line in [head] + table:
        print('  '.join(x.rjust(w) for x, w in zip(line, widths)))
    return 0


if __name__ == '__main__':
    sys.exit(main())
