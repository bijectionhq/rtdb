"""cyclegate.py: fails when the gated what-if scenario of modgraph.py closes a crate cycle (crate-graph.md §9.2).

usage: cyclegate.py [--meta META] [--json]

The gated scenario checks the writer and erasure boundary with shared fixtures in the test band. Nothing is built: the references are modgraph.py's static ones.
"""
import argparse, json, os, sys
from pathlib import Path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg, modgraph, shard_areas

GATED = 'check the writer and erasure boundary (crate-graph.md §7)'


def main(argv=None, loaded=None):
    ap = argparse.ArgumentParser()
    ap.add_argument('--meta', help='workspace metadata file, or - for stdin')
    ap.add_argument('--json', action='store_true', help='emit diagnostics keyed by failure')
    a = ap.parse_args(argv)
    if loaded is None:
        repo = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        loaded = cg.load(a.meta or cg.workspace_meta(repo))[1:]
    model = modgraph.Model(loaded=loaded)
    w = modgraph.whatif(model, list(model.references()), modgraph.SCENARIOS[GATED])
    diagnostics = {}
    if a.json:
        for prefix in w['unmatched_prefixes']:
            problem = f"cyclegate: '{GATED}' moves a prefix that names no module: {prefix}"
            diagnostics[problem] = f"{problem}; update SCENARIOS in modgraph.py"
    elif w['unmatched_prefixes']:
        print(f"cyclegate: '{GATED}' moves prefixes that name no module: {', '.join(w['unmatched_prefixes'])}; "
              f"update SCENARIOS in modgraph.py")
    for c in w['cycles']:
        problem = f"cyclegate: '{GATED}' closes a crate cycle among {len(c['crates'])} crates: {', '.join(c['crates'])}"
        details = [problem]
        for e in c['cut']:
            details.append(f"  cut {e['src']} -> {e['dst']} ({e['refs']} refs): {', '.join(e['names'])}")
            details.extend(f"    {k:3} {s}" for s, k in e['sample'][:4])
        diagnostics[problem] = "\n".join(details)
    root = Path(model.root)
    for failure in shard_areas.failures(root, (root / shard_areas.SOURCE).rglob("*.rs")):
        diagnostics[failure] = failure
    if a.json:
        print(json.dumps(diagnostics))
    else:
        for detail in diagnostics.values():
            print(detail)
    return int(bool(diagnostics or w['unmatched_prefixes']))


if __name__ == '__main__':
    sys.exit(main())
