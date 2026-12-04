"""cyclegate.py: fails when the gated what-if scenario of modgraph.py closes a crate cycle (crate-graph.md §9.2).

usage: cyclegate.py [--meta META]   (exit 1 on a cycle, or on a scenario prefix that names no module)

The gated scenario is the dissolution of `rtdb-db` into new band crates, which no longer closes a cycle; a reference
that brings one back fails here before it can land. Nothing is built: the references are modgraph.py's static ones.
"""
import argparse, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg, modgraph

GATED = 'dissolve rtdb-db into new band crates (crate-graph.md §7)'


def main(argv=None, loaded=None):
    ap = argparse.ArgumentParser()
    ap.add_argument('--meta')
    a = ap.parse_args(argv)
    if loaded is None:
        repo = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        loaded = cg.load(a.meta or cg.workspace_meta(repo))[1:]
    model = modgraph.Model(loaded=loaded)
    w = modgraph.whatif(model, list(model.references()), modgraph.SCENARIOS[GATED])
    failed = 0
    if w['unmatched_prefixes']:
        print(f"cyclegate: '{GATED}' moves prefixes that name no module: {', '.join(w['unmatched_prefixes'])}; "
              f"update SCENARIOS in modgraph.py")
        failed = 1
    for c in w['cycles']:
        print(f"cyclegate: '{GATED}' closes a crate cycle among {len(c['crates'])} crates: {', '.join(c['crates'])}")
        for e in c['cut']:
            print(f"  cut {e['src']} -> {e['dst']} ({e['refs']} refs): {', '.join(e['names'])}")
            for s, k in e['sample'][:4]: print(f"    {k:3} {s}")
        failed = 1
    return failed


if __name__ == '__main__':
    sys.exit(main())
