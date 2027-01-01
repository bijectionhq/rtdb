"""Which third-party crates RTDB's deciding crates may use.

`third_party.json` puts each third-party crate that a production crate declares under the premise it is trusted for.
X-n is a row of the Premise ledger in `spec/rtdb.allium`. L-n is a row of "Third-party crates" in Bijection's
`verification/assumptions.md`, which is the index over all three repositories.
Each list names exactly the `purity.DECIDING` crates that declare the library.
Development dependencies and the acceptance suite are not checked. `ideal.py --check` runs this.
"""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import production_features
import purity

POLICY = Path(__file__).resolve().parent / 'third_party.json'


def declared(packages):
    """The third-party packages that each production crate declares outside its tests."""
    return {name: {dep['name'] for dep in package['dependencies']
                   if dep['kind'] != 'dev' and '/bijectionhq/' not in (dep.get('source') or '')
                   and dep['name'] not in packages}
            for name, package in packages.items() if name != 'rtdb-acceptance'}


def problems(policy, crates, deciding):
    out, entries = [], {}
    for premise, listed in policy.items():
        for library, allowed in listed.items():
            if library in entries:
                out.append(f'{library} is listed twice in {POLICY.name}')
            if not isinstance(allowed, list):
                out.append(f'{library} must list its deciding crates explicitly in {POLICY.name}')
                allowed = []
            entries[library] = allowed
    for crate, libraries in crates.items():
        for library in libraries:
            allowed = entries.get(library)
            if allowed is None:
                out.append(f'{crate} uses {library}, which has no premise in {POLICY.name}')
            elif crate in deciding and crate.removeprefix('rtdb-') not in allowed:
                out.append(f'{crate} decides and may not use {library} without an entry in {POLICY.name}')
    for library, allowed in entries.items():
        users = {crate for crate, libraries in crates.items() if library in libraries}
        if not users:
            out.append(f'no production crate uses {library}: remove it from {POLICY.name}')
        out += [f'rtdb-{name} does not use {library}: remove it from the entry in {POLICY.name}'
                for name in allowed if f'rtdb-{name}' not in users & deciding]
    return sorted(out)


def check(packages):
    return problems(json.loads(POLICY.read_text()), declared(packages), purity.DECIDING)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--meta', type=Path, required=True)
    args = parser.parse_args()
    problems_found = check(production_features.workspace_packages(json.loads(args.meta.read_text())))
    for problem in problems_found:
        print('third-party:', problem, file=sys.stderr)
    sys.exit(int(bool(problems_found)))
