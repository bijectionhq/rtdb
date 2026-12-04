"""testonly.py OUT: normal edges whose every reference is in test code or behind a feature (from OUT/edges.json).

Test-only edges belong in [dev-dependencies]. Feature-only edges should be optional and switched on by that
feature; a non-optional one is compiled into every build for code that only some builds contain.
"""
import json, os, sys

E = json.load(open(os.path.join(sys.argv[1], 'edges.json')))
normal = [e for e in E.values() if e['kind'] == 'normal' and not (e['prod'] + e['build'])]
test = [e for e in normal if not e['feature'] and e['test']]
feat = [e for e in normal if e['feature']]
print(f"normal edges used only in test code: {len(test)}; only behind a feature: {len(feat)} "
      f"({sum(1 for e in feat if not e['optional'])} of them not optional)")
for e in sorted(test, key=lambda e: (e['src'], e['dst'])):
    print(f"  test-only    {e['src']} -> {e['dst']}  test_refs={e['test']}  {e['sites'].get('test', [])[:1]}")
for e in sorted(feat, key=lambda e: (e['optional'], e['src'], e['dst'])):
    print(f"  feature-only {e['src']} -> {e['dst']}  features={sorted(e['features'])} optional={e['optional']}")
