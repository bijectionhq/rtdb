# W9 retirement-and-repair-profile-links

- SHA: `f1fcae9c98f19d7c61bda9f0ac5548c87f25ea1c`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 40.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import json, re, subprocess; changed = ("verification/README.adoc", "verification/redesign/R5-recovery-roots.md", "dev/doc/rtdb-formal-verification-design.adoc"); pattern = re.compile(r"link:([^\[]+)\[|\]\(([^ )]+)\)"); links = {(Path(filename).parent / (asciidoc or markdown)).resolve() for filename in changed for line in subprocess.check_output(["git", "diff", "--unified=0", "f1fcae9c98^", "f1fcae9c98", "--", filename], text=True).splitlines() if line.startswith("+") for asciidoc, markdown in pattern.findall(line)}; assert len(links) == 6 and all(path.is_file() for path in links), sorted(links); routes = {"ExactRetirementRetry": 6, "RetirementPublication": 5, "RepairAnchorRetention": 6}; manifests = {name: json.loads(Path(f"verification/cases/tla-{name}.json").read_bytes()) for name in routes}; assert all(data["defaults"]["source"] == "verification/tla/RTDBReclaim.tla" and len(data["cases"]) == routes[name] and all(Path(case["config"]).is_file() for case in data["cases"]) for name, data in manifests.items()); print(f"Verified {len(links)} distinct documentation targets and {sum(routes.values())} registered TLC routes")'` (.): exit 0

Result: PASS
