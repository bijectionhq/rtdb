# W9 reclaim-lean-and-pack-guides

- SHA: `2612c3bb811cf8ef2df458c30f2c45dec37bcbe5`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 39.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py --selftest` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import json, re, subprocess; changed = ("dev/doc/rtdb-engine-proof-evidence.md", "dev/doc/rtdb-formal-verification-design.adoc", "verification/README.adoc", "verification/redesign/R5-recovery-roots.md"); added = "\n".join(line for line in subprocess.check_output(["git", "diff", "--unified=0", "a1aff68b01^", "a1aff68b01", "--", *changed], text=True).splitlines() if line.startswith("+")); modules = set(re.findall(r"rtdb/RTDB/Reclaim/[A-Za-z/]+\.lean", added)); expected = {f"rtdb/RTDB/Reclaim/{name}.lean" for name in ("CatalogAdmissionFloor", "CheckpointMetadataRetention", "ReplicaTrimAdmission", "ReplicaHoldClose", "CheckpointReplayClosure", "CheckpointSourceHandoff", "HostedTrieRelease", "GenerationRetention", "RetirementIdentity", "SnapshotOwnership", "Refines/Multi")}; assert modules == expected and all((Path("verification") / module).is_file() for module in modules), modules; routes = {"LocalReplayPackRetirement": 7, "HostedReplayPackRetirement": 11, "TerminalReplayPackRetirement": 11}; manifests = {name: json.loads(Path(f"verification/cases/tla-{name}.json").read_bytes()) for name in routes}; assert all(data["defaults"]["source"] == "verification/tla/RTDBReclaim.tla" and len(data["cases"]) == routes[name] and all(Path(case["config"]).is_file() for case in data["cases"]) for name, data in manifests.items()); assert all(path in added and (Path("verification") / path).is_file() for path in ("tla/RTDBReclaim-local-pack.cfg", "tla/RTDBReclaim-hosted-pack.cfg", "tla/RTDBReclaim-terminal-pack.cfg", "rtdb/evidence/W3-local-pack-scopes-landed.md", "rtdb/evidence/W3-terminal-hosted-packs-landed.md")); print(f"Verified {len(modules)} proof targets and {sum(routes.values())} registered replay-pack routes")'` (.): exit 0

Result: PASS
