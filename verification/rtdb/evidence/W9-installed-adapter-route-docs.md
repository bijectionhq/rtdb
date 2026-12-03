# W9 installed-adapter-route-docs

- SHA: `acd00f345bdde75f0c3868e11578aa7f7a817078`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 42.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

server = Path("rust/crates/server/src/runtime.rs").read_text()
flight = Path("rust/crates/flight-sql/src/adapter.rs").read_text()
proto = Path("rust/proto/rtdb.adapter.v1.proto").read_text()
assert all(name in server for name in ("NodeRead", "NodeSubmit"))
assert "request.require_cut_evidence || request.require_row_origins" in flight
assert '"'"'"read.provenance"'"'"' in flight
assert "Empty hold_conflict = 37;" in proto and "NameTaken name_taken = 38;" in proto
for revision in ("f544663ba4", "5d547a8673"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
home = Path.home() / "code"
vendored = subprocess.check_output(["git", "-C", str(home / "bijection"), "show", "90e606cdddee25b9e2bdf89946fe13b56595bf79:crates/rtdb/vendor/rtdb/rtdb.adapter.v1.proto"], text=True)
assert "hold_conflict = 37;" not in vendored and "name_taken = 38;" not in vendored
for folder, ref in (("bijection", "34ea6847202:verification/kernel/DECISIONS.md"), ("logkeeper", "acd92f6de641165d464288c404e9a9fee0dd3b21:history/src/proof.rs")):
    subprocess.run(["git", "-C", str(home / folder), "cat-file", "-e", ref], check=True)
print("Published route and descriptor sources, vendor delta, scope decision and committed-position verifier citations resolve.")'` (.): exit 0

Result: PASS
