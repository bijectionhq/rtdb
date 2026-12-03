# W9 adapter-restore-rollout-docs

- SHA: `3d3276d7d0f95a0ad7a7100d07693428a8a5ed0d`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

programme = Path("verification/PROGRAMME.md").read_text()
assert "Both tracked schemas use field 3" in programme
assert "The live erase gate follows the inherited bound in DEC-E11" in programme
assert "Restored restored = 3;" in Path("rust/proto/rtdb.adapter.v1.proto").read_text()
bijection = ["git", "-C", str(Path.home() / "code/bijection")]
vendor = subprocess.check_output(
    [*bijection, "show", "88cdd0cd5ae601cb377bed6a1d5d1fda727c6635:crates/rtdb/vendor/rtdb/rtdb.adapter.v1.proto"], text=True
)
reply = subprocess.check_output(
    [*bijection, "show", "b979c113db59ba62329bdb6823b3f4bc1d9136b5:llm-wiki/raw/2026-12-03-rtdb-logkeeper-endgame-ideal/ADAPTER-REPLY.md"], text=True
)
assert "Restored restored = 3;" in vendor
assert "oneof field 4" in reply and "Every cursor that crosses" in reply
assert "min(β, s+1)" in Path("verification/kernel/6-erasure.md").read_text()
for revision in ("ce7234dfb7c5fc3e80068908b8dcbc561e8eedd1", "f6ccfc2035a409953437d10ade6465e3bb9168c5"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("Published adapter descriptors, design reply, inherited erase rule, birth-window and Submit references resolve.")
'` (.): exit 0

Result: PASS
