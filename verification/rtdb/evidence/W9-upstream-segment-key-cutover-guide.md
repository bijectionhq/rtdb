# W9 upstream-segment-key-cutover-guide

- SHA: `d53217f49d4caf27485fbd8b50ec4f36d5a0b95a`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

upstream = Path.home() / "code/logkeeper"
cutover = "d23ae83039587ff353679a841acce0c4ff3ba08d"
mixed = "c28ee87a61c5c7ea2da725342bd18de174c9d6a7"
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
program = Path("verification/PROGRAMME.md").read_text()
assert cutover in guide and mixed in program
for rev in [cutover, mixed]:
    subprocess.run(["git", "-C", upstream, "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
def source(rev, path):
    return subprocess.check_output(["git", "-C", upstream, "show", rev + ":" + path], text=True)
log = source(cutover, "src/stream/log/mod.rs").split("pub async fn drop_segment", 1)[1]
assert log.index("admit_drop(") < log.index(".delete(segment.id)") < log.index("SegRequest::Drop")
assert "single_reader_rule_refuses_mixed_fenced_quorum_and_waits_for_third_member" in source(mixed, "src/stream/log/tests.rs")
assert "5645e66cc1181f735c4dd5a41b9376409ceb66b0" in Path("rust/Cargo.lock").read_text()
print("Checked upstream segment-drop ordering and mixed-quorum control against the staged RTDB pin.")'` (.): exit 0

Result: PASS
