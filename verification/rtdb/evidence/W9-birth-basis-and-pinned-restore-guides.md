# W9 birth-basis-and-pinned-restore-guides

- SHA: `a8f738b9035ced8c3ac0a183823286cb30d1cfee`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 51.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import json
from pathlib import Path
import subprocess

loss = "e778365a6122faa1ffc987773e671beddf211b34"
classic = "99212ce17b651da9bb4ad0e2945f0bb39055db58"
restore = "7b439cf539ae49a0c3ff8a3f0633003617b4a529"
for repo, revision in ((".", loss), (".", classic), (str(Path.home() / "code/bijection"), restore)):
    subprocess.run(
        ["git", "-C", repo, "merge-base", "--is-ancestor", revision, "origin/main"], check=True
    )
receipt = Path("verification/rtdb/evidence/EG-W2-2-unflushed-loss.md").read_text()
assert loss in receipt and "Worktree changes: none" in receipt and "Result: PASS" in receipt
assert "Tests passed: 1" in receipt and "terminal head reads back the empty birth cut" in receipt

node = subprocess.check_output(
    ["git", "show", f"{classic}:rust/crates/node/tests/native.rs"], text=True
).split("async fn classic_local_keeps_its_term_while_idle_and_replays_its_checkpoint_suffix()", 1)[1]
assert "assert_eq!(installed, newest)" in node and "database.serving_driver().unwrap().query" in node
assert "SELECT value FROM docs WHERE _id >= 3 ORDER BY _id" in node

storage = json.loads(subprocess.check_output([
    "git", "-C", str(Path.home() / "code/bijection"),
    "show", f"{restore}:verification/verus/storage/area.json",
]))
for name in ("skips_split_group", "repeats_marker", "uses_acknowledgement"):
    assert f"k3_floor_target__restore_{name}" in storage["negative_controls"]
assert restore in Path("verification/PROGRAMME.md").read_text()
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert "EG-W2-2-unflushed-loss.md" in guide and classic in guide
print("Checked the landed empty birth control, Classic restart coverage and pinned restore mutations.")
'` (.): exit 1

Result: FAIL — command exited 1
