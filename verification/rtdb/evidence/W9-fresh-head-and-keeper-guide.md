# W9 fresh-head-and-keeper-guide

- SHA: `5485714245e89f529b9ccde0b9cbc387716340e3`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 33.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

source_revision = "064531d5735a054afb184db085dbd29e8c9728fa"
keeper_check = "0bce3db9cb106f083ff9b24781e2332827fb155c"
for revision in (source_revision, keeper_check):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "origin/main"], check=True)
db_log = subprocess.check_output(
    ["git", "show", f"{source_revision}:rust/crates/db/src/db_log.rs"], text=True
)
assert "match seat.log.fresh(DbId(self.database)).await" in db_log
assert "if !query.committed()" in db_log and "Ok(FreshHead::Fenced)" in db_log
assert "async fn head_lin(" not in db_log
test = subprocess.check_output(
    ["git", "show", f"{source_revision}:rust/crates/db/src/multi/tests.rs"], text=True
)
assert "a_fenced_old_segment_never_answers_the_exact_head" in test
receipt = Path("rust/crates/logkeeper/evidence/ideal-logkeeper.md").read_text().split(
    "## Updated IDEAL runtime pin", 1
)[1]
assert keeper_check in receipt and "Worktree changes: none" in receipt and "Result: PASS" in receipt
assert receipt.count("Tests passed: 17") == 2 and "with the current head" in receipt
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert source_revision in guide and "ideal-logkeeper.md#updated-ideal-runtime-pin" in guide
print("Checked the fresh-segment guard, stale-writer regression and 17 tests in each adapter configuration.")
'` (.): exit 0

Result: PASS
