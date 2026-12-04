# W9 committed-trim-and-restore-guides

- SHA: `6151d4bf7c1dd7e564679d31f21883143ed6cdee`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 41.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import json
from pathlib import Path
import subprocess

trim = "02f40e6ec32dc683048baecb227c6b30868bbc52"
restore = "57e2d81cd185031d288e902b3ea838887bcbe57c"
bijection = str(Path.home() / "code/bijection")
for repo, revision in ((".", trim), (bijection, restore)):
    subprocess.run(["git", "-C", repo, "merge-base", "--is-ancestor", revision, "origin/main"], check=True)
log = Path("rust/crates/storage/src/log/mod.rs").read_text()
assert "fn trim_before(" not in log and "async fn trim(" in log
for binding in ("_ledger: &ReclamationLedger", "_writer: &InstalledEpoch", "_through: CommittedLogTrim<'"'"'_>"):
    assert binding in log
assert '"'"'"rtdb.storage/committed-trim-unsupported"'"'"' in log
adapter = json.loads(subprocess.check_output([
    "git", "-C", bijection, "show", f"{restore}:verification/verus/adapter/area.json",
]))
for boundary in ("cap", "marker"):
    assert f"funded_stamp_cutoff__include_restore_{boundary}_in_loss" in adapter["controls"]
assert trim in Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert restore in Path("verification/PROGRAMME.md").read_text()
print("Checked the committed trim signature and both funded restore boundary controls.")
'` (.): exit 0

Result: PASS
