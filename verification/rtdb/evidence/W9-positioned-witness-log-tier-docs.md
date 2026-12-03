# W9 positioned-witness-log-tier-docs

- SHA: `4bb3292041cc673c62760ff4da4db1ec6f1b480a`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 33.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

programme = Path("verification/PROGRAMME.md").read_text()
guarantees = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
time = Path("rust/crates/db/src/signed_time.rs").read_text()
node = Path("rust/crates/multi/src/main.rs").read_text()
collector = Path("rust/crates/db/src/domain/collection/root_objects.rs").read_text()
assert "first folded witness covering a pending original'"'"'s position" in programme
assert "The head-register path seals a segment" in guarantees
assert "folded: FoldedWitness { through, witness }" in time
assert "LogkeeperLogs" in node
assert "retire_root_objects_of" in collector
for revision in ("bfe8ab1ff681c44ca415478ad888f0a7e41a7a1f", "e44b997155a52601141214e82c2272027a8cafbd", "7b79fe018654ebec6efbe98bb76fce287d0303ed"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("Positioned-witness, keeper configuration and per-database retirement references resolve.")
'` (.): exit 0

Result: PASS
