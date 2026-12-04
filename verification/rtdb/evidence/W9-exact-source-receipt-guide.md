# W9 exact-source-receipt-guide

- SHA: `49c0caf600228b7da601ee82ee9ac6c57217521d`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

revision = "d81faa125abab33f3103bcf11383160431834bcd"
subprocess.run(["git", "merge-base", "--is-ancestor", revision, "origin/main"], check=True)
node = subprocess.check_output(
    ["git", "show", f"{revision}:rust/crates/node/src/node.rs"], text=True
)
lookup = node.split("async fn await_source_submission", 1)[1].split(
    "pub async fn await_transaction(", 1
)[0]
assert lookup.index("await_source(source") < lookup.index("outcome_query(OutcomeQuery::BySource")
assert "WHERE source_position = ? LIMIT 2" in node
assert "outcome.replace(TxId(id)).is_some()" in lookup
assert "xtdb/tx-await-source-missing" in lookup
resolver = "rust/crates/resolve/src/resolver.rs"
old, new = (
    subprocess.check_output(["git", "show", f"{rev}:{resolver}"], text=True)
    for rev in (revision + "^", revision)
)
field = '"'"'("source_position".into(), source.map_or'"'"'
assert field in new and field not in old
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert revision in guide and "before the source-position field was recorded" in guide
print("Checked the distinct intake coordinate, exact receipt lookup and earlier-receipt restart obligation.")
'` (.): exit 0

Result: PASS
