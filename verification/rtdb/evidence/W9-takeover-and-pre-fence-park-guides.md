# W9 takeover-and-pre-fence-park-guides

- SHA: `3b706ac3c6082ebd2b9b305aaff1aef769ecb3b2`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 35.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-multi-writer-driven.md verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

bijection = str(Path.home() / "code/bijection")
vendored = "c48372b71e2b76b564bb0c8c562c41356189c446"
lifecycle = "f00d916ad90ad9431b1ec351d477ea9c0a039ba3"
park = "a6d46355066983fa9a4f36486fade42f3b6a98c0"
storage = "582c3c98c60b377b1a83407ea7ee7c6b5c8dbaff"
def source(repo, revision, path):
    git = ["git", "-C", repo]
    subprocess.run([*git, "merge-base", "--is-ancestor", revision, "origin/main"], check=True)
    return subprocess.check_output([*git, "show", f"{revision}:{path}"], text=True)

protocol = "rust/proto/rtdb.adapter.v1.proto"
old = source(".", "396a8616d810bbb979a8feda6e9fe965ad1e465b", protocol)
assert old == source(bijection, vendored, "crates/rtdb/vendor/rtdb/rtdb.adapter.v1.proto")
current = Path(protocol).read_text()
assert "hold_conflict = 37" in current and "name_taken = 38" in current
assert "hold_conflict = 37" not in old and "name_taken = 38" not in old
assert "LifecycleClient" in source(bijection, lifecycle, "crates/rtdb/src/lifecycle.rs")
park_source = source(".", park, "rust/crates/db/src/multi/park.rs").split("pub async fn park_cold(", 1)[1]
assert park_source.index("self.cut_root(") < park_source.index("seat.log.fence(")
assert "Err(LogError::TailBeyondRoot { .. }) => Err(tail_moving())" in park_source
assert "roots.remember(self.own.db_ref(db_id(db))" in source(".", park, "rust/crates/multi/src/cell/lifecycle.rs")
assert "storage: files.unwrap_or(storage)" in source(".", storage, "rust/crates/node/src/database.rs")
programme = Path("verification/PROGRAMME.md").read_text()
assert vendored in programme and lifecycle in programme
writer = Path("dev/doc/rtdb-multi-writer-driven.md").read_text()
assert park in writer and storage in writer
print("Checked the distinct refusal descriptors, lifecycle client, pre-fence park root, wake root and placed read pool.")
'` (.): exit 0

Result: PASS
