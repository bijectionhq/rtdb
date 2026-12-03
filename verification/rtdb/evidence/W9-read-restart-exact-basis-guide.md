# W9 read-restart-exact-basis-guide

- SHA: `b504c8c50e501afbf109be922b6015c57db0f2c2`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 43.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess
def source(name): return Path(name).read_text()
for sha in ["253649cfbc689fff037690079dc23f52a8663e47", "32e0604d2ae3c44c4271182b6e66ac8eb2e02c25", "cc12f75a1d61c0e4f507825906211b31b633f1b0"]:
    subprocess.run(["git", "merge-base", "--is-ancestor", sha, "HEAD"], check=True)
assert not Path("rust/crates/node/src/serving/root_lease.rs").exists()
assert not Path("rust/crates/db/src/multi/read_fence.rs").exists()
assert Path("rust/crates/storage/src/read_lease.rs").is_file()
pgwire = source("rust/crates/pgwire/src/protocol.rs").split("async fn open_primed", 1)[1]
assert "primed.advance(&memory)" in pgwire and "restarts.retry(error)" in pgwire
flight = source("rust/crates/flight-sql/src/v1/query.rs").split("async fn open_first_batch", 1)[1]
assert "open_v1_query(call, request.clone())" in flight and "cursor.next_batch()" in flight and "READ_RESTARTS" in flight
restart = source("rust/crates/node/src/serving/restart.rs")
assert "rtdb/root-collected" in restart and "code == \"rtdb.storage/missing-object\"" in restart and "erased-under-view" not in restart
session = source("rust/crates/node/src/session.rs").split("pub async fn read_basis", 1)[1].split("pub async fn prepare_basis", 1)[0]
assert "Phase::Reading { basis" in session and "return Ok(basis)" in session
print("Checked the removed root leases, both pre-delivery restart paths, retained session basis and typed read outcomes")'` (.): exit 0

Result: PASS
