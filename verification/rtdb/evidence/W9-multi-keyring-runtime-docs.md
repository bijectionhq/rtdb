# W9 multi-keyring-runtime-docs

- SHA: `9b23c58f97c2d892209a8654134d56ab4320f60e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 42.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-native-runtime.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import re
import subprocess

path = Path("dev/doc/rtdb-native-runtime.adoc")
doc = path.read_text()
restart = Path("rust/crates/node/src/serving/restart.rs").read_text()
directory = Path("rust/crates/directory/src/registers.rs").read_text()
units = Path("rust/crates/storage/src/sealing/unit_store.rs").read_text()
collection = Path("rust/crates/db/src/domain/collection.rs").read_text()
for relative in re.findall(r"link:(\.\.[^\s\[]+)\[", doc):
    assert (path.parent / relative.split("#", 1)[0]).exists(), relative
assert "READ_RESTARTS: u32 = 3" in restart
for code in ("rtdb/read-restarts-exhausted", "rtdb/root-collected"):
    assert code in restart and code in doc, code
assert "after 60 seconds leases" not in doc and "forced destruction 40 seconds" not in doc
assert "Self::RootOfPositions | Self::ManifestOfIds" in units and "root records directly" in doc
assert "pub fn cacheable(self) -> bool { self.sealed() }" in units
assert "Self::Free => DAY" in directory and "35 * 86_400" in directory
assert "self.families.destroy(ended).await" in collection
for introduced in ("80cb117284", "5ccdf53dc7", "253649cfbc", "b459bb7bd2"):
    subprocess.run(["git", "merge-base", "--is-ancestor", introduced, "HEAD"], check=True)
print("Runtime guide links, retry count, error codes, cache boundary, tier limits and lineage key disposition match landed sources.")'` (.): exit 0

Result: PASS
