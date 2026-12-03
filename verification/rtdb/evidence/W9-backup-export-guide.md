# W9 backup-export-guide

- SHA: `5777d50710ddf2563a65879c24215bb31dd1969a`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 79.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
src = lambda path: Path(path).read_text()
manifest = src("rust/crates/db/src/multi/backup.rs")
assert "pub cap: Option<Timestamp>" in manifest and "pub keys: Vec<KeyName>" in manifest
assert "Record::ForkReleased { child: id }" in manifest and "sealed_keys().chain(catalog.fold().page_keys())" in manifest
serving = src("rust/crates/node/src/multi_serving.rs")
assert "basis: Basis, _until: Option<Timestamp>" in serving and "database.pin_time(&name, time).await?" in serving
proto = src("rust/proto/rtdb.admin.v1.proto")
assert "rpc ExportCheckpoint(" in proto and "optional sint64 retain_until_micros = 4" in proto
assert all("Release" not in line for line in proto.splitlines() if "rpc " in line)
catalog = src("rust/crates/node/src/catalog.rs")
assert "Err(crate::serving::backup_retired())" in catalog and "pub async fn release_deployment_checkpoint(" in catalog
print("Checked the pinned in-domain manifest, explicit release path, optional wire expiry and pending offline restore")'` (.): exit 0

Result: PASS
