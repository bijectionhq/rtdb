# W3 provider-census-retirement-landed

- SHA: `8a13ae7715b4010be12cfab02f3b3512d8275c6b`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import subprocess; assert not Path("rust/crates/storage/src/remote_read_drain.rs").exists(); assert subprocess.run(["git", "grep", "-q", "-e", "with_read_drain", "-e", "close_read_admission", "--", "rust"]).returncode == 1'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-storage-cutover-review.qH5U7f/compare-current-gc-allium.py /tmp/r-w2-allium-skills.KwYDwn/allium 'HEAD^'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-storage --features=remote --test remote remote_` (rust): exit 0
  - Tests passed: 4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-s3 --features=versioning --lib reclamation_removes_only_the_explicit_data_versions_of_the_granted_path` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo check --locked -p rtdb-azure -p rtdb-expr -p rtdb-gcs -p rtdb-java-date -p rtdb-pg-codec -p rtdb-s3 -p rtdb-storage -p rtdb-store -p rtdb-xtql --features=rtdb-storage/remote,rtdb-s3/versioning` (rust): exit 0

Result: PASS
