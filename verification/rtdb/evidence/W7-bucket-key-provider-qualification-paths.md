# W7 bucket-key-provider-qualification-paths

- SHA: `0f27e0c92d8a00309d85903b0dc727b1a21c126c`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w7-check-bucket-qualification.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py rust/crates/crypt/qualification/S3KeyCustody.tla rust/crates/crypt/qualification/S3KeyCustody.cfg verification/tla/S3KeyCustody.tla verification/tla/S3KeyCustody.cfg verification/cases/tla-S3KeyCustody.json` (.): exit 0

Result: PASS
