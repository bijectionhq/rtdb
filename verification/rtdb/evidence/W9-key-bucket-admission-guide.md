# W9 key-bucket-admission-guide

- SHA: `78f71d496ae2f445a50e974c706ed7c808747301`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

rev = "c7713ade666ca0e7e04034f52f9df3a254c0a59d"
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert rev in guide and "refusal of a suspended bucket" in guide
subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
resources = Path("rust/crates/server/src/resources.rs").read_text()
assert "get_bucket_versioning()" in resources
assert "versioning.status().is_some() || versioning.mfa_delete().is_some()" in resources
assert "BucketVersioningStatus::Suspended" in resources
settings = Path("rust/crates/server/src/config/domain_storage.rs").read_text()
assert "*primary_bucket == bucket || *replica_bucket == bucket" in settings
posture = Path("aws/terraform/rtdb-cluster/multi_iam.tf").read_text().split("multi_key_posture = {", 1)[1].split("}", 1)[0]
assert "s3:GetBucketVersioning" in posture and "Resource = local.multi_key_buckets" in posture
print("Checked the never-versioned admission source, separate data bucket and key bucket posture grant.")'` (.): exit 0

Result: PASS
