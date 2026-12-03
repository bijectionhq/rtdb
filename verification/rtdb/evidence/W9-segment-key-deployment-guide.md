# W9 segment-key-deployment-guide

- SHA: `58d4ee015fbf249680018f37024476fe61dfcb97`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 47.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

root = Path("aws/terraform/rtdb-cluster")
deploy = "ca78bd32db7c5153f6870780b22c7d72f3cad94f"
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert deploy in guide
policy = (root / "multi_iam.tf").read_text()
assert "seg/*" in policy and "kek/*" in policy
keeper = (root / "multi_keeper.tf").read_text()
assert "kms:Decrypt" not in keeper and "kms:Encrypt" not in keeper
deployment = (root / "README.adoc").read_text()
assert "Keepers hold no keys" in deployment and "both key buckets" in deployment
assert "drains every opened copy within the declared bound" in guide
subprocess.run(["git", "merge-base", "--is-ancestor", deploy, "origin/main"], check=True)
print("Checked the key paths, keyless keeper permissions, and the remaining segment drop integration gate.")'` (.): exit 0

Result: PASS
