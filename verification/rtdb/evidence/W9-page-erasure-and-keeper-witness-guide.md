# W9 page-erasure-and-keeper-witness-guide

- SHA: `56237dab6b3547c1251ccd083c40e8c49062943a`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 35.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc dev/doc/rtdb-multi-writer-driven.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
writer = Path("dev/doc/rtdb-multi-writer-driven.md").read_text()
upstream = Path.home() / "code/logkeeper"
checks = [
    (Path.cwd(), "fc49c1d0debaf96e6fa2b437bf643e0c8cc16b80", "rust/crates/index/src/footprint.rs", "DENSE_SHARE: f64 = 0.3"),
    (Path.cwd(), "69b49f1ccede9ccd53bf6991977a4fc97538a6a4", "rust/crates/format/src/page_layout.rs", "rtdb.format/unparseable-arrow-file"),
    (Path.cwd(), "fa765eb40ea29e6d48b8c9fd52e65c2b5cbda30a", "verification/rtdb/RTDB/Erase/Controls.lean", "footer_loss_can_leave_an_event_page_recoverable"),
    (Path.cwd(), "93985419fdcf23a9ee5c25de86734593a1cefba0", "verification/rtdb/RTDB/System/Assumptions/KeyLease.lean", "destroyed_segment_key_lease_cannot_authorize_decryption"),
    (upstream, "06678a901957e2f762e3f56547fe21ac05350863", "contract/src/next/log/mod.rs", "pub struct Witnessed"),
    (upstream, "c212294ed8855b0dfb1604a9e20619a288404e55", "src/stream/log/rules.rs", "pub fn witness_time"),
]
for repo, revision, path, needle in checks:
    subprocess.run(["git", "-C", repo, "merge-base", "--is-ancestor", revision, "origin/main"], check=True)
    source = subprocess.check_output(["git", "-C", repo, "show", f"{revision}:{path}"], text=True)
    assert needle in source, (path, needle)
assert "footer loss control" in guide and "live data-page keys" in guide
assert "original lease start through a cache hit" in guide
assert "30 percent of a known page count" in guide and "still names a complete rewritten object" in guide
for revision in ("06678a901957e2f762e3f56547fe21ac05350863", "c212294ed8855b0dfb1604a9e20619a288404e55"):
    assert revision in writer
assert "needs to wire that operation to collection" in writer
print("Checked the per-page source, the independent-key and lease controls, and both Logkeeper witness commits.")'` (.): exit 0

Result: PASS
