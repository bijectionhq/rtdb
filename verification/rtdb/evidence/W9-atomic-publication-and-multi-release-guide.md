# W9 atomic-publication-and-multi-release-guide

- SHA: `c0645e6af5a03a73f017b2d50ca2799e65e0ddaf`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 40.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-formal-verification-design.adoc dev/doc/rtdb-kernel-guarantees.adoc dev/doc/rtdb-multi-writer-driven.md verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
writer = Path("dev/doc/rtdb-multi-writer-driven.md").read_text()
design = Path("dev/doc/rtdb-formal-verification-design.adoc").read_text()
program = Path("verification/PROGRAMME.md").read_text()
upstream = Path.home() / "code/logkeeper"
rt_sources = {
    "b1d1d0bf6091f7b2a7996a2dd45367ccedae6a3c": (guide, "rust/crates/multi/src/agent/admission.rs", "forks_of_one_family_pace_as_their_founder"),
    "36075da06e18fcd0b1634caa2684fa763f16f25e": (guide, "rust/crates/multi/src/peer.rs", "the_keepers_pool_is_reserved_as_the_control_pool_is"),
    "69216710d16e8f89bb0dbfa2e3312e89e524b4a9": (writer, "rust/crates/multi/src/format_gate.rs", "self.workers.records().await?"),
    "e54b9b0b0978e13e4b15c330d300e0e7f1d14ae8": (writer, "rust/crates/multi/src/cell/timers.rs", "if lo > expires"),
    "08fc9fa5543c3b7112cfe7f7cdbd57240d068ebe": (writer, "rust/crates/index/src/fold_meta/pins.rs", "self.witnessed_lo.max(witnessed)"),
    "0c4e8c289ae43e61e4c1f2b4a94f739c330746b9": (program, "rust/crates/e2e/tests/scenarios.rs", "a_killed_writers_acknowledged_write_is_served_by_the_node_that_fails_it_over"),
    "ce95709a1e4316944686573ae0944f8905a3b644": (program, "rust/crates/e2e/tests/scenarios.rs", "rtdb/writer-fenced"),
}
for rev, (doc, path, source) in rt_sources.items():
    assert rev in doc, rev
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
    assert source in subprocess.check_output(["git", "show", f"{rev}:{path}"], text=True), rev
assert "CL-12, CL-16" in design and "W5-group-landed.md" in design
group = Path("verification/rtdb/evidence/W5-group-landed.md").read_text()
for expected in ("Worktree changes: none", "Invariant ExactCoverage is violated", "Result: PASS"):
    assert expected in group
revision = "50cf34e19ecbe8d8e207c99cadb6868f1da97e89"
assert revision in guide and "unreadable predecessor to preserve the candidate key" in guide
subprocess.run(["git", "-C", upstream, "merge-base", "--is-ancestor", revision, "origin/main"], check=True)
tests = subprocess.check_output(["git", "-C", upstream, "show", f"{revision}:src/stream/log/tests.rs"], text=True)
for name in (
    "ambiguous_or_failed_cas_never_deletes_k_s_and_later_cas_cleans_orphans",
    "max_segment_records_counts_unacknowledged_encryptions",
    "drop_segment_fails_closed_when_key_delete_fails_and_retries",
):
    assert f"async fn {name}" in tests
assert "5645e66c" in Path("rust/Cargo.lock").read_text()
print("Checked the atomic-publication receipt, seven RTDB sources, three upstream segment-key controls and the staged runtime pin.")'` (.): exit 0

Result: PASS
