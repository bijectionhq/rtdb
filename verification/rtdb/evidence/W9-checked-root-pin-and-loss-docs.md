# W9 checked-root-pin-and-loss-docs

- SHA: `983dfa6cbe903a818578d40f86e1db07c7526dd7`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 47.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

cargo = Path("rust/Cargo.toml").read_text()
roots = Path("rust/crates/db/src/multi/parent_roots.rs").read_text()
loss = Path("rust/crates/multi/src/cell/lifecycle.rs").read_text()
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert "82749f98786dd659b2a463194e593b1642a8db1f" in cargo
assert "(found == *digest).then_some(root)" in roots
assert "Err(LogError::NotLost)" in loss and '"'"'"rtdb.multi/not-lost"'"'"' in loss
assert "keeper roster overlaps a sealed predecessor" in guide
for revision in ("66a5e8af4a2b56e38bd07a405e96222a841ab569", "a648bbee36d74345eff57e648485a6d1e4fcdeb5", "dc43d0ba5516fe44550ac546f7a99424ae59895a"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("The checked root pin, parent fetch rule and loss refusal sources resolve.")'` (.): exit 0

Result: PASS
