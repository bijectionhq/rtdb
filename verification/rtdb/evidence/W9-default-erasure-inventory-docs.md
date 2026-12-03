# W9 default-erasure-inventory-docs

- SHA: `8d9e00c78cce576192e8bc3a3e25dae82beb78d1`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 45.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-default-erasure-inventory.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import re
import subprocess

path = Path("dev/doc/rtdb-default-erasure-inventory.md")
guide = path.read_text()
current, history = guide.split("## Earlier enrolled implementation", 1)
linked = 0
for target in re.findall(r"\]\(([^):]+)\)", current):
    assert (path.parent / target).is_file(), target
    linked += 1
pins = re.findall(r"https://github.com/bijectionhq/rtdb/blob/([0-9a-f]{40})/([^#)\s]+)", history)
assert pins and not re.search(r"\]\(\.\./\.\./rust/", history)
for revision, source in pins:
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
    subprocess.run(["git", "cat-file", "-e", f"{revision}:{source}"], check=True)
assert "RTDB_DEFAULT_LOCAL_ERASURE" not in current and "RTDB_DEFAULT_KAFKA_ERASURE" not in current
assert "The release case joins the applied erase, durable deadline, replacement closure" in current
print(f"Verified {linked} current links and {len(pins)} pinned historical source references.")'` (.): exit 0

Result: PASS
