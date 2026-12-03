# W9 gateway-archives-and-read-guide

- SHA: `d9df448ce05283666b4c3d5bbf5bb0070175c38d`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 41.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc verification/PROGRAMME.md verification/redesign/R7-eraser.md dev/doc/rtdb-engine-proof-evidence.md dev/doc/rtdb-recovery-properties.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import re
import subprocess

sources = {
    "9efb2e0a9964e4e217bae735c8f0749e28058617": ("verification/PROGRAMME.md", "share keeper rounds"),
    "2d4c2824ac1090619f73bb205c262c5b06fa9e04": ("verification/redesign/R7-eraser.md", "spare an erase job"),
    "2ce0616597a5b83998708effde27326e446a1fcd": ("dev/doc/rtdb-kernel-guarantees.adoc", "lost unit key is unreadable"),
}
for rev, (path, description) in sources.items():
    assert rev in Path(path).read_text()
    assert description in subprocess.check_output(["git", "show", "-s", "--format=%s", rev], text=True)
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
spec = Path("allium/rtdb-multi.allium").read_text()
assert "FreshReadAnswersByOneRule" in spec and "all unfenced and shows commit at or above target" in spec
assert "keyring swap" in Path("verification/redesign/R7-eraser.md").read_text()
assert "rtdb/unit-unreadable" in Path("rust/crates/storage/src/error.rs").read_text()
assert "5645e66c" in Path("rust/Cargo.lock").read_text()
assert "every row the read could return" in Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
archives = set()
for file in ["dev/doc/rtdb-engine-proof-evidence.md", "dev/doc/rtdb-recovery-properties.md"]:
    for rev, path in re.findall(r"/blob/(42adfe0bbd0cf0479879c72fea21d6f02a33a65b|81c5b5fac3e6769febaaeb1a078433f4bb96a54c)/([^()#]+)", Path(file).read_text()):
        subprocess.run(["git", "cat-file", "-e", rev + ":" + path], check=True)
        archives.add((rev, path))
assert len(archives) == 6, archives
print("Checked the keeper and erasure sources and all six archived gateway evidence links.")'` (.): exit 0

Result: PASS
