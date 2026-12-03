# W9 publication-keyring-docs

- SHA: `2f7486b66ba80c012ebb20c2b77d3ac9aa11d520`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 52.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md verification/README.adoc dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import re
import subprocess

documents = ("verification/PROGRAMME.md", "verification/README.adoc", "dev/doc/rtdb-kernel-guarantees.adoc")
missing = []
for document in map(Path, documents):
    text = document.read_text()
    links = re.findall(r"\]\(([^):]+)\)|link:([^:\s\[]+)\[", text)
    for markdown, asciidoc in links:
        relative = (markdown or asciidoc).split("#", 1)[0]
        if relative.startswith((".", "rtdb/", "verus/", "tla/", "kernel/", "redesign/")) and not (document.parent / relative).exists():
            missing.append(f"{document}: {relative}")
assert not missing, "\n".join(missing)
for archived in ("installed_directory_bypass/README.md", "installed_append_binding/README.md", "guarded_tail_recovery/area.json", "erasure_commit/README.md"):
    path = f"23cc4ae4a4f4bb3afffc5917e389ca3b23af5855:verification/verus/{archived}"
    subprocess.run(["git", "cat-file", "-e", path], check=True)
for introduced in ("a2ee06b289cd9b53e9b704ca27cb711d577f6c54", "b4fc5e863b6c9922f576a40f8c413278d1718241", "09a509c4c4f2797c80b2836327ebcfa374f0a8f2"):
    subprocess.run(["git", "merge-base", "--is-ancestor", introduced, "HEAD"], check=True)
print("Local keyring and evidence links, historic proof targets, and landed source citations resolve.")'` (.): exit 0

Result: PASS
