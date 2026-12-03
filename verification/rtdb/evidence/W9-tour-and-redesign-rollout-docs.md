# W9 tour-and-redesign-rollout-docs

- SHA: `13c860b1f035c197ce7b68c30e9e6947eeeac447`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 49.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/high-level-tour.adoc dev/doc/rtdb-engine-proof-properties.md verification/redesign/README.md verification/redesign/R4-residence-ledger.md verification/redesign/R6-sealing.md verification/redesign/R7-eraser.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import re
import subprocess

documents = ["dev/doc/high-level-tour.adoc","dev/doc/rtdb-engine-proof-properties.md","verification/redesign/README.md","verification/redesign/R4-residence-ledger.md","verification/redesign/R6-sealing.md","verification/redesign/R7-eraser.md"]
local_count = archive_count = 0
for filename in documents:
    path = Path(filename)
    content = path.read_text()
    for markdown, asciidoc in re.findall(r"\]\(([^):]+)\)|link:([^:\s\[]+)\[", content):
        relative = (markdown or asciidoc).split("#", 1)[0]
        if relative and not relative.startswith(("/", "mailto:")):
            assert (path.parent / relative).exists(), (filename, relative)
            local_count += 1
    for revision, target in re.findall(r"https://github.com/bijectionhq/rtdb/blob/([0-9a-f]{40})/([^#)\s]+)", content):
        subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
        subprocess.run(["git", "cat-file", "-e", f"{revision}:{target}"], check=True)
        archive_count += 1
catalog = Path(documents[1]).read_text()
for property_id in ("TIME07", "TIME08", "GC09", "GC10", "STORE12"):
    assert re.search(rf"^\- \*\*{property_id} ·", catalog, re.M), property_id
for revision in ("253649cfbc", "a2ee06b289", "74b8163a8d", "94016d51d7", "82e62d5023"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print(f"Verified {local_count} local links, {archive_count} pinned source links, five catalog obligations and the rollout revisions.")'` (.): exit 0

Result: PASS
