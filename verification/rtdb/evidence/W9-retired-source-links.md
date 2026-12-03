# W9 retired-source-links

- SHA: `0336c3728c676bfea3f2a4f9a0341dda9fc6cfa3`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py --selftest` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import re, subprocess; root=Path("verification"); pages=("PROGRAMME.md", "branch-index-store-put.md", "branch-index-store-put-delete.md", "branch-index-table-generation.md"); blob="https://github.com/bijectionhq/rtdb/blob/"; commit="https://github.com/bijectionhq/rtdb/commit/"; links={url for page in pages for url in re.findall(r"\]\(([^ )]+)\)", (root/page).read_text()) if url.startswith((blob, commit))}; lookup=lambda url: url.removeprefix(blob).replace("/", ":", 1).split("#", 1)[0] if url.startswith(blob) else url.removeprefix(commit); assert all(subprocess.run(["git", "cat-file", "-e", lookup(url)]).returncode == 0 for url in links); print(f"Checked {len(links)} commit-pinned targets")'` (.): exit 0

Result: PASS
