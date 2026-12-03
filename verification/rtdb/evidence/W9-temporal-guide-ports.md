# W9 temporal-guide-ports

- SHA: `85f550e05413bba4494d783516d1a0d4b9bfe7a7`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 42.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import re, subprocess; changed = ("verification/README.adoc", "verification/PROGRAMME.md", "dev/doc/rtdb-engine-proof-evidence.md", "verification/ordered-index/README.md"); found = re.compile(r"link:([^\[]+)\[|\]\(([^ )]+)\)"); links = {(Path(filename).parent, asciidoc or markdown) for filename in changed for line in subprocess.check_output(["git", "diff", "--unified=0", "85f550e054^", "85f550e054", "--", filename], text=True).splitlines() if line.startswith("+") for asciidoc, markdown in found.findall(line)}; local = {(parent / url.split("#", 1)[0]).resolve() for parent, url in links if not url.startswith("https://")}; pinned = {url.removeprefix("https://github.com/bijectionhq/rtdb/blob/").split("/", 1)[0] + ":" + url.removeprefix("https://github.com/bijectionhq/rtdb/blob/").split("/", 1)[1] for _, url in links if url.startswith("https://")}; assert len(pinned) == 2 and all(path.is_file() for path in local), (pinned, sorted(local)); assert all(subprocess.run(["git", "cat-file", "-e", pin], check=False).returncode == 0 for pin in pinned); assert "== System-time assignment for catalog transactions" in Path("verification/results/2026-11-21.adoc").read_text(); print(f"Verified {len(local)} distinct local guide targets and {len(pinned)} exact-cut source pins")'` (.): exit 0

Result: PASS
