# W9 compaction-guide-and-archive

- SHA: `c0b66170121d9d8d28ea420c7a9eb7cfe96aa541`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import re, subprocess; changed = ("dev/doc/xtdb-rust-rewrite.md", "verification/README.adoc", "verification/results/2026-11-21.adoc"); pattern = re.compile(r"link:([^\[]+)\[|\]\(([^ )]+)\)"); links = {(Path(filename).parent, asciidoc or markdown) for filename in changed for line in subprocess.check_output(["git", "diff", "--unified=0", "c0b6617012^", "c0b6617012", "--", filename], text=True).splitlines() if line.startswith("+") for asciidoc, markdown in pattern.findall(line)}; local = {(parent / url.split("#", 1)[0]).resolve() for parent, url in links if not url.startswith("https://")}; pinned = {url.removeprefix("https://github.com/bijectionhq/rtdb/blob/").replace("/", ":", 1) for _, url in links if url.startswith("https://")}; assert len(pinned) == 3 and all(path.is_file() for path in local), (pinned, sorted(path for path in local if not path.is_file())); assert all(subprocess.run(["git", "cat-file", "-e", pin], check=False).returncode == 0 for pin in pinned); receipts = ["W5-compaction-taint-model-landed.md", "W5-maintenance-compaction-native-landed.md"]; assert all("Worktree changes: none" in (record := (Path("verification/rtdb/evidence") / name).read_text()) and "Result: PASS" in record for name in receipts); print(f"Verified {len(local)} local guide targets, {len(pinned)} historical proof pins and both clean compaction receipts")'` (.): exit 0

Result: PASS
