# W9 reclaim-profile-docs

- SHA: `3b467390d11f5776e55be28d59b3e3f8618a4a65`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 67.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import re, subprocess; files=("verification/README.adoc","verification/PROGRAMME.md","dev/doc/rtdb-formal-verification-design.adoc"); find=re.compile(r"link:([^\[]+)\[|\]\(([^ )]+)\)"); links={(Path(path).parent/(ascii or markdown).split("#",1)[0]).resolve() for path in files for line in subprocess.check_output(["git","diff","--unified=0","216feb883e^","HEAD","--",path],text=True).splitlines() if line.startswith("+") for ascii,markdown in find.findall(line)}; assert len(links)==28; assert all(path.is_file() for path in links), sorted(path for path in links if not path.is_file()); print(f"Checked {len(links)} distinct profile, evidence and source targets")'` (.): exit 0

Result: PASS
