# W9 current-recovery-guide

- SHA: `cd50432a35a270f6a37003846f2063894190e12b`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import re, subprocess; root=Path("verification"); changes=subprocess.check_output(["git","diff","--unified=0","HEAD^","HEAD","--",str(root/"README.adoc")],text=True); links={link for line in changes.splitlines() if line.startswith("+") for link in re.findall(r"link:([^\[]+)\[",line)}; assert len(links)==11; assert all(subprocess.run(["git","cat-file","-e",link.rsplit("/",1)[1]]).returncode==0 if link.startswith("https://github.com/bijectionhq/rtdb/commit/") else (root/link).is_file() for link in links); print(f"Checked {len(links)} updated guide links")'` (.): exit 0

Result: PASS
