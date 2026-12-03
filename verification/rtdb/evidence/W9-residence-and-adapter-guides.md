# W9 residence-and-adapter-guides

- SHA: `7350d8fce876b4115a4883ff868eef84ee0622a3`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 48.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n -E 'overloaded = 27|gone = 28|not_holder = 29|reserved 13' HEAD -- rust/proto/rtdb.adapter.v1.proto` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import re, subprocess; files=("verification/README.adoc","verification/PROGRAMME.md","verification/redesign/R4-residence-ledger.md","verification/redesign/R9-capabilities-and-composition.md","dev/doc/rtdb-formal-verification-design.adoc"); find=re.compile(r"link:([^\[]+)\[|\]\(([^ )]+)\)"); links={(Path(path).parent,ascii or markdown) for path in files for line in subprocess.check_output(["git","diff","--unified=0","7350d8fce8^","7350d8fce8","--",path],text=True).splitlines() if line.startswith("+") for ascii,markdown in find.findall(line)}; prefix="https://github.com/bijectionhq/rtdb/blob/"; lookup=lambda url:url.removeprefix(prefix).replace("/",":",1); assert len(links)==15 and all(subprocess.run(["git","cat-file","-e",lookup(url)]).returncode==0 if url.startswith(prefix) else (directory/url.split("#",1)[0]).is_file() for directory,url in links); print(f"Checked {len(links)} changed guide targets")'` (.): exit 0

Result: PASS
