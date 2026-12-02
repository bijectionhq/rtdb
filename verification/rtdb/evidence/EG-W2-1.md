# EG-W2 1

The commands below verify the RTDB format publication and its JSONL examples.

- SHA: `0484d0416ecad5c56d4581afe58e0d5c0e11fbfc`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 53.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD -- verification/rtdb/system/FORMAT.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B -c 'import json,re; from pathlib import Path; text=Path("verification/rtdb/system/FORMAT.md").read_text(); examples=re.findall(r"^```jsonl\n(.*?)^```",text,re.M|re.S); rows=[json.loads(line) for block in examples for line in block.splitlines()]; required=set("stream call copies phase fault object route key clock request answer resource canary preamble".split()); assert required <= {row["kind"] for row in rows}; print(f"Parsed {len(rows)} JSONL example rows")'` (.): exit 0

Result: PASS
