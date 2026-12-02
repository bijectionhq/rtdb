# EG-W2 1

The commands below verify the RTDB format publication and its JSONL examples, including the legacy journal projection.

- SHA: `22a7faecdf4230f56dc0ddd1a1b69be7bd9d10cb`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 30.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD -- verification/rtdb/system/FORMAT.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B -c 'import json,re; from pathlib import Path; text=Path("verification/rtdb/system/FORMAT.md").read_text(); examples=re.findall(r"^```jsonl\n(.*?)^```",text,re.M|re.S); rows=[json.loads(line) for block in examples for line in block.splitlines()]; required=set("stream call copies phase fault object route key clock request answer resource canary preamble".split()); assert required <= {row["kind"] for row in rows}; print(f"Parsed {len(rows)} JSONL example rows")'` (.): exit 0

Result: PASS
