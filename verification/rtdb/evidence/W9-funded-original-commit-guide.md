# W9 funded-original-commit-guide

- SHA: `8478bbc66cf990869f4db9509d48e9c202826bdb`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 41.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess
repo = Path.home() / "code/bijection"
commit = "5e7f275b6379f939a443d838811726cc1af1a047"
subprocess.run(["git", "-C", repo, "merge-base", "--is-ancestor", commit, "origin/main"], check=True)
def source(path):
    return subprocess.check_output(["git", "-C", repo, "show", commit + ":" + path], text=True)
decision = source("verification/kernel/DECISIONS.md")
assert "CC-D2b-funded" in decision and "production funded caller still needs to supply the committed authorization" in decision
law = source("crates/law/src/adapter/funded.rs")
assert "fn timed_verdict(recorded: RTime, cutoff: RTime)" in law and "rule::live(cutoff, recorded)" in law
preparation = source("crates/kernel/src/pipeline/funded/flow.rs")
assert "c: act.reference" in preparation and "decisions.push(FundedDecision { x, c, cutoff })" in preparation
programme = Path("verification/PROGRAMME.md").read_text()
assert "server on Bijection W7 S10" in programme and "funded timing decision uses the original authenticated Store commit reference" in programme
print("Checked the recorded cutoff, original authorization reference and retained S10 release gate")'` (.): exit 0

Result: PASS
