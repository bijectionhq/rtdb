# W1 joint-resolve

- SHA: `5a27f38d8d5d8cdc3764e62a125971c2c1978906`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/run.py --selftest-verus-coverage` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'exec("import sys\nimport tempfile\nfrom pathlib import Path\nfrom types import SimpleNamespace\n\nsys.path[:0] = ['"'"'verification/rtdb'"'"', '"'"'verification'"'"']\nimport gate\nimport run\n\nwith tempfile.TemporaryDirectory(prefix='"'"'rtdb-named-verus-'"'"') as name:\n    scratch = Path(name)\n    env = gate.tool_environment()\n    evidence = scratch / '"'"'evidence'"'"'\n    evidence.mkdir()\n    args = SimpleNamespace(verus=env['"'"'RTDB_VERUS'"'"'], verus_env=env, evidence=evidence,\n                           verus_wait=gate.wait_for_disk,\n                           verus_command=lambda command: gate.guarded(command, env, heavy=True))\n    functions = {'"'"'proof::ready::readiness'"'"': '"'"'rust/crates/fold/src/ready.rs'"'"',\n                 '"'"'proof::projections::readiness_code_commutes'"'"': '"'"'verification/verus/fold/projections.rs'"'"'}\n    run.verify_verus(args, scratch, areas={'"'"'fold'"'"'}, required_functions={'"'"'fold'"'"': functions})\n")'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Core RTDB` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-w1-guard-erase.t514pY58/source/verification/rtdb/audit_axioms.py --module RTDB` (verification/rtdb): exit 0

Result: PASS
