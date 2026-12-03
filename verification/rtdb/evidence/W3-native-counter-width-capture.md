# W3 native-counter-width-capture

- SHA: `fdab173e50cdfdf7ad8028229d68a5a22100620f`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 30.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-check-native-counter-capture.py` (.): exit 0

Result: PASS

The launcher accepted one ledger from the nine-event LocalStore capture recorded in `W3-worker-capture.md`.
From `verification/rtdb`, run `lake env lean --run ../../rust/crates/reclaim/qualification/TraceMain.lean --native CAPTURE.jsonl`.
The input SHA-256 was `1894ed4a22ea680c0cc9552393ebfa3b7356420b2365f28932ac7e5fc99b1f6e`.
Changing the object sequence in its first provider confirmation to 2⁶⁴ made the checker refuse that row with `sequence is out of range`.
