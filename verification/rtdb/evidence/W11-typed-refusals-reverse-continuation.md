# W11 typed-refusals-reverse-continuation

- SHA: `bb777c37f9676ba7de6a41eb544e2e39e77979f6`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor 5d55c39a3b HEAD` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo check --locked -p rtdb-config --features=` (rust): exit 101

- This check compiled the Node library and reached Server. Seven errors come from Multi-only domain storage and key service helpers visible in the default-feature build. An eighth error is the legacy deferred checkpoint assignment, which was removed on main at `63124f7a26` after this pin.

Result: FAIL — the reverse check progressed beyond Node and was blocked in Server.
