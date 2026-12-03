# EG-W1 0b signed custody runtime

- SHA: `511b93929b25262a26c60d4bab4cc772022d03f6`
- Worktree changes: none
- Axioms: none.
- The registered `python3 verification/rtdb/gate.py EG-W1 3-agent --range HEAD..HEAD` server gate exited 1.
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo test --locked -p rtdb-server --features multi` (rust): exit 101
- The run used two Cargo build jobs, disabled dev and test debug symbols, and set `RUST_MIN_STACK=16777216`.
- `test multi::activation::operator::attestation::tests::recovery_key_custody_releases_only_after_exact_authority_settlement ... ok`
- `git merge-base --is-ancestor` verified that the tested SHA is on `origin/main` and includes `1506748acc` and `1390dd38d0`. Each check exited 0.

This verdict covers the signed custody fixture case.
The server library target recorded 118 passed, two failed, and one ignored.
`eg-multi-agent-w1-3-511b93-retry.log` and the registered gate receipt identify the root-stream and portable backup failures.

Result: PASS
