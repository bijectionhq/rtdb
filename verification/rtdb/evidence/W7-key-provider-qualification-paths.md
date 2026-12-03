# W7 key-provider-qualification-paths

- SHA: `6ee33c67c30a0100ab201615aeafa3cfb9f91fc2`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w7-qualification-move-check.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py rust/crates/keystore-file/qualification/S3KeyCustody.tla rust/crates/keystore-file/qualification/S3KeyCustody.cfg verification/tla/S3KeyCustody.tla verification/tla/S3KeyCustody.cfg verification/cases/tla-S3KeyCustody.json` (.): exit 0

- The model and baseline configuration match the inputs exercised in `W7 key-provider-qualification-preview` on `2518e5c91572cd9626590646823a2f040a9e0c73` with TLC 1.7.4.
- TLC completed the baseline and detected `WithdrawalIsTerminal` for both acknowledgement-conflict and reinstall controls, `NoProviderKeyAfterWithdrawal` for the versioning control, and `NeverWithdrawsAnInstalledKey` for the installed-key control.
- The moved source, baseline configuration, all five case definitions, both alias targets and the inventory and gate scripts matched the landing rebase.

Result: PASS
