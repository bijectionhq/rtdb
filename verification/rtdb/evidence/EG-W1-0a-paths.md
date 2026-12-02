# EG-W1 0a-paths

- SHA: `cab7b5d3ea08ac62a9ffcead4ce894a5e9d5b13d`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 28.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor 3cca8b9d65 HEAD` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git show --stat edd8b6ceb2` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/eg-multi-agent-adapter.Xrf0tE/launch-census.py 3cca8b9d65 f9712f4cfa /tmp/eg-multi-agent-adapter.Xrf0tE/launch-census.md` (.): exit 0

## Residual and reassigned paths

Compared `git diff --no-renames --name-status 3cca8b9d65..HEAD --` with the former ownership table from `f9712f4cfa`.
Resolved every changed path in the transferred rows using the ownership rules at the pinned checkout.
The W1-0a evidence file itself is a new post-transfer registration.

### eg-multi-agent

- M `allium/rtdb-multi.allium`
- M `rust/crates/multi/src/capability.rs`
- M `rust/crates/multi/src/main.rs`
- M `rust/crates/multi/tests/cell.rs`
- M `rust/crates/server/src/custody_provider.rs`
- A `verification/cases/lean-FencedTermAdmission.json`
- A `verification/cases/lean-ForkCustody.json`
- A `verification/cases/lean-GatewayReplay.json`
- A `verification/cases/lean-InstalledJournalGuards.json`
- A `verification/cases/lean-NativeAcknowledgement.json`
- A `verification/cases/lean-RecoveryWinner.json`
- A `verification/cases/lean-ReplayClosure.json`
- A `verification/cases/lean-ReplicaPromise.json`
- A `verification/cases/lean-RetainedAudit.json`
- A `verification/cases/lean-SurvivorCheckpoint.json`
- A `verification/cases/lean-TerminalJournal.json`
- A `verification/cases/lean-TimedEvidenceAudit.json`
- D `verification/multi/lean/IdempotencyWindow.lean`

### eg-multi-holder

- M `rust/crates/db/src/lib.rs`
- M `rust/crates/db/src/multi.rs`
- M `rust/crates/db/src/multi/cold_sql.rs`
- M `rust/crates/db/src/multi/tests.rs`
- M `rust/crates/db/src/replay.rs`

### eg-multi-route

- M `rust/crates/multi/src/admin.rs`
- M `rust/crates/multi/src/flight_gateway.rs`
- M `rust/crates/multi/src/gateway.rs`
- M `rust/crates/multi/src/protected_placement.rs`

### eg-multi-serve

- M `rust/crates/flight-sql/src/auth.rs`
- M `rust/crates/flight-sql/src/config.rs`
- M `rust/crates/flight-sql/src/lib.rs`
- M `rust/crates/flight-sql/src/service.rs`
- M `rust/crates/flight-sql/src/state.rs`
- M `rust/crates/flight-sql/src/v1/custody.rs`
- M `rust/crates/flight-sql/src/v1/store.rs`
- M `rust/crates/node/src/multi_serving.rs`
- M `rust/crates/node/src/serving/custody_release.rs`
- A `rust/crates/node/src/serving/custody_release/derivative_retirement.rs`
- A `rust/crates/node/src/serving/custody_release/epoch_retirement.rs`
- A `rust/crates/node/src/serving/custody_release/epoch_retirement/page.rs`
- A `rust/crates/node/src/serving/custody_release/epoch_retirement/retired_cut.rs`
- M `rust/crates/node/src/serving/custody_release/mounted.rs`
- M `rust/crates/node/src/serving/custody_release/original.rs`

## Replay handoff

Read `edd8b6ceb2` and its Allium changes at the launch baseline.
The historical signed cut authenticates replay while a fresh confirmation admits serving.
A renewal visible in the recovery read governs takeover.
Preserve these obligations during the guarded takeover switch.
Keep the NativeAcknowledgement, ForkCustody, and SurvivorCheckpoint model registrations until their replacement ports land.

Axioms: none.

Result: PASS
