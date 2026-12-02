# W3 model-packet-inputs

- SHA: `a07ef3ea83cd0e43b487e218fafaebe9294385a1`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 51.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 5c92d1b174 HEAD -- rust/crates/reclaim/src/decision.rs verification/rtdb/RTDB.lean verification/rtdb/lakefile.lean verification/rtdb/RTDB/Reclaim.lean verification/rtdb/RTDB/Reclaim verification/rtdb/link 'verification/tla/RTDBReclaim*' verification/cases/tla-RTDBReclaim.json` (.): exit 0

Result: PASS

The comparison covers Lean, TLC and the production decision-link inputs.
The full Rust ledger and paired differential have a separate gate.

- `verification/rtdb/RTDB/Reclaim` `42d320e881e6b6699ac728cba349b0fc09411ec3`
- `verification/rtdb/link` `dc5d26c78927e8c0f7941017bb4a774556bf7ac4`
- `verification/tla/RTDBReclaim.tla` `97bfdc7b14b0ea69c2cb811f48cc4e2286c9fa70`
- `verification/cases/tla-RTDBReclaim.json` `c4589ea9de246243dd13d8cb6f4a26de31b72713`
- `rust/crates/reclaim/src/decision.rs` `ddfda1cbcd349fcf47601d15eb26614973149622`
