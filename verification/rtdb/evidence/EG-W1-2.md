# EG-W1 2

- SHA: `1390dd38d03fb7d20ece34084336d2e230eaf5da`
- Worktree changes: none
- Axioms: none. This is a compilation verdict.
- Gate record from `EG-W1-2-agent.md`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-server --features multi --tests` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-config --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-conformance --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-ffi --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-filesystem-observer --features=` (rust): exit 0
- Gate record from `EG-W1-2-directory.md`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/rtdb-w9-case-review.UcEE30/check-free-slot cargo check --locked -p rtdb-directory --features=network,dynamodb --tests` (rust): exit 0
- Gate record from `EG-W1-2-serve.md`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-node --features multi --tests` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-flight-sql --features dst --tests` (rust): exit 0
- Gate record from `EG-W1-2-holder-db.md`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-holder-disk.55mjeO8e/heavy cargo check --locked -p rtdb-db --features=dst --tests` (rust): exit 0
- Gate record from `EG-W1-2-holder-lineage.md`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-holder-disk.55mjeO8e/heavy cargo check --locked -p rtdb-lineage --features= --tests` (rust): exit 0
- Gate record from `EG-W1-2-support.md`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-journal-logkeeper --features dst --tests` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-simulation --features= --tests` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-auth --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-pgwire --features=` (rust): exit 0
- Multi test-target result from the route owner's `eg-multi-route.md` and `eg-multi-route-EG-W1-2-common-1390dd.log`. The registered gate recorded a successful compile and proceeded to its Simulation library check.
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 0

All eight readiness crate commands used `--tests` and the required features.
All seven additional reverse-dependency commands exited 0 at the same SHA.
The checked Simulation test targets in `EG-W1-2-support.md` also cover its reverse-dependency build.
The registered `EG-W1 2-rollup` gate checked command coverage and landed ancestry. It exited 0.

Result: PASS
