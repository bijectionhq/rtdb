# W3 rebase-inputs

- SHA: `ef0e90897ed19a655e56733c4970be00d01c5ae8`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 80.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-check-rebase-inputs.py refs/lanes/r-w3-reclaim/tested-before-final-rebase HEAD` (.): exit 0

Result: PASS

The checked revision before rebase was `78df28c3582196845f29cde6d48355829e5ddb10`.
The reclaim, fold and tenure workspace dependency closure and the listed proof inputs were unchanged.

- `rust/crates/fold` `38df0895bdc140a2c0dc154ed982c6b7b895a40b`
- `rust/crates/reclaim` `ed7d0fcd3d5d28e5967eeab4ff4865e6fdbc2a99`
- `rust/crates/tenure` `78d666bb32bcf5afe934dacb7b6a30de7fb2ecb9`
- `rust/crates/types` `f8782eeee7fd01b854000f5954c2f2788f97cc44`

The selected `reclaim_kernel` entry in `verification/rtdb/link/specs.json` was identical.
The reclamation proof and runner inputs also matched these IDs.

- `rust/Cargo.lock` `08e85fbb3e30e8de56dcd1ed2fac492ff09a4aeb`
- `rust/crates/storage/src/remote_version_step.rs` `b7f0e60e71fca4ae8c4ece0e26c71d8c0b86f4ed`
- `verification/rtdb/RTDB/Core/History.lean` `143a881478f90d331064e5992f1a638c1eed7793`
- `verification/rtdb/lean-toolchain` `a6aff065db2882c535684f8c5bcd4f16e9a23915`
- `verification/rtdb/RTDB/Reclaim` `2d3e1692fb9d10298e6b9e0f5aa1f10d8be7374b`
- `verification/rtdb/link/areas/reclaim_kernel` `62c24bee9c194c8f5aff23b01254faf578547ccb`
- `verification/rtdb/link/run.py` `5e8cb1712d3e1371eef0e0460be90189a5c10c6e`
- `verification/rtdb/link/translate.py` `d359bb2d993ffa6e67bc40c502b2f3cd805c79fc`
- `verification/run.py` `ed782ee3abf54b8245cd93883acafed62981f87c`
- `verification/rtdb/run_area.py` `cf9256de4e0dcc2f00ae90bf3d68a7786f62e06c`
- `verification/rtdb/gate.py` `45efdb5b2a6a0f2ef8c0c2efa3acb134a59b5a7a`
- `verification/verus/reclaim_kernel` `e81c522fa1cfbc43a3c51b1695903a3f2238a727`

The shared Lake file gained unrelated package targets after the earlier reclamation module build.
