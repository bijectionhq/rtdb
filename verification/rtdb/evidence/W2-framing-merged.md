# W2 framing-merged

- SHA: `eae7337de3cbfaa7d2eb190b22e11f86e88e7a54`
- Host: `sachas-mini.home`
- Range: `a75026f6f1..eae7337de3`
- Worktree changes: present
- free_disk_gib: 29.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w2-fold-framing-final.PwOPyy/registry.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area framing_decoders` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-format --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-auth --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-azure --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-config --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-conformance --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-db --features=dst` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-expr --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-ffi --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-filesystem-observer --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-flight-sql --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-gcs --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-index --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-java-date --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-kafka --features=` (rust): exit 101

Result: FAIL — command exited 101

The area registry, portable link and both link controls passed before the native dependency check.
The changed format crate and the first twelve dependents passed.
The run stopped at Kafka while the host's CMake shim had no version selected.
The retry uses the installed CMake 3.31.12 and resumes from Kafka.
