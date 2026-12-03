# W0 W10-r8-compatibility-record

- SHA: `076d84b552cc85a7c9b5d287146c6001a532a94f`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 28.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/rtdb-w10-r8-compatibility-record.jDWpu5/check.py` (.): exit 0

Result: PASS

This is a preservation check of the completed R8 compatibility campaign from RTDB `5a56596bcf49b1a6f888a426d61ccb6dfac20867` on Logkeeper `4b689e215e992d3ec5045c77122c0951ebee06a9`.
W9’s archived `landed/context` identifies that exact clean worktree.
W9’s seeded Rust test passed with `RTDB_SYSTEM_TRACE_SEEDS=500` and an initially empty `RTDB_SYSTEM_TRACE_DIR`, using `cargo +1.94.1 test --locked --profile w9-native -p rtdb-journal-logkeeper --features system-trace --lib system_trace_seeded -- --test-threads=1` through the semaphore.
The Trace preview accepted 500 seeds, 1,500 stream histories, 11,001 calls and 4,001 RTDB transitions.
The corruption control rejected seed 0, reply 45 on application stream `331603801806941268945404409775227575844`.

The preservation check read `context`, `rust.log`, `lean-preview.log` and the complete traces under `/tmp/w9-landed-phase2-seeds.pnWwHa`, and verified each seed from 0 to 499 occurs exactly once.
Each JSONL file matched the corresponding seed in the earlier campaign under `/tmp/w9-r8-signed.JlD6ap/traces` byte for byte.
The SHA-256 of the UTF-8 manifest lines `seed filename SHA-256` in ascending seed order is `b88faa23922896343d49fb0a11a2440fa34ae36750038388f4aa836fc3715d14`.
The gate checked the existing producer and replay logs without rerunning either campaign.

The archive is available from the wave host `sachas-mini.home` at `/Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-w10-system-r8-compatibility.tar.gz`.
It contains the 500 traces, per-seed manifest, checkout context, producer and replay logs, and the earlier pinned checker source and its gate receipts.
The archive SHA-256 is `f5929b7d126c24a9a4c303f2e90d8ccdd196204210b816793ebd5cb845db6317`.
Every archived trace was read back and checked against its manifest.
The earlier W0 replay checked the byte-identical input with Trace candidate `713412450740290cf884dcdf0d36e656d31ff8f9` and published Logkeeper `eff0ae73e728121710a899254209bec029119ced`.
To reproduce the earlier replay with that candidate's Lean package built under that pin, run `python3 -B verification/rtdb/system/run.py --seeds 500 --trace-dir <extracted archive>/landed/traces` through `gate.py W0 W10-system-trace-active-replay`.
The landed-producer replay record identifies the companion Trace preview by lane and does not record its checker binary hash.

RTDB cutover `2360fb4bf5bd1f414eaa6aeb15b8e5f4b19ba9bd` retired the compatibility emitter and test from `main`.
The revision 3 R8 emitter, checker and registered gate remain pending.
