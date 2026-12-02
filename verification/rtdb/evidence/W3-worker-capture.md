# W3 worker-capture

- SHA: `af657197170754c477452a7874753f4e701b3e3d`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 55.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-check-storage-capture.py` (.): exit 0

Result: PASS

The input was a nine-event W3 storage preview capture.
The producer ran `cargo test --locked -p rtdb-storage --features=remote --lib delete_granted_retires_late_bytes_without_deleting_an_equal_allocation -- --nocapture` with the draft emitter at worktree base `8c48076741522251f3ea082625618f7cecbc5323`.
The report and observed records are under `~/code/rtdb-kernel-wave/reports/`, in `r-w3-storage.md` and `r-w3-storage-native-reclamation.jsonl`.
From `verification/rtdb`, invoke `lake env lean --run RTDB/Reclaim/TraceMain.lean --native CAPTURE.jsonl`.
The checker accepted one ledger.
Changing the first hexadecimal digit of the first provider confirmation’s grant digest made the checker exit 1 with `provider effect precedes its exact grant observation`.
The captured file has SHA-256 `1894ed4a22ea680c0cc9552393ebfa3b7356420b2365f28932ac7e5fc99b1f6e`.

The checker inputs matched these blobs on the released `101074f98b` revision.

- `verification/rtdb/RTDB/Reclaim/Native.lean` `b18d81b887f80391fe1c040160a32133aa1b0e6b`
- `verification/rtdb/RTDB/Reclaim/TraceMain.lean` `78b701911a212717b7973063c250c8dd25690950`
- `verification/rtdb/RTDB/Core/History.lean` `143a881478f90d331064e5992f1a638c1eed7793`
