# W0 W10-compose-rebase

- SHA: `151b0c63d10a3de0f4014fbf4c42a07f253e092d`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 101.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/audit_axioms.py --module RTDB.System.Compose --module RTDB.System.Compose.Controls` (.): exit 0

Result: PASS

## Build inputs

The imported Lean source blobs and the toolchain pin match the original build recorded in W0-W10-compose.md.
The Lake configuration adds separate Writer, Serve and Liveness targets without changing either Compose target or its imports.

| Path | Git blob |
| --- | --- |
| `verification/rtdb/RTDB/Core/Fold.lean` | `b4dc533400a1a563a537b75b80f657f45d35d05e` |
| `verification/rtdb/RTDB/Core/History.lean` | `143a881478f90d331064e5992f1a638c1eed7793` |
| `verification/rtdb/RTDB/Log/Kafka.lean` | `2e068cbb470792e02c45679c92f6b2840474aeb7` |
| `verification/rtdb/RTDB/Log/MessagePosition.lean` | `55528725feef70be8128c7a6f88bc36ff219fb87` |
| `verification/rtdb/RTDB/Log/Port.lean` | `84462757b7607791f23cf95f8f30b2be3e821c53` |
| `verification/rtdb/RTDB/Read/Ack.lean` | `628ca1b80e375bd83c1eed99a36a88919c56da73` |
| `verification/rtdb/RTDB/Reclaim/Graph.lean` | `542619f8727a3289d396509cd455c65cf5c81d44` |
| `verification/rtdb/RTDB/Reclaim/Name.lean` | `1c90ffd092a6a5ed9a1ba393cc7fd24b3482097c` |
| `verification/rtdb/RTDB/Reclaim/State.lean` | `a63a082c24f60b6cf3015ebba82f77d611183388` |
| `verification/rtdb/RTDB/Reclaim/Step.lean` | `50aed4ba174bdb3499bf67c3ec34690d09118fd7` |
| `verification/rtdb/RTDB/Recovery/Readiness.lean` | `ea476575066c8fe1acea4f8446a552d5f7bb816a` |
| `verification/rtdb/RTDB/System/Compose.lean` | `d41ba94c322e4055ef7fee4479ecb8d7761d9762` |
| `verification/rtdb/RTDB/System/Compose/Controls.lean` | `902a365aae470a588f9e9bb9ebb8f43df952802e` |
| `verification/rtdb/RTDB/System/Compose/Database.lean` | `1c953030493f8f8f3a972caf5026d9af6c9af611` |
| `verification/rtdb/RTDB/System/Compose/Deployment.lean` | `f7f086147225f308da2ad39fc92ce0d280403887` |
| `verification/rtdb/RTDB/System/Compose/Kafka.lean` | `d2e011090a1c6139a9c58fab1e8646b03d45c085` |
| `verification/rtdb/RTDB/System/Compose/Provenance.lean` | `19ca604c43b1fc8d7597cb71df24d3c0fd58a0f1` |
| `verification/rtdb/RTDB/System/Compose/Resources.lean` | `ff177cab3d3b7a0b77b803ddb1c54e8f3cd776a4` |
| `verification/rtdb/RTDB/System/Compose/Run.lean` | `163191bf049feb70c49abf66293f2413bbb16fca` |
| `verification/rtdb/RTDB/Writer/Port.lean` | `8f90db7dba78e97a2c08c0bc0719e4206bea8397` |
| `verification/rtdb/RTDB/Writer/Session.lean` | `7e884caaf619e385186be4a9aef56760a265b942` |
| `verification/rtdb/lean-toolchain` | `a6aff065db2882c535684f8c5bcd4f16e9a23915` |
