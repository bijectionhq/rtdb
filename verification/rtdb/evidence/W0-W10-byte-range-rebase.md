# W0 W10-byte-range-rebase

- SHA: `e73951443afb4fc8a0ed35f5c1d4d5ebad25065c`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 33.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/audit_axioms.py --module RTDB.System.Compose.ByteRange --module RTDB.System.Compose.Controls --module RTDB.System.Execution` (.): exit 0

Result: PASS

## Build inputs

The imported Lean sources, Lake configuration and toolchain pin have the same blobs as the original build recorded in W0-W10-byte-range.md.

| Path | Git blob |
| --- | --- |
| `verification/rtdb/RTDB/Core/Fold.lean` | `b4dc533400a1a563a537b75b80f657f45d35d05e` |
| `verification/rtdb/RTDB/Core/History.lean` | `143a881478f90d331064e5992f1a638c1eed7793` |
| `verification/rtdb/RTDB/Log/Kafka.lean` | `2e068cbb470792e02c45679c92f6b2840474aeb7` |
| `verification/rtdb/RTDB/Log/MessagePosition.lean` | `55528725feef70be8128c7a6f88bc36ff219fb87` |
| `verification/rtdb/RTDB/Log/Port.lean` | `84462757b7607791f23cf95f8f30b2be3e821c53` |
| `verification/rtdb/RTDB/Query/ByteKeyRange.lean` | `c2b33eddb2a39822452ed33b6d685d3493cb574c` |
| `verification/rtdb/RTDB/Read/Ack.lean` | `628ca1b80e375bd83c1eed99a36a88919c56da73` |
| `verification/rtdb/RTDB/Read/Changes.lean` | `921aac43d3031e1d3449e4b3247ddf10cc8652a3` |
| `verification/rtdb/RTDB/Reclaim/Graph.lean` | `542619f8727a3289d396509cd455c65cf5c81d44` |
| `verification/rtdb/RTDB/Reclaim/Name.lean` | `1c90ffd092a6a5ed9a1ba393cc7fd24b3482097c` |
| `verification/rtdb/RTDB/Reclaim/State.lean` | `a63a082c24f60b6cf3015ebba82f77d611183388` |
| `verification/rtdb/RTDB/Reclaim/Step.lean` | `50aed4ba174bdb3499bf67c3ec34690d09118fd7` |
| `verification/rtdb/RTDB/Recovery/Cover.lean` | `1e5aa19676aec16673dba006fdce596510073d11` |
| `verification/rtdb/RTDB/Recovery/Image.lean` | `53d8b2f135893691ba7802872edd431086362cb7` |
| `verification/rtdb/RTDB/Recovery/Install.lean` | `e039c6281e75aacd313e25d848940fc54ffaeb2a` |
| `verification/rtdb/RTDB/Recovery/Readiness.lean` | `ea476575066c8fe1acea4f8446a552d5f7bb816a` |
| `verification/rtdb/RTDB/System/Compose/ByteRange.lean` | `09d59d161f42703e345fb74fa2d4f15bff1f59b2` |
| `verification/rtdb/RTDB/System/Compose/Controls.lean` | `902a365aae470a588f9e9bb9ebb8f43df952802e` |
| `verification/rtdb/RTDB/System/Compose/Database.lean` | `251ef40147fbc50d2665bdf751f89ef4d088e1b2` |
| `verification/rtdb/RTDB/System/Compose/Deployment.lean` | `f7f086147225f308da2ad39fc92ce0d280403887` |
| `verification/rtdb/RTDB/System/Compose/Kafka.lean` | `d2e011090a1c6139a9c58fab1e8646b03d45c085` |
| `verification/rtdb/RTDB/System/Compose/Provenance.lean` | `19ca604c43b1fc8d7597cb71df24d3c0fd58a0f1` |
| `verification/rtdb/RTDB/System/Compose/Resources.lean` | `ff177cab3d3b7a0b77b803ddb1c54e8f3cd776a4` |
| `verification/rtdb/RTDB/System/Compose/Run.lean` | `163191bf049feb70c49abf66293f2413bbb16fca` |
| `verification/rtdb/RTDB/System/Execution.lean` | `33f9dda6e495aa1fce61b2ba0ea3e4542d77491a` |
| `verification/rtdb/RTDB/Writer/Port.lean` | `8f90db7dba78e97a2c08c0bc0719e4206bea8397` |
| `verification/rtdb/RTDB/Writer/Session.lean` | `7e884caaf619e385186be4a9aef56760a265b942` |
| `verification/rtdb/lakefile.lean` | `1155641fc085b8f297b391d59c62c50a4d2a8410` |
| `verification/rtdb/lean-toolchain` | `a6aff065db2882c535684f8c5bcd4f16e9a23915` |
