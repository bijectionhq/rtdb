# W3 native-cli

- SHA: `bfca16b9b6b9f36a2a05037bad43127a467f64dc`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 78.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-check-native-cli.py` (.): exit 0

Result: PASS

From `verification/rtdb`, `lake env lean --run RTDB/Reclaim/TraceMain.lean --native CAPTURE.jsonl` accepted a synthetic `RTDB_DST` capture with these schema-v1 records.

| Sequence | Event | Fields |
| --- | --- | --- |
| 1 | `reclamation_cas` | Install epoch 1, revision 0 → 1, head 0, committed, no grants |
| 2 | `reclamation_grant_readback` | Exact grant at revision 2 |
| 3 | `reclamation_delete_confirmed` | Deleted under that grant |
| 4 | `reclamation_cas` | Grant the same object, revision 1 → 2, epoch 1, head 0, committed |
| 5 | `reclamation_cas` | Settle the same grant, revision 2 → 3, epoch 1, head 0, committed |

Every row used 64 `a` digits for the database.
The grant was for producer `b` repeated 64 times, sequence 7, and a digest of 64 `c` digits.
The CLI returned status 0 and counted one ledger.
Removing sequence 2 returned status 1 and reported `provider effect precedes its exact grant observation`.
