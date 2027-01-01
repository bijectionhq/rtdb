# RTDB unsafe Rust premises

Each row in `unsafe_sites.tsv` names the premise its sites rely on.
The local safety comments and the register explain how each site meets its obligations.

| Premise | Statement |
| --- | --- |
| `unsafe-os` | Operating system calls obey their documented ABI, buffer bounds and resource lifetime contracts on success and failure. |
| `unsafe-engine` | The engine respects the ownership, synchronization and lifetime requirements of the handles it supplies. |
| `unsafe-host-abi` | The host supplies compatible calling conventions, data layouts and live callback targets for the duration of their use. |
| `unsafe-caller` | Callers uphold the entry point’s safety contract, including validity, aliasing and release obligations for borrowed and retained data. |
| `unsafe-cpu` | The processor supports the instructions selected for it and implements their documented memory access semantics. |
| `unsafe-memory` | Accesses respect allocation bounds, alignment, initialization, type validity, aliasing and lifetimes, and deallocation uses the original allocator and layout. |
| `unsafe-marker` | Implementors uphold all invariants promised by the unsafe marker trait, including any thread transfer or sharing guarantees. |

## Premises outside this file

This file holds the premises of unsafe Rust only.
The premises `X-n` about the environment are in the ledger of `spec/rtdb.allium`, and the premises `L-n` about third-party crates are in Bijection's `verification/assumptions.md`.
`tools/crate-graph/third_party.json` puts each third-party crate under one of them and names each deciding crate that may declare it.
Since `a63328cd9d` it accepts no wildcard, so a new use by a deciding crate needs its own entry.

Since `090751226f` RTDB's census scope has no trusted tier.
`rtdb-arrow-ipc`, the last trusted unit, is held to the kernel tier, and its FlatBuffers modules under `src/gen/`, which `flatc` generates, are out of scope.
Its contracts are implemented and await solver verification.

The composition laws of 2027-01-01 and the premises that they leave open are in [`rtdb/SHELL-LAWS.md`](rtdb/SHELL-LAWS.md#composition-laws-of-2027-01-01).
