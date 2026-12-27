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
