# Composed-system trace format

The UL10 differential uses UTF-8 JSON Lines, one file per simulation seed, named `<seed>.jsonl` with the seed in decimal.
The recording contract connects the `rtdb-journal-logkeeper` seeded in-process test under `system-trace` to the Lean replay in `RTDB.System.Trace`.
Version 1 uses the operation and result encodings of Logkeeper's `contract/src/conformance/next/wire.rs`, with the additions below.

## Framing

The first row is `{"kind":"start","version":1,"seed":0}`.
Every subsequent row carries `seq`, a counter starting at 1 and incrementing by one, including the final `{"kind":"finish","seq":18}`.
The producer records rows in the simulator's deterministic event order and writes `finish` when the scenario and its outstanding operations have completed.
Each file starts with fresh keeper and RTDB state.

Each stream is declared once before use.
The declaration records the actual `stream` ID, `role`, `limits`, the associated RTDB `database` label or `null` for a standalone control stream, and the initial `members` from the deployment roster.
The stream roles are `journal`, `root`, `activation`, and `application`.
An application stream has a database binding and three members, and each other role has five members.
A member has `keeper` and `zone` fields.
Use one keeper label and one zone per keeper across all streams in the seed.

```jsonl
{"kind":"stream","seq":1,"stream":10,"role":"application","database":7,"limits":{"max_record":4096,"max_batch_bytes":65536,"quota":1048576},"members":[{"keeper":0,"zone":"a"},{"keeper":1,"zone":"b"},{"keeper":2,"zone":"c"}]}
```

Stream identifiers use the actual unsigned 128-bit `StreamId` value.
Database, node, keeper, and proposal labels are stable fixture-local unsigned integers.
Writer proposals allocated by the RTDB trace start at zero and follow the order of the composed allocator, preserving equality with every use of the same handle in the trace.
Reserve distinct proposal labels for auxiliary readers, probes and custody sessions.
Record positions are one-based, and a head of 0 denotes an empty log.
Payloads are arrays of unsigned bytes and absent optional values use `null`.
Use JSON integers with no rounding or string conversion, including for 128-bit identifiers.

## Logkeeper calls and replies

A call row records the invocation and a reply row records the result.
The call's `seq` serves as its unique ID.
All seven contract verbs use the same boundary.

```jsonl
{"kind":"call","seq":2,"stream":10,"session":{"proposal":1,"tenure":"writer","authorized":true},"request":null,"op":{"kind":"create","stream":10}}
{"kind":"reply","seq":3,"call":2,"result":{"kind":"stream","stream":10}}
```

When a call originates from an RTDB effect, `request` is `[source, index]`, the earlier RTDB row sequence and zero-based index of that effect in its `effects` array.
A standalone probe and a read used as supporting evidence can use `request:null`.
An effect that issues a call contributes one initiating invocation.
A proposal label identifies one handle for the duration of a seed and retains its tenure and authorization on a given stream.
The operation `create` carries the derived stream ID, which equals the row's stream ID.
A seal without a `guard` has no guard.
`head` mode is `linearizable` or `acknowledged`.
For `read`, supply `from` and `max`; the wait duration has no contract safety meaning.
The appended bytes and returned page bytes are the actual bytes at the adapter boundary.
Record every reply, including failures and failures injected after the keeper commit.
The contract entry for an operator-side Custody seal uses a separate `custody` session and an `unavailable` result to represent the absence of a returned Journal reply.

Contract replay uses invocation and reply order, so overlapping calls can linearize in any order allowed by the contract.
An `unavailable` append retains its full input, so the contract can replay a later adoption of any admissible prefix.
The actual return of `seal` is a position and the terminal flag comes from `head` or `read`.
A healthy simulation rejects `corrupted` even when the abstract contract permits an unavailable outcome there.

## RTDB transitions

An RTDB row has `kind`, `seq`, `node`, `database`, `event`, `effects`, and `cause`.
The `node` identifies the same application node across boots.
Use a `null` database for node-wide restart and crash events.
Other events name the database that owns the writer or replay state.
The replay resolves that database to its declared stream.
`cause` is an array of preceding Logkeeper reply sequences in the order specified by the event.
A keeper-backed observation, claim, read-back or cut carries the replies that supplied its inputs.
The replay checks those replies and their stream and session against the inputs the RTDB step uses.
A callback for an RTDB-issued request belongs to the node boot that emitted its source effect.
An RTDB row records actual inputs and effects at the simulation boundary and carries no expected pass verdict.

| `event.kind` | Other event fields | `cause` |
| --- | --- | --- |
| `restart`, `crash` | None | Empty |
| `claim` | `guard` as a tagged guard object and `expect` as a nullable position | Empty |
| `claimed` | None | Successful seal reply followed by the same handle's nonterminal linearizable head reply |
| `ledger_installed` | `epoch`, `expected_revision`, `revision` from the install CAS | Empty |
| `head` | None | Empty |
| `viewed` | None | Head reply from the earlier RTDB head request |
| `applied` | `through` | Read replies covering the new applied interval |
| `submit` | `basis`, `digest` as the 32-byte group digest, and `records` as actual record bytes | Empty |
| `append_reply` | None | Successful or unavailable append reply |
| `confirmed` | None | Linearizable head reply followed by matching read pages |

Effects are tagged JSON objects in actual emission order.

| `effect.kind` | Other effect fields | Initiating call if any |
| --- | --- | --- |
| `claim` | `epoch`, `guard` | Seal with the newly allocated proposal |
| `ledger_install` | `epoch` | |
| `read_through` | `through` | |
| `serve` | `cover` | |
| `head` | None | Head |
| `append`, `resend` | `epoch`, `at` | Append of the submitted group or its remaining suffix |
| `confirm` | `epoch` | Linearizable head |
| `ack` | `through` from the acknowledged group | |
| `stop` | None | |

The replay derives `claimed` and `viewed` inputs from checked replies.
The serving claim's head call follows the seal reply and confirms the same Writer epoch at or above the sealed cover.
It checks that a successful or unavailable append matches the in-flight group and that a confirmation uses the active writer's linearizable view.
For a confirmation it derives the matching prefix by comparing the returned record bytes to the submitted group at the same positions.
A `read_through` prepares later `applied` evidence.
The trace carries ledger revision and committed epoch as observed by the simulation's install callback.

## Seed driver

The crate test is `system_trace_seeded`.
It takes the positive decimal seed count from `RTDB_SYSTEM_TRACE_SEEDS` and the existing empty output directory from `RTDB_SYSTEM_TRACE_DIR`.
It runs seeds `0` through `RTDB_SYSTEM_TRACE_SEEDS - 1` inclusive and writes exactly one completed file per seed.
Each seed includes RTDB transitions and keeper calls on control and application streams in the same deployment.
The runner checks every emitted file and runs the same checker on a copy with one successful read reply's record bytes changed.
The changed reply keeps its original position and byte count.
That copy is rejected by the Logkeeper history replay, and the original file remains intact.
Run `run.py --seeds COUNT --trace-dir DIRECTORY --checker CHECKER` to verify prebuilt inputs without acquiring a build slot.
