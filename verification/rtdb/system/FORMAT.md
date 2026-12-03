# Composed-system trace format

The UL10 differential uses UTF-8 JSON Lines, one file per simulation seed, named `<seed>.jsonl` with the seed in decimal.
The original seeded test in `rtdb-journal-logkeeper` emitted the version 1 contract for the Lean checker described in the [compatibility record](../evidence/W0-W10-r8-compatibility-record.md).
Version 1 uses the pre-cutover Logkeeper operation and result encodings published at `4b689e21`.
Version 3 uses the scoped contract after the cutover.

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

The crate test was `system_trace_seeded`, deleted with the cutover to Logkeeper's r4 log; no current test emits this format.
It took the positive decimal seed count from `RTDB_SYSTEM_TRACE_SEEDS` and the existing empty output directory from `RTDB_SYSTEM_TRACE_DIR`.
It ran seeds `0` through `RTDB_SYSTEM_TRACE_SEEDS - 1` inclusive and wrote exactly one completed file per seed.
Each seed included RTDB transitions and keeper calls on control and application streams in the same deployment.
The runner checked every emitted file and ran the same checker on a copy with one successful read reply's record bytes changed.
The changed reply kept its original position and byte count.
That copy was rejected by the Logkeeper history replay, and the original file remained intact.
RTDB's log histories are now checked by Logkeeper's r4 checker, `conformance::log_history`: every adapter scenario in `rtdb-journal-logkeeper`, over `MemoryLog` and over the in-process keepers, and every `LogCell` cell test record through `RecordingLog`.
The adapter scenarios also write each history in the format Logkeeper's `contract/replay` reads, to `rtdb-log-history/<world>-<scenario>.jsonl` under the system temporary directory.
The compatibility record gives the replay command for archived inputs and the original checker.

## Version 2 whole-cell traces

Version 2 uses `{"kind":"start","version":2,"seed":0}` and the same sequence and finish framing.
It carries the version 1 contract and RTDB rows with the fields below.
All row references are sequence numbers in the same file.
A new observation row with a `cause` array lists the preceding rows that supplied its inputs or triggered the observation.
An empty array represents an observation initiated without a preceding row.
Producers record actual boundary inputs, outcomes, and scheduled choices for replay.

### Stream declarations and journal calls

Each `stream` row adds `n`, `segment`, `backend`, `authorization`, `writer`, and `reader`.
The genesis `n` supplies the member count for every version 2 role and equals the number of entries in `members`.
Each member retains its keeper and zone labels.
The keeper backend is `{"kind":"keepers"}`.
The object backend is `{"kind":"object","k":3,"w":2}`, with `k` write destinations and a commit quorum of `w`.

`segment` is `{"base":0,"prev":null}` for a first segment or a legacy stream.
A successor has `prev` with `stream`, `size`, `head`, and `epoch_floor`.
`size` is the predecessor's committed record count within that segment, and `head` is the 32-byte history root observed at its certified terminal cut.
The successor's `base` is the predecessor's base plus its `size`.
`epoch_floor` is the epoch of the certified `Extend` link.
The predecessor coordinates describe the terminal evidence used by the trace producer.
Contract calls and read pages carry the keeper's virtual positions, beginning at `base + 1`.

`authorization` is `principal` for J10, with one `writer` and one `reader` naming the actual holder principals in genesis.
For `legacy_identity`, both principal fields are `null` and the call records the identity and authorization outcome observed at the legacy boundary.
A call adds `identity` for the process identity and `principal` for the effective principal presented to the journal, with `null` when it runs under legacy identity authorization.
`session.proposal` continues to distinguish the call's proposer from other handles using the same identity or principal.
When a guarded seal returns `Active`, the reply's `result` is `{"kind":"active","quiet_ms":12000}` with the returned quiet period.
An authorization refusal uses `{"kind":"unauthorized"}` when no keeper of the round may have accepted, and `{"kind":"unavailable"}` otherwise.

```jsonl
{"kind":"stream","seq":1,"stream":10,"role":"application","database":7,"n":3,"limits":{"max_record":4096,"max_batch_bytes":65536,"quota":1048576},"segment":{"base":0,"prev":null},"backend":{"kind":"keepers"},"authorization":"legacy_identity","writer":null,"reader":null,"members":[{"keeper":0,"zone":"a"},{"keeper":1,"zone":"b"},{"keeper":2,"zone":"c"}]}
{"kind":"call","seq":2,"stream":10,"identity":"process-0","principal":null,"session":{"proposal":1,"tenure":"writer","authorized":true},"request":null,"op":{"kind":"create","stream":10}}
```

The Logkeeper adapter emits stream declarations and journal calls and replies.
For a successful keeper-backend `append` returning `position`, the scheduled fixture's media audit emits one `copies` row for that reply.
It snapshots durable storage at the reply boundary, before the next scheduled action can change the evidence.
`records` contains one entry for each acknowledged position from the call's `at` through the returned position, with the distinct keeper and zone pairs on whose synced media the record was found.
An empty `members` array records a position for which the audit found no durable copy.
For object-backend appends, the fixture records the conditional commit and its returned version in `object` rows.

```jsonl
{"kind":"copies","seq":13,"stream":10,"reply":12,"records":[{"position":1,"members":[{"keeper":0,"zone":"a"},{"keeper":1,"zone":"b"}]}]}
```

### Legacy scheduled keeper projection

`contract` identifies the observed journal interface on a declared stream.
It is `legacy` for the phase-1a legacy Journal and defaults to `next`.
The legacy projection takes `members` and `n` from the parsed genesis ensemble and obtains byte `limits` from the scheduled deployment.
Its declaration uses `authorization: legacy_identity` and a zero segment base.
Its call records the authenticated process identity, with `session.authorized: null` when the legacy interface supplies no separate authorization outcome.
`session.proposal` labels the individual handle, so calls through separate handles retain distinct labels even when they share an authenticated process identity.
Fencing results record the epoch supplied by the legacy interface.

Common operations retain their v1 tags, and legacy `delete` uses `{"kind":"delete"}` with a `unit` result on success.
Legacy `head` is linearizable and returns `position` with `lsn`.
Legacy `seal` supplies an epoch with no guard, and its success is also `position`.
A legacy `page` carries `head`, `floor`, and `records`.
The legacy `fenced` result carries `current`, `full` carries `floor`, and `deleted` records the permanent deletion result.

```jsonl
{"kind":"call","seq":17,"stream":11,"identity":"process-0","principal":null,"session":{"proposal":8,"tenure":"writer","authorized":null},"request":null,"op":{"kind":"head","mode":"linearizable"}}
{"kind":"reply","seq":18,"call":17,"result":{"kind":"position","lsn":2}}
```

A legacy `claimed` records the successful seal reply from the same claim handle, which establishes the epoch and exact cover at the seal.
A legacy `viewed` records the returned head position as a cut observation.
A legacy `confirmed` carries the linearizable head position followed by the successful read pages used to confirm the submitted bytes.
The head must cover the group's last position and the pages must match every submitted record to establish full commitment, including when an observer supplies the head after a writer takeover.
A matching prefix ending at the observed head can inform a resend of the remaining suffix.
A resend under the legacy contract is an append attempt using the epoch and handle of the original claim.
Replay checks its outcome against the journal fence, including a refusal after takeover.

### Outstanding calls in version 2

If the scheduler observes the caller cancelling or losing an outstanding operation, its reply row carries `{"kind":"no_reply","reason":"cancelled"}` or `{"kind":"no_reply","reason":"process_lost"}`.
For `finish` every version 2 call has a returned result or a recorded scheduler resolution.
The history checker treats a `no_reply` marker as a pending journal outcome and keeps the caller's resolution time as a separate observation.
RTDB callbacks use returned results that carry the inputs to the callback.
A returned `Unavailable` retains its ordinary reply encoding.

### Scheduled phases and faults

A `phase` row marks entry into a named workload phase.
The scheduler supplies `phase` from the fault registry's workload phases, such as `steady`, `takeover`, or `lossWindow`.
A `fault` row records the unique injected instance as `fault`, the registry `class`, current `phase`, affected `target`, and `state` of `armed`, `fired`, or `healed`.
The target contains its `kind` and a stable fixture-local `id`.
Every row for an instance identifies the same class and target, and a fault can heal in a later phase.
A `fired` row records an effect that reached the target, with `cause` identifying the observed completion or resolution, including a failure, a dropped delivery, or process loss.
An armed plan can remain unexercised.
Coverage uses fired faults and their recorded phases.

```jsonl
{"kind":"phase","seq":20,"phase":"takeover"}
{"kind":"fault","seq":21,"fault":4,"class":"FC-NET","phase":"takeover","target":{"kind":"link","id":"node-0/keeper-1"},"state":"armed","cause":[]}
{"kind":"fault","seq":23,"fault":4,"class":"FC-NET","phase":"takeover","target":{"kind":"link","id":"node-0/keeper-1"},"state":"fired","cause":[22]}
```

### Effect and client observations

The simulation driver emits these rows at the named port boundaries.
`identity` identifies the process at that boundary, and `database` is the stable database label or `null` for a deployment-wide effect.
An `op` or `result` object has a `kind` and the remaining inputs or result fields from the traced port, including typed refusals.

| Kind | Fields in addition to `kind`, `seq`, and `cause` |
| --- | --- |
| `object` | `identity`, `database`, `class` (`root`, `catalog`, `data`, `tail`, or `archive`), object `key`, `op`, and `result`, including the conditional and returned versions when supplied by the port. |
| `route` | `identity`, `database`, `op`, and `result` from the route hint access. |
| `key` | `identity`, `database`, key generation label `key`, `op`, and `result`, with generations identified by label. |
| `clock` | `identity`, `clock` (`wall` or `monotonic`), scheduler `virtual_micros`, and sampled `value_micros`, which can be negative for a wall clock. |
| `request` | `identity`, `database`, `protocol` (`pgwire`, `flight`, or `adapter.v1`), `op`, and the `token` received at the boundary as null or a byte array. |
| `answer` | `request` referencing a preceding client request, `cut` as `null` or `{incarnation,position}`, and `result`. |
| `resource` | `identity`, `database`, `at` (`flush` or `admission`), resource `dimension`, and unsigned `configured_bytes` and `accounted_bytes`, one row per configured byte budget at that boundary. |
| `canary` | `medium`, `canary` as the fixture canary label, and `result` of the scan. |
| `preamble` | Request `identity`, `target` process, `database`, `mode` (`read` or `write`), `operation` (`connect` or `activate`), and the observed `result`. |

A client request records any supplied fixture authorization identifiers in `op`.
An answer's `cut` uses the 32-byte `incarnation` and virtual position actually used.
A returned row set uses `{"kind":"rows","rows":[...]}` with the ordered decoded result values.
A refusal uses the actual refusal class, for example `{"kind":"refused","class":"rtdb/journal-regressed"}`.
An unresolved outcome uses `{"kind":"unknown"}`.
A successful canary scan records `plaintext` and a nullable `decrypting_key` that identifies a live generation that decrypts matching material.
A failed canary scan records its refusal.
The preamble verdict kinds are `accept`, `not_holder`, `holder_active`, `overloaded`, and `not_serving`, with `successor`, `dimension`, or `stalled` where supplied.

Route and preamble rows record hints used by the simulator.
The binding and serving authority come from the applicable journal, RTDB, and client evidence.
An RTDB `stop` or `release` effect carries `cause` with `kind` and `seq`.
The kind is `fenced` for a fenced reply, `release` for an observed Release by this writer, `end` for a terminal reply or view, or `control` for the control-plane observation that triggered the effect.
The last form lets a failing run report its actual trigger for the serving oracle to reject.

```jsonl
{"kind":"object","seq":31,"identity":"process-0","database":7,"class":"catalog","key":"db-7/root","op":{"kind":"put","expected_version":"4"},"result":{"kind":"ok","version":"5"},"cause":[30]}
{"kind":"preamble","seq":32,"identity":"router-0","target":"process-0","database":7,"mode":"read","operation":"connect","result":{"kind":"accept"},"cause":[]}
{"kind":"route","seq":33,"identity":"router-0","database":7,"op":{"kind":"get"},"result":{"kind":"ok","preferred":"process-0"},"cause":[]}
{"kind":"clock","seq":34,"identity":"process-0","clock":"monotonic","virtual_micros":4000,"value_micros":3998,"cause":[]}
{"kind":"request","seq":35,"identity":"client-0","database":7,"protocol":"flight","op":{"kind":"point","key":[17]},"token":null,"cause":[32]}
{"kind":"answer","seq":36,"request":35,"cut":null,"result":{"kind":"refused","class":"rtdb/journal-regressed"},"cause":[30]}
{"kind":"resource","seq":37,"identity":"process-0","database":7,"at":"admission","dimension":"resident","configured_bytes":4096,"accounted_bytes":512,"cause":[35]}
{"kind":"key","seq":38,"identity":"process-0","database":7,"key":"generation-3","op":{"kind":"destroy"},"result":{"kind":"ok"},"cause":[]}
{"kind":"canary","seq":39,"medium":"keeper-1/wal","canary":"row-17","result":{"kind":"scanned","plaintext":false,"decrypting_key":null},"cause":[38]}
```

A stop after observing a fenced reply uses `{"kind":"stop","cause":{"kind":"fenced","seq":42}}` in the RTDB row's `effects` array.

### Whole-cell driver

The version 2 whole-cell driver belongs to `rtdb-simulation` under OD-RS1 and uses Logkeeper's feature-gated emitter.
The driver accepts an existing empty output directory, `--first-seed` (default 0), and `--seeds COUNT`.
It writes one completed `<seed>.jsonl` per seed in the requested interval.
The replay runner can check completed files with a prebuilt checker while the calling gate holds the build slot.

## Version 3 scoped journal traces

Version 3 uses `{"kind":"start","version":3,"seed":0}` and the same sequence and finish framing.
It uses Logkeeper's revision 3 operation and result encodings from `contract/src/conformance/next/wire.rs` at `24f5d32d`.
The seeded form uses the stream declaration fields from version 1 and records the keeper membership observed for each stream.
The whole-cell form keeps the version 2 observation rows and adds the genesis fields to each scoped stream declaration.
The whole-cell declaration uses `contract:"next"`, `authorization:"scope"`, and `writer` and `reader` scope objects with string `cell` and `pool` fields.
The recorder emits version 2 for a legacy-only whole-cell seed.
In a mixed whole-cell seed, legacy streams retain the version 2 legacy projection for declarations, calls, replies, and RTDB events attributed to those streams.

### Scoped calls and views

A scoped call session carries `proposal`, `tenure`, `key`, `node`, `scope`, and `steward`.
Its `scope.cell` and `scope.pool` are UTF-8 byte arrays, `key` is the 32-byte key digest, and `node` is the node ID from the caller certificate.
The proposal still identifies the handle within the seed.
Replay derives authority from the canonical `create.genesis` bytes, authenticated caller fields, and the journal's tenure history.
The declared byte limits and any initial scopes must agree with the canonical genesis.
A checked `extend` supplies the writer and reader scopes of its successor segment.
For whole-cell observations, `identity` remains the process label and `principal` is `null` on a scoped call.

| Operation | Scoped contract fields and successful result |
| --- | --- |
| `create` | `stream` and canonical `genesis` bytes, returning `stream`. |
| `claim` | `epoch` and `tenure`, returning the adopted head as `position`. |
| `release` | `epoch` and nullable node ID `to`, returning `unit`. |
| `extend` | `epoch`, destination `journal`, `writer_scope`, and `reader_scope`, returning `position`. |
| `end` | `epoch`, exact terminal `size`, and `dispose`, returning `unit`. |

A `view` adds `archived`, `holder_node`, `released`, `released_to`, `writer_scope`, and `writer` to the version 1 fields.
The `writer` carries a nullable key digest and `writer_scope` uses the scoped call encoding.
The exporter at `978bc8c8` also records a nullable `fork` containing the parent virtual stream `parent`, the parent cut `at`, and the 32-byte image digest `image` when present.
The keeper derives the quiet interval from genesis and returns a definite `active` result with `quiet_ms` when replacement is still blocked by activity.
A whole-cell `no_reply` row retains the version 2 scheduler meaning.

### Masking records and capped forks

RTDB keeps version 3 framing when it nests the scoped exporters at `978bc8c8`, `beebf19a`, and `e685143a`.
The producer pin recorded in the gate receipt selects the field obligations for semantic replay.
Starting at `beebf19a`, an append item is a byte array for a plain record or `{"bytes":[17,18],"masking":true}` for a masking record.
The masking bit is part of the observed append input.
Read pages continue to carry pairs of virtual position and returned bytes.
A view from `beebf19a` includes `last_masking`, the observed watermark bounded by `head`.
The exporter at `e685143a` adds `cap` to the fork object as a nullable signed integer in microseconds.
It carries the cap in the log’s authenticated fork basis for RTDB snapshot visibility.

### Scoped RTDB claim and release

The scoped RTDB `claim` event is `{"kind":"claim"}`.
Its `claim` effect carries the allocated `epoch` and the resulting keeper call names the requested tenure.
The `claimed` event cites the successful `claim` reply followed by the same handle's linearizable `head` reply.
The view must identify the caller as the current Writer at that epoch and report a live, unreleased tenure with a head at or above the adopted cover.
A scoped RTDB `release` plan carries nullable `to` and boolean `retire`.
Once the session can release, it emits `demote` before the initiating `release` effect.
That effect carries `epoch` and `to`.
The keeper call references the initiating effect, and its reply follows the call.
A stop triggered by a later observation carries the preceding cause as in version 2.
The application remains withdrawn when Release returns an ambiguous result.
For a retirement plan, the session emits `demote` before an `end` effect carrying `epoch` and `at`.
The keeper `end` call references that effect, uses `at` as its `size`, and carries the observed `dispose` flag.
The seeded producer samples a linearizable head after the successful End reply and before recording `ended`.
The `ended` event cites both replies in that order, with the same handle observing a terminal head at the requested size.

```jsonl
{"kind":"rtdb","seq":6,"node":0,"database":7,"event":{"kind":"claim"},"effects":[{"kind":"claim","epoch":1}],"cause":[]}
{"kind":"call","seq":7,"stream":10,"session":{"proposal":102,"tenure":"writer","key":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1],"node":102,"scope":{"cell":[99,101,108,108],"pool":[119,114,105,116,101,114,115]},"steward":false},"request":[6,0],"op":{"kind":"claim","epoch":1,"tenure":"writer"}}
{"kind":"reply","seq":8,"call":7,"result":{"kind":"position","lsn":0}}
```
