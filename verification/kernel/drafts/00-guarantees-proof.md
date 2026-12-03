# Step 0: RTDB guarantee list (proof-first draft)

> **Historical names.** This document predates the EG-W3 cutover.
> `format/src/certified_checkpoint.rs`, `replay_order::admits_checkpoint` and `collect_recovery_file` no longer exist: the block catalog and its checkpoints went in d90bf7cfbc and 8075cc1083, and storage collection is now reachability through `DomainStorage::collect`.
> Passages that name them describe the design as it was planned, not current code; the Verus area `certified_checkpoint` survives over `replication/src/catalog_cut.rs`.

2026-12-02. Lens: **proof-first**. Snapshot: RTDB `origin/main` `79843c049f`, read only through
`git show` / `git ls-tree` / `git grep`. Nothing was built or run.

Citation keys:

| Key | Source |
| --- | --- |
| **SR** | `dev/doc/structural-redesign.adoc` (owner decisions, GC-1, GC-2, DUR-2, LIVE-2, mechanism table, increments 1–9) |
| **FV** | `dev/doc/rtdb-formal-verification-design.adoc` (TX-1/2, SNAP-1, TIME-1/2, DUR-1/2, COMPACT-1, GC-1/2, FTS-1/2, LIVE-1/2, OPT-1–3, shared law signatures) |
| **CAT** | `dev/doc/rtdb-engine-proof-properties.md` (TIME01–12, VAL, QRY, SCAN, SESS, TX, LOG, IDX, FMT, COMP, GC, CELL, STORE, CDC, API, RES, FTS, COMPAT) |
| **REC** | `dev/doc/rtdb-recovery-properties.md` (S1–S7, the progress property) |
| **MW** | `dev/doc/rtdb-multi-writer-driven.md` (§0 decisions, §4 features, §5 guarantee matrix G1–G7, here written **MW-G1…G7**) |
| **TOUR** | `dev/doc/high-level-tour.adoc` (default Kafka/XTDB-style lifecycle, leader election by term claims in the replica log) |
| **PRG** | `verification/PROGRAMME.md` (owner decisions table, W1–W9) |
| **VR** | `verification/README.adoc` |
| **R4–R9** | `verification/redesign/*.md` |
| **AB** | `verification/redesign/authority-boundaries.md` |
| **LK** | `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/00-guarantees.md` (Logkeeper converged step 0, guarantees written **LK-G1…G14**) |
| **BIJ** | `dev/doc/rtdb-multi-bijection.md`, `dev/doc/rtdb-managed-funded-appointment.md` |

---

## 0. Method and the one reference object

Every guarantee below is stated against **one abstract object**, so that each is a theorem
about the same Lean definitions rather than a separate model:

- A database **incarnation** `d` has one committed history `H_d = b_1 … b_n`. A batch
  `b_i` carries its ordered operations, its outcome (effect or refusal), its system time
  `t_i`, and its request identity (if any).
- A **cut** is a prefix length `c`; `H_d[..c]` is the prefix.
- `Fold : History → State` is a pure left fold of `Apply : State → Batch → State`.
- `RefEval : Query → State → Answer` is the bitemporal reference evaluator. FV
  "Point and range answers" already fixes its interface (`Admit`, `ResolvePoint`,
  `ResolveRange`, `Observe`), and VR "Independent derivations" shows three independent
  designers converged on it.
- `Resolve : State → Request → Batch` is the pure decision function (FV
  `EligibleResolution`).

FV already says this in prose ("RTDB's Rust-native engine should refine a reference
database defined by an ordered history of atomic transaction batches", FV "Decision and
scope"). The rest of the repository does not use it as the single reference. SR
states most guarantees as mechanisms ("the receiver binds…", "the broker grants…"),
and MW-G1…G7 are a per-feature mapping, not a set of observations. This draft restates
everything as an observation about `H`, `Fold`, `RefEval` and `Resolve`, or as an
observation about storage and keys that refers to them.

**Proof-first rule.** A guarantee is admitted only if it can be written as a Lean
proposition over the reference object (safety) or as a temporal property with named
fairness premises (liveness). If a requirement cannot be written that way, it is not a
guarantee: it is a mechanism, and it must be justified by a guarantee it serves.

---

## 1. Assumptions (one fault and trust model)

Each guarantee names the assumptions it uses. Safety never uses timing, except where a
guarantee is *about* time (E1.4, E9.2, E11).

| ID | Assumption | Source |
| --- | --- | --- |
| **A-crash** | Processes crash, restart, pause and run stale. Messages may be lost, duplicated, reordered or delivered late. The whole compute fleet may vanish together. Replacements start with empty caches. | REC "Failure model" |
| **A-order(mode)** | The ordering substrate meets its contract. **Multi:** Logkeeper LK-G1–G6 (one history, exclusive epochs, exact append outcome, durability across one failure domain, observation, retention) and LK-G10/G11 for signed history and salvage. **Default:** the replica log is a durable single-partition total order with the configured Kafka replication and retention (CAT LOG01, LOG03), and term claims in that log elect the leader (TOUR "Leader election and handover"). | LK §2; TOUR; CAT LOG03 |
| **A-store** | Object storage: a completed create-once upload is readable in full and is immutable; an object disappears only by an explicit delete of its exact identity. Listing may be incomplete. | CAT STORE04, STORE05; FV `ProtectedObject` |
| **A-keys** | Keys exist and are released only to authorized holders until destroyed; destruction is effective at its provider (KMS, FileKms, vault). | SR increments 6–7; R7 |
| **A-det** | `Resolve`, `Apply` and codecs are deterministic for a given codec version. | TOUR (compactors "produce byte-identical files"); CAT COMP06 |
| **A-auth** | The transport authenticates principals (mTLS / OIDC). | CAT API01; LK-G9 |
| **A-clock(ε)** | Used only by E1.4 (system time accuracy), E9.2 (erasure deadline) and E11 (lease takeover). Writers' clocks are within ε of true time, checked against keeper quorum time in Multi (LK-G12). | MW §4.2 "Clock agreement" |
| **A-sync** | Liveness only: eventually, delays are bounded and enabled work is scheduled fairly. | REC "Progress and recovery time"; FV LIVE-1/2 premises |

The **supported fault model** `F(mode)` is A-crash plus the substrate's loss bound: for
Multi, the loss of any one failure domain or any `f` keepers of an ensemble (LK-G4); for
default mode, the configured Kafka replication bound plus A-store. A loss outside
`F(mode)` is a **declared-loss** event (E6.3, M2.4), never silent.

---

## 2. The guarantee list

Layers (owning layer of each guarantee):

- **Engine kernel (E):** the shared core used by both the default Kafka/XTDB-style mode
  and Multi (`tx`, `db`, `replication`, `storage`, `trie`, `index`, `maintenance`,
  `query`, `expr`, `sql`, `columnar`, `format`, `crypt`).
- **Multi (M):** many databases per process, one fenced Logkeeper stream per incarnation
  (`multi`, `db/src/multi`, `server/src/multi`, `journal-logkeeper`, `lineage`).
- **Hosted platform (H):** gateway, directory, tenancy, budgets, placement (`server`,
  `directory`, `node` hosted paths, `auth`).
- **Bijection (B):** funding, settlement, legal holds, custody policy, FileKms (Bijection
  repository, plus an RTDB-side adapter only where named).

Notation: `ack(p, o)` is a successful synchronous commit reply naming position `p` and
outcome `o`. `F` is the supported fault model of §1.

### Engine kernel

**E1. One history.** *(safety)*

For each incarnation `d`:
1. There is one committed sequence `H_d`. Every node serving `d` (leader, follower,
   recovered replica, cold reader) only ever applies a prefix of `H_d`.
2. A batch enters `H_d` whole, at one position, or not at all. A refused, aborted,
   still-private, displaced-term or duplicate record never changes any served prefix.
3. A committed position is never rewritten, rewound or reused. A node that observes a
   regression stops serving that incarnation (fails closed).
4. System time: `t_i < t_{i+1}` (see OD-3). Automatic `t_i = max(now, t_{i-1}+1µs)`. An
   explicit client time is admitted only if it is `> t_{i-1}`, otherwise the batch aborts.
   Under A-clock(ε) and no explicit override, `|t_i − true time at commit| ≤ ε`.

Assumptions: A-crash, A-order. Part 4 accuracy also uses A-clock(ε).
Observers and needs:
- Clients: "XTDB is strictly serializable … updates to entities appear to have a total
  ordering" (TOUR, opening notes).
- Recovery and auditing compare against "a history of committed resolved records as a
  reference" (REC "Safety properties", after S7).
- MW "Detection": `rtdb/journal-regressed`.
- System time rules: SR "Owner decisions" bullets 1–2 and "Coordinates"; Verus area
  `system_time`.

Replaces: TX-1 (FV), CAT TX01, LOG01, LOG05 (consumer half), LOG07, LOG09 (agreement
half), TX09, REC S1, MW W2, MW-G3 ("one record per position"), SR "Coordinates"
(ordering half), and the TLA modules `Kernel.tla` and `ShardedOrder.tla` (as
properties to restate).

**E2. Serializable decisions.** *(safety)*

1. Every committed batch equals `Resolve(Fold(H_d[..p−1]), request)`, evaluated with the
   batch's own earlier operations in their original order. Its predicate reads see exactly
   the committed predecessor state.
2. Strengthening (see OD-1): synchronous commits and fresh reads (E5.2) are **strictly
   serializable**. If operation A completes before operation B is invoked, then B's
   position or cut is after A's.

Assumptions: A-crash, A-order, A-det.
Observers and needs:
- Clients: "two conditional increments produce the outcome of two serialized increments"
  (FV TX-2 acceptance).
- VR design A: "Without either rule, two conditional withdrawals can both read the same
  balance and commit incompatible decisions."
- Bijection relies on guarded commits for funded calls (B1).

Replaces: TX-2, CAT TX02, TX03, TX04, TX10, TX12 (Candidate, adopted by OD-1), SESS07, and
FV `EligibleResolution`. Also replaces the Maude model `maude/Resolution.maude`.

**E3. Answers are reference answers.** *(safety; bitemporal semantics and representation
independence)*

A successful answer to query `q` admitted at cut `c` equals
`RefEval(q, Fold(H_d[..c]) ⊖ E)`. Here `⊖ E` removes the content of erasures that are
visible under E9.1. This holds for every representation that serves it:
- the live index, L0, compacted tries, caches, followers and recovered nodes;
- delegated or partitioned scans;
- accelerated or ranked search and other derived indexes;
- any frontend (pgwire, Flight SQL, ADBC).

Cancellation and resource refusal are separate, documented outcomes, never wrong rows.

`RefEval` fixes the bitemporal semantics:
- two independent axes;
- half-open valid intervals and the endpoint conventions;
- PUT, DELETE and ERASE precedence by `(position, operation ordinal)`;
- correction scope;
- per-entity isolation;
- ERASE suppressing earlier versions in every fresh admission that includes it;
- no resurrection after reinsertion.

It also fixes value and type semantics (equality, ordering, type join and casts) and SQL
semantics.

Corollaries, which are therefore not separate guarantees:
- **Deterministic indexing.** Two nodes at the same cut give the same answers.
- **Compaction correctness.** A maintenance step is an `α`-preserving rewrite of the
  physical representation.
- **FTS completeness.** Pruning and ranking keep every row that `RefEval` ranks in.

Assumptions: A-det, A-store (for the bytes that are read).
Observers and needs:
- Clients: every query.
- Operators: "compaction … is an optional process — queries will return correct results
  without it" (TOUR, lifecycle step 3).
- FV `StableObservation`, `TemporalPointRefinement`, `DerivedQueryRefinement`.

Replaces:
- TIME-1, TIME-2 (query half), COMPACT-1, FTS-1, FTS-2;
- CAT TIME01–12, VAL01–10, QRY01–13 (QRY14 stays a candidate), SCAN01–09, IDX01–09,
  COMP02–05, COMP07, COMP09–10, FMT01–09 (as codec round-trip lemmas), FTS01–09;
- CAT COMPAT01 (dropped as a guarantee; see §4).

**E4. Acknowledged means durable.** *(safety)*

1. If `ack(p, o)` was sent, then every history any node serves or recovers afterwards,
   under faults within `F`, contains at `p` the batch with outcome `o`.
2. An asynchronous receipt (`COMMIT ASYNC`, provisional intake) promises only that the
   request was taken in. It may be lost with its holder and then yields no causal bound.
3. A request whose reply was lost has an outcome that is either in `H_d` or absent. It is
   never half-applied. A status lookup returns the recorded outcome or `unknown`. It
   returns `unknown` only after a declared loss (E6.3) or outside the retry window (E10).

Assumptions: A-crash, A-order (Multi: LK-G3, LK-G4; default: Kafka replication), A-store
for checkpointed prefixes.
Observers and needs:
- Clients: "whether any allowed loss of compute can make a synchronous commit
  unrecoverable" is REC's first question.
- MW-G1, "acknowledged writes survive".
- FV `RecoverableAcknowledgement`.
- CAT CDC04: an upstream source position is confirmed only after its effects are durable.

Replaces: DUR-1 (FV and SR), CAT SESS10, TX06, TX08, TX11, LOG03, CDC04 (as a corollary
for the ingest adapter), REC S2, MW-G1, MW-G7 (the "nothing is acknowledged without the
journal's acknowledgement" half), and the Lean model `multi/compose/NativeAcknowledgement`.

**E5. Read bases.** *(safety)*

A read is admitted at a cut. Four observable rules govern that cut:
1. **Causal.** A sync commit returns a token `τ = (d, p)`. A read carrying `τ` is admitted
   only at a cut `c ≥ p`, or waits, or refuses with the documented timeout. This gives
   read-your-writes.
2. **Fresh.** A read in fresh mode is admitted at a cut that covers every `ack` completed
   before it was invoked, and every earlier completed fresh read of `d`. (This is the
   linearizable read half of E2.2.)
3. **Stable.** Every statement of a reading transaction, every page of a cursor and every
   fragment of a delegated scan answers at the one cut captured at admission. This holds
   until release, subject only to E9.2.
4. **Exact re-admission.** An exact snapshot token for cut `c` is re-admitted at exactly
   `c` (the same original winners, ordinals and recorded clock), or it is refused. It is
   never admitted at a different cut with the same timestamp. A time cap filters within the
   chosen cut, and a fresh admission may include later corrections below the cap.

Assumptions: A-crash, A-order (LK-G5 for fresh reads in Multi), E7 for the bytes.
Observers and needs:
- Clients and the Bijection kernel: SR owner decision 3 ("An await token establishes a
  causal lower bound … An advanced head with the same historical timestamp never
  substitutes for the captured position").
- PRG owner decision "Read basis and resumption".
- MW §4.5 (a linearizable read confirms the sealed epoch on a fresh quorum).
- FV SNAP-1 acceptance ("a cursor opened before another commit continues to observe its
  original view").

Replaces: SNAP-1, CAT SESS03, SESS04, SESS05, SESS09, SCAN10, SCAN11, TX07, IDX08, REC S5
(second and third sentences), MW-G3 (the reads column), the SR mechanism rows
"Historical read re-admission" and "Directory leases, idle cost and fresh reads", and the
"Certified decisions and fresh reads" section. Lean: `BasisTokens`, `ExactTemporalCut`,
`ReadIndexFrontiers`, `SnapshotOwnership`, `StagedPrefix`.

**E6. Exact recovery and honest readiness.** *(safety)*

1. **Exactness.** A node that reports a database ready at cut `c` serves exactly
   `Fold(H_d[..c])`. In particular, restoring from a checkpoint satisfies
   `Apply*(Restore(Checkpoint(c₀)), H_d[c₀+1..c]) = Fold(H_d[..c])`. This is REC's
   recovery law, verbatim. It holds across supported codec versions.
2. **Coverage.** When a writer becomes ready, its cut covers every `ack` (E4) and every cut
   ever served to a fresh read (E5.2).
3. **Declared loss.** If faults exceed `F`, there are two outcomes:
   - the incarnation stops (fails closed); or
   - an operator-authorized recovery produces a new incarnation (M2) from a cut `S`.
   `S` is certified to be a prefix of `H_d`. The successor publishes `S`, so the lost
   suffix is exactly `H_d[S+1..]`, and no position at or below `S` differs from the
   original. Recovery is never from an uncertified minority.

Assumptions: A-crash, A-order, A-store, A-keys, A-det; part 3 also uses LK-G10, LK-G11.
Observers and needs:
- Operators: "when replacement compute can begin serving the correct state" is REC's
  second question.
- MW-G6, "exact recovery".
- MW §4.8, "The loss is always declared".
- FV DUR-2 acceptance ("A pending copy cannot count as a complete dependency").

Replaces: DUR-2 (statement), REC S2 (recovery half), S3 (as a corollary with E7), S4, S5
(first sentence), CAT LOG08, STORE09, STORE10, GC08, COMPAT02 (folded into "supported
codec versions"), MW-G6, MW §4.8 R1–R5 (now proof obligations of 3), and MW W5. Lean:
`ReplicaPrefix`, `CheckpointReplay`, `RecoveryWinner`, `RepairPrefix`, `PrivateReplay`,
`CatalogRecovery`, `PublishedCheckpoint`. Also retires HyperLTL `CheckpointRecovery`
(determinism is a function equality in Lean).

**E7. Nothing needed is ever deleted.** *(safety: retention and reclamation safety)*

1. **Physical.** No log record, object or key that is reachable from a live obligation is
   deleted or destroyed. A live obligation is one of:
   - an admitted read (E5.3, E5.4) through its release;
   - an in-flight operation through its provider drain;
   - a recovery path required by E6 (a checkpoint closure and its replay suffix);
   - a fork or successor that shares the bytes.
   A deletion affects exactly the identity it names. An identity, once deleted, is never
   recreated with different content.
2. **Logical.** Committed history is removed only by an authorized history operation that
   is itself in `H_d`. The two such operations are an erase (E9) and a horizon collection
   that names its horizon. The engine never drops logical history on a timer or as a side
   effect of maintenance.

Assumptions: A-store, A-crash, A-order (for the ledger's linearization).
Observers and needs:
- Clients: "a cursor opened before another commit continues to observe its original view"
  (FV SNAP-1). VR "Mechanisms under comparison", "Retire one member of a shared file and
  delete the object while a sibling or reader still holds it".
- Operators: recovery must find a usable root (FV DUR-2 acceptance).
- Bijection: legal holds rely on the engine never deleting on its own (B2).

Replaces:
- GC-1, GC-2 (statements), FV `ProtectedObject`, `SafeReclaim`;
- CAT GC01–GC07, STORE03, STORE04, CELL13;
- REC S3 (trim only behind a covering checkpoint);
- MW §4.4 T1–T3, MW-G1 "held never trimmed";
- SR "History retention" (first sentence);
- R4, R5 as statements. Their mechanisms are judged in §4.

The Alloy model `alloy/Reclamation.als` and most of the reclamation TLA modules check
instances of this one law (§5).

**E8. Unneeded storage is eventually reclaimed.** *(liveness)*

Under A-sync, assume:
- every obligation of E7.1 ends, by release, expiry or drain of a crashed holder;
- provider calls eventually succeed or report conclusive absence.

Then every log record, object and key slot that is unreachable from all live obligations
is eventually deleted. A stuck obligation holds only what it reaches, never unrelated
bytes.

Observers and needs:
- Operators and finance: bounded footprint and cost. SR LIVE-2 ("a publication awaiting
  exact replacement or exclusion evidence stays in custody" names the failure mode to
  bound).
- Erasure completion (E9.2) depends on it.

Replaces: LIVE-2, CAT GC04, COMP11, RES11, and the progress half of MW §4.4 ("Lost
exporter: its hold expires").

**E9. Erasure.** *(safety and bounded-time)*

An authorized ERASE is a batch at position `e` with a scope (entities, or a whole unit).
1. **Logical** (engine kernel). Every read admitted at a cut `≥ e` behaves as if the
   erased content never existed, at every requested system time (TIME-2). Same-identity
   writes after `e` follow the normal rules and never resurrect pre-erase versions.
2. **Physical** (custody layer: engine `crypt` and key vault, keys supplied by Bijection
   FileKms). By the erasure deadline `e + Δ` (the operational target is 120 s, SR owner
   decision 4, PRG):
   - no copy in the custody domain, including dependent forks, logs, checkpoints, caches
     and replicas, remains decryptable;
   - a read admitted before `e` that needs destroyed material fails with
     `rtdb/erased-under-view`, and before the deadline it keeps its answers;
   - an independently keyed export is outside the domain and is governed by its own
     authority.
3. **Evidence.** The erasure produces a receipt that names its domain and inventory. An
   auditor can check the receipt against `H_d` (via M3).

Assumptions: part 1 uses A-det only. Part 2 uses A-keys, A-clock(ε) and E8. Part 3 uses
LK-G10 in Multi.
Observers and needs:
- Data subjects, Bijection and auditors: SR owner decisions 4–5, R7 "Two operations".
- Clients: TIME07, TIME08.

Replaces: TIME-2 (erase half), OPT-2, OPT-3 (the declared projection), CAT TIME07, TIME08,
GC09, GC10, STORE12, and the SR mechanism rows "History retention and privacy erasure"
and "Shared bytes and independently erasable custody" (as statements). Also replaces R7
and the TLA modules `ErasureCustody`, `CaptureKeyRevocation`, `CaptureScheduledExpiry`,
`ordered-index/Erasure*` (as properties).

**E10. A keyed retry has one effect.** *(safety)*

A request may carry a retry key, scoped to `(database, authenticated principal, key)` and
bound to a body digest. Within the retry window `W`, every retry of that key:
- returns the original recorded outcome and position;
- adds no new effect;
- returns `rtdb/idempotency-conflict` if the body differs.

Outside `W`, or after a declared loss that removed the original, the answer is `unknown`,
never a second effect. The receipts are records of `H_d`, so they survive E6 and are
erasable with their unit (SR owner decision on transaction metadata).

Assumptions: as E1, plus A-auth.
Observers and needs:
- Clients after an ambiguous reply: REC S7.
- MW-G4.
- PRG owner decision "Retry identities".
- Bijection's funded calls (B1).

Replaces: OPT-1, REC S7, CAT CELL08 (retry half), API14 (bounded gateway replay as a
corollary), MW-G4, the SR row "System state in user tables", and R8. Lean:
`IdempotencyWindow`, `ObservedClockAndRetry`. TLA: `RTDBGatewayReplay`.

**E11. Progress, or a precise refusal.** *(liveness; safety part 3)*

Under A-sync and A-clock(ε), assume:
- a responsive substrate (a majority of the ensemble in Multi; the Kafka brokers in
  default mode);
- readable storage and keys;
- at least one eligible live node.

Then:
1. Within the lease bound plus catch-up time, some node becomes the writer of `d`. Each
   admitted request then reaches its documented outcome.
2. A follower or cold reader can keep serving reads at a held certified cut without the
   writer (MW §4.8 ladder; SR "With a stable active quorum … a reader can serve without
   the writer").
3. Without those premises the system refuses with a typed error, such as `Unavailable`,
   a timeout, or `rtdb/writer-clock-unconfirmed`. It never acknowledges early, never serves
   a cut it cannot justify, and never splits the history.

Observers and needs:
- Operators: REC "Progress and recovery time".
- Clients: CAT RES06, RES10.

Replaces: LIVE-1, REC progress property, CAT LOG02, LOG06, LOG10, CELL06, CELL09, RES03–06,
RES10, MW-G7 (the "fail closed" column), and TLA `RTDBServingFailure`,
`RTDBRecovery` (as fairness checks).

### Multi

**M1. Databases in one process do not interfere.** *(safety: noninterference; plus
liveness isolation)*

Fix the identities, grants, bases and statement context of database `d`. Then:
- `d`'s answers, histories and recovery are invariant under any work, failure, recovery or
  deletion of any other database `d'` hosted in the same process;
- a fault in `d'` (corruption, quorum loss, a stuck obligation) cannot make `d` refuse,
  except through the shared resource budgets that H1 declares.

Observers and needs:
- Tenants and Bijection: one process serves many deployments (BIJ "In one sentence").
- CAT API13 (Candidate, adopted here) and CELL07.

Replaces: CAT API13, CELL07, CELL12 (with M2), CELL15, and the "one journal, one engine"
paragraph of MW §1 (as a property).

**M2. One active incarnation per database name; lineage is exact.** *(safety)*

1. At any activation-control position, each database name maps to at most one active
   incarnation. A change is a single control-stream record. Two activations cannot both
   succeed from the same head (MW §4.6).
2. Only the active incarnation's writer can commit. A retired or superseded incarnation
   never commits again, and its stream ID is never reused (LK-G7, LK-G8).
3. A **successor** or **fork** created at source cut `S` starts exactly at
   `Fold(H_src[..S])` under a new incarnation. After that, the two histories are
   independent: E1–E10 hold for each separately.
4. A successor created by declared-loss recovery (E6.3) publishes its source cut. A
   lineage record links it to the predecessor's verifiable cut, and that record is
   committed before the successor serves.

Observers and needs:
- Operators and clients: MW §3 "Streams and identities" and §4.6–4.8.
- Bijection: the "hosted predecessor incarnation equals its application stream ID" and
  "matches the authorization stream to the signed predecessor cut" (MW §1 "Bijection").

Replaces: MW-G2 (activation and recovery columns), MW I1, CAT CELL01–05, CELL08, CELL10,
CELL11, CELL12, CELL14, LOG13, and the TLA modules `RTDBPlacedOpen`,
`RTDBJournalReplacement`, `RTDBRecoveryIdentity`, `RTDBDeletion` (as properties).

Writer fencing and activation are mechanisms for E1, E2 and M2, not guarantees of their own. They appear in §3 as kernel primitives.

**M3. History is verifiable by a third party.** *(safety; adds A-keys and A-crypto for the
journal)*

Given only the application and control journal trust anchors, an auditor can check three
things, and a verified statement is true of `H_d`:
- that record bytes `r` are committed at position `p` of incarnation `d`;
- that a cut is a prefix of `H_d`;
- that a lineage chain of incarnations is exact.

Verification needs no RTDB key and no trust in RTDB nodes. Proofs survive trims, writer
changes and recovery.

Observers and needs:
- Bijection auditors and settlement verifiers (MW §4.11 S1–S3, "verify-settlement").
- Operators checking a declared loss (E6.3, M2.4).

Owning layer: Multi, over LK-G10 (per stream) and LK-G11 (salvage). RTDB adds only the
lineage chain and the binding of record bytes to `H_d` positions.

Replaces: MW-G3/G6/G7 (the "signed history" column), MW §4.7 I4, CAT LOG12, and the Lean
models `RetainedAudit`, `TimedEvidenceAudit` (the audit half).

### Hosted platform

**H1. Tenant isolation, authorization and budgets.** *(safety and bounded interference)*

1. Every request runs as an authenticated principal. It can name, read, write, fork,
   export or delete only the resources it was granted. A denied request has no effect on
   `H` of any database.
2. Routing, reconnects and gateway retries never deliver one tenant's request to another
   tenant's database, and never deliver an answer to another session.
3. Each tenant has declared resource budgets (memory, queries, journal quota, cold opens).
   Exhausting its budget causes typed refusals for that tenant only, which bounds its
   effect on others (the liveness side of M1).

Observers and needs: tenants, Bijection security, operators (CAT §15, §16).
Replaces: CAT API01–04, API08, API10–12, RES01–RES09, RES12, CAT CELL03 (routing half), and
TLA `RTDBGatewayPaths`.
Placement, holder moves and cell routing are mechanisms that preserve E1–E11. No separate
guarantee forces them (§4).

### Bijection

**B1. A funded call happens at most once, and the payer can verify the settlement.**
*(safety)*

Owning layer: **Bijection**, which already owns live funding through `sys.slots` (BIJ
`rtdb-managed-funded-appointment.md`, opening paragraph). It is composed from:
- E2, a guarded commit on the slot row;
- E10, the keyed retry;
- M3, inclusion of the authorization and effect records;
- LK-G12, the quorum `stamp` over a cut, for "durable before the cutoff".

RTDB provides no funding concept. See OD-5.

Replaces: MW-G5, MW §4.9 (Timed Store) as an RTDB guarantee, SR rows "System time as a
physical clock" (the funded-offer half) and "Placed receiver admission and decision", and
AB "Submission, outcome, and read basis" (the settlement-capacity half).

**B2. Legal holds and custody policy.** *(safety, at the policy layer)*

Bijection guarantees that it issues no erasure, horizon collection, retirement or key
destruction for data under a legal hold. The engine's part is E7.2: it never deletes
logical history except through such an explicit operation. Key custody (FileKms and the
key release policy) is Bijection's, and the engine consumes it through A-keys.

Replaces: nothing in RTDB today; this makes the boundary explicit. See OD-11.

### Count and coverage

That is 17 guarantees: 11 engine kernel (E1–E11), 3 Multi (M1–M3), 1 hosted (H1) and
2 Bijection (B1–B2).

| Required topic | Covered by |
| --- | --- |
| Snapshot reads and await tokens | E5 (E3 for content) |
| Durability of acknowledged transactions | E4 |
| Deterministic indexing | E3 corollary (and A-det) |
| Recovery | E6, M2.4 |
| Reclamation / GC | E7, E8 |
| Bitemporal semantics | E3 (`RefEval`), E1.4 |
| Erasure | E9, E7.2, B2 |
| Compaction | E3 corollary (an `α`-preserving rewrite), E7 for its inputs |
| Writer fencing / activation | Mechanisms for E1, E2, M2 (§3) |
| Hosted tenancy | H1, M1 |
| Funding / settlement | B1 |
| Signed history | M3 (over LK-G10) |

### Map from the old guarantee families

| Old ID | New |
| --- | --- |
| TX-1, TX-2 | E1, E2 |
| SNAP-1 | E5 (E9.2 for the erasure amendment) |
| DUR-1 | E4 |
| DUR-2 | E6 (statement), E7 (closure retention) |
| GC-1, GC-2 | E7 |
| LIVE-1, LIVE-2 | E11, E8 |
| TIME-1, TIME-2 | E3, E9.1 |
| COMPACT-1 | E3 corollary |
| FTS-1, FTS-2 | E3 corollary |
| OPT-1, OPT-2, OPT-3 | E10, E9.2, E9 (declared projection) |
| REC S1–S7 | E1, E4/E6, E7, E6, E5/E6, (LK-G1/G9: journal-side), E10 |
| MW-G1 … G7 | E4; E2+M2; E1+E5; E10; B1; E6+M3; E11.3 |
| CAT TIME/VAL/QRY/SCAN/IDX/FMT/FTS | E3 |
| CAT SESS | E5, E2, E4 |
| CAT TX | E1, E2, E4, E5 |
| CAT LOG | E1, E4, E6, E11, M2, M3 |
| CAT COMP | E3 (COMP06 is a lemma, see §4) |
| CAT GC, STORE | E7, E8, E9, E6 |
| CAT CELL | M1, M2, H1 |
| CAT CDC | E4 corollary for the ingest adapter (§4) |
| CAT API, RES | H1, E11, M1 |
| CAT COMPAT | dropped (§4), except COMPAT02, which goes into E6.1 |

---

## 3. Pointer to step 1: the kernel these guarantees force

The kernel is designed so that each guarantee is a theorem about **pure transition
functions**, and every async component is a thin shell that only performs I/O the
function requests. The existing code already has the right shape: "State components
*yield* data and the service does the I/O … 'functional core, imperative shell'" (TOUR,
"Layering").

| # | Primitive (pure, sans-IO) | Proves |
| --- | --- | --- |
| K1 | `resolve(state, request) → batch` | E2, E10 (receipts are state) |
| K2 | `apply(state, batch) → state`; `fold`; `observe(state, query) → answer` = `RefEval` | E1.2, E3, E9.1 |
| K3 | `α : Repr → State`, with every physical step (flush, compact, index build, cache fill) proved `α`-preserving | E3 corollaries |
| K4 | `order`: the consumer contract of a fenced log, `append(epoch, at, batch) → Ok \| Fenced \| Unknown` and `cut() → c` | E1, E4, E5.2, M2 (instantiated by Logkeeper LK-G1–G6, or by the Kafka term-claim protocol of TOUR as a refinement) |
| K5 | `checkpoint(state, c)` / `restore`, with `restore ∘ checkpoint = id` on `State` | E6 |
| K6 | `ledger`: obligations (holds, roots, in-flight) plus `reach`; `grant_delete(x)` iff `x ∉ reach(obligations)` at the same ledger version; names are never reused | E7, E8 |
| K7 | `erase`: a history record (logical), plus destruction of a custody-domain key generation (physical) | E9 |

The writer **fence** is the precondition of K4 (an epoch sealed by this proposer), and the
**lease** is liveness policy (E11). Neither needs its own guarantee. Activation (M2) is K4
applied to the control stream: "read the head record, `seal(e)`, require the sealed head to
be unchanged, then append" (MW §1 "Activation").

---

## 4. Mechanisms with no forcing guarantee: delete or move out

Verdicts:
- **Delete:** no guarantee needs it.
- **Move:** it serves a guarantee owned by another layer; the destination is named.
- **Fold:** it becomes an instance of a kernel primitive.
- **Lemma:** it stays as an internal proof step, not a product guarantee.

Codex territory: the Codex lane `codex/funded-recovery-hosted-integration` owns
`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery,
lineage and settlement. A **[Codex]** tag marks each item whose implementation lies in that
territory. Those items are proposals for that lane, not edits for this one.

| # | Mechanism (where) | Why no forcing guarantee | Verdict |
| --- | --- | --- | --- |
| 1 | Timed Store, `TimedOriginal`, `append_timed_original`, `Settle`/`Refuse` records, `TimedStoreCommitment` (`db/src/multi/timed_store.rs`, `flight-sql/src/v1/store/timed_append.rs`, `node/src/node/funded_mutation_clock.rs`, `server/src/multi/activation/operator/settlement.rs`; MW §4.9) | Only B1 needs it, and B1 composes from E2, E10, M3 and LK-G12. Time-gated visibility is application semantics: an effect row plus a settle row, joined in Bijection's views. | **Move** to Bijection (OD-5). **[Codex]** |
| 2 | Hosted-control and owned-capacity resolver paths still on main: `tx/src/hosted_control/**` (1,609 lines), `tx/src/resolver/hosted_control.rs` (922), `tx/src/resolver/owned_capacity/**` (490), `tx/src/resolver/footprint_grant*.rs` (284+), `tx/src/replica/worlds.rs` (590) | MW §0 retires the owned surface ("have no consumer and are deleted, not ported"). These are platform and funding concepts inside the pure resolver, so they break K1's purity. | **Delete** those that serve retired owned worlds. **Move** any that are still live to the Bijection adapter. Not Codex territory (`tx`). |
| 3 | Placed receiver slots, provisional intake tokens, settlement capacity, "unresolved obligations charged across receipt expiry" (SR row "Placed receiver admission and decision"; AB) | E10 (a keyed retry) and E4.3 (status lookup) are the client guarantees. Charging and credit are B1. | **Delete** from the engine; credit semantics **move** to Bijection. **[Codex]** for the Multi serving parts. |
| 4 | Clock machinery beyond E1.4: installed decision-clock domains, clock lineage, grid readings, clock slots, acceptance-relative periods from receiver observations (SR "Coordinates"; Verus `system_time` controls `substitute_the_receiver_clock_domain`, `omit_grid_alignment`, `original_funded_seat`) | E1.4 needs only `max(now, prev+1µs)`, the explicit-time rule and ε-agreement. Everything else serves funded and owned deadlines (B1). | **Delete** from the engine. Deadlines move to Bijection on LK-G12. Restate the Verus `system_time` area around E1.4 only. |
| 5 | Three fences in Multi: the Directory membership lease (2 s), the application writer grant (3 s) and the Logkeeper seal epoch (MW §4.2 "Failures"); plus the directory holder epoch that "fences routes and attachments" (MW §4.12) | Only the journal epoch fences commits (K4, LK-G2). The others are liveness and routing hints. Keeping them as safety fences multiplies proof obligations without strengthening E1/E2. | **Fold**: the journal epoch is the only safety fence. The lease is E11 policy. The directory epoch is routing only (H1). **[Codex]** |
| 6 | Provider-specific retirement routes: loose vs packed, versioned S3 tombstones, enrolled terminal S3, exact retirement retry, hosted pack retirement, archive-covered pack routes, last-slot census (SR increments 4–6) | All are instances of E7 (K6). Their number comes from names being reusable or ambiguous across providers. Make every physical name unique forever (epoch + position + content digest, SR increment 3 already started this), and one law covers all of them. | **Fold** into K6. Delete per-route logic once names are unique. Packs (checkpoint-metadata packs) are a cost optimization: keep only if a measured cost needs them, as a storage-internal detail behind `α`. |
| 7 | Detached replay broker, credential-separated broker, staging ledger, transfer credentials, cross-cell relay (SR increment 5, from "Directory-managed serving writes publish detached bodies…"; MW §6 says hosted has "no … replay broker or cell-transfer relay") | No observable guarantee needs a second process that holds the bytes. Access control is H1, and retention is E7. | **Delete**: MW §6 already excludes the broker from hosted. Remove the remaining code paths and models. **[Codex]** where in `server/src/multi`. |
| 8 | Per-publication key slots, per-page slots, slot census, vault namespace withdrawal (SR increment 6) | E9.2 needs destruction per **custody-domain key generation**. Readable successors are re-encrypted under the next generation (R7), so per-object keys can be derived (HKDF over the unique name) from the generation key, and no per-slot vault state is needed. | **Fold** into K7: one key hierarchy, domain → generation → derived object key. The vault stores generations, not slots. Retire SMT `residence-clock-margin.smt2` with the per-slot remote settlement margin. |
| 9 | Recovery custody attester, `Installation.hold`, `HoldRef`, `Unhold` after publication (MW §4.4) | E6.3 needs a verified source cut. E7 needs the restored base kept until replaced. A hold is K6's obligation, and the attester's check is M3 verification. | **Fold**: one hold concept for journal positions *and* objects. `Pin`/`Unpin`, `StoreHold` and `Hold`/`Unhold` become one record pair under one law. **[Codex]** |
| 10 | Store watch history (MW §4.4 T3), `StorePurge*`, the Root Store `BranchIndex` replay path (`index/src/branches.rs`, Lean `BranchIndexStore*.lean.in`) | `rtdb.store.v1` is a Bijection-facing API (MW §0, "Owned Flight retired"). Its effects can be ordinary batches, and its index can be a derived representation under E3. A separate replay path and trim rule T3 are not forced. | **Move** to an adapter layer over SQL batches. `BranchIndex` becomes a derived index proved under K3 (OD-8). |
| 11 | `COMMIT ASYNC` provisional receipts used as causal tokens (SR "Placed serving and search": "a provisional token must be redeemed") | E4.2 and E5.1 already state the rule: no causal bound until redeemed. | **Lemma** (keep the rule; no extra mechanism). |
| 12 | Compaction byte-determinism (CAT COMP06) | No client observes bytes. It matters only because uncoordinated compactors race to the same keys (TOUR). Create-once naming plus `α`-preservation is enough for E3. | **Lemma**: keep it as the cheapest way to make retries idempotent, not as a guarantee. |
| 13 | JVM / XTDB parity (CAT COMPAT01, COMPAT03–06; Lean `JvmTriePendingLogs`) | SR owner decision: XTDB wire, configuration and storage compatibility is not a constraint. | **Delete** as guarantees. Keep the JVM only as a differential test oracle while it is useful. |
| 14 | CDC and ingest adapters (CAT CDC01–12; `pg-source`, Kafka Connect transforms) | Their observable promise is "confirm upstream only after E4". Mapping fidelity is the adapter's own contract. | **Move** to an ingest adapter layer outside the kernel, with E4 as its premise. |
| 15 | Protocol state machines (CAT API05–07, API09) | These are refinements of E2/E4/E5 at a frontend. They are not kernel laws. | **Move** to the frontend layer (`pgwire`, `flight-sql`), proved as refinements of the session contract. |
| 16 | Replay bookmark (`trim_with_bookmark`, MW §2.1) | LK OD-6 deletes it. RTDB finds the covering `Checkpoint` by reading forward from the floor (MW §4.3 T1). | **Delete** (follows LK). **[Codex]** |
| 17 | Ensemble or domain queries in RTDB (`verified_failure_domains`, `verified_ensemble`) | LK-G4 makes the domain rule an invariant (LK §4 rows 9–10). | **Delete**, or move to ops tooling. **[Codex]** |
| 18 | Hosted cell transfer generations, cross-cell handoff with reseal (SR increments 5–6) | LK-G14 moves journal placement into Logkeeper, and MW §4.10 says "RTDB does no placement". Object moves are H-layer operations that must preserve E7. | **Move** to the hosted platform, or delete if LK placement covers it. **[Codex]** |
| 19 | Allium specs as normative documents (`dev/doc/*.allium`) | The normative statement becomes the Lean definitions. | **Keep** as narrative, marked non-normative. |
| 20 | Partitioned history with vector cuts (SR "partition roster"; CAT SCAN11) | E1 and E2 are cleanest with one order per database. Partitioned resolvers can still be used for throughput under one commit order (BIJ: "no change to commit order", `tla/ShardedOrder.tla`). | **OD-2**. |

---

## 5. Verification consolidation (one Lean hierarchy plus Verus; TLC for bounded runs)

### What exists today

| Tool | Files at `origin/main` | Note |
| --- | --- | --- |
| Lean | 3 separate collections: `verification/lean` (71 `.lean` files, plus 11 `.lean.in` files filled from Rust source by Python projectors), `verification/multi` (32 `.lean` files under `lean/`, `compose/` and `check_journal_trace.lean`; one Lake package, `rtdb-multi-recovery`), and `verification/ordered-index` (8) | No `sorry` anywhere. Sharing is minimal: only 7 files import `History`, the rest import only `Std`/`Lean`, and nothing crosses collections. There are three separate temporal references: `lean/History.lean`, `multi/lean/TemporalHistory.lean` and `ordered-index/Temporal.lean`. |
| Verus | 76 areas under `verification/verus/*` (`area.json`, `proof.rs`, `laws.rs`, mutation controls) | Links to Lean are prose tables in a few READMEs only (`replay_closure`, `native_acknowledgement`). |
| TLA+ | 97 modules in `verification/tla`, 15 in `verification/multi/tla`, 5 in `verification/ordered-index` | Mostly per-mechanism. R9 calls for "one composed model". |
| Alloy | `alloy/Reclamation.als` (55 lines) | An E7 instance. |
| Maude | `maude/Resolution.maude` (45 lines) | An E2 instance. |
| mCRL2 | `mcrl2/CheckpointDiscovery.mcrl2` (69 lines) | Pure checkpoint selection (E6). |
| HyperLTL | `hyperltl/CheckpointRecovery.{hltl,smv}` and a reachability variant | Determinism of recovery (E6.1). |
| SMT | `smt/rank-*.smt2` (3), `smt/residence-clock-margin.smt2` | Floating-point rank premises (E3, FTS); a clock margin for remote vault settlement. |

### Target hierarchy (one Lake package, `RTDB`)

```
RTDB.Core.History      -- H, batch, cut, Fold, Apply                     (E1)
RTDB.Core.Resolve      -- Resolve, strict serializability                (E2, E10)
RTDB.Core.Temporal     -- RefEval: ONE bitemporal reference               (E3, E9.1)
RTDB.Core.Values       -- type join, ordering, IID byte order            (E3)
RTDB.Repr              -- α, tries, compaction, ordered index, FTS       (E3 corollaries)
RTDB.Log               -- K4 interface; imports Logkeeper.Kernel (LK-G1–G6) as a structure
RTDB.Log.Kafka         -- term-claim refinement of K4 (TOUR)
RTDB.Durability        -- E4, E5 (bases, fresh reads)
RTDB.Recovery          -- K5, E6 (incl. declared loss over LK-G10/G11)
RTDB.Reclaim           -- K6, E7; E8 enabledness lemmas
RTDB.Erase             -- K7, E9
RTDB.Multi             -- M1 noninterference, M2 incarnations, M3 lineage
```

Rules:
- Safety guarantees are Lean theorems over `RTDB.Core`.
- Liveness (E8, E11) is checked by TLC with explicit fairness on **one** composed
  `RTDB.tla`, obtained by rewriting `tla/Kernel.tla`. Lean proves the enabledness lemmas.
  This is the same split LK §3 uses.

### Verus-to-Lean link

Every K-primitive is one Rust function in a sans-IO module, such as `tx::resolve`,
`replication::apply` and `storage::ledger::grant_delete`. Each Verus area then states:
- the function's `ensures` in terms of a Verus `spec fn` whose name and body mirror the
  Lean definition one-for-one, in a first-order subset with no typeclasses;
- a generated correspondence check: a script emits the Verus `spec fn` from the Lean
  definition, or checks that both agree, using the existing source-projection pattern
  (`verification/lean/*.py`) in the opposite direction.

A differential `#eval` run (Lean evaluator vs Rust) backs up the structural link. The
4,096-observation temporal comparison in PRG W4 is the template.

Verus checks this way only the Rust that implements a K-primitive or a refinement step of
`α`. Shells are covered by trace validation against `RTDB.tla` (R9 item 3).

### Verdicts per existing model

I classified these by file name and the mechanism each name refers to. I did not read
them line by line; confirm in step 1.

| Model(s) | Verdict |
| --- | --- |
| Lean `History`, `Ceiling`, `TemporalHistory`, `TemporalCeiling`, `TemporalProjection`, `ordered-index/Temporal` | **Restate** as one `RTDB.Core.Temporal`. Merge the three references and keep every theorem. |
| Lean `TypeJoin`, `IidByteOrder`, `OuterJoin`, `SharedPlans`, `LimitOpen`, `PartitionedTopK`, `SearchWindows`, `SearchMemberBounds`, `DelegatedScan` | **Port** into `RTDB.Core.Values` and `RTDB.Repr` (E3). |
| Lean `Compaction*`, `LeafRuns`, `RunEncoding`, `MemoryTrie`, `TrieSiblingOrder`, `TrieWirePaths`, `TableSlugs`, `GroupPublication`, `ordered-index/*` | **Port** into `RTDB.Repr` as `α`-preservation lemmas. |
| Lean `BasisTokens`, `ExactTemporalCut`, `ReadIndexFrontiers`, `StagedPrefix`, `PrivateReplay`, `ProgressWait`, `SnapshotOwnership`, `MessagePosition`, `ReadBack*`, `QueuedReadBack` | **Port** into `RTDB.Durability` (E4, E5). |
| Lean `ReplicaPrefix`, `CatalogRecovery`, `PublishedCheckpoint`, `CheckpointDiscovery`, `CheckpointReplayClosure`, multi `CheckpointReplay`, `CheckpointTrim`, `ReplayClosure`, `RecoveryWinner`, `RepairPrefix`, `compose/SurvivorCheckpoint` | **Port** into `RTDB.Recovery` (E6). |
| Lean `ReaderRetention`, `ReaderReclamationMinimality`, `GenerationRetention`, `CatalogAdmissionFloor`, `RetirementIdentity`, `RetirementCertificate`, `MonotoneReferenceManifest`, `SharedReferenceRevision`, `Minimality` | **Restate** as K6 instances in `RTDB.Reclaim` (E7). |
| multi `IdempotencyWindow`, `ObservedClockAndRetry`, `GatewayReplay` | **Port** into `RTDB.Core.Resolve` (E10). |
| multi `Quorum`, `OrderedQuorum`, `OrderedJournal`, `FencedTermAdmission`, `RepairBoundary`, `TerminalJournal`, `RetainedJournal`, `ReplicaPromise` | **Discard** where Logkeeper's Lean now owns the law (LK-G1–G8). Keep only consumer-side lemmas as `RTDB.Log` facts over the imported structure. |
| Lean `HostedTrieRelease`, `RepairArchiveCustody`, `RecoveryCustodyHandoff`, `CheckpointCopyEvidence`, `CheckpointSourceHandoff`, `CheckpointMetadataRetention`, `PackPublicationObservation`, `RepairAnchorRetention`, `ReplicaHoldClose`, `ReplicaTrimAdmission`, `ResidenceReaderRetention`, `ReferenceDisposalPublication`, `ReferenceReadDisposal`, `ExactRetirementRetry`, `LiveRowAddress`, `MemoryAdmission`, `CheckpointTableManifest`, `ReadCurrencyAnchor`, `ReceiptedCheckpointStartup` | **Restate** only where the instance survives §4 rows 6–9. Otherwise **discard** with the mechanism. |
| multi `HeldWorldsOrder`, `OrderedCapacity`, `TimedEvidenceAudit`, `InstalledJournalGuards`, `ReplayPermit`, `ServingFailure`, `WorkerRoster`, `Recency`, `RetainedAudit`; `compose/ForkCustody`, `compose/NativeAcknowledgement` | **Discard** the owned, timed and capacity parts (§4 rows 1–4). **Port** `NativeAcknowledgement` into E4, `ForkCustody` into M2/E9, and the audit half of `RetainedAudit` into M3. |
| Lean `.lean.in` Store/effect models (`OrderedEffect*`, `OrdinaryStore*`, `OrdinaryStamped*`, `BranchIndex*`) and their `.py` projectors | **Move** with the Store adapter (§4 row 10), restated against K3. |
| Lean `JvmTriePendingLogs`, `SystemTime` | **Discard** the first (§4 row 13). **Restate** the second around E1.4 only. |
| Maude `Resolution.maude` | **Port** to `RTDB.Core.Resolve` (E2), then retire Maude. |
| Alloy `Reclamation.als` | **Port** to `RTDB.Reclaim` (E7), then retire Alloy. |
| mCRL2 `CheckpointDiscovery.mcrl2` | **Port** the selection function to Lean (E6) and the interleaving to `RTDB.tla`, then retire mCRL2. |
| HyperLTL `CheckpointRecovery*` | **Discard**: E6.1 is a function equality in Lean. Retire AutoHyper. |
| SMT `rank-*.smt2` | **Keep** as Z3 lemmas discharged inside the Verus `rank_cutoff` area. Lean has no practical binary64 model. |
| SMT `residence-clock-margin.smt2` | **Discard** with per-slot remote settlement (§4 row 8). |
| TLA (117 modules) | **Keep** one composed `RTDB.tla` (from `Kernel.tla`) plus at most a few exploration modules: `RecoveryReplay`, `Checkpoint`, `ReclamationAuthority`/`ResidenceComposition`, `ReadBack`. Each must refine the composed model. **Retire** the hosted, owned, timed, broker, transfer and custody-route modules (`Hosted*`, `Owned*`, `Placed*`, `Fork*`, `Archive*`, `Capture*`, `FundedRecoveryEndgame`, `ExternalConfirmation`, `WriterClockLease`, `S3KeyCustody`, `Terminal*`, and multi `RTDBCellTransfer*`, `RTDBReplayPermit`, `RTDBServing*`) as their mechanisms go. |
| Verus (76 areas) | **Keep and re-link** the areas on pure K-functions: `system_time` (restated), `ceiling`, `interval_intersection`, `temporal_admission`, `compaction_heap`, `iid_partition`, `trie_leaf_load`, `trie_leaf_merge`, `limit_bounds`, `rank_cutoff`, `search_*`, `shared_plans`, `live_iid_contents`, `live_row_address`, `replay_closure`, `readback_identity`, `native_acknowledgement`, `idempotency_window`, `framing_decoders`, `catalog_cut`, `catalog_reclamation`, `checkpoint_discovery`, `certified_checkpoint`, `replica_admission`. **Retire with their mechanisms** the `hosted_*`, `owned_*`, `footprint_grant_order`, `receiver_clock`, `retained_watch_*` (Store watch, §4 row 10), `retained_store_*`, `store_append_*`, `root_store_tombstone`, `s3_object_version`, `sealed_stage_audit`, `prepared_landing_basis`, `holder_handoff`, `direct_archive_plan` and `guarded_append_sample` areas. Confirm each in step 1. |

---

## 6. Owner decisions

Each changes an existing product guarantee or owner decision.

**OD-1. Adopt strict serializability for sync commits and fresh reads (E2.2, E5.2).**
- Today: CAT TX12 is a *Candidate*. TOUR already claims XTDB "is 'strictly
  serializable'". SR and MW give the fresh-read mechanics (quorum read index) but no
  guarantee.
- Options:
  - (a) adopt it as a product guarantee;
  - (b) promise only serializability plus causal tokens.
- **Recommend (a).** It is the strongest guarantee, and the mechanism exists: LK-G5
  linearizable `head` and the TOUR read-back fence. It also states the E2/E5 proofs as one
  theorem.

**OD-2. One total order per database.**
- Today: SR tokens bind a "partition roster" with "applied positions", and CAT SCAN11 has
  per-partition bases.
- Options:
  - (a) one order per database; partitions shard resolvers and indexes under that order
    (BIJ `ShardedOrder.tla`: "no change to commit order");
  - (b) keep partition-local orders with vector cuts, with no cross-partition atomicity and
    a weaker E2.
- **Recommend (a).** With (a), E1, E2 and E5 are each one theorem. With (b), each needs a
  vector version, and strict serializability across partitions would need a separate
  protocol.

**OD-3. System time strictly increases.**
- Today: SR "Coordinates" says SQL system time "is nondecreasing and may tie". SR owner
  decision 2 and the Verus `system_time` area enforce strict advance. MW takeover stamps
  `max(now, head + 1µs)`.
- Options:
  - (a) strict increase per database;
  - (b) allow ties, with precedence by `(position, ordinal)`.
- **Recommend (a).** With ties, `RefEval` needs a second coordinate in every comparison,
  and the "superseded equal-time event has no positive-length interval" special case. The
  ties come from owned publications, which §4 row 2 deletes.

**OD-4. Exact snapshot tokens carry only logical coordinates.**
- Today: SR owner decision 3 says "A placed SQL token seals the original owner, partition
  position, physical generation, historical cap and clock interpretation."
- Options:
  - (a) the token is `(incarnation, cut, selectors, query clock, scope)`; the physical
    generation is not observable, and re-admission rebuilds it through K5 or refuses;
  - (b) keep the physical generation and owner in the token.
- **Recommend (a).** E5.4 is about answers, not bytes, and (b) couples the token to K6
  internals. The observable promise does not change: re-admission gives the same answers
  or a refusal.

**OD-5. Funding, settlement and Timed Store leave RTDB.**
- Today:
  - MW-G5 makes "funded call at most once" an RTDB guarantee, with Timed Store (MW §4.9)
    and settlement verification in `server/src/multi/activation/operator/settlement.rs`;
  - LK's converged OD-1 moves the timed-original protocol from Logkeeper *into RTDB
    records*;
  - BIJ says the Bijection Kernel already owns live funding through `sys.slots`.
- Options:
  - (a) move it fully to Bijection: guarded commit (E2), keyed retry (E10), inclusion (M3)
    and LK-G12 `stamp` over a cut; time-gated visibility becomes a settle row in
    Bijection's schema;
  - (b) keep one generic Multi primitive, a commit guarded by a quorum-time cutoff, with no
    funding concept;
  - (c) status quo.
- **Recommend (a)**, with (b) as the fallback if Bijection needs effects to be *invisible
  in RTDB* before settlement. The Logkeeper side must be coordinated, because LK OD-1 points
  at RTDB.
- **[Codex]**: the deletion touches `db/src/multi/timed_store.rs`, `server/src/multi/**`
  and `lineage`.

**OD-6. Physical erasure in a custody domain uses key generations, not per-object slots
(E9.2, §4 row 8).**
- The guarantee does not change: the 120 s operational target stays, and the domain
  includes dependent forks. The decision is whether the key hierarchy is a product
  commitment.
- Options:
  - (a) generation keys and derived object keys;
  - (b) per-publication slots, as today.
- **Recommend (a).**

**OD-7. Directory epochs and leases are not safety fences (§4 row 5).**
- Today: MW §4.12 gives the directory holder epoch a fencing role ("fences routes and
  attachments within the cell").
- Options:
  - (a) the journal epoch is the only commit fence; directory state only routes;
  - (b) keep both.
- **Recommend (a).** If the directory is wrong, the only consequence is a `Fenced` retry,
  never a split.
- **[Codex]**

**OD-8. `rtdb.store.v1` becomes an adapter over SQL batches (§4 row 10).**
- Options:
  - (a) an adapter layer whose effects are ordinary batches, with `BranchIndex` as a derived
    index;
  - (b) keep it as an engine-native surface with its own replay path and trim rule T3.
- **Recommend (a).**

**OD-9. JVM/XTDB parity is not a guarantee (§4 row 13).**
- This follows the existing decision "XTDB compatibility: not a constraint" (SR, PRG). It
  removes CAT COMPAT01 and COMPAT03–06 from the product guarantees.
- **Recommend: confirm.**

**OD-10. Liveness bounds are product parameters, not theorems.**
- E8 and E11 are stated with fairness premises. Concrete bounds are deployment parameters
  measured in qualification, like LK OD-8 for salvage coverage: lease 3 s, drift 250 ms
  (MW §4.2), erasure 120 s, replay budget (MW §4.3).
- **Recommend: confirm.**

**OD-11. Legal holds belong to Bijection (B2).**
- Options:
  - (a) Bijection never issues erase, collect or retire under a hold; RTDB has no legal-hold
    concept;
  - (b) RTDB adds an "erase-blocking hold" record checked by K7.
- **Recommend (a).** E7.2 already guarantees that RTDB never removes history on its own.
  The risk of (a) is a direct SQL `ERASE` by a principal that bypasses Bijection. H1 grants
  should deny `ERASE` to such principals.

---

## 7. Where implementation will touch the Codex lane

Step 0 is a document only. Later steps would touch:

| Step | Area | Codex territory? |
| --- | --- | --- |
| Lean `RTDB.Core`/`Repr` and Verus re-links for E1–E3 | `tx`, `replication`, `temporal`, `trie`, `index`, `maintenance`, `query` | No (except `tx/src/hosted_control` deletion, which is not in Codex's list but borders funding, so coordinate) |
| K4 Kafka refinement, K5, K6 | `replication`, `storage`, `maintenance` | No |
| K4 Logkeeper instantiation, holds unification, bookmark removal, fence simplification (§4 rows 5, 9, 16, 17; OD-7) | `db/src/multi/**`, `multi/**`, `server/src/multi/**`, `journal-logkeeper` | **Yes** |
| Timed Store and settlement removal (OD-5) | `db/src/multi/timed_store.rs`, `server/src/multi/activation/**`, `lineage`, `node/src/node/funded_mutation_clock.rs`, `flight-sql/src/v1/store/timed_append.rs` | **Yes** (the last item is in `flight-sql`, which is outside Codex's list) |
| Declared-loss recovery and M2 lineage proofs | `db/src/multi/backup/**`, `lineage`, `server/src/multi/activation/recovery.rs` | **Yes** |
| Broker, transfer and custody-route deletions (§4 rows 6–8, 18) | `storage`, `server/src/multi/**`, `crypt` | Partly (the `server/src/multi` parts) |
