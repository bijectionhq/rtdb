# Step 0: the RTDB guarantee list (consumer-first draft)

2026-12-02. Draft **C** (consumer lens), one of several independent drafts for RTDB step 0.

Snapshot: RTDB `origin/main` `79843c049f`, read only through `git show`.
Logkeeper's converged step 0 is `lk-kernel-design/verification/kernel/00-guarantees.md`, cited as **LK G1–G14** and **LK OD-n**.
Its RTDB-derived needs are written as **R-G1 … R-G7** there, and so here.

Abbreviations for RTDB sources (all under `origin/main`):

| Short | Path |
| --- | --- |
| **SR** | `dev/doc/structural-redesign.adoc` (GC-1, GC-2, DUR-2, LIVE-2, owner decisions, mechanisms table, increments 1–9) |
| **FV** | `dev/doc/rtdb-formal-verification-design.adoc` (TX-1/2, SNAP-1, TIME-1/2, DUR-1/2, COMPACT-1, GC-1/2, FTS-1/2, LIVE-1/2, OPT-1–3, acceptance programs A01–A12, law signatures) |
| **PP** | `dev/doc/rtdb-engine-proof-properties.md` (TIME01–12, VAL, QRY, SCAN, SESS, TX, LOG, IDX, FMT, COMP, GC, CELL, STORE, CDC, API, RES, FTS, COMPAT) |
| **RP** | `dev/doc/rtdb-recovery-properties.md` (S1–S7) |
| **MW** | `dev/doc/rtdb-multi-writer-driven.md` (Multi on Logkeeper; §5 guarantee matrix G1–G7 = R-G1…R-G7) |
| **MB** | `dev/doc/rtdb-multi-bijection.md` |
| **OBS** | `dev/doc/ordered-bytes-store.adoc` (`rtdb.store.v1`) |
| **TX** | `dev/doc/tx.allium` |
| **TOUR** | `dev/doc/high-level-tour.adoc` |
| **PROG** | `verification/PROGRAMME.md` |
| **RR** | `verification/redesign/README.md` |

---

## 0. Method and the one-paragraph answer

I started from the parties that touch RTDB and asked what each can *see*: a reply, an error code, a row, a token, a receipt, a proof, a bill, an absence.
A guarantee qualifies only if some party can observe its violation.
A property that no party can observe is a mechanism, a lemma, or nothing.

The result is 17 guarantees:
- 11 engine-kernel guarantees, shared by the Kafka default mode and Multi (E1–E11);
- 1 Multi guarantee (M1);
- 2 hosted-platform guarantees (H1–H2);
- 3 Bijection-platform guarantees (B1–B3).

Three findings drive the rest of the document.

1. **"One writer" is not a consumer guarantee.**
   No client observes a writer.
   Clients observe one serial history (E1) and durable acknowledgements (E2).
   Writer fencing, leases, terms, seals, activation and four hosted handoff protocols are mechanisms forced only by E1 and E2.
   They belong to the kernel as invariants, not to the product contract (OD-1).
2. **Most of today's guarantee text states mechanisms.**
   GC-2, DUR-2 and LIVE-2 (SR "Reclamation and recovery guarantees") name deletion grants, provider versions, retirement evidence, custody and drains.
   A reader observes exactly one thing about reclamation: its read did not fail for missing data before its declared lifetime ended (E3), and recovery still works (E9).
   An operator observes one more: storage is eventually reclaimed (E10).
   Everything else in GC-2 and DUR-2 is a proof obligation inside E3, E9 and E10.
3. **Consumer and platform concepts sit in the engine.**
   Funding, timed originals, receiver certificates, custody-reviewed placement, "Original" owners, assertion families, owned writer fences and Store writer claims are Bijection concepts.
   The engine needs only conditional append (E1), keyed retry (E7), exact cuts (E3) and signed history (B1) to support them (§6, OD-5, OD-8).

---

## 1. Who observes RTDB, and what they rely on

| Observer | Surface | What they rely on | Source |
| --- | --- | --- | --- |
| **SQL client** (pgwire, Flight SQL, ADBC, embedded) | Rows, commit replies, `SHOW SNAPSHOT_TOKEN`, await tokens, Flight tickets, error codes | A commit reply means the transaction happened and stays. A transaction or cursor sees one consistent state. A token re-reads the same state or refuses. History queries follow bitemporal rules. | TX lines 146–165, 513–523, 683–692; TOUR 181–198 ("snapshot-token: an exact bound", "await-token: a lower bound"); FV A01–A12 |
| **CDC / external-source client** | Upstream confirmation (e.g. a Postgres LSN) | RTDB confirms upstream only once the effect is durable. | PP CDC04; TOUR 185 |
| **Bijection Kernel / Funrun** | `rtdb.store.v1` (Read, Append with conflict ranges, Watch, ChangedKeys, ClaimWriter, FenceWriter, HandoffWriter) | Serializable conditional append over ordered bytes, exact versions, retries that return the original outcome, a gap-free change feed. | OBS lines 1–6 ("one generic contract... versioned ordered bytes... FoundationDB layering"), 50, 66–90, 132–136; MB "Mutation" |
| **Bijection funding** | Timed Store effect, settlement proof | A funded call happens at most once, and a third party can verify the settlement. | MW §4.9, R-G5; `dev/doc/rtdb-managed-funded-appointment.md` ("The Bijection Kernel owns live funding through its `sys.slots` ledger") |
| **Auditor / third-party verifier** | `HistoryInclusion`, `AuthenticatedCut`, `HistoryArchive`, `verify_settlement`, `lineage-floor` | Prove that a record is in a database's history, and that the history was not rewritten, without trusting the operator. | MW §4.11 invariants S1–S3; MW §4.8 "Detection" |
| **Hosted tenant** | One deployment behind a gateway, managed workload grants | Sees only its own data. Parking, moves and cell transfers do not lose data or break tokens. Billing follows its own usage. | `dev/doc/rtdb-managed-workload-grants.adoc`; PP API03, API13, RES01–02, RES11, CELL08–11 |
| **Recovery operator** | `multi-backup stage/restore`, activation recovery, `LossPolicy::AcceptUnknownTail` | Recovery installs exactly a verified history, or nothing. Any loss is declared, with its cut. | MW §4.8 (R1–R5, "The loss is always declared"); RP S2–S5 |
| **Erasure requester / DPO** | `ERASE`, custody erasure, `rtdb/erased-under-view` | Erased data stops being readable within a deadline, in every copy within the custody domain. | SR "Owner decisions" bullets 4–6; PROG owner decisions ("≤ 120 s"); `rust/crates/crypt/src/lib.rs:201` |
| **Platform operator / SRE** | Metrics, storage bills, readiness, disposal receipts | Storage is reclaimed. An idle database costs little. Readiness means correct. A deleted tenant is destroyed, with a receipt. | PP RES06, RES11, GC10; SR LIVE-2; MW §4.12 disposal |

Logkeeper is a **supplier**, not an observer.
Its guarantees LK G1–G14 are premises here.

---

## 2. Assumptions (one fault and trust model)

| ID | Assumption | Used by |
| --- | --- | --- |
| **A-node** | Compute nodes (holder, follower, gateway, compactor, reaper) crash, restart, pause and partition. Any number may fail together, including the whole fleet (RP "Failure model"). They follow the protocol: no Byzantine compute. A paused node may wake after its lease expired. | all |
| **A-obj** | The object store provides immutable create-only puts, exact reads of a created version, and durability of a stored version until a delete. Listing may be stale or incomplete (FV DUR-2 acceptance: "omitted listing entry"). | E2, E3, E9, E10 |
| **A-log(Kafka)** | Default mode: a produce acknowledged under the configured broker settings survives the configured broker failures (PP LOG03 "given the configured broker, replication..."). Beyond them, the log is lost. | E2, E9 (Kafka) |
| **A-log(LK)** | Multi: Logkeeper LK G1–G8 under LK A-crash, A-store, A-loss(f), A-domain. LK G10–G11 add LK A-keys and A-crypto. | E2, E4, E9, M1, B1 |
| **A-kms** | Authorized holders can use data keys. Destroyed key material cannot be recovered. The AEAD is secure. These hold for FileKms, the DynamoDB key authority and the S3 vaults alike (MB "DynamoDB key authority"; `rust/crates/crypt`). | E8, B3 |
| **A-auth** | Transport authenticates principals (mTLS, OIDC workload grants). A principal's grants are what the issuer says. | E7, H1 |
| **A-clock(ε)** | Node clocks are within ε of true time. Only leases (liveness), deadlines (E7 window, E8, B2 cutoff) and the system-time *value* use this. No E1–E5 safety property does. | E6, E7, E8, B2 |
| **A-sync** | Liveness only: message delays and processing eventually become bounded, and enabled work is scheduled fairly. | E10, E11, H2 |

**Proof rule.**
- E1, E3, E5 and E6 use no fault assumption at all: they are properties of the reference semantics plus a deterministic apply.
- E2 and E9 add A-obj and A-log.
- E8 and B3 add A-kms.
- Deadlines add A-clock.
- E10, E11 and H2 add A-sync.

---

## 3. The guarantees

### Notation

- A **database** is a name a client connects to.
  In Multi, one database has a sequence of **incarnations**, each backed by one Logkeeper stream (MW §3).
- **H(d)** is the committed history of database `d`: a sequence of complete transaction batches, each with a recorded outcome (committed or aborted), system time and per-operation order (FV "Ordered history and transaction resolution").
- A **cut** `c` is a prefix of H(d), named by `(history id, position)` per partition.
  `H(d)|c` is the prefix.
- **Ref(q, H|c, ctx)** is the reference evaluator: SQL/Store semantics of query `q` over prefix `H|c`, with statement context `ctx` (parameters, time zone, query clock, principal's authorized scope).
  FV "Reference semantics" defines its bitemporal core (`ResolvePoint`, `ResolveRange`).
- **Definite refusal** is an error code after which the client knows that the request had no effect (writes) or returned no rows (reads).
  **Unknown** is an outcome the client must resolve with a status lookup (E7).

### 3.1 Engine kernel: identical in Kafka and Multi modes

**E1. One serial history.** *(safety)*
- Every database has one committed history H(d), and every reader, node, replica, checkpoint and recovery observes a prefix of it.
- A transaction's effect enters H(d) as one atomic step: all of its writes become visible at one cut, or none do.
- Each committed transaction's result equals running it alone, in history order, against the state just before it (serializability in history order).
  This includes conditional writes, `ASSERT`, Store conflict ranges and the transaction reading its own earlier operations.
- Aborted, refused, staged or private work never appears in any cut.

*Assumptions:* none beyond a deterministic apply.
*Observers:* every SQL client (FV A01 "a transfer exposes both legs at the same basis", A02 "two conditional increments"); Bijection's Store Append conflict check (OBS line 50); CDC import boundaries (PP CDC02).
*Layer:* engine kernel.
*Replaces:* TX-1, TX-2 (FV); TX01–TX05, TX07, TX10 (PP); LOG01, LOG09 (PP); RP S1 ("one committed history"); R-G3's "one record per position" half; FV laws `WholeCommit` and `EligibleResolution`.

**E2. Acknowledged means durable.** *(safety)*
A **commit acknowledgement** is a synchronous commit reply, an awaited submission, or a Store Append reply.
If a client receives one for transaction `t` with outcome `o`, then:
- `t` is in H(d) with outcome `o`;
- every history RTDB will ever serve for `d`, including after recovery (E9), contains `t` with `o`, under the mode's fault model:
  - Kafka mode: A-log(Kafka) and A-obj;
  - Multi: loss of any `f` keepers or any one zone, plus loss of all compute, is lossless (LK G4). Larger losses either stop the database (fail closed) or go through *declared* recovery (E9).

An **async receipt** (`COMMIT ASYNC`, `submitTx`) is not an acknowledgement.
It promises only that the transaction may later commit, and a status lookup (E7) resolves it.
The reply never claims more than happened: an acknowledgement is sent only after the outcome is durable, applied and confirmed unfenced (TOUR 181–183: "durability is confirmed on read-back").

*Observers:* SQL clients (FV `RecoverableAcknowledgement`; RP "Model the `COMMIT ASYNC` receipt, durable quorum commit, and synchronous success observed by a client as distinct events"); Bijection Kernel (MB "Mutation": "the Conductor returns the outcome and the basis"); CDC (PP CDC04, safe upstream confirmation).
*Layer:* engine kernel, over the journal port. The fault-model clause is owned by the journal: Kafka, or Logkeeper LK G1–G4.
*Replaces:* DUR-1, first two sentences (FV); RP S2; R-G1 (MW §5); PP LOG03, SESS10, TX06, TX11, CDC04.

**E3. A read sees one exact cut, for its declared lifetime.** *(safety)*
- Every successful read answers `Ref(q, H|c, ctx)` for one cut `c`.
  A multi-statement read transaction, cursor, portal or Flight ticket keeps the same `c` for every statement.
- A read admitted at `c` with a declared lifetime `L` either completes with `c`'s answers before `L` ends, or fails with a definite, retryable error.
  It never fails for missing physical data before `L`, and it never silently answers from a different cut.
- A **snapshot token** names `c` logically: history id, per-partition position, system-time cap and the issuing principal.
  Redeeming it under current authorization either answers at exactly `c`, or refuses definitely:
  - `xtdb/unindexed-tx` when `c` is not yet applied (existing code, TX 520);
  - `rtdb/basis-retired` when `c` is below retention (proposed code);
  - `rtdb/erased-under-view` after an erasure deadline (E8; existing code, `rust/crates/crypt/src/lib.rs:201`);
  - `rtdb/history-truncated` after a declared loss (E9; proposed code, OD-10).

  It never substitutes a nearby cut.
  "An advanced head with the same historical timestamp never substitutes for the captured position" (SR owner decisions).
- E8 is the one sanctioned exception: after an erasure deadline, an admitted view may fail with `rtdb/erased-under-view`.

*Observers:* SQL clients (TX 692 "A read transaction retains its captured basis"; TX 146 stateless Flight ticket redemption; FV SNAP-1 acceptance "A cursor opened before another commit continues to observe its original view"); auditors re-running a report at a token; Bijection Funrun ("its scoped reader reads through the Conductor at an exact RTDB basis", MB).
*Layer:* engine kernel. The physical half, "never fails for missing data", is discharged by the reclamation mechanism (§6).
*Replaces:* SNAP-1 (FV and SR); GC-1 (SR and FV), reader half; SESS03, SESS04 snapshot half, SESS09, SCAN07, SCAN10, SCAN11, IDX08, STORE03, API10 (PP); FV `StableObservation` and `ProtectedObject` (reader half); SR "Historical read re-admission" row.

**E4. Freshness: await tokens and linearizable reads.** *(safety)*
- An **await token** `w`, which is returned with every acknowledgement and every read, is a lower bound.
  A read presenting `w` answers at some cut `c ≥ w`, or refuses or waits as the API declares.
- **Read-your-writes:** a session's reads use a cut at or after every acknowledgement the session has received.
  This holds across gateway backend replacement (TX 683).
- **Fresh (linearizable) read** (Multi default for an implicit basis, TX 684): the cut covers every transaction acknowledged to *anyone* before the read was invoked, and is at or after every earlier fresh read's cut.
  Kafka mode offers this only through an explicit await token.
- A system-time cap filters within the chosen cut. A cap never selects a different cut (SR owner decision, "await token establishes a causal lower bound").

*Assumptions:* A-log(LK) LK G5 for the Multi fresh read.
*Observers:* SQL clients after commit (PP SESS05); gateway retries (TX 683); Bijection reads after Append (OBS 66–70: "A committed retry answers its original outcome. Reopening a retained basis requires current admission"); multi-statement applications.
*Layer:* engine kernel. The Multi fresh-read clause uses Logkeeper LK G5 `head(Linearizable)`.
*Replaces:* SESS04 await half, SESS05, TX08, SCAN10 (PP); SNAP-1's "fresh admission covers every earlier quorum-installed decision" clause (FV); SR "Certified decisions and fresh reads" (observable half); R-G3's "linearizable head" half; TX12 (strict serializability, PP Candidate), here adopted for Multi fresh reads.

**E5. Answers depend only on the cut.** *(safety: representation independence, or deterministic indexing as observed)*
For a fixed `(q, c, ctx)`, every successful answer equals `Ref(q, H|c, ctx)`.
That makes it the same:
- on every node and in every tier: holder, follower, checkpoint-only reader, recovered successor, fork child at an inherited cut;
- in both modes;
- before, during and after compaction, collection, index, search-artefact or cache changes, and with any optional artefact missing;
- with or without acceleration: pruning, ranked early termination, search indexes, delegated fragments, partitioned plans;
- including bitemporal resolution.
  Valid and system time are independent axes. Intervals are half-open. Correction, `DELETE` and `ERASE` follow the reference resolver. Equal system times are ordered by position and operation ordinal (FV "Point and range answers"; SR "Coordinates").

Determinism of the *answer* is the guarantee.
Byte-identical files are not part of it (see §6, item D3).

*Observers:* SQL clients reading history (FV A04, A05, A07, A10); Bijection "Search pool... reads RTDB objects" (MB); followers serving reads (PP SCAN08 "Holder, log-fed replica, and checkpoint-only reads... return the same"); auditors comparing two replicas.
*Layer:* engine kernel. The full SQL refinement (QRY, VAL, API05–09) is a **frontend conformance** obligation against `Ref`, verified differentially rather than in the Lean kernel (§7).
*Replaces:* TIME-1, the DELETE half of TIME-2, COMPACT-1, FTS-1, FTS-2 (FV); TIME01–TIME06, TIME09–TIME12, SCAN01–SCAN09, IDX01–IDX09, COMP02, COMP03, COMP05, COMP07–COMP10, FTS01–FTS09, LOG09 (PP); FV `TemporalPointRefinement`, `DerivedQueryRefinement`; RP S5 sentence 2. QRY01–QRY13, VAL01–VAL10 and FMT01–FMT09 become conformance obligations under E5.

**E6. System time is a recorded coordinate.** *(safety)*
- Each committed transaction's system time is recorded in H(d) and never re-sampled: replicas, replay and recovery see the same value.
- System time is nondecreasing in history order.
  A client-supplied system time must be strictly later than the preceding one, otherwise the transaction aborts.
- `CURRENT_TIMESTAMP` and other statement clocks use the recorded query or transaction clock.
- Automatic assignment stays within A-clock(ε) of the journal's append observation.
  That is a quality property: no E1–E5 law depends on it.

*Observers:* SQL clients doing time travel (`FOR SYSTEM_TIME AS OF`); auditors matching system time to wall time; Bijection (OBS 163: "SQL system time belongs to `TransactionKey` and does not cross `rtdb.store.v1`", so Store clients do *not* observe it).
*Layer:* engine kernel.
*Replaces:* SR "Coordinates" paragraphs 3–6 and owner decisions 1–2; TX09 (PP); FV A04 equal-time clause; Verus area `system_time`.
*Conflict found:* RR "Contract choices" says "A client system time may not lead the source log's append time".
SR's owner decision says it "may lead the source-log append observation".
SR is newer (it cites the second review) and governs. RR is stale and must be corrected.

**E7. A keyed retry has one effect.** *(safety)*
- A request carrying a retry key `k` is scoped to `(database, authenticated principal, k)`.
- Within the advertised receipt window `W`, a retry with the same body returns the original outcome and basis, and causes no second effect.
  This holds across lost replies, writer change and lossless recovery.
- A retry with a different body under `k` returns `rtdb/idempotency-conflict`.
- After `W`, or for a key whose transaction lay in a declared-lost tail (E9), a status lookup returns `unknown`. It never returns "not committed", and a retry is never silently re-executed as new.

*Observers:* every client with a lost reply (RP S7); Bijection Store ("The key belongs to its first request; another request under it is refused... A committed retry answers its original outcome", OBS 66–70); funded calls (B2).
*Layer:* engine kernel. Receipts are part of H(d) (RR: "receipts are bitemporal rows in `xt.idempotency_receipts`").
*Replaces:* OPT-1 (FV); RP S7; R-G4; SR "System state in user tables" row; PROG owner decision "Retry identities"; PP TX11, API08, API14, CELL08's retry clause.
*Under-specified today:* `W` is not advertised to clients, and "unknown after declared loss" is stated only for Multi (MW §4.8: "Clients must treat the outcome in the lost tail as unknown"). Both must become wire-visible (U1).

**E8. Logical erasure.** *(safety plus a bounded deadline)*
Let `ERASE e` commit at cut `c_e`.
- **Fresh reads:** every read whose cut includes `c_e` omits `e`'s erased versions at every requested system time and valid time.
  Later same-key writes follow normal ordering and never resurrect pre-erase versions.
  An erased winner still blocks fallthrough to an older value: it masks, and is not treated as a deletion that exposes the version before it.
- **Admitted views:** a view admitted before `c_e` keeps its answers until the erasure deadline `D_e` (at most 120 s after commit).
  After `D_e`, any read that needs erased material fails with `rtdb/erased-under-view`. It never returns the erased bytes.
- **Associated metadata:** transaction user metadata associated with the erased unit is erased with it, and retry receipts keep no erased payload.

*Observers:* erasure requesters (GDPR-style); SQL clients holding long views; auditors checking erasure.
*Layer:* engine kernel for the observable semantics. Physical destruction across copies is B3.
*Replaces:* the ERASE half of TIME-2 (FV); TIME07, TIME08 (PP); OPT-3 restricted to rows and scores (PROG owner decision); SR owner decisions 4 and 6; the SNAP-1 and DUR-1 amendments.

**E9. Recovery is exact or declared.** *(safety)*
After any failure, the database either:
- **(a) Lossless:** resumes serving a history that contains every acknowledged transaction (E2), with identical answers at every earlier cut (E5); or
- **(b) Declared:** resumes, only after an explicit operator declaration, at a successor whose history is exactly `H(predecessor)|s` for a single cut `s`.
  `s` verifies against the predecessor's history (Multi: under its journal anchor, B1).
  The declaration names `s` and is readable by clients, operators and auditors.
  Tokens and status lookups beyond `s` return `rtdb/history-truncated` or `unknown`.

There is no third outcome: never a silent rewind, a minority history, a spliced history, or a partially installed checkpoint.
Readiness implies correctness: a node reports writable or readable only when it serves the recovered cut exactly.

*Observers:* recovery operators (MW §4.8 R1–R5, "The loss is always declared"; `LossPolicy::AcceptUnknownTail`); SQL clients holding acknowledgements and tokens; auditors (lineage segments, MW §4.11); hosted tenants after cell loss.
*Layer:* engine kernel for the install/replay half: a checkpoint plus a suffix reproduces `H|s`. Multi owns successor selection, salvage and lineage. The journal supplies LK G1, G10 and G11.
*Replaces:* DUR-2 (SR and FV), DUR-1 sentences 3–5 (FV); RP S2–S5; R-G6, R-G7 (recovery column); PP LOG06–LOG08, LOG10, STORE09–STORE11, GC05–GC08, CELL09, COMPAT02–COMPAT03; MW "Detection" (`rtdb/journal-regressed`).
*Strengthens:* today's declared loss is visible only to operators (MW §4.8 step 5 `Completed { source_cut, loss_policy }`). Making it client-visible is OD-10.

**E10. Storage is reclaimed, without breaking E3 or E9.** *(safety plus liveness)*
- **Safety:** reclamation (compaction supersession, trie and block GC, journal trim, receipt expiry, artefact retirement) never causes a read within its declared lifetime (E3), a recovery path that E9 still promises, or a hold to fail for missing data.
- **Liveness:** under A-sync and available providers, every byte that no admitted read, hold, recovery path or legal hold (B3) can reach is deleted within a bounded time `R` after the last such dependency ends.
  Abandoned holds lapse at their declared deadline.

*Observers:* readers (the absence of "file not found" errors); operators and tenants (storage bills, PP RES11 "an idle deployment incurs only..."); erasure requesters (B3 needs old ciphertext to go).
*Layer:* engine kernel (safety). The collector is a maintenance service under the kernel's ledger (liveness).
*Replaces:* GC-1, GC-2, LIVE-2 (SR and FV); GC01–GC08, COMP11, CELL13, STORE05, STORE07 (PP); FV `SafeReclaim`, `ProtectedObject`; MW §4.4 T0–T3 (trim rule), which becomes a lemma; PROG W1 and W2 exit criteria.
*Demotion:* GC-2 names an owner, a grant, exact provider versions, retirement evidence and permanent exclusion of late publications.
No observer sees any of these. They are the *proof* of E10's safety half, so GC-2 becomes a kernel lemma, not a guarantee (§6, D1).

**E11. Service progresses.** *(liveness)*
Under A-sync, with an available journal majority (Multi), brokers (Kafka) and object store:
- every accepted read, commit and status lookup completes with its documented result, or with a definite or retryable error, within its declared deadline;
- after every compute node is lost, the database becomes readable and writable again on replacement compute (RP "Progress and recovery time");
- cancellation releases only the cancelled work.

*Observers:* all clients; operators (readiness); hosted tenants (cold activation).
*Layer:* engine kernel (request progress); Multi (takeover); hosted platform (activation; H2).
*Replaces:* LIVE-1 (FV); RP "Progress and recovery time"; PP LOG02, SESS01, SESS07, API05, API11, RES03–RES05, RES09–RES10.

### 3.2 Multi

**M1. A database name has one history line.** *(safety)*
- At any time, a database name resolves to exactly one serving incarnation.
  Resolution changes only through an ordered activation decision, which clients see as a new history id.
- The incarnations of a name form a lineage. Each successor starts from a cut of its predecessor:
  - the full sealed head, for a lossless move;
  - a declared cut `s`, for declared recovery (E9b).
- A **fork** child exposes the parent's history exactly up to its fork cut, and the two histories are independent after it.
- A retired incarnation's history id is never reused.

*Assumptions:* A-log(LK) LK G2, G7, G8 and G10.
*Observers:* clients connecting by name; Bijection (installs bindings and matches "the authorization stream to the signed predecessor cut", MW §1 "Bijection"); auditors walking lineage (`lineage-floor`, `verify_settlement`); recovery operators.
*Layer:* Multi.
*Replaces:* R-G2 (as an observable statement; see OD-1); MW §3 root bindings, §4.6 activation invariants; PP CELL01–CELL04, CELL10–CELL12, LOG04–LOG05, LOG13; RP S1's seal clauses (they become kernel invariants under E1 and E2).

### 3.3 Hosted platform

**H1. Tenant isolation.** *(safety)*
- A session authenticated for deployment `X` reads, writes, waits on, cancels and receives errors only for `X`'s resources and grants.
- Its row results, search scores and error codes are independent of other tenants' data.
  This is noninterference for rows, scores and errors.
  Timing and resource contention are bounded by per-tenant budgets, not made noninterfering.
- Per-tenant charges (object I/O credits, memory, queue slots) are accounted to the tenant whose work incurred them.

*Observers:* hosted tenants; Bijection's managed workload grants (`rtdb-managed-workload-grants.adoc`: "A store grant admits `rtdb.store.v1` Read, Append and Watch on its exact database and current incarnation, confined to a key scope"); auditors of multi-tenant cells.
*Layer:* hosted platform (gateway, directory, grant issuer), over the engine's per-request principal (A-auth).
*Replaces:* PP API01–API04, API12, API13 (Candidate, here adopted for rows, scores and errors), RES01–RES02, RES04, CELL07.

**H2. Residency is transparent.** *(safety plus liveness)*
Parking, waking, holder moves, cell transfers and compute replacement:
- preserve E1–E9 for the tenant: no acknowledged transaction lost, no token invalidated except by E3's definite refusals, retry receipts kept;
- are visible only as latency and as retryable errors;
- under A-sync, end with a parked database woken on demand within its activation deadline.
An idle database costs only bounded storage and bookkeeping work.

*Observers:* hosted tenants; Bijection Conductor (MB: "claiming a deployment is the RTDB claim"); operators (RES11).
*Layer:* hosted platform (directory, controller, reaper).
*Replaces:* PP CELL05, CELL06, CELL08–CELL11, CELL15, RES06–RES07, RES11–RES12; MW §4.12's holder-move paragraphs (as observable statements).

### 3.4 Bijection platform

**B1. Verifiable history.** *(safety; Multi only, see OD-6)*
Given only the configured journal anchors, any third party can verify:
- that a record with a given digest is at position `p` of a database incarnation's history;
- that two cuts of the same incarnation are prefix-consistent;
- the lineage from a predecessor cut to a successor (M1).

Proofs stay valid across trims, keeper changes, writer changes, recovery and quorum loss.
Settlement verification uses two independent anchors (control and application).

*Assumptions:* LK A-keys, A-crypto.
*Observers:* auditors; Bijection settlement; recovery operators verifying salvage (MW §4.8 R1).
*Layer:* Logkeeper owns the proofs (LK G10). RTDB owns the record-to-transaction mapping and the lineage records (MW §4.11 "`rtdb-journal-logkeeper::history`... RTDB never sees keys, ensembles or signatures").
*Replaces:* MW §4.11 S1–S3; R-G6 (signed column); PP LOG12 (in Multi).

**B2. A funded effect happens at most once, and its settlement is verifiable.** *(safety)*
For a funded call with authorization `a` and cutoff `T`:
- the external effect is dispatched at most once;
- it is dispatched only if its record was durable and attested before `T`;
- exactly one of "effected before `T`" or "refused" is recorded in H(d);
- a third party can verify which one (B1), including after writer change, declared recovery (it settles against the recovery cut) and salvage.

*Assumptions:* A-clock via Logkeeper LK G12 (quorum time attestation), plus B1.
*Observers:* Bijection funding (`sys.slots`), payees, auditors.
*Layer:* **Bijection funding layer**, built on E1 (conditional append at a fixed position), E7, B1 and LK G12. It is not an engine-kernel guarantee (OD-5).
*Replaces:* R-G5; MW §4.9; SR "System time as a physical clock" and "Placed receiver admission and decision" rows; SR "Strict physical admission" paragraph; `rtdb-managed-funded-appointment.md`.

**B3. Custody: physical erasure, legal holds and disposal.** *(safety plus deadline)*
Within one custody domain (a database's keys, its shared-custody forks, journals, checkpoints, caches and object versions):
- **Erasure:** after an erasure's deadline, no copy of the erased material in the domain is decryptable by anyone. Key material is destroyed (A-kms).
  Independently keyed exports and archives carry their own custody obligations.
- **Legal hold:** a held object or unit is not destroyed by erasure, disposal or reclamation while the hold is in force.
  Its precedence over E8 and B3 erasure is OD-9.
- **Disposal:** deleting a tenant destroys all of its material in the domain, and yields a signed receipt naming the incarnations, namespaces, key generations and journal streams covered.

*Observers:* erasure requesters, DPOs, regulators, tenants leaving the platform, operators answering legal process.
*Layer:* custody layer. Bijection's key authority and FileKms provide keys. RTDB's storage owner proves which ciphertext exists (inventory) and that it is unreachable.
*Replaces:* OPT-2 (FV); GC09–GC10, STORE12 (PP); SR owner decision 5 (forks), increments 6–7 (as observable statements); MW §4.12 disposal paragraph.

---

## 4. Coverage of the topics required by the brief

| Topic | Guarantee(s) | Note |
| --- | --- | --- |
| Snapshot reads, await tokens | E3, E4 | The token names a logical cut. Storage generation is not part of a token (OD-3). |
| Durability of acknowledged transactions | E2 | The fault model depends on the mode. Async receipts are explicitly not acknowledgements. |
| Deterministic indexing | E5 (answers), E6 (time recorded), E9 (replay reproduces) | Byte determinism is a mechanism (D3). |
| Recovery | E9, M1, B1 | Exact or declared, and declared loss is client-visible (OD-10). |
| Reclamation / GC | E10 (and E3's lifetime) | GC-2 is demoted to a lemma. |
| Bitemporal semantics | E5, E6, E8 | |
| Erasure | E8 (logical, engine), B3 (physical, custody) | |
| Compaction | E5, E10 | No separate guarantee. COMPACT-1 is an instance of E5. |
| Writer fencing / activation | E1 + E2 (what clients see), M1 (name → line) | Fencing itself is a mechanism (OD-1). |
| Hosted tenancy | H1, H2 | |
| Funding / settlement | B2 | Moves out of the engine (OD-5). |
| Signed history | B1 | Multi only (OD-6). |

Map from the Multi guarantee matrix (MW §5):

| R-G | Here |
| --- | --- |
| R-G1 acknowledged writes survive | E2, E9 |
| R-G2 one writer | E1 + E2 (observable), M1; fencing is a mechanism |
| R-G3 exact reads | E1, E3, E4 |
| R-G4 retry returns original | E7 |
| R-G5 funded call at most once | B2 |
| R-G6 exact recovery | E9, B1 |
| R-G7 fail closed | E2 ("never claims more than happened"), E3 and E9 (definite refusals) |

Recovery properties: S1 → E1 + M1; S2 → E2; S3 → E10 (lemma); S4 → E9; S5 → E9 + E11; S6 → LK G4 + G9 (premise, not RTDB); S7 → E7.

---

## 5. Needs that are under-specified today

| # | Need | Evidence of the gap | Proposed home |
| --- | --- | --- | --- |
| U1 | **The retry window `W` and the "unknown" outcome are not on the wire.** Clients cannot tell "expired" from "never committed". | RR "Retry identities... transaction metadata retained only for the receipt window", but no advertised value. MW §4.8 states "unknown" only in prose. | E7: advertise `W` in the handshake; status returns `committed`, `aborted` or `unknown`. |
| U2 | **Declared loss is invisible to clients.** A client that holds an acknowledgement or token above `s` gets no signal; an await token above `s` can wait forever. | MW §4.8 step 5: the declaration is recorded in activation control. No client-facing code. | E9(b), OD-10 |
| U3 | **Kafka-mode durability is stated as a config premise, not a guarantee.** | PP LOG03 "given the configured broker, replication...". `rtdb-recovery-properties.md`: "survival with only Kafka and S3 is outside the current multi-mode guarantee". | E2: document the required broker settings and refuse to start below them. |
| U4 | **Erasure versus legal hold precedence is undefined.** | Legal holds appear only as S3 object locks for recovery custody (`rtdb-multi-consensus-keeper.md` 348–455; `server/src/multi/portable_backup/held_objects/*`) and in Original custody (`rtdb-custody-release-handoff.md` 575). Nothing orders them against ERASE. | B3, OD-9 |
| U5 | **Physical erasure in Kafka mode.** Kafka retains log segments past the deadline unless frames are sealed under destroyable keys. | SR increment 6: "Classic Kafka database logs seal frames before enqueueing"; RR R6: "classic unsealed". | B3 must state per-mode scope. Today Kafka mode cannot meet B3 for unsealed logs. |
| U6 | **Cross-database reads.** Many databases per process, but a query over several has only per-partition cuts. | FV "The cross-database consistency of a query needs a separate contract"; PP SCAN11. | E3: either one cut per database with no cross-database promise (recommended, stated), or a vector-cut contract. |
| U7 | **Reader lifetime `L` is not a client-visible contract.** | FV "The unresolved product choice is the lifetime of a previously admitted read"; PROG "default 1 h" until R4. | E3, OD-2 |
| U8 | **Tenant noninterference is a Candidate only**, yet hosting is multi-tenant critical infrastructure. | PP API13 "(Candidate)". | H1 adopts it for rows, scores and errors. |
| U9 | **Recovery time has no objective.** | RP "Treat recovery time as a separate staging measurement". | E11 and H2: declare the activation and takeover deadlines as SLOs, not laws. |
| U10 | **Store writer exclusivity duplicates journal fencing**, with no stated relation to it. | OBS `ClaimWriter`, `FenceWriter` (generations, attempts, placement epoch) vs MW §4.2 seal and lease. | OD-8 |

---

## 6. Concepts and mechanisms with no forcing guarantee

Verdicts:
- **Delete:** no guarantee forces it.
- **Move:** a consumer or platform concern; destination named.
- **Lemma:** keep as a kernel proof obligation, not a product guarantee.
- **Param:** a number that appears in no safety law.

| # | Mechanism or stated guarantee (where) | Why | Verdict |
| --- | --- | --- | --- |
| D1 | **GC-2 as a guarantee**: deletion grants, "exact provider version or terminal creation identity", "permanently excludes... a late publication" (SR) | No observer sees a grant. It is how E10's safety half is proved. | **Lemma** under E10 |
| D2 | **DUR-2's mechanism vocabulary**: "certificate binds ancestry, codec, catalog...", "authenticated omissions and shadows" (SR) | Observably, recovery is exact or declared (E9). The certificate format is a proof artefact. | **Lemma** under E9 |
| D3 | **Byte-identical compaction output** (PP COMP06; TOUR 112 "compaction output is deterministic, so they produce byte-identical files") | Nobody observes bytes. It is needed only if uncoordinated duplicate compaction stays. With epoch-qualified names (SR increment 3) and one coordinated collector, a single owner can pick each job. | **Lemma** if coordination-free compaction is kept; otherwise **delete**. Owner choice in step 1. |
| D4 | **XTDB-interchangeable snapshot tokens**: "XTDB-issued and RTDB-issued tokens redeem interchangeably" (TX 513–520) | Owner: "XTDB wire, configuration and storage compatibility is not a constraint" (SR, RR). | **Delete** (OD-3) |
| D5 | **Storage-generation binding in sealed tokens**: "A sealed token read on another storage generation... refuses" (TX 522–523) | It contradicts E5: compaction, a cell move or a restore changes the generation but not the cut. RR: "A basis is a logical coordinate". | **Delete** the generation from the token; keep principal + history + position (OD-3). |
| D6 | **JVM/Rust parity and reverse handoff** (PP COMPAT01–04; `xtdb-rust-rewrite.md` §9 rollback to JVM) | Same owner decision. Once the reverse handoff is gone, nothing needs JVM parity. | **Delete** as guarantees; keep the differential oracle as a test tool. |
| D7 | **Directory-managed "installed journals"**: ActiveLoglet read index, certified decision installation on "a quorum of distinct physical journals", replay broker, detached bodies, cell-transfer relay (SR "Certified decisions and fresh reads"; increments 5–7) | Multi now runs on Logkeeper (MW §0), and "The hosted runtime has no Classic startup, keeper role, archive import, replay broker or cell-transfer relay" (MW §6). This is a third replication mode that duplicates LK G1–G5. | **Delete** (OD-4) |
| D8 | **Writer fencing as a product guarantee** (R-G2; MW W1–W5; PP LOG04–05, CELL03–04) | It is observable only through E1 and E2. | **Lemma** (OD-1). Keep LK G2 seal + RTDB lease as the single mechanism. |
| D9 | **Four hosted writer-handoff protocols**: "Unused owned writer fence", "Occupied owned writer handoff", "Occupied writer admission fence", "Logical Store writer handoff" (MW §4.12) | Each re-implements "seal, catch up, lease" for a Bijection placement concept. H2 needs only one handoff. | **Move** to Bijection's placement controller, over one engine handoff verb (OD-8). |
| D10 | **Store `ClaimWriter`, `FenceWriter`, `HandoffWriter` generations and attempts** (OBS 72–90) | These duplicate the journal epoch at the Store layer. Bijection needs "my writes come from the current writer, and a handoff returns the close cut", which is E1 + E2 + E3 at the handoff cut. | **Fold** into the one handoff verb (OD-8). |
| D11 | **Timed originals, receiver certificates, `fundedReceiverClock`, `CommitHostedStaged.v6` cutoff, "strict physical admission" with original votes** (MW §4.9; MB "Mutation"; SR lines 419–427) | B2 is a Bijection guarantee. LK OD-1 already moves the timed protocol out of the keeper and into "RTDB records". | **Move** to a funding layer (OD-5). The engine keeps conditional append, receipts and inclusion proofs. |
| D12 | **Custody-reviewed placement, `LandCustodyBranch`, "Original" owner, assertion families, world overlays** (`rtdb-custody-release-handoff.md`; `rtdb-assertion-families.md`) | Bijection kernel semantics (branches, review, labels). OBS states the target: "The host keeps every meaning above it". | **Move** to Bijection over `rtdb.store.v1` (OD-5). |
| D13 | **Legacy managed funded appointments** (`rtdb-managed-funded-appointment.md`: listener refuses fresh prepare with `rtdb/funding-kernel-unavailable`) | Live funding is already Bijection's. Only status reads of existing receipts remain. | **Delete** once the last receipt window ends. Status is E7. |
| D14 | **Idle clock frontier**: "The installed clock authority independently samples a durable monotone frontier, including while application histories are idle" (SR "Coordinates"; SR increment 8 "Quiet histories depend on the ordered clock work in T4") | E7 needs receipts kept *at least* `W`, and keeping them longer is harmless. E8 deadlines use the custody grant clock (RR "Coordinates"). Expiry can be judged lazily at the next append or compaction. | **Delete** (OD-7) |
| D15 | **Two erasure deadlines**: "the current provider's 120-second operational target" versus "a signed fixed commitment" (SR increment 7) | Consumers need one deadline `D`. | **Param** `D` (OD-11) |
| D16 | **Multiple clocks**: decision clock, installed clock authority, receiver clock, custody grant clock, writer clock agreement, directory membership lease (2 s), writer grant (3 s), drift 250 ms (SR "Coordinates"; MW §4.2) | Consumers see system time (E6) and deadlines (E7, E8, B2). | Keep **one** history clock (E6) and **one** physical-time primitive (LK G12 `stamp`). Lease durations and drift are **Param**. |
| D17 | **Store watch history preservation T3** (MW §4.4) | It is a hold under another name: Bijection's Watch and ChangedKeys need a gap-free change feed back to their cursor. | **Fold** into holds (E3 lifetime). |
| D18 | **Retained-history audit digests, online versus offline** (PP LOG12) | Replaced by B1 in Multi. Kafka mode has no consumer for it. | **Delete** in Kafka mode; B1 in Multi. |
| D19 | **Shared-journal stream separation** (PP LOG11) | Logkeeper streams are separate by identity (LK G7). | **Delete** from RTDB. |
| D20 | **Directory format equivalence** (PP CELL14) | MW §4.12: "Install a fresh directory for this record format". Hard cutover. | **Delete** |
| D21 | **The Lean `Kernel.lean` / TLA `Kernel.tla` "Placement, generation" model** (LK §4 item 25 for Logkeeper; RTDB has `verification/tla/Kernel.tla`) | A pre-writer-driven model of consumer concepts. | **Delete** if it models D7 or D8 (step 1 to confirm). |
| D22 | **Replay budget numbers** (131,072 / 196,608 / 262,144 records; ¾ quota; MW §4.3) and `stream_quota_bytes` | Never in a law. A full journal is a definite refusal (LK G3 `Full`). | **Param** (see LK OD-9) |
| D23 | **Bijection Git revision pinning in the RTDB build**: "A fresh RTDB build needs read access to the Bijection Git repository" (OBS) | This couples the engine build to a consumer. The Store contract should be an RTDB-owned proto that Bijection implements against. | **Move** ownership of `rtdb.store.v1` into RTDB, versioned there (OD-5). |
| D24 | **Bounded monotonic read leases, 1 h default** (PROG "Reader lifetime") | Interim mechanism until R4 holds. | **Delete** once holds cover every read path (OD-2). |

---

## 7. Verification consequence (pointer for steps 3–4)

One Lean hierarchy, each level importing only the one below:
1. `Rtdb.History`: H(d), batches, outcomes, system time (E1, E6). Port `lean/History.lean`, `SystemTime.lean`, `StagedPrefix.lean`, `ReplicaPrefix.lean`, `QueuedReadBack.lean`, `ReadBack*.lean`.
2. `Rtdb.Bitemporal`: `ResolvePoint`, `ResolveRange`, ERASE masking (E5 core, E8 logical). Port `ExactTemporalCut.lean`, `CompactionIntervals.lean`, `CompactionMerge.lean`, `LeafRuns.lean`, `MemoryTrie.lean`, `IidByteOrder.lean`. Port `maude/Resolution.maude` and `tla/Resolution.tla` here and retire them.
3. `Rtdb.Read`: cuts, tokens, holds, lifetimes (E3, E4). Port `BasisTokens.lean`, `ProgressWait.lean`, `ReaderRetention.lean`, `CatalogAdmissionFloor.lean`, `ReadIndexFrontiers.lean`.
4. `Rtdb.Durable`: an abstract journal port with two instances: Kafka (A-log) and Logkeeper (imports LK `Kernel.Committed`). Covers E2, E7 and E9's replay half. Port `CheckpointReplayClosure.lean`, `PublishedCheckpoint.lean`, `CatalogRecovery.lean`, `ObservedClockAndRetry.lean`.
5. `Rtdb.Reclaim`: E10 safety as a theorem over the hold ledger. Port `GenerationRetention.lean`, `ReaderReclamationMinimality.lean`, `ResidenceReaderRetention.lean`.
6. `Rtdb.Multi`: M1 and E9(b). `Rtdb.Funded` (B2) sits **outside** the kernel hierarchy and imports `Rtdb.Durable` plus LK `Attest` and `Time`.

Retire or port the other tools:
- **Alloy** `Reclamation.als`: retire into `Rtdb.Reclaim`.
- **mCRL2** `CheckpointDiscovery.mcrl2`: retire; `lean/CheckpointDiscovery.lean` already exists.
- **HyperLTL** `CheckpointRecovery*`: retire. "The answer is a function of the cut" (E5) is a plain Lean theorem about a function, so no hyperproperty tool is needed.
- **SMT** `rank-*.smt2`: port to Lean lemmas under E5. Keep `residence-clock-margin.smt2` only while D16's margins survive.
- **TLA+**: keep a handful for bounded exploration of the composed residence (`ResidenceComposition`, `RecoveryReplay`, `WriterClockLease`, `FundedRecoveryEndgame` until B2 is ported). Retire models of D7 (`ActiveLogletReadIndex`, `PhysicalJournalQuorum`, broker and `Hosted*Retirement`/`Terminal*` families) once OD-4 is decided.
- **Verus**: keep areas on kernel paths (`system_time`, `replica_admission`, `idempotency_window`, `temporal_admission`, `interval_intersection`, `trie_leaf_merge`, `compaction_heap`, `catalog_reclamation`, `rank_cutoff`, `search_*`). Retire or move with their mechanisms `owned_flight_decision` and `owned_change_group` (the owned surface was deleted, MW §1), `sealed_stage_audit` and `receiver_clock` (move with B2), and `hosted_replay_*` (D7).

Each Verus area's `laws.rs` should name the Lean definition it refines.

---

## 8. Owner decisions

Each item changes an existing product guarantee, decision or contract. Each has options and a recommendation.

**OD-1. Writer exclusivity stops being a product guarantee (R-G2, MW §5).**
- (a) Keep "one writer" as a listed guarantee.
- (b) List only E1, E2 and M1, and keep fencing (LK G2 + lease) as a kernel invariant with its own proofs.

*Recommend (b).* Nothing is weakened. The product text then states what clients can test, and the proof still has to discharge fencing.

**OD-2. Reader lifetime (open in FV; PROG "Reader lifetime").**
- (a) XTDB's garbage window: time-based, mode-specific.
- (b) Renewable holds on the residence ledger everywhere, each read declaring a lifetime `L`.
- (c) Holds in Multi, window in Kafka mode.

*Recommend (b):* it is the strongest guarantee, and it is uniform across modes. Kafka mode uses the classic conditional-write ledger (SR "No reference authority").

**OD-3. Snapshot token content (TX 513–523).**
- (a) Keep XTDB `TimeBasis` interchangeability and storage-generation sealing.
- (b) The token is `(history id, per-partition position, system-time cap, principal)`, sealed by RTDB, with no generation and no XTDB format.

*Recommend (b).* This deletes D4 and D5. It matches RR's "basis is a logical coordinate" and makes tokens survive compaction, moves and lossless recovery, as E5 requires.

**OD-4. Delete the directory-managed installed-journal mode (D7).**
- (a) Keep three replication modes (Kafka, installed journals, Logkeeper).
- (b) Two modes only: Kafka default and Multi-on-Logkeeper.

*Recommend (b),* per the product constraint ("keep Kafka default; Multi opt-in") and MW §6.
This removes most of SR increments 5–7 and the "Certified decisions" section.
*Codex territory:* the deletions touch `server/src/multi/**` and `rust/crates/multi/**`, so they must be sequenced with the `codex/funded-recovery-hosted-integration` lane.

**OD-5. Move consumer concepts out of the engine (D11, D12, D13, D23).**
- (a) Status quo: funding, custody review and owned semantics stay in engine crates.
- (b) A separate `rtdb-bijection` adapter crate in the RTDB repo, depending on the engine's public kernel surface only.
- (c) Move them to the Bijection repo over `rtdb.store.v1`.

*Recommend (b) now, (c) as the end state.*
RTDB owns and versions `rtdb.store.v1`. Bijection pins RTDB, not the reverse.
*Codex territory:* settlement, lineage and timed-Store code is in `server/src/multi/**`, `db/src/multi/**` and `rust/crates/multi/**`, all owned by the Codex lane. Every step of this move touches it.

**OD-6. Signed history scope (B1).**
- (a) Multi only.
- (b) Also add verifiable history to Kafka mode (signed frames over the replica log).

*Recommend (a).* Kafka mode stays XTDB-style. Auditors that need B1 choose Multi. State this in the product contract.

**OD-7. Delete the idle clock frontier (D14).**
- (a) Keep independent clock sampling for idle histories.
- (b) Judge receipt expiry lazily at the next ordered event. Erasure deadlines use the custody grant clock only.

*Recommend (b).* No consumer is harmed by a receipt retained longer than `W`.

**OD-8. One writer-handoff verb (D9, D10).**
- (a) Keep four hosted handoff protocols and the Store claim/fence/handoff actions.
- (b) Make one engine verb, `handoff(database, from_epoch) -> CloseReceipt { cut, last_writer }`, that seals, drains and returns the exact close cut. Bijection's placement controller and Store clients compose it.

*Recommend (b).*
*Codex territory:* this touches `server/src/multi/**`, `node` and `rust/crates/multi/**`.

**OD-9. Erasure versus legal hold (U4).**
- (a) Erasure wins.
- (b) A legal hold defers *physical* destruction (B3) and records the deferral. *Logical* erasure (E8) still applies at once to every fresh read and, after `D`, to admitted views. Held material is readable only by the hold's custodian.
- (c) A legal hold blocks the ERASE transaction.

*Recommend (b).* It needs Bijection's legal policy sign-off.

**OD-10. Make declared loss client-visible (U2, strengthens E9).**
- (a) Operator-visible only, as today.
- (b) The successor publishes its declared cut `s`. Tokens, await tokens and status lookups above `s` return `rtdb/history-truncated` or `unknown` at once.

*Recommend (b).*
*Codex territory:* recovery and lineage code.

**OD-11. One erasure deadline `D` (D15).**
- (a) Keep both the operational target and the signed fixed commitment.
- (b) One configured `D` (default 120 s) per custody domain, signed into the erasure's evidence.

*Recommend (b).*

**OD-12. Retire the XTDB-parity guarantees (D6).**
This confirms the existing owner decision ("XTDB compatibility is not a constraint") at the guarantee level: COMPAT01–04 and the JVM reverse handoff leave the catalog.
*Recommend: retire.*

---

## 9. Stale or conflicting sources found while reading

- **System-time lead.** RR "Contract choices" forbids a client system time leading the append time; SR's owner decision allows it (E6).
- **Property catalog baseline.** PP is baselined at `e86af7f12` and `1c8d111ef`. Many CELL and LOG items describe the pre-Logkeeper directory and consensus designs, now historical (`rtdb-multi-consensus-keeper.md`: "Historical design").
- **Multi's Logkeeper surface.** MW §2.1 still lists `open_keyed`, `trim_with_bookmark`, `delete`, `append_timed_original` and `History::consistency`. LK's converged list deletes or moves all of them (LK §4 items 1, 4, 5, 8, 13). MW must follow LK step 0.
- **RP code paths.** RP cites `rust/crates/logkeeper/...`, which MW §1 deletes. RP's model targets the old in-tree keeper.
- **Two definitions of the same IDs.** FV and SR both define GC-1, GC-2, DUR-2 and LIVE-2, in different words. This draft replaces both.
