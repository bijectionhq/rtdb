# RTDB step 0: the guarantee list (minimalist draft, **M**)

2026-12-02. RTDB snapshot: `origin/main` `79843c049f`. I read everything through `git show origin/main:<path>`.
Logkeeper's converged step 0 is `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/00-guarantees.md`, cited here as **LK G1–G14** and **LK OD-n**.
`2-takeover.md` does not exist yet.

The lens is minimalist. Every guarantee below must be observable by a named client, operator or auditor, and must be needed by one.
Every mechanism must be forced by a guarantee.
Anything else is deleted, or moved to a named layer outside the engine kernel.

Abbreviations for sources:

| Short | Path at `origin/main` |
| --- | --- |
| **SR** | `dev/doc/structural-redesign.adoc` (owner decisions, GC-1, GC-2, DUR-2, LIVE-2, mechanisms table) |
| **FVD** | `dev/doc/rtdb-formal-verification-design.adoc`, section "Requirements" (TX-1/2, SNAP-1, TIME-1/2, DUR-1/2, COMPACT-1, GC-1/2, FTS-1/2, LIVE-1/2, OPT-1–3, traces A01–A12) |
| **CAT** | `dev/doc/rtdb-engine-proof-properties.md` (TIME01–12, VAL, QRY, SCAN, SESS, TX, LOG, IDX, FMT, COMP, GC, CELL, STORE, CDC, API, RES, FTS) |
| **REC** | `dev/doc/rtdb-recovery-properties.md` (S1–S7) |
| **MW** | `dev/doc/rtdb-multi-writer-driven.md` (§n; guarantee matrix G1–G7 in §5, written here **R-G1…R-G7**; invariants W, C, T, I, R) |
| **PRG** | `verification/PROGRAMME.md` (owner decision table, W1–W9) |
| **TOUR** | `dev/doc/high-level-tour.adoc` |
| **VR** | `verification/README.adoc` |

---

## 0. The one-paragraph argument

VR already states the whole engine in four sentences.
There is an ordered history of complete batches.
A read agrees with the history its basis admits.
An acknowledgement refers to a recoverable applied batch.
Maintenance preserves the answers.
Everything else in the current guarantee corpus (about 230 IDs across SR, FVD, CAT, REC and MW) is one of three things:
- a restatement of those four sentences for one subsystem, such as SCAN08, COMP02, FTS05 and LOG09, which all say "a different representation gives the same answer";
- a mechanism written as a guarantee, such as GC-2 ("only the physical owner may grant deletion…"), DUR-2 ("the certificate binds ancestry, codec, catalog…") and SR "Coordinates";
- a platform or Bijection concern that leaked into the engine, such as custody placement, managed workload issuers, funded appointments and the timed Store.

So the list is short: eleven engine-kernel guarantees, three Multi, two hosted and three Bijection.
Section 3 removes the rest.

---

## 1. Assumptions (one fault and trust model)

| ID | Assumption | Used by |
| --- | --- | --- |
| **A-node** | Compute nodes (writers, followers, compactors, collectors) may crash, restart, pause arbitrarily, run concurrently and be stale. They follow the code: no Byzantine nodes. | all |
| **A-log** | The history log satisfies its contract. In Multi this is Logkeeper LK G1–G6 (one history, exclusive epochs, exact append outcome, durability across one failure domain, observation, retention) under LK's A-crash, A-store, A-loss(f) and A-domain. In default mode it is Kafka with a durable replicated topic (CAT LOG01, LOG03). | K1, K2, K5, K6, M3 |
| **A-obj** | The object store gives immutable puts, strongly consistent reads of a completed object, and one conditional write (compare-and-set) primitive (CAT STORE01, STORE04; SR "No reference authority"). Objects are lost only through a provider failure beyond its durability contract. | K6, K7 |
| **A-keys** | The key service destroys a key on command and never reveals a destroyed key. A stolen live key reveals its domain only. | K8, B3 |
| **A-auth** | Transport identity is authenticated (TLS/OIDC). The issuer of a credential is trusted for the scopes it signs. | H1 |
| **A-crypto** | SHA-256 and Ed25519 as in LK A-crypto. | B1, B2 |
| **A-clock(ε)** | Wall clocks are within ε of true time. Only **liveness** and **deadlines** may use this (lease expiry, erasure deadline, retry window). No engine safety theorem may use it. | K8 deadline, K9 window, K10, M2 |
| **A-sync** | Eventually, message delay and processing time are bounded. Liveness only. | K10, K7 liveness, H2 |

**Rule:** safety parts of K1–K9 use only A-node, A-log and A-obj, plus A-keys for K8.
A clock appears only in K8's deadline, K9's window and liveness.
This is stricter than today: MW §4.2 makes writer clock agreement (`sample_clock`) a precondition of `seal` (see OD-R2).

---

## 2. The guarantee list

Notation:
- `H` is a database's **effect history**: the sequence of resolved batches (effects plus outcome) in log order. In default mode it is the replica log; the Kafka source log is intake (`dev/doc/db.allium` header: "Source and replica are separate ordered streams"). In Multi it is the database's Logkeeper stream (MW §1).
- `H[1..c]` is the prefix through position `c`. A **cut** is a pair `(history id, c)`.
- `Ref(q, H[1..c])` is the reference evaluation: the Lean bitemporal semantics of query `q` over the fold of the prefix.

### Engine kernel (both modes, one implementation)

**K1. One serial history.** (safety)
- Each database incarnation has one totally ordered history `H`.
- Every batch in `H` is all-or-nothing at its position.
- Its outcome (commit or abort, conditional results and assertion failures) is the outcome of evaluating it against exactly `fold(H[1..p-1])`, in its own operation order.
- Every node that reports applied position `p` holds `fold(H[1..p])`.
- No position is ever rewritten or reused within an incarnation.

Assumptions: A-node, A-log.
Observers and needs:
- clients need serializable conditional writes (FVD A02, "two conditional withdrawals…" in VR design A);
- followers and auditors need one agreed state (CAT LOG09);
- TOUR claims "strictly serializable" (see K5 for the real-time half).

Owner: engine kernel (`tx`, `db`, `replication`).
Writer fencing is **not** a separate guarantee. It is the mechanism that K1's clause "evaluated against exactly the preceding prefix" forces whenever resolution happens before append: in Multi (MW W1) and in the default replica log (CAT LOG04–05).

Replaces: TX-1, TX-2, TX01–03, TX05, TX06, TX10, TX11, LOG01, LOG04–07, LOG09, CELL03, CELL06, S1, S5 (as a lemma: a writer cannot decide `p+1` before holding `fold(H[1..p])`), R-G3 (exactness half), MW I2–I3, CDC02.

**K2. Acknowledged means durable.** (safety)
- If a client receives a commit acknowledgement naming cut `(h, p)` and outcome `o`, then `H[p]` exists with outcome `o` in every future state of incarnation `h`, under A-log.
- A synchronous acknowledgement is sent only after the batch is applied, so a read with that token sees it (K5).
- An asynchronous acknowledgement promises only K2's durability; its outcome is learned via the token.

Observers: every writing client, and CDC sources that confirm upstream (CAT CDC04).
Owner: engine kernel, on the A-log contract.
Replaces: DUR-1 (acknowledgement half), SESS10, LOG03, S2 (durability half), R-G1 (inside the fault model), CDC04, FVD A03/A06 acknowledgement observations, SR "Certified decisions" first paragraph.

**K3. Answers are the reference bitemporal semantics.** (safety)
- A successful read of `q` at cut `c` returns exactly `Ref(q, H[1..c])`, under the query's system-time and valid-time selectors and its statement context (time zone, precision).
- `Ref` is the single bitemporal specification:
  - two independent axes;
  - half-open intervals and open bounds;
  - corrections scoped to their valid-time overlap;
  - DELETE and ERASE semantics;
  - per-entity isolation;
  - system time nondecreasing in position, ties broken by position and ordinal.
- A client-supplied system time must be strictly later than the preceding one, or the batch aborts (SR owner decisions).

Observers: every query client; auditors reconstructing past states.
Owner: engine kernel (`temporal`, `query`, `sql`, `expr`). `Ref` is a Lean definition (step 3).
Replaces: TIME-1, TIME01–12, TX09, the SR "Coordinates" paragraph (as the definition of system time, minus its clock-authority mechanism; see section 3), VAL01–10 and QRY01–10 (as correctness of `Ref`'s value and relational layer), FVD A04, A05.

**K4. Representation independence (deterministic indexing).** (safety)
- For a fixed cut, the answer does not depend on how the engine represents it.
- That covers:
  - which node, read tier or replica answers (holder, follower, checkpoint-only);
  - live versus persisted tries;
  - compaction state, including mid-publication;
  - pruning, metadata and statistics;
  - search and vector accelerators, and ranked early termination;
  - distributed fragmenting;
  - the storage format version.
- Missing or unreadable optional artefacts fall back to the same answer.

Observers:
- clients, who get routed anywhere (MW §4.12);
- operators, who run compaction and repair concurrently with reads;
- auditors comparing nodes.

Owner: engine kernel (`index`, `trie`, `columnar`, `format`, `query`, `search`, `maintenance`).
Proof shape: every representation `R` comes with an abstraction `⟦R⟧ = fold(H[1..c])`, and every operator refines `Ref` through it.
This one refinement law replaces most of CAT.
Replaces: COMPACT-1, FTS-1, FTS-2, SCAN01–SCAN09, IDX01–09, FMT01–03, FMT08, COMP01–11, FTS01–09, TIME11, VAL10, LOG09 (state equivalence half), CELL12 (fork reads), FVD A07, A10.
The byte-identical compactor output demanded by TOUR ("must produce byte-identical files") becomes a mechanism (COMP06) that K4 needs only if two compactors may publish the same name. See section 3, row 18.

**K5. Read basis: snapshots, tokens and freshness.** (safety)
- Every read, and every statement of a read transaction, evaluates at exactly one cut, fixed at admission (K3 then applies).
- **Lower bound.** A read carrying await token `t` (from a commit or an earlier read) gets a cut `≥ t`. A session's token advances with its own writes, so a session reads its own writes.
- **Fresh mode.** A read in fresh mode gets a cut `≥` every acknowledgement completed before the read was invoked, and `≥` every earlier completed fresh read. That is linearizable reads, and with K1 strict serializability (OD-R6).
- **Exact token.** A token `(h, c, selectors)` re-admitted later evaluates at the same cut and returns the same answer, or a definite refusal: `basis-unavailable` below the retention floor, `erased-under-view` (K8), unauthorized (H1), or wait/timeout for a future cut.
- **No substitution.** A token never silently evaluates at a different cut, and an erased winner is never replaced by an older value (SR "Historical read re-admission").
- The retention floor is monotone.

Observers: clients (pgwire and Flight sessions, cursors, pagination, multi-statement reads); downstream systems that pass tokens between services.
Owner: engine kernel. In Multi, fresh mode uses LK G5 `head(Linearizable)`.
Replaces: SNAP-1, SESS03, SESS04, SESS05, TX07, TX08, TX12 (candidate, adopted under OD-R6), SCAN07, SCAN10, SCAN11, R-G3 (linearizable half), the PRG owner decision "Read basis and resumption", SR "Certified decisions and fresh reads" second paragraph, FVD A01, A11.

**K6. Recovery is replay.** (safety)
After any set of compute-node crashes, the restarted database:
- reaches `fold(H[1..h])` for some `h ≥` every acknowledged position;
- produces the same answers (K3, K4) as a node that never crashed;
- does so whichever retained checkpoint it starts from (checkpoint plus suffix equals full replay).

A log trim never removes a position that no durable, readable checkpoint covers.
Recovery refuses rather than starting from an incomplete base.

Observers:
- operators, who restart, redeploy and scale to zero;
- clients, whose K2 acknowledgements must survive;
- auditors.

Owner: engine kernel (`replication`, `storage`, `db`). In Multi, also MW §4.3 C1–C4 over LK G6.
Replaces:
- DUR-1 (replay half), DUR-2 (as the observable; its binding list becomes the mechanism);
- S2, S3, S4, S5;
- LOG08, LOG10;
- STORE09, STORE10, STORE11;
- GC05, GC07, GC08;
- CELL09, R-G6 (same-history part), MW C1–C4, FVD A06.

**K7. Reclamation is invisible, and storage is bounded.** (safety + liveness)
- *Safety.* No admitted read, retained token above the floor, in-flight operation or recovery path ever fails because an object it needs was deleted. An object is deleted only when it is unreachable from every root: retained checkpoints, active holds and admitted reads.
- *Liveness* (A-sync, provider eventually succeeds): every object that becomes unreachable is eventually deleted. Storage converges to the reachable set plus bounded lag.

Observers:
- clients, who need no spurious "file not found";
- operators, who need bounded storage cost;
- the hosted platform, which bills storage.

Owner: engine kernel (`maintenance`, `storage`). The reference ledger implementation is per mode (SR "No reference authority").
Replaces:
- GC-1, GC-2 (as mechanism), LIVE-2;
- GC01–GC06;
- STORE03, STORE05–07;
- CELL13, COMP11, FTS09;
- PRG W1–W2 exit gates, FVD A08, A09.

**K8. Erasure.** (safety + deadline)
Once ERASE of entity set `E` commits at position `p`:
- **Fresh views.** Every view admitted at a cut `≥ p` shows no version of `E`, at any system time (TIME-2).
- **Earlier views.** A view admitted at a cut `< p` keeps its answers until the erasure deadline `D`, at most 120 s. After `D`, a read that needs erased material fails `erased-under-view`. It never substitutes an older version.
- **Physical erasure.** After `D` plus the declared physical bound, no storage class in the engine's erasure inventory can yield the erased bytes. That inventory covers logs, checkpoints, object versions, caches, replicas and receipts. Forks sharing the key domain are included; independent exports are not (SR owner decisions).
- Later writes to the same ID do not resurrect pre-erase versions.

Observers: data subjects and regulators, via the operator; auditors.
Owner: engine kernel for the logical and physical parts over A-keys.
Which keys and which exports are in a domain is decided once per domain (OD-R4).
Replaces: TIME-2, TIME07, TIME08, GC09, GC10, OPT-2, OPT-3 (fresh-view rows and scores, per the PRG owner decision), STORE12, SR owner decisions 4–6, PRG "Erasure versus admitted views", FVD A05.

**K9. Exactly-once retries.** (safety, with a window)
- A batch submitted with retry key `k` (scoped to database and principal) has at most one effect.
- A retry of the same body within window `W` returns the original outcome and cut.
- A different body under `k` returns `rtdb/idempotency-conflict`.
- After `W` the outcome is `unknown`, never a second effect that the key admitted.

Observers: every client on an unreliable network; the CDC adapter.
Owner: engine kernel. The receipt index is part of `fold`, so it survives recovery (K6) and trims.
Replaces: OPT-1, S7, R-G4, CAT TX11 (receipt half), FVD A12, SR "System state in user tables", PRG "Retry identities".

**K10. Definite outcomes, fail closed, and progress.** (safety + liveness)
- *Safety.*
  - Every request ends in exactly one of: success (K2, K3), a definite refusal (the request had no effect), or `unknown`, which arises only for a write whose acknowledgement was lost and which K9 then resolves.
  - A failed decode, a missing range, a regressed log head, a verification failure or a fence returns an error. It never returns a silently wrong answer or advances applied progress.
- *Liveness* (A-sync, a responsive log quorum, at least one healthy node): a submitted batch is decided, and a read at an available cut completes. Cancellation releases its resources without affecting other requests.

Observers: clients and operators. Critical infrastructure needs "wrong answer" to be impossible and "no answer" to be detectable.
Owner: engine kernel (`node`, `server`).
Replaces: LIVE-1, R-G7, LOG10, FMT04, FMT09, SESS07, API11, RES03, MW `rtdb/journal-regressed` (§4.8 "Detection").

### Multi (opt-in, same engine)

**M1. Databases are independent, and names are exact.** (safety)
- Each database in a Multi process has its own history (one Logkeeper stream per incarnation), its own fence, its own keys and its own failure.
- K1–K10 hold for each database regardless of what any other database does: load, faults, erasure, deletion.
- A name resolves to at most one live incarnation.
- A deleted or retired incarnation never accepts writes again, and its ID is never reused (LK G7, G8).
- A fork exposes exactly its parent's history at the fork cut, then evolves independently.

Observers: tenants; operators running many databases per process.
Owner: Multi (`multi`, `db/src/multi`, `directory`, root bindings).
Replaces: CELL01, CELL02, CELL12, CELL14, LOG11, LOG13, MW I1, MW A5/A9, CAT API03 (data half), API13 (candidate, adopted for data).

**M2. Location transparency.** (safety + liveness)
- K1–K10 hold across every placement change: holder move, park and unpark, writer takeover, keeper repair, ensemble reconfiguration and planned drain.
- No acknowledgement is lost and no token is invalidated by a move.
- *Liveness.* If the current writer is lost, a new writer serves within lease expiry plus replay time.

Observers: tenants, who should not see moves; operators, who move databases freely.
Owner: Multi.
Safety comes **only** from the journal fence (LK G2) plus K6. Leases, the directory and the gateway are liveness mechanisms (OD-R2).
Replaces: CELL04–CELL11, CELL15, R-G2, MW W1–W5 (as mechanism), MW §4.6 activation, §4.10 placement, RES07.

**M3. Loss beyond the fault model is declared, never silent.** (safety)
- If a database's log loses more than A-log allows, writes stop (fail closed).
- The database is either restored or continued only as an explicit **successor incarnation** from a verified cut `c` of the lost history, taken from a survivor certificate (LK G11) or a backup.
- The successor's history begins with exactly `H[1..c]`.
- The successor publicly declares `c` as the loss point. Every acknowledgement above `c` is reported `unknown`.
- No history is ever forked, rewound or reconstructed from a minority.

Observers: operators doing disaster recovery; clients needing to know which acknowledgements may be lost; auditors.
Owner: Multi recovery, over LK G1 and G11. In default mode the equivalent is only "fail closed" (Kafka beyond its replication contract is outside the guarantee: REC "survival with only Kafka and S3 is outside the current multi-mode guarantee").
Replaces: R-G1 (beyond-model half), R-G6 (successor half), REC S4, S6, MW §4.8 R1–R5 (as mechanism), LK A8.

### Hosted platform

**H1. Tenant isolation.** (safety)
- A request is bound to one authenticated principal.
- It can read or write only the databases and scopes its capability names.
- Answers it receives are a function of those databases only (no cross-tenant data or score leakage).

Observers: tenants; compliance.
Owner: hosted platform (gateway and issuers). The engine checks one opaque capability `(principal, database, mode, expiry)` at admission and nothing else.
Replaces: API01–API04, API12, API13 (data), SESS09, the `rtdb-v1.allium` `ManagedWorkload*` and `Independent*Issuer*` surface guarantees (which move out; section 3).

**H2. Fair share and idle cost.** (liveness and quantitative)
- Each database's admitted work progresses within its resource budget, regardless of other tenants' load.
- An idle database costs storage only: no periodic log writes or CPU beyond a declared bound.

Observers: tenants (latency); the operator (cost).
Owner: hosted platform, with engine hooks (budgets).
Replaces: RES01, RES02, RES04, RES10, RES11, RES12, MW §4.3 "object I/O budget".

### Bijection

**B1. Third-party verifiable history.** (safety)
- An auditor holding only the database's trust anchor can verify that a record with a given digest is at position `p` of incarnation `h`, and that any two verified cuts are prefix-consistent.
- Such proofs survive trims, moves and key rotation.

Observers: Bijection settlement; external auditors; counterparties.
Owner: Logkeeper (LK G10). RTDB adds only the record envelope (MW §4.11).
Multi only: default mode makes no such claim.
Replaces: R-G6 (proof half), MW I4, A6, §4.11, CAT LOG12.

**B2. A funded call happens at most once, with verifiable settlement.** (safety)
- An externally visible funded effect is dispatched at most once per authorization.
- Its occurrence or refusal is recorded in `H`.
- A third party can verify the settlement from B1 proofs plus quorum time attestation (LK G12).

Observers: Bijection's funding ledger and its counterparties.
Owner: **Bijection** (protocol), over K1 (conditional append at a fixed position), B1 and LK G12. The engine needs no timed-original concept (OD-R3).
Replaces: R-G5, LK A4, MW §4.9 "Timed Store", SR "System time as a physical clock" (receiver-funded part), SR "Placed receiver admission and decision".

**B3. Legal holds and custody domains.** (safety)
- Data under a legal hold is neither erased nor reclaimed until the hold is released by its authority.
- Every byte belongs to exactly one erasure domain, whose authority alone can destroy its keys.
- Release and destruction are auditable.

Observers: legal and compliance; the custody authority.
Owner: **Bijection policy**.
The engine contributes only two things: a hold is a K7 root, and an erasure domain is a K8 key domain. Bijection's authorization refuses ERASE of held data before it reaches the engine.
Replaces: SR "Shared bytes and independently erasable custody" (as policy), PRG "Forks", the `rtdb-v1.allium` custody guarantees and `dev/doc/rtdb-custody-release-handoff.md` (which move out).

### Coverage check

| Required topic | Guarantee |
| --- | --- |
| Snapshot reads and await tokens | K5 (with K3) |
| Durability of acknowledged transactions | K2, and M3 beyond the model |
| Deterministic indexing | K1 (state), K4 (representation) |
| Recovery | K6, M3 |
| Reclamation / GC | K7 |
| Bitemporal semantics | K3 |
| Erasure | K8, B3 |
| Compaction | K4 (safety), K7 (its garbage) |
| Writer fencing / activation | K1 (mechanism it forces), M2 |
| Hosted tenancy | H1, H2, M1 |
| Funding / settlement | B2 |
| Signed history | B1 |

### Kernel primitives these force (preview for step 1)

1. **`append_if(h, expected_head, batch)`**: fenced conditional append of a resolved batch. This is LK `seal`/`append` in Multi and the term-fenced replica log in default mode. It serves K1, K2, M2 and B2.
2. **`fold(state, batch) → state`**: total and deterministic, including the receipt index and erase effects. It serves K1, K6, K8 (logical) and K9.
3. **`eval(q, cut)`**, refining `Ref(q, fold*(H[1..c]))` through a representation abstraction `⟦·⟧`. It serves K3, K4 and K5.
4. **`publish(obj)` / `reclaim(obj)`**, with reclaim allowed only when `obj ∉ reach(roots)`. Roots are the retained checkpoints, holds and admitted reads, ordered against new references by one conditional write. It serves K6 and K7.
5. **`destroy(domain_key)`**: the only physical-erasure step. Everything is encrypted under per-publication keys within a domain (SR "Shared bytes…"). It serves K8.

Everything else is an adapter (frontends, CDC), a policy (budgets, leases), or out of the engine.

---

## 3. Mechanisms with no forcing guarantee: delete or move out

Verdicts:
- **Delete**: no guarantee needs it.
- **Move**: it serves a guarantee owned by another layer; the destination is named.
- **Fold**: merged into a kept primitive.
- **Mechanism**: kept, but no longer stated as a guarantee.

Rows marked ⚑ touch the Codex lane's territory: `server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, node, recovery, lineage and settlement.

| # | Concept / mechanism (where) | Forcing guarantee? | Verdict |
| --- | --- | --- | --- |
| 1 | **Custody** as an engine concept: custody authority, `ReserveReviewedCustodyPlacement`, `LandCustodyBranch`, carrier reads, Original authority, inherited custody (`dev/doc/rtdb-custody-release-handoff.md`, `dev/doc/rtdb-v1.allium` header) | Only K8/B3 need "one erasure domain per byte". Reviewed placement, release evidence and carrier reads are Bijection application semantics. | **Fold** into key domains (primitive 5). **Move** the placement and release protocols to Bijection, over guarded SQL or `rtdb.store.v1`. ⚑ |
| 2 | **Residence / residence ledger** (SR "No reference authority"; MW §4.12 "residence") | K7 needs one linearizable ordering of deletion against new references. "Residence" as a placement state is Multi liveness. | **Mechanism**: rename it the *reference ledger* of K7. Placement residency stays in Multi as a cost/liveness state, not a guarantee. ⚑ |
| 3 | **Holds**: `Hold`/`Unhold` (MW §4.4), `Pin`/`Unpin`, `StoreHold`, checkpoint pins (`db.allium` header), residence holds, recovery custody holds | K7 needs roots. Four record families express one root. | **Fold** into one `Hold { id, root: cut-range ∣ manifest, until }` record, interpreted by both journal trim (T2) and object reclamation. **Move** legal holds to B3 policy. ⚑ |
| 4 | **Read leases** (`storage/src/read_lease.rs`; PRG W1 "Already in place") | K7 safety needs reads registered as roots until drained. A lease with a wall-clock deadline is a weaker, clock-dependent substitute. | **Delete**: use drain-released holds (PRG "Reader lifetime" already plans this). |
| 5 | **`garbage_lifetime` / garbage window** (`rust/crates/maintenance/src/gc.rs:21-35`, default 24 h) | SR deletes it, but the code reinstated it (PRG W1 item 4: "retention switched to XTDB's garbage window"). K7 is satisfied by reachability, not by time. | **Delete** (SR already decided it). Spec and code currently disagree. |
| 6 | **Writer leases and clock agreement** (`sample_clock` before `seal`, MW §4.2 "Clock agreement"; LK G12 use 1) | Safety needs the journal fence only (LK G2). A fast-clock takeover just fences the old writer, who withdraws: liveness churn, not a violation. | **Mechanism, liveness only.** Keep `Lease`/`WriterRelease`. Drop clock agreement as a precondition of `seal` (OD-R2). ⚑ |
| 7 | **Serving grants / permits** (MW W3 `authorize_mutation`, "three-second application writer grant", `HOLDER_WINDOW`) | Once fresh reads confirm on a quorum (MW §4.5), no read relies on a grant, and writes rely on the fence. | **Delete** as safety premises. At most, keep one liveness hint (OD-R2). ⚑ |
| 8 | **Managed workload grants / OIDC issuers** (`dev/doc/rtdb-managed-workload-grants.adoc`; `rtdb-v1.allium` `ManagedWorkloadCreate`, `IndependentManagedWorkloadIssuers`, `IndependentScopedAudienceIssuer`, `ManagedWorkloadAssignment`) | H1 needs one capability check. Issuer topology, client-ID prefixes and assignment authority points are platform identity. | **Move** to the hosted gateway. The engine verifies one capability. ⚑ |
| 9 | **Receipts**: provisional intake receipts, placed append receipts, disposal receipts, close receipts and custody receipts (SR "Placed serving and search"; MW §4.12) | K2 and K5 need one thing: an acknowledgement is a cut plus an outcome, and that cut is the await token. K9 needs the receipt index in `fold`. | **Fold**: one receipt = `(h, p, outcome digest)`, identical to the token. **Delete** provisional receipts (an async submit returns the cut once K2 holds). Disposal and close receipts move to ops audit (B3). |
| 10 | **Salvage-specific types** (`SalvagedBackup`, MW §4.8) beside `PortableBackup` | M3 needs "install a verified cut". The source (survivor or backup) is a parameter. | **Fold** into one `VerifiedCut` install path (MW §4.8 already converges both on `VerifiedBackup`). Salvage itself stays in Logkeeper (LK G11). ⚑ |
| 11 | **Portable cuts / placed SQL tokens** binding "original owner, partition position, physical generation, historical cap and clock interpretation" (SR owner decision 3) | K4 makes answers independent of physical generation and owner. A token needs only `(h, c, selectors)`. | **Delete** the extra fields (OD-R1). |
| 12 | **Timed Store**: `append_timed_original`, `TimedOriginal`, `Leaf.timing`, the receiver certificate, `order_timed_store` (MW §4.9) | B2 is Bijection's guarantee. LK OD-1(d) already moves time out of the journal kernel. | **Move** to a Bijection Store adapter over `append_if` at `c+1`/`c+2` plus LK G12 `stamp` (OD-R3). ⚑ |
| 13 | **Funded appointments** (`dev/doc/rtdb-managed-funded-appointment.md`: legacy; fresh requests already refused with `rtdb/funding-kernel-unavailable`) | Not forced: "The Bijection Kernel owns live funding through its `sys.slots` ledger". | **Delete** (OD-R10). ⚑ (settlement) |
| 14 | **Installed decision clock / clock authority / certified clock observation** for receipt deadlines, expiry and collection (SR "Coordinates", "System time as a physical clock") | K9's window can be measured in system time of `H` (K3), which is already monotone in position. K7 uses no time. | **Delete** the separate clock domain (OD-R7). Acceptance-relative periods and receiver observations move with B2. ⚑ |
| 15 | **Owned writer fences and handoffs**: `seal-unused-writer`, `move-owned-holding`, `settle-owned-holding`, `quiesce-owned-writer`, `rtdb.store.v1.HandoffWriter` (MW §4.12) | M2 safety is the journal fence. These add proofs of empty manifests for fleet retirement and Bijection writer identity. | **Move**: fleet drain goes to the hosted platform (liveness); Store writer handoff goes to Bijection. **Delete** their safety claims. ⚑ |
| 16 | **Activation control stream with an operation index, route queue and relocation** (MW §4.6 "History") | M1 needs name → incarnation, and M3 needs a declared successor. Both are one conditional append on the root stream. | **Fold** into root bindings. The route queue and operation index move to the hosted operator (OD-R11). ⚑ |
| 17 | **Store watch history trim rule T3** (MW §4.4) | Store watches belong to Bijection's Store surface. | **Move** to Bijection as a `Hold` root (row 3). ⚑ |
| 18 | **Byte-identical compactor output** (TOUR; CAT COMP06) | K4 needs determinism only if two compactors can publish the same object name. Epoch-qualified physical names (SR increment 3) plus single publication make it unnecessary for safety. | **Mechanism, optional.** Keep only where idempotent retry by name relies on it. |
| 19 | **Source/replica split in default mode** (`db.allium`) | The owner keeps the Kafka/XTDB-style default. K1 is stated on the replica (effect) history. | **Keep, as intake only.** No guarantee mentions the source log. |
| 20 | **CDC adapters** (CAT CDC01–12), **frontend protocols** (API05–API10, API14) and **Kafka Connect transforms** | They serve K2 (CDC04) and K10 at the edge, but are not kernel laws. | **Move** to a named *adapter layer*: each adapter must refine K2, K5 and K10. Not kernel proofs. |
| 21 | **Resource accounting** (RES01–RES12) | H2 is hosted. | **Move** to the runtime/hosted layer. |
| 22 | **Default erasure sealed-Kafka key admission, sealed Local enrollment, Classic/v1 shared fold** (`db.allium` header, `dev/doc/rtdb-default-erasure-inventory.md`) | K8 needs one physical step: key destruction over an inventory. Most of the header describes two coexisting write paths (Classic and v1). | **Fold** into primitive 5. Delete the Classic/v1 dual path after cutover. Owner: engine, but this is a large deletion that needs its own step-1 audit. |
| 23 | **Multi verifier extras**: `verified_failure_domains`, `verified_ensemble`, `trim_with_bookmark`, `open_keyed` (MW §2.1) | LK section 4 rows 4, 5, 9 and 10 delete or move these. | Follow LK OD-5, OD-6 and OD-7. ⚑ |
| 24 | **Hold-free attestation identities and `Commissioned` scope checks** (MW §4.4, §4.7) | M1 needs the scope bound into the incarnation. B1 anchors it. | **Mechanism**: keep `Commissioned` at LSN 1. The attester is just a B1 verifier. |

---

## 4. Owner decisions

Each changes an existing stated guarantee or owner decision.

**OD-R1. Token shape.** It changes SR owner decision 3 ("A placed SQL token seals the original owner, partition position, physical generation, historical cap and clock interpretation").
- Options:
  - (a) keep the current shape;
  - (b) token = `(history id, position, selectors)`, with physical facts derived at admission.
- **Recommend (b).** K4 makes physical generation unobservable. The owner and clock interpretation are functions of `(h, c)` through `fold`.

**OD-R2. Leases and clocks are liveness only.** It changes MW §4.2 "Clock agreement" and W3, and the hosted serving grants.
- Options:
  - (a) keep clock agreement and grants as safety preconditions;
  - (b) the journal fence is the only write-safety mechanism; leases decide who tries to write; fresh reads confirm on a quorum.
- **Recommend (b).**
- Cost: the bound on system-time skew across takeovers becomes a deployment parameter (A-clock), not a checked precondition. K3 still guarantees monotone system time.

**OD-R3. The timed Store leaves the engine.** It changes MW §4.9 and LK A4, and aligns with LK OD-1(d).
- Options:
  - (a) keep timed originals in RTDB;
  - (b) make it a Bijection Store adapter over `append_if` plus `stamp`.
- **Recommend (b).** The engine then has no clock in any safety law.
- This needs Bijection's agreement to the `f+1` stamp premise (LK OD-1).

**OD-R4. Custody becomes key domains.**
- It keeps the PRG "Forks" outcome, but moves custody placement, release and carrier protocols out of the engine surface (`rtdb-v1.allium`).
- **Recommend:** the engine keeps the per-publication keys and domain-scoped key grants that SR already specifies. Everything else goes to Bijection.

**OD-R5. One hold primitive.** It changes the MW §4.1 records (`Hold`, `Pin`, `StoreHold`) and the PRG "Reader lifetime" outcome.
- **Recommend** one durable `Hold` record plus drain-released in-memory read holds. Legal holds are B3 policy.

**OD-R6. Adopt strict serializability for fresh mode.**
- This strengthens TX12 from candidate to guarantee, and makes TOUR's claim true by statement.
- Options:
  - (a) causal only;
  - (b) causal by default, fresh (linearizable) on request;
  - (c) fresh by default.
- **Recommend (b).** It is the strongest guarantee whose cost (a quorum `head`) is paid only by those who ask.

**OD-R7. The retry window is measured in history time.** It changes SR "Receipt deadlines use the installed decision clock".
- **Recommend:** `W` is measured in the system time of `H`, which is monotone and replicated. No separate clock domain.

**OD-R8. Physical generation never appears in client-visible errors or tokens.** Follows from OD-R1. **Recommend.**

**OD-R9. M3 loss wording.** It changes R-G1 "about the last commit window".
- **Recommend** LK OD-8(a): "declared; bounded by the newest survivor certificate or backup".

**OD-R10. Delete the legacy funded-appointment receipts.**
- Options:
  - (a) keep read-only `TxStatus` for existing appointments;
  - (b) delete under hard cutover.
- **Recommend (b)** if no production appointment remains. Otherwise (a) until the last receipt's window ends, then delete.

**OD-R11. The hosted operation index and route queue leave the activation stream.** It changes MW §4.6 "History".
- **Recommend:** the root and control streams carry only bindings and successor declarations (M1, M3). The operator's work queue lives in the hosted platform.

---

## 5. Verification consolidation (toward one Lean hierarchy plus Verus)

Today there are eight tools: Lean (93 files), Verus (211 files across about 75 areas), TLA (97 models), and one model each in Alloy, Maude and mCRL2, plus HyperLTL (3 files) and SMT (4 files).
Source: `git ls-tree origin/main verification/*`.

**Lean hierarchy** (one per guarantee group; existing files fold in):
- `Rtdb.Ref`. K3: `History.lean`, `SystemTime.lean`, `ExactTemporalCut.lean`, `Ceiling.lean`, `TypeJoin.lean`, `OuterJoin.lean`.
- `Rtdb.Fold`. K1, K9: `ReplicaPrefix.lean`, `StagedPrefix.lean`, `ReadBack*.lean`, `ObservedClockAndRetry.lean` (retry half).
- `Rtdb.Repr`. K4, as one refinement relation `⟦·⟧`:
  - `Compaction*.lean`, `MemoryTrie.lean`, `LeafRuns.lean`;
  - `PartitionedTopK.lean`, `SearchWindows.lean`, `SearchMemberBounds.lean`;
  - `DelegatedScan.lean`, `IidByteOrder.lean`, `RunEncoding.lean`.
- `Rtdb.Basis`. K5: `BasisTokens.lean`, `ProgressWait.lean`, `LimitOpen.lean`.
- `Rtdb.Recovery`. K6: `CheckpointReplayClosure.lean`, `CheckpointDiscovery.lean`, `PublishedCheckpoint.lean`, `CatalogRecovery.lean`.
- `Rtdb.Reclaim`. K7: `ReaderRetention.lean`, `ReaderReclamationMinimality.lean`, `GenerationRetention.lean`, `MonotoneReferenceManifest.lean`, `ReferenceReadDisposal.lean`.
- `Rtdb.Erase`. K8: new; today it exists only as TLA (`ErasureCustody.tla`, `CaptureKeyRevocation.tla`).
- `Rtdb.Multi`. M1–M3: imports LK `Kernel`/`Attest` as the A-log axioms; `RecoveryCustodyHandoff.lean` is reduced to M3.

**Retire / port:**
- **Alloy** `Reclamation.als` → port to `Rtdb.Reclaim`, then retire.
- **Maude** `Resolution.maude` → port to `Rtdb.Fold` (it overlaps `Resolution.tla`), then retire.
- **mCRL2** `CheckpointDiscovery.mcrl2` → retire. It is covered by `CheckpointDiscovery.lean` and Verus `checkpoint_discovery`.
- **HyperLTL** `CheckpointRecovery.*` → retire. K4 and K6 determinism is a functional theorem in Lean (`fold` is a function), so it needs no hyperproperty checker.
- **SMT** `rank-*.smt2` → port to `PartitionedTopK.lean`, and keep the Verus `rank_cutoff` link. `residence-clock-margin.smt2` → delete with OD-R2 and row 5.
- **TLA:**
  - Keep for bounded exploration of K7 races (`CollectorTurnover`, `ReaderIO`, `ReclamationAuthority`, `CompactionGroup`) and M2 takeover.
  - Retire models of deleted mechanisms: `ReadCurrencyAnchor` (PRG already calls it historical), `LeaseAdmission`, `WriterClockLease`, `RenewedResidenceHold`.
  - Move the owned, placed and funded ones to Bijection: `PlacedReceiverSlots`, `PlacedAttemptOutcome`, `FundedRecoveryEndgame`, `AudienceWriterHandoff`, `OwnedRetirementAuthorization`.
  - Confirm each in step 1.
- **Verus:**
  - Keep the areas over kept code, linking their specs to the Lean definitions above.
  - Candidates to delete or move with section 3: `read_lease`, `owned_flight_decision`, `owned_change_group`, `hosted_store_read_clock`, `receiver_clock`, `guarded_append_sample`, `store_append_*`, and `retained_watch_*` (Bijection Store). ⚑ for the hosted and replay areas.

---

## 6. Repository facts noticed while grounding

- **Garbage window.** SR lists `garbage_lifetime` under "Deleted", but `rust/crates/maintenance/src/gc.rs:21-35` uses it (24 h default), and PRG W1 item 4 records that retention "switched to XTDB's garbage window". The spec and the code disagree; K7 sides with SR.
- **Catalog baseline.** CAT's baseline is `e86af7f12`, and some of its IDs describe deleted subsystems. LOG11 and LOG13 concern shared-journal segment compaction from the deleted classic logkeeper (MW §1: `rtdb-logkeeper` is deleted).
- **LK verbs still in MW.** MW §2.1 still lists `trim_with_bookmark`, `open_keyed`, `append_timed_original` and the `consistency` verb, which LK's converged list deletes or moves (LK OD-1, OD-6, OD-7, row 13).
- **`rtdb-v1.allium` scope.** The "stateless consumer surface" now carries managed-issuer and custody guarantees. That is the clearest leak of platform concerns into the engine surface.
- **Recovery properties.** REC S1–S7 already split cleanly into K1 (S1), K2/K6 (S2–S5), M3 (S4, S6) and K9 (S7).

---

## 7. Traceability (old → new)

| Old | New |
| --- | --- |
| TX-1, TX-2, TX01–06, TX10–11, LOG01, LOG04–07, LOG09, S1, S5, CELL03, CELL06 | K1 |
| DUR-1 (acknowledgement), SESS10, LOG03, S2, CDC04, R-G1 (in model) | K2 |
| TIME-1, TIME01–12, TX09, VAL*, QRY* | K3 |
| COMPACT-1, FTS-1/2, FTS01–09, SCAN01–09, IDX*, COMP*, FMT01–03/08 | K4 |
| SNAP-1, SESS03–05, TX07–08, TX12, SCAN07/10/11, R-G3 | K5 |
| DUR-1 (replay), DUR-2, S2–S5, LOG08, LOG10, STORE09–11, GC05/07/08, CELL09 | K6 |
| GC-1, GC-2, LIVE-2, GC01–06, STORE03/05–07, CELL13, COMP11 | K7 |
| TIME-2, TIME07–08, GC09–10, OPT-2, OPT-3, STORE12 | K8 |
| OPT-1, S7, R-G4 | K9 |
| LIVE-1, R-G7, FMT04/09, SESS07, API11, RES03 | K10 |
| CELL01–02, CELL12, CELL14, LOG11, LOG13, I1, API03 | M1 |
| CELL04–11, CELL15, R-G2, W1–W5, RES07 | M2 |
| R-G1 (beyond model), R-G6 (successor), S4, S6, R1–R5, LK A8 | M3 |
| API01–04, API12, API13, SESS09 | H1 |
| RES01–02, RES04, RES10–12 | H2 |
| I4, A6, LOG12, R-G6 (proof) | B1 |
| R-G5, A4, MW §4.9 | B2 |
| custody guarantees, PRG "Forks" (policy half) | B3 |
| SESS01–02, SESS06, SESS08, API05–10, API14 | adapter layer (refines K5, K10) |
| CDC01–03, CDC05–12 | adapter layer (refines K2, K5) |
| RES05–06, RES08–09 | runtime layer, not guarantees |
| STORE01–02, STORE04, STORE08 | A-obj (assumption and provider refinement) |
| FMT05–07 | K4 (format fidelity is representation) |
