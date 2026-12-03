# RTDB step 0: the guarantee list (converged)

> **Historical names.** This document predates the EG-W3 cutover.
> `format/src/certified_checkpoint.rs`, `replay_order::admits_checkpoint` and `collect_recovery_file` no longer exist: the block catalog and its checkpoints went in d90bf7cfbc and 8075cc1083, and storage collection is now reachability through `DomainStorage::collect`.
> Passages that name them describe the design as it was planned, not current code; the Verus area `certified_checkpoint` survives over `replication/src/catalog_cut.rs`.

2026-12-02. RTDB snapshot: `origin/main` `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`.
Nothing was built or run.

This document converges three independent drafts:

| Key | Draft | Lens |
| --- | --- | --- |
| **M** | `drafts/00-guarantees-minimal.md` (K1–K10, M1–M3, H1–H2, B1–B3, OD-R1–R11) | minimal kernel |
| **C** | `drafts/00-guarantees-consumer.md` (E1–E11, M1, H1–H2, B1–B3, D1–D24, U1–U10, OD-1–12) | what each party observes |
| **P** | `drafts/00-guarantees-proof.md` (E1–E11, M1–M3, H1, B1–B2, OD-1–11) | one Lean reference object |

Draft IDs are written with their key, for example **M·K7**, **C·E3**, **P·E5**.
Where all three agree, the text is adopted without comment.
Every disagreement is decided on the merits in section 5 (**DEC-n**).
Claims that the drafts made about the repository were re-checked; section 9 lists what the check found, including two places where a draft was wrong.

Logkeeper's converged step 0 is `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/00-guarantees.md`, cited as **LK G1–G14** and **LK OD-n**.
`2-takeover.md` does not exist yet, so nothing here depends on it.
RTDB's Multi guarantee matrix (`dev/doc/rtdb-multi-writer-driven.md` §5) is written **R-G1 … R-G7**, as LK does.

Source abbreviations (all at `origin/main`):

| Short | Path |
| --- | --- |
| **SR** | `dev/doc/structural-redesign.adoc` (owner decisions; Coordinates; GC-1, GC-2, DUR-2, LIVE-2; Mechanisms table; increments; "Certified decisions and fresh reads") |
| **FV** | `dev/doc/rtdb-formal-verification-design.adoc` (TX-1/2, SNAP-1, TIME-1/2, DUR-1/2, COMPACT-1, GC-1/2, FTS-1/2, LIVE-1/2, OPT-1–3) |
| **CAT** | `dev/doc/rtdb-engine-proof-properties.md` (TIME, VAL, QRY, SCAN, SESS, TX, LOG, IDX, FMT, COMP, GC, CELL, STORE, CDC, API, RES, FTS, COMPAT) |
| **REC** | `dev/doc/rtdb-recovery-properties.md` (S1–S7, progress) |
| **MW** | `dev/doc/rtdb-multi-writer-driven.md` (§0 decisions, §4 features, §5 matrix, §6 boundary) |
| **TXA** | `dev/doc/tx.allium` |
| **DBA** | `dev/doc/db.allium` |
| **V1A** | `dev/doc/rtdb-v1.allium` |
| **OBS** | `dev/doc/ordered-bytes-store.adoc` (`rtdb.store.v1`) |
| **TOUR** | `dev/doc/high-level-tour.adoc` |
| **PRG** | `verification/PROGRAMME.md` (owner decisions table, W1–W9) |
| **VR** | `verification/README.adoc` |
| **RR** | `verification/redesign/README.md` and `R4`–`R9` |

---

## 0. The answer in one paragraph

VR's opening states the reference the whole engine refines: "an ordered history of complete batches and a captured read admission".
Every guarantee below is an observation about that one object: a history `H` of resolved batches, a pure `Fold`, a pure `Resolve`, and a reference evaluator `Ref`.
That gives **22 guarantees**: 14 engine-kernel guarantees shared by the Kafka/XTDB-style default mode and Multi, 4 Multi, 2 hosted platform and 2 Bijection.
About 230 IDs in SR, FV, CAT, REC and MW map onto them (section 10).
All three drafts reached the same three findings, which this list adopts:
1. **Writer fencing is a mechanism, not a guarantee.** No client observes a writer; clients observe one history (G1) and durable acknowledgements (G3). The journal fence is the only safety fence; leases, grants and clock agreement are liveness (OD-1, OD-2).
2. **Most current guarantee text states mechanisms.** GC-2, DUR-2 and LIVE-2 name grants, provider versions and certificates. They become proof obligations under G6, G7 and G8.
3. **Platform concepts sit in the engine.** Funding, timed originals, receiver clocks, custody placement, owned worlds, managed-workload issuers and Store writer claims move out to named layers (section 6).

---

## 1. Assumptions (one fault and trust model)

| ID | Assumption | Used by |
| --- | --- | --- |
| **A-node** | Compute nodes (writers, followers, gateways, compactors, collectors, installers) crash, restart, pause, run concurrently and run stale. The whole compute fleet may vanish together, and replacements start with empty caches (REC "Failure model"). Messages may be lost, duplicated, reordered or delayed. Nodes follow the protocol: no Byzantine compute. | all |
| **A-log(mode)** | The ordering substrate meets its contract. **Multi:** Logkeeper LK G1–G8 under LK A-crash, A-store, A-loss(f), A-domain; LK G10–G11 add LK A-keys and A-crypto. **Default:** the replica log is a durable, single-partition, totally ordered Kafka topic under the configured replication and retention (CAT LOG01, LOG03), and term claims in that log elect the leader (TOUR "Leader election and handover"). | G1, G3, G5, G8, G9, G16–G18 |
| **A-obj** | Object storage gives create-once immutable puts, full reads of a completed object, and one conditional-write primitive (CAT STORE01, STORE04; SR "No reference authority"). An object disappears only by an explicit delete of its exact identity, or by a provider failure beyond its durability contract. Listings may be stale or incomplete (FV DUR-2 acceptance, "omitted listing entry"). | G3, G6–G8, G12 |
| **A-keys** | The key service releases a key only to authorized holders, destroys a key on command, and never reveals a destroyed key. The AEAD is secure. This holds for KMS, FileKms and the vaults alike (SR increments 6–7; `rust/crates/crypt`). | G11, G12, G22 |
| **A-crypto** | SHA-256 and Ed25519 as in LK A-crypto. | G18, G21 |
| **A-auth** | Transport authenticates principals (mTLS, OIDC). A credential's scopes are what its issuer signed. | G10, G19 |
| **A-det** | `Resolve`, `Apply` and every codec are deterministic for a fixed codec version. | G2, G4, G8 |
| **A-clock(ε)** | Clocks are within ε of true time. Allowed **only** in: G1's accuracy clause (system time near wall time), deadlines (G10 window, G11/G12 erasure deadline, G21 cutoff via LK G12) and liveness (leases, hold expiry). **No safety theorem of G1–G9 or G13–G18 may use it.** | G1 (accuracy), G10, G11, G12, G14, G21 |
| **A-sync** | Liveness only: eventually, delays are bounded and enabled work is scheduled fairly. | G7, G14, G17 (liveness), G20 |

**Supported fault model** `F(mode)`: A-node plus the substrate's loss bound.
In Multi that is the loss of any `f` keepers of an ensemble or any one zone (LK G4); in default mode, the configured Kafka replication bound plus A-obj.
A loss outside `F(mode)` is never silent: it is G9's event.

**Proof rule.** G2 and G4 use no fault assumption beyond A-det: they are properties of pure functions.
G1, G3, G5, G8 add A-node and A-log; G6–G8 add A-obj; G11, G12 add A-keys; deadlines add A-clock; liveness adds A-sync.
This is stricter than today: MW §4.2 makes writer clock agreement a precondition of `seal`, and OD-2 removes it.

---

## 2. Notation (the one reference object)

- A database **incarnation** `d` has one committed history `H_d = b_1 … b_n` (in default mode, the replica log; the Kafka source log is intake only, DBA header "Source and replica are separate ordered streams"; in Multi, the incarnation's Logkeeper stream, MW §3).
- A batch `b_i` carries its ordered operations, its outcome (commit or abort, with conditional results and assertion failures), its system time `t_i`, and its retry identity if any.
- A **cut** is `(d, c)`; `H_d[..c]` is the prefix through position `c`.
- `Fold = foldl Apply`, with `Apply : State → Batch → State` total and deterministic. `State` includes the retry-receipt index and erase effects.
- `Resolve : State → Request → Batch` is the pure decision function (FV `EligibleResolution`).
- `Ref(q, s, ctx)` is the bitemporal reference evaluator over state `s` with statement context `ctx` (parameters, time zone, query clock, system-time and valid-time selectors). FV "Point and range answers" fixes its interface (`Admit`, `ResolvePoint`, `ResolveRange`, `Observe`).
- `ack(d, p, o)` is a commit acknowledgement naming position `p` and outcome `o`: a synchronous commit reply, an awaited submission, or a Store `Append` reply.
- A **definite refusal** is an error after which the client knows the request had no effect. **`unknown`** is an outcome the client resolves with a status lookup (G10).

---

## 3. The guarantees

Each entry gives: statement, assumptions, observers and the need they rely on, owning layer, replaced IDs, and the draft entries merged into it.

### 3.1 Engine kernel (both modes, one implementation)

**G1. One serial history, with recorded system time.** *(safety)*
1. Each incarnation `d` has one committed sequence `H_d`. Every node serving `d` (writer, follower, cold reader, recovered replica) only ever applies a prefix of `H_d`, and a node reporting applied position `p` holds `Fold(H_d[..p])`.
2. A batch enters `H_d` whole, at one position, or not at all. Refused, aborted, private, staged, displaced-term or duplicate records never change a served prefix.
3. A committed position is never rewritten, rewound or reused within an incarnation. A node that observes a regression stops serving `d` (`rtdb/journal-regressed`, MW §4.8 "Detection").
4. **System time.** `t_i` is recorded in `b_i` and never re-sampled by replicas, replay or recovery. It **strictly increases** with position (OD-4): an automatic assignment is `max(observation, t_{i-1} + 1 tick)`; a client-supplied time is admitted only if it is `> t_{i-1}` and may lead the append observation, otherwise the batch aborts. `CURRENT_TIMESTAMP` uses the recorded query or transaction clock. *Accuracy* (quality, uses A-clock): with no client override, `|t_i − true time at commit| ≤ ε`; no other law depends on it.

- Assumptions: A-node, A-log. Clause 4 accuracy adds A-clock.
- Observers: every client (TOUR: XTDB is "strictly serializable", "updates to entities appear to have a total ordering"); followers and auditors who need one agreed state (CAT LOG09); time-travel queries (`FOR SYSTEM_TIME AS OF`).
- Owner: engine kernel (`tx`, `db`, `replication`). Instantiated by LK G1–G2 in Multi and by the term-fenced replica log in default mode.
- Replaces: FV TX-1; CAT TX01, TX05, TX09, LOG01, LOG04–LOG07 (as mechanism), LOG09; REC S1; MW W2, I2, I3; R-G3 "one record per position"; SR Coordinates (ordering and time paragraphs) and owner decisions 1–2; PRG "Future system time"; CAT CDC02 (import atomicity); Verus `system_time` (restated around clause 4).
- Merges: M·K1 (history half), M·K3 (time clause); C·E1, C·E6; P·E1.

**G2. Serializable decisions.** *(safety)*
Every committed batch equals `Resolve(Fold(H_d[..p−1]), request)`, evaluated with the batch's own earlier operations in their original order.
Its predicate reads, conditional writes, `ASSERT`s and Store conflict ranges see exactly the committed predecessor state.
An aborted batch changes no state except its own recorded outcome.

- Assumptions: A-det only (a property of `Resolve` and `Fold`). That `p−1` is really the predecessor is G1's job.
- Observers: clients ("two conditional increments produce the outcome of two serialized increments", FV TX-2 acceptance; VR design A's two conditional withdrawals); Bijection's Store `Append` conflict check (OBS); funded calls (G21).
- Owner: engine kernel (`tx` resolver).
- Replaces: FV TX-2, `EligibleResolution`; CAT TX02–TX04, TX10; Maude `Resolution.maude` (as a property).
- Merges: M·K1 (decision half); C·E1; P·E2.1.

**G3. Acknowledged means durable.** *(safety)*
1. If `ack(d, p, o)` was sent, then `H_d[p]` exists with outcome `o` in every history any node serves or recovers for `d` afterwards, for faults within `F(mode)`.
2. A synchronous acknowledgement is sent only after the outcome is durable **and applied**, so a read carrying its token sees it (G5). The reply never claims more than happened.
3. An asynchronous receipt (`COMMIT ASYNC`, `submitTx`) is **not** an acknowledgement: it names an attempt, gives no causal bound, may be lost with its holder, and is resolved by status lookup (G10).
4. Beyond `F(mode)`, G9 applies: writes stop, or the loss is declared.

- Assumptions: A-node, A-log (Multi: LK G3, G4; default: Kafka replication), A-obj for checkpointed prefixes.
- Observers: every writing client ("whether any allowed loss of compute can make a synchronous commit unrecoverable", REC's first question); CDC adapters that confirm upstream (CAT CDC04); Bijection (MW §1 "Bijection").
- Owner: engine kernel, over the journal port. The fault-model clause is the journal's: Kafka, or LK G1–G4.
- Replaces: FV DUR-1 (acknowledgement half), `RecoverableAcknowledgement`; CAT SESS10, TX06, LOG03, CDC04 (as the adapter's premise); REC S2 (durability half); R-G1 (in-model half); R-G7 "nothing is acknowledged without the journal's acknowledgement"; SR "Certified decisions" first paragraph (observable half); multi Lean `compose/NativeAcknowledgement`.
- Merges: M·K2; C·E2; P·E4.

**G4. Answers are the reference answers, in every representation.** *(safety: bitemporal semantics, deterministic indexing, compaction, search)*
A successful answer to `q` admitted at cut `(d, c)` equals `Ref(q, Fold(H_d[..c]), ctx)`, with erasures applied per G11.
The equality holds whichever node, tier or representation answers it:
- writer, follower, checkpoint-only reader, recovered successor, fork child at an inherited cut;
- live index, L0, compacted tries, caches; before, during and after compaction, collection or artefact changes; with any optional artefact missing (fallback gives the same answer);
- pruning, statistics, delegated or partitioned scans, search and vector accelerators, ranked early termination;
- any supported codec or format version; any frontend (pgwire, Flight SQL, ADBC, embedded);
- either mode.

`Ref` fixes the semantics once: two independent time axes; half-open intervals and endpoint conventions; PUT, DELETE and ERASE precedence by `(position, ordinal)`; correction scope; per-entity isolation; an erased winner masks and never exposes an older version; no resurrection after reinsertion; value, type and SQL semantics.
Determinism of the **answer** is the guarantee. Byte-identical files are not (section 6, row 22).

- Assumptions: A-det; A-obj for the bytes read.
- Observers: every query client; auditors comparing nodes or re-running history; operators ("queries will return correct results without [compaction]", TOUR lifecycle step 3); clients routed anywhere (MW §4.12).
- Owner: engine kernel (`query`, `sql`, `expr`, `index`, `trie`, `columnar`, `format`, `maintenance`, search). Frontend protocol state machines and full SQL conformance are refinement obligations of the frontend layer against `Ref` (section 6, row 24).
- Replaces: FV TIME-1, TIME-2 (DELETE and query halves), COMPACT-1, FTS-1, FTS-2, `StableObservation`, `TemporalPointRefinement`, `DerivedQueryRefinement`; CAT TIME01–TIME12, VAL01–VAL10, QRY01–QRY13 (QRY14 stays a candidate), SCAN01–SCAN09, IDX01–IDX09, FMT01–FMT09, COMP01–COMP05, COMP07–COMP10 (COMP06 becomes a lemma), FTS01–FTS09; REC S5 sentence 2.
- Merges: M·K3 + M·K4; C·E5; P·E3.

**G5. Read bases: one exact cut, causal tokens, linearizable fresh reads.** *(safety)*
1. **One cut.** Every read, and every statement of a read transaction, every cursor page, portal, Flight ticket and delegated fragment, evaluates at one cut fixed at admission. It never silently changes cut.
2. **Causal.** Every acknowledgement and every read returns an await token `w = (d, p)`. A read presenting `w` is admitted at a cut `≥ p`, or waits, or refuses with its documented timeout. A session's token advances with its own writes, so a session reads its own writes, including across gateway backend replacement (TXA "keeps its connection await token after an idle backend replacement").
3. **Fresh.** A read in fresh mode is admitted at a cut covering every `ack` completed before the read was invoked and every earlier completed fresh read of `d`. With G1 and G2, synchronous commits plus fresh reads are **strictly serializable** (OD-3). Fresh mode is available in both modes; it is the implicit default in Multi (as TXA states today) and opt-in in default mode.
4. **Exact token.** An exact snapshot token names a **logical** cut: `(d, c, selectors, query clock, zone)` (OD-6). Re-admitted later, under the redeemer's current authorization, it evaluates at exactly that cut with the same answers (G4), or refuses definitely: not yet applied (`xtdb/unindexed-tx`), below the retention floor (`rtdb/basis-retired`), erased under view (G11), above a declared loss (`rtdb/history-truncated`, G9), unauthorized (G19). It never substitutes a nearby cut, and "an advanced head with the same historical timestamp never substitutes for the captured position" (SR owner decision 3).
5. A system-time cap filters within the chosen cut; it never selects a different cut. A fresh admission may include later corrections below the cap (PRG "Read basis and resumption").
6. The retention floor is monotone. A token is a coordinate, not a hold: it confers no retention and no access (SR "Historical read re-admission": "The token carries no grant of access or retention").
7. A query over several databases gets one cut per database and no cross-database atomicity promise (FV: "cross-database consistency … needs a separate contract"; C·U6).

- Assumptions: A-node, A-log (Multi fresh reads: LK G5 `head(Linearizable)`; default mode: a linearizable read of the replica-log head followed by apply).
- Observers: SQL clients (cursors, pagination, multi-statement reads, `SHOW SNAPSHOT_TOKEN`); services that pass tokens between each other; auditors re-running a report at a token; Bijection Funrun "reads through the Conductor at an exact RTDB basis" (`dev/doc/rtdb-multi-bijection.md`).
- Owner: engine kernel.
- Replaces: FV SNAP-1 (except the lifetime clause, which is G6); CAT SESS03–SESS05, SESS09, TX07, TX08, TX12 (Candidate, adopted), SCAN07, SCAN10, SCAN11 (restated per OD-5), IDX08, API10; R-G3 (linearizable half); PRG "Read basis and resumption"; SR owner decision 3 (amended, OD-6), "Historical read re-admission", "Directory leases, idle cost and fresh reads", "Certified decisions and fresh reads" (observable half); TXA snapshot-token lines (amended, OD-6).
- Merges: M·K5; C·E3 (cut and token half), C·E4; P·E5, P·E2.2.

**G6. Nothing needed is ever deleted.** *(safety: retention and reclamation safety)*
1. **Physical.** No log record, object or key reachable from a live obligation is deleted or destroyed. Live obligations are:
   - an admitted read or read transaction, until it is released by its client or its session dies, or until an operator-declared maximum lifetime `L` ends (OD-7);
   - an in-flight operation, through its final use and provider drain;
   - a recovery path G8 still promises (a checkpoint closure and its replay suffix);
   - a fork or successor that shares the bytes;
   - an explicit hold (section 6, row 12).
   A read that outlives `L` fails definitely with `rtdb/basis-retired`; it **never** fails for missing data, and never answers from a different cut.
   A deletion affects exactly the identity it names, and a deleted identity is never recreated with different content.
2. **Logical.** Committed history leaves the readable range only through a history operation that is itself in `H_d`: an ERASE (G11), or a retention-floor advance that names its floor. The engine never drops readable history on a timer or as a side effect of maintenance.
3. A journal trim never removes a position that no durable, readable checkpoint covers (REC S3).

- Assumptions: A-obj, A-node, A-log (to linearize the reference ledger).
- Observers: clients ("a cursor opened before another commit continues to observe its original view", FV SNAP-1; no spurious "file not found"); operators (recovery must find a usable root, FV DUR-2 acceptance); Bijection (legal holds rely on the engine never deleting on its own, G22).
- Owner: engine kernel (`storage`, `maintenance`), with one reference ledger per database (SR "No reference authority": the Multi record, or a conditional-write object in default mode).
- Replaces: FV GC-1, GC-2 (as lemma), `ProtectedObject`, `SafeReclaim`; SR GC-1, GC-2 (as lemma), "History retention" first sentence; CAT GC01–GC07, STORE03, STORE05–STORE07, CELL13; REC S3; MW §4.4 T0–T3 (as lemmas), R-G1 "held never trimmed"; PRG "Reader lifetime" (amended, OD-7) and W1–W2 exit gates.
- Merges: M·K7 (safety); C·E3 (lifetime half), C·E10 (safety); P·E7.

**G7. Unneeded storage is eventually reclaimed.** *(liveness)*
Under A-sync, assume every obligation of G6 eventually ends (release, `L`, drain of a crashed holder, hold expiry) and provider calls eventually succeed or report conclusive absence.
Then every record, object and key slot unreachable from every live obligation is deleted within a bounded time `R` after its last obligation ends.
A stuck obligation retains only what it reaches, never unrelated bytes.

- Observers: operators and finance (bounded footprint); the hosted platform (storage billing, G20); erasure requesters (G12 needs old ciphertext and keys to go).
- Owner: engine kernel (collector as a maintenance service under the ledger).
- Replaces: FV LIVE-2; SR LIVE-2; CAT GC04, COMP11 (liveness), RES11 (storage half); MW §4.4 "Lost exporter: its hold expires".
- Merges: M·K7 (liveness); C·E10 (liveness); P·E8.

**G8. Recovery is exact, and readiness is honest.** *(safety)*
1. After any set of compute-node crashes within `F(mode)`, the restarted database reaches `Fold(H_d[..h])` for some `h ≥` every acknowledged position (G3) and every cut served to a fresh read (G5.3).
2. It does so from whichever retained checkpoint it starts: `Apply*(Restore(Checkpoint(c₀)), H_d[c₀+1..c]) = Fold(H_d[..c])`, across every supported codec version (REC's recovery law).
3. It refuses rather than start from an incomplete base: a pending copy never counts as a complete dependency (FV DUR-2 acceptance).
4. A node reports a database readable or writable at cut `c` only when it serves exactly `Fold(H_d[..c])`; a writer reports writable only after load, replay and epoch confirmation (REC S5).

- Assumptions: A-node, A-log, A-obj, A-keys, A-det.
- Observers: operators restarting, redeploying, scaling to zero ("when replacement compute can begin serving the correct state", REC's second question); clients whose G3 acknowledgements must survive; auditors.
- Owner: engine kernel (`replication`, `storage`, `db`); in Multi the takeover sequence is MW §4.2–4.3 over LK G2, G5, G6.
- Replaces: FV DUR-1 (replay half), DUR-2 (statement; its binding list becomes the checkpoint-certificate mechanism); SR DUR-2; REC S2 (recovery half), S4, S5; CAT LOG08, LOG10, STORE09–STORE11, GC05, GC07, GC08, CELL09, COMPAT02 (as "supported codec versions"); R-G6 (same-history part); MW W5, MW §4.3 C1–C4 (as mechanism).
- Merges: M·K6; C·E9(a); P·E6.1–E6.2.

**G9. Loss beyond the fault model is declared, never silent.** *(safety)*
If faults exceed `F(mode)`:
1. Writes stop (fail closed). Nothing is recovered from a minority, rewound, spliced or partially installed.
2. The database resumes only by an explicit, authorized declaration that creates a **successor incarnation** whose history begins with exactly `H_d[..s]` for one cut `s` verified against the predecessor (Multi: a survivor certificate under LK G11 or a verified backup, checked under the journal anchor, G18; default mode: a verified checkpoint or backup).
3. The declaration names `s` and is **readable by clients**, operators and auditors (OD-9). Every acknowledgement above `s` reports `unknown`; tokens and await tokens above `s` refuse with `rtdb/history-truncated` at once rather than waiting forever.
4. The loss is bounded by the newest survivor certificate or backup; coverage is a measured parameter, not a theorem (LK OD-8).

- Assumptions: A-node, A-log; in Multi also LK G10, G11.
- Observers: recovery operators (MW §4.8 "The loss is always declared", `LossPolicy::AcceptUnknownTail`); clients holding acknowledgements and tokens above `s`; auditors.
- Owner: engine kernel for fail-closed and verified-cut install (one `VerifiedCut` path for both modes); Multi for successor identity, salvage and lineage (G16, G18).
- Replaces: R-G1 (beyond-model half), R-G6 (successor half), R-G7 "quorum loss stops writes"; MW §4.8 R1–R5 (as mechanism), LK A8; REC S6 → premise (LK G4 and identity rules), not an RTDB guarantee.
- Merges: M·M3; C·E9(b); P·E6.3, P·M2.4.

**G10. A keyed retry has exactly one effect.** *(safety, with a window)*
1. A retry key `k` is scoped to `(database, authenticated principal, k)` and bound to a body digest.
2. Within the advertised window `W`, a retry of the same body returns the original outcome and position and adds no effect, across lost replies, writer change and lossless recovery. A different body returns `rtdb/idempotency-conflict`.
3. A key presented after `W` is refused definitely (`rtdb/retry-expired`) and never executed as new; a status lookup for it returns `unknown` (OD-8). A key whose batch lay above a declared loss (G9) also returns `unknown`.
4. `W` is measured in the system time of `H_d` (G1.4), which is monotone and replicated, and is advertised to clients. Receipts may be kept longer than `W`; expiry is judged lazily at the next ordered event, so no idle clock is needed.
5. Receipts are part of `Fold`, so they survive G8 and trims; they carry no erased payload (G11).

- Assumptions: as G1, plus A-auth; the window uses A-clock only through `t_i`.
- Observers: every client with a lost reply (REC S7); Bijection Store ("A committed retry answers its original outcome", OBS); CDC adapters; funded calls (G21).
- Owner: engine kernel.
- Replaces: FV OPT-1 (adopted); REC S7; R-G4; CAT TX11 (receipt half), CELL08 (retry half), API08, API14; SR "System state in user tables" (amended: "Receipt deadlines use the installed decision clock" becomes history time, OD-8); PRG "Retry identities", "Transaction metadata"; RR R8; Lean `IdempotencyWindow`, `ObservedClockAndRetry` (retry half); TLA `RTDBGatewayReplay`.
- Merges: M·K9; C·E7; P·E10.

**G11. Logical erasure.** *(safety, with a deadline)*
Let `ERASE` of scope `E` (entities or a whole unit) commit at position `e`.
1. **Fresh views.** Every read admitted at a cut `≥ e` behaves as if `E`'s erased versions never existed, at every requested system and valid time. Later writes to the same identity follow normal rules and never resurrect pre-erase versions.
2. **Earlier views.** A view admitted at a cut `< e` keeps its answers until the erasure deadline `D` (one configured value, default 120 s, OD-16). After `D`, a read that needs erased material fails with `rtdb/erased-under-view` (`rust/crates/crypt/src/lib.rs`, `erased_under_view`). It never returns the erased bytes and never substitutes an older version.
3. **Associated data.** Transaction user metadata of the erased unit and retry receipts lose their erased payload with it (SR owner decision 6).
4. Rows and search scores of fresh views are noninterfering with erased data (PRG "Physical erasure and non-interference": OPT-3 only for rows and scores).

- Assumptions: clause 1 uses A-det only; clause 2 uses A-clock for `D`.
- Observers: data subjects and regulators via the operator; clients holding long views; auditors.
- Owner: engine kernel.
- Replaces: FV TIME-2 (ERASE half), OPT-3 (restricted per PRG); CAT TIME07, TIME08; SR owner decisions 4 and 6; PRG "Erasure versus admitted views"; the SNAP-1 and DUR-1 amendments.
- Merges: M·K8 (logical); C·E8; P·E9.1 and the view clause of P·E9.2.

**G12. Physical erasure, including disposal.** *(safety, with a deadline)*
1. By `D` plus the declared physical bound after an ERASE commits, no storage class in the engine's erasure inventory can yield the erased material: logs, checkpoints, object versions, caches, replicas, receipts, and forks sharing the key domain. Independently keyed exports and archives are outside the domain and carry their own authority (SR owner decision 5; PRG "Forks").
2. **Disposal.** Deleting a database destroys all of its material in its domain the same way.
3. **Evidence.** Each erasure or disposal yields a receipt naming its domain, inventory and key generations. In Multi an auditor can check the receipt against `H_d` (G18).
4. The only physical step is key destruction over a complete inventory: material is encrypted under keys of the database's domain, and destroying the generation makes it unrecoverable (A-keys).
5. **Scope per mode.** It holds in both modes only if default-mode logs are sealed under destroyable keys (OD-15). Until then, default mode makes no G12 claim for unsealed Kafka frames.

- Assumptions: A-keys, A-obj, A-clock (deadline), G7 (old ciphertext eventually goes).
- Observers: data subjects, DPOs and regulators; tenants leaving the platform; auditors.
- Owner: **engine kernel** (`crypt`, `storage`, `maintenance`): only the engine knows where its copies are. Key *supply* is the platform's (FileKms, KMS; Bijection key authority). Legal-hold policy is G22.
- Replaces: FV OPT-2 (adopted with the declared bound, per PRG); CAT GC09, GC10, STORE12; SR owner decision 5, "History retention and privacy erasure" and "Shared bytes and independently erasable custody" (as statements), increments 6–7; RR R6, R7; MW §4.12 disposal paragraph; TLA `ErasureCustody`, `CaptureKeyRevocation`, `CaptureScheduledExpiry` (as properties).
- Merges: M·K8 (physical); C·B3 (erasure and disposal); P·E9.2–E9.3.

**G13. Definite outcomes; fail closed.** *(safety)*
1. Every request ends in exactly one of: success (G3–G5), a definite refusal, or `unknown`. `unknown` arises only for a write whose acknowledgement was lost or lay above a declared loss, and G10 resolves it.
2. A failed decode, missing range, regressed head, verification failure, fence, short page or exhausted budget returns a typed error. It never returns a silently wrong answer, never advances applied progress, and never acknowledges early.
3. Cancellation and resource refusal are documented outcomes, never wrong rows; cancellation releases only the cancelled work.

- Assumptions: none beyond the components' own.
- Observers: clients and operators. Critical infrastructure needs "wrong answer" impossible and "no answer" detectable (FV: "The safety claim under those failures is preservation of the last valid history and precise refusal or interruption").
- Owner: engine kernel (`node`, `server`, every decoder).
- Replaces: R-G7 (fail-closed column); CAT FMT04, FMT09, SESS07, API11; MW §4.5 G7 row; MW `rtdb/journal-regressed`, `Fenced`/`Unavailable` withdrawal.
- Merges: M·K10 (safety); C·E2 "never claims more", C·E3/E9 refusals; P·E11.3.

**G14. Service progresses.** *(liveness)*
Under A-sync, a responsive substrate (a majority of each governing ensemble in Multi; the brokers in default mode), readable storage and keys, and at least one eligible live node:
1. every admitted read, commit and status lookup reaches its documented result within its declared deadline;
2. after loss of the writer, or of every compute node, some node becomes writer within the lease bound plus catch-up, and the database becomes readable and writable on replacement compute;
3. a follower or cold reader can keep serving reads at a held cut without the writer.

Concrete bounds (lease, drift, replay budget, activation time) are deployment parameters measured in qualification, not theorems (OD-21).

- Observers: clients; operators (REC "Progress and recovery time"); hosted tenants (cold activation).
- Owner: engine kernel (request progress); Multi (takeover policy); hosted platform (activation, G20).
- Replaces: FV LIVE-1; REC progress property; CAT LOG02, SESS01, RES03–RES06, RES09, RES10; TLA `RTDBServingFailure`, `RTDBRecovery` (as fairness checks).
- Merges: M·K10 (liveness); C·E11; P·E11.1–E11.2.

### 3.2 Multi (opt-in, same engine)

**G15. Databases in one process do not interfere.** *(safety: noninterference)*
Fix the identities, grants, bases and statement context of database `d`.
Then `d`'s answers, histories, outcomes and recovery are invariant under any work, fault, erasure, recovery or deletion of any other database `d'` in the same process.
A fault in `d'` (corruption, quorum loss, a stuck obligation) cannot make `d` refuse except through the shared budgets G20 declares.
G1–G14 hold per database.

- Assumptions: A-node; one Logkeeper stream, fence and key domain per incarnation (MW §1).
- Observers: tenants; operators running many databases per process; Bijection ("one process serves many deployments", `dev/doc/rtdb-multi-bijection.md`).
- Owner: Multi (`multi`, `db/src/multi`).
- Replaces: CAT API13 (Candidate, adopted for data; OD-22), CELL07 (isolation half), CELL15; MW §1 "one journal, one engine" (as a property).
- Merges: M·M1 (independence half); P·M1.

**G16. A name resolves to one incarnation; lineage is exact.** *(safety)*
1. At any activation-control position, a database name resolves to at most one active incarnation. A change is one conditional append to the control stream (MW §4.6: "read the head record, `seal(e)`, require the sealed head to be unchanged, then append"), visible to clients as a new history id.
2. Only the active incarnation commits. A retired or superseded incarnation never commits again, and its id is never reused (LK G7, G8).
3. A **successor** (lossless move or declared recovery, G9) or **fork** created at source cut `s` starts at exactly `Fold(H_src[..s])` under a new incarnation; afterwards the histories are independent.
4. A lineage record links the successor to the predecessor's verifiable cut and is committed before the successor serves.

- Assumptions: A-log (LK G2, G7, G8, G10).
- Observers: clients connecting by name; Bijection ("matches the authorization stream to the signed predecessor cut", MW §1); auditors walking lineage; recovery operators.
- Owner: Multi (root bindings, activation, lineage).
- Replaces: R-G2 (activation column, as observable); MW I1, A5, A9, §3, §4.6 invariants; CAT CELL01–CELL05, CELL10–CELL12, LOG11, LOG13 (pre-Logkeeper items, retired as such), CELL14 (deleted, row 25); TLA `RTDBPlacedOpen`, `RTDBJournalReplacement`, `RTDBRecoveryIdentity`, `RTDBDeletion` (as properties).
- Merges: M·M1 (naming half); C·M1; P·M2.

**G17. Location transparency.** *(safety and liveness)*
G1–G14 hold across every placement change: writer takeover, holder move, park and unpark, keeper repair (LK G14), ensemble reconfiguration, planned drain and cell transfer.
No acknowledgement is lost, no token is invalidated except by G5.4's definite refusals, and retry receipts are kept.
Moves are visible only as latency and retryable errors.
Safety comes **only** from the journal fence (LK G2) plus G8; leases, the directory and the gateway are liveness mechanisms (OD-2).
*Liveness:* a lost writer is replaced within lease expiry plus replay (G14.2).

- Observers: tenants, who must not see moves; operators, who move databases freely; Bijection Conductor ("claiming a deployment is the RTDB claim").
- Owner: Multi. Hosted park/wake policy is G20's.
- Replaces: R-G2 (writer column, as mechanism); MW W1–W5 (mechanism), §4.6 activation, §4.10 placement; CAT CELL04–CELL06, CELL08–CELL11, RES07.
- Merges: M·M2; C·H2 (safety half); P (stated as mechanisms of E1, E2, M2).

**G18. History is verifiable by a third party.** *(safety; Multi only, OD-17)*
Given only the configured journal trust anchors, any third party can verify, with no RTDB key and no trust in RTDB nodes:
- that record bytes with a given digest are at position `p` of incarnation `d`, and which transaction they encode;
- that two verified cuts are prefix-consistent;
- the lineage from a predecessor cut to a successor (G16.4), including a declared-loss cut (G9).
Proofs survive trims, writer and keeper changes, recovery and quorum loss.

- Assumptions: A-log (LK G10, G11), A-crypto, LK A-keys.
- Observers: Bijection settlement verifiers; external auditors and counterparties; recovery operators verifying salvage.
- Owner: **Multi**, over Logkeeper. Logkeeper owns per-stream proofs (LK G10); RTDB owns the record-to-transaction binding and the lineage chain ("RTDB never sees keys, ensembles or signatures", MW §4.11).
- Replaces: MW §4.11 S1–S3, §4.7 I4, A6; R-G6 (signed column); CAT LOG12 (Multi; deleted in default mode, row 29); Lean `RetainedAudit` (audit half).
- Merges: M·B1; C·B1; P·M3.

### 3.3 Hosted platform

**G19. Tenant isolation.** *(safety)*
1. Every request runs as one authenticated principal and can name, read, write, wait on, fork, export, erase or delete only the resources its capability grants. A denied request has no effect on any history.
2. Routing, reconnects and gateway retries never deliver a request to another tenant's database or an answer to another session.
3. Rows, search scores and error codes a tenant receives are a function of its own authorized databases (noninterference for rows, scores and errors, OD-22). Timing is bounded by budgets (G20), not made noninterfering.

- Assumptions: A-auth.
- Observers: tenants; compliance; Bijection security.
- Owner: hosted platform (gateway, issuers, directory). The engine checks one opaque capability `(principal, database, scope, mode, expiry)` at admission and nothing else; issuer topology and workload assignment are the gateway's (section 6, row 9).
- Replaces: CAT API01–API04, API12, API13 (scores and errors), CELL03 (routing half); V1A `ManagedWorkloadCreate`, `IndependentManagedWorkloadIssuers`, `ManagedWorkloadAssignment` (moved out); TLA `RTDBGatewayPaths`.
- Merges: M·H1; C·H1 (isolation half); P·H1.1–H1.2.

**G20. Budgets, fair share and idle cost.** *(liveness and quantitative)*
1. Each tenant has declared budgets (memory, queries, object I/O, journal quota, cold opens). Exhausting one gives typed refusals to that tenant only (G13).
2. Each database's admitted work progresses within its budget regardless of other tenants' load.
3. An idle database costs only bounded storage and bookkeeping: no periodic log writes for idleness (CAT RES11).
4. Charges are accounted to the tenant whose work incurred them.
5. A parked database wakes on demand within its activation deadline (an SLO, OD-21).

- Assumptions: A-sync.
- Observers: tenants (latency, bills); the operator (cost).
- Owner: hosted platform, with engine budget hooks.
- Replaces: CAT RES01, RES02, RES04, RES08, RES11 (idle half), RES12; MW §4.3 "object I/O budget"; C·H1 charge clause.
- Merges: M·H2; C·H2 (cost half); P·H1.3.

### 3.4 Bijection

**G21. A funded call happens at most once, and its settlement is verifiable.** *(safety)*
For a funded call with authorization `a` and cutoff `T`: the external effect is dispatched at most once; only if its record was committed and quorum-time-attested before `T`; exactly one of "effected" or "refused" is recorded in `H_d`; and a third party can verify which, including after writer change, declared recovery and salvage.

- Assumptions: A-clock via LK G12 (`f + 1` attested stamps), plus G18.
- Observers: Bijection funding (`sys.slots`), payees, auditors.
- Owner: **Bijection** (protocol), composed from G2 (conditional commit at a fixed position), G10, G18 and LK G12 `stamp`, following LK OD-1(d)'s `c+1`/`c+2` flow. RTDB provides no funding concept (OD-11).
- Replaces: R-G5; MW §4.9 Timed Store as an RTDB guarantee; SR rows "System time as a physical clock" (funded half) and "Placed receiver admission and decision", "Strict physical admission" paragraph; `dev/doc/rtdb-managed-funded-appointment.md` (legacy, OD-12).
- Merges: M·B2; C·B2; P·B1.

**G22. Legal holds and custody policy.** *(safety, at the policy layer)*
1. Bijection issues no erasure, floor advance, retirement, disposal or key destruction for data under a legal hold while the hold is in force.
2. Every byte belongs to exactly one key domain, whose authority alone destroys its keys. Placement, release and carrier protocols for custody are Bijection's.
3. The engine's contribution is exactly: G6.2 (it never removes history on its own), explicit holds as G6 roots, key domains as G12's unit, and G19 grants that deny `ERASE` and disposal to principals that would bypass the policy (OD-14).

- Assumptions: A-keys, A-auth.
- Observers: legal and compliance; the custody authority; regulators.
- Owner: **Bijection** policy and key authority (FileKms).
- Replaces: SR "Shared bytes and independently erasable custody" (policy half); PRG "Forks" (policy half); V1A `ScopedCustodyEvidence` and custody guarantees; `dev/doc/rtdb-custody-release-handoff.md` (moved out).
- Merges: M·B3; C·B3 (legal hold); P·B2.

---

## 4. Coverage

| Required topic | Guarantee |
| --- | --- |
| Snapshot reads and await tokens | G5 (content by G4) |
| Durability of acknowledged transactions | G3; G9 beyond the fault model |
| Deterministic indexing | G4 (answers), G1.4 (time recorded), G8 (replay reproduces) |
| Recovery | G8, G9, G16, G18 |
| Reclamation / GC | G6, G7 |
| Bitemporal semantics | G4 (`Ref`), G1.4 |
| Erasure | G11 (logical), G12 (physical), G22 (policy) |
| Compaction | G4 (safety), G6 (inputs), G7 (garbage) |
| Writer fencing / activation | mechanisms for G1, G3, G16, G17 (OD-1) |
| Hosted tenancy | G15, G19, G20 |
| Funding / settlement | G21 |
| Signed history | G18 |

From the Multi matrix: R-G1 → G3, G9; R-G2 → G1, G16, G17 (fencing a mechanism); R-G3 → G1, G5; R-G4 → G10; R-G5 → G21; R-G6 → G8, G9, G18; R-G7 → G13, G9.
From REC: S1 → G1; S2 → G3, G8; S3 → G6.3; S4 → G8; S5 → G8.4; S6 → premise (LK); S7 → G10.

### Kernel primitives these force (preview for step 1)

| # | Primitive (pure, sans-IO where possible) | Serves |
| --- | --- | --- |
| P1 | `append_if(d, epoch, at, batch) → Ok ∣ Fenced ∣ Unknown` and `head(mode)`: the consumer contract of a fenced log (LK `seal`/`append`/`head` in Multi; term-fenced replica log in default mode) | G1, G3, G5.3, G16, G17 |
| P2 | `resolve(state, request) → batch` | G2, G10 |
| P3 | `apply(state, batch) → state`, `fold`, `ref(q, state, ctx)` | G1, G4, G10, G11 |
| P4 | `α : Repr → State`; every physical step (flush, compact, index build, cache fill, format upgrade) proved `α`-preserving | G4 |
| P5 | `checkpoint(state, c)` / `restore`, with `restore ∘ checkpoint = id`; one `VerifiedCut` install | G8, G9 |
| P6 | `ledger`: obligations (holds, admitted reads, in-flight, recovery roots) plus `reach`; `grant_delete(x)` iff `x ∉ reach` at the same ledger version; names never reused | G6, G7 |
| P7 | `destroy(domain, key_generation)` over a complete inventory | G12 |

The writer fence is P1's precondition; the lease is G14 policy.

---

## 5. Disagreements between the drafts, and the decisions

**DEC-1. Separate "one history" from "serializable decisions" (P) rather than merge them (M·K1, C·E1).**
They rest on different assumptions: G2 is a property of the pure `Resolve`/`Fold` with no fault assumption; G1 needs the substrate (A-log).
Splitting them gives two theorems with clean premises and keeps the Maude/TLA resolution models mapped to one place.

**DEC-2. One guarantee for semantics and representation independence (C·E5, P·E3), not two (M·K3 + K4).**
`Ref(q, Fold(H[..c]))` mentions no representation, so "every representation gives the same answer" is the same equality quantified over representations.
M's useful content (the explicit list of representations and the `α` refinement shape) is kept inside G4 and in primitive P4.

**DEC-3. System time lives in G1 (P·E1.4), strictly increasing.**
C made it a separate guarantee (C·E6) and M placed it inside `Ref` (M·K3).
It is a property of the history (each batch carries `t_i`), and `Ref` consumes it; putting it in G1 keeps `Ref` a pure function of the history.
Strict increase follows the code and its proof (Verus `system_time` laws `TIME-SYSTEM-STRICT`, `TIME-SYSTEM-MONOTONIC`, `TIME-SYSTEM-MINIMAL`), against SR Coordinates "nondecreasing and may tie" (OD-4).
On whether a client time may lead the append observation, SR owner decision 2 and PRG "Future system time" (may lead) win over RR README line 25 ("may not lead"), which is stale (C found this; confirmed).

**DEC-4. Fresh reads are a clause of G5, and strict serializability is adopted (all three wanted it; they differed on placement and defaults).**
P put the real-time order into E2.2, C made freshness its own E4, M put it in K5.
Placement: G5, because the substantive obligation is on read admission; commit-commit real-time order is automatic with one log.
Defaults: C said Kafka mode offers freshness only via tokens; M recommended causal by default everywhere.
Decision: keep each mode's current default (Multi implicit basis is linearizable, TXA; default mode is session-causal as in XTDB) and make fresh mode **available** in both modes, because the strongest guarantee should be reachable in both and the cost (a linearizable head read) is paid only by those who ask (OD-3).

**DEC-5. Reclamation: separate safety (G6) and liveness (G7) (P), with a release-based reader lifetime plus an optional declared bound.**
M combined safety and liveness in K7; C put the reader's lifetime into its read guarantee (C·E3) with a declared lifetime `L`; P bounded reads by "release".
Decision: a read is protected until released or its session dies (M, P: drain-released holds), and the operator may declare a maximum `L` after which the read fails definitely (C).
That is strictly stronger than both: no clock in safety, no unbounded retention by abandoned sessions, and never a "file not found".
It is uniform across modes (C·OD-2(b)), which deletes the XTDB garbage window and read leases (OD-7).

**DEC-6. Adopt P's logical-history clause (G6.2).**
Only P stated that readable history is removed only by an operation in `H`.
It is what lets G22 put legal holds in the policy layer without an engine legal-hold concept, so it is adopted.

**DEC-7. Physical erasure is an engine guarantee (M·K8), not a custody-layer one (C·B3, P·E9.2 "custody layer").**
Only the engine creates and knows its copies (logs, checkpoints, caches, replicas, receipts); no outside layer can produce the inventory G12 needs.
Key *supply* is the platform's, and legal-hold *policy* is Bijection's (G22), so C's and P's concern is kept by splitting the owner: mechanism and inventory in the engine, keys and policy outside.

**DEC-8. Declared loss is an engine guarantee with a Multi instantiation (C·E9(b), P·E6.3), not Multi-only (M·M3).**
Fail closed is needed in both modes, and installing a verified cut from a checkpoint or backup is the same `VerifiedCut` path in both.
Successor identity, salvage and lineage remain Multi's (G16, G18).
Client visibility of the declared cut (C·OD-10) is adopted (OD-9).

**DEC-9. Verifiable history is owned by Multi (P·M3).**
M assigned it to Logkeeper, C to Bijection.
Logkeeper proves per-stream facts (LK G10), and Bijection consumes proofs; the cross-stream lineage chain and the record-to-transaction binding exist only in RTDB Multi (MW §4.11).

**DEC-10. Location transparency is a Multi guarantee (M·M2), not hosted (C·H2).**
Takeover, holder moves and keeper repair occur in non-hosted Multi deployments too; only park/wake cost policy is hosted (G20.5).

**DEC-11. Definite outcomes are their own safety guarantee (M·K10 safety, P·E11.3).**
C spread the rule across E2, E3 and E9. A single statement is what an SRE tests ("wrong answer impossible, no answer detectable") and what every decoder's Verus area must cite.

**DEC-12. Legal holds stay in the policy layer (M·B3, P·OD-11(a)) rather than deferring physical destruction inside the engine (C·OD-9(b)).**
C's option needs an engine-side "erased but kept for a custodian" read path, a new mechanism whose only consumer is legal policy.
With G6.2 and G19 grants, Bijection can defer the ERASE command itself until the hold ends, with the same observable outcome for the data subject and no engine concept (OD-14).

**DEC-13. Expired retry keys are refused, a strengthening none of the drafts stated.**
M said "after `W`, never a second effect that the key admitted", C said "never silently re-executed as new", but neither said how, and an engine that has dropped a receipt cannot tell a fresh key from an expired one.
Decision: a key carries its first-submission time; the engine refuses a key older than `W` in history time (`rtdb/retry-expired`). Then no key ever has two effects (OD-8).

**DEC-14. Tokens carry no principal (M) rather than binding the issuing principal (C·OD-3(b)).**
A token is a coordinate; re-admission checks the redeemer's current authorization (G19), and SR already says "The token carries no grant of access or retention".
Binding the issuer blocks the legitimate case of passing tokens between services (M·K5) and adds nothing to isolation.

**DEC-15. Keep `verification/tla/Kernel.tla` as the seed of the composed model (P), not delete it (C·D21).**
C guessed it modelled placement and generations. Its variables are `log, applied, acked, term, pending, up, liveRoot, objects, checkpoints, readBasis, readRoot, readHistory`: a composed model of exactly G1, G3, G5, G6 and G8.

**DEC-16. Keep SMT `rank-*.smt2` as Z3 lemmas inside the Verus `rank_cutoff` area (P), not port them to Lean (M, C).**
They are binary64 premises; Lean has no practical IEEE-754 proof library, while Verus already discharges through Z3.

**DEC-17. Funded settlement fallback.**
All three move funding to Bijection. P's fallback (a generic Multi "commit guarded by a quorum-time cutoff", no funding concept) is kept as option (b) of OD-11 for the case where Bijection needs effects invisible in RTDB before settlement.

**DEC-18. Hosted and Store handoffs collapse to one engine verb (C·OD-8), fences to one (P·OD-7, M·OD-R2).**
Adopted as mechanism changes (section 6, rows 2 and 15); they become OD-2 and OD-18 because they alter MW invariants W3 and the OBS contract.

**DEC-19. One total order per database (P·OD-2).**
C and M kept "per-partition positions" in tokens without discussion. SR binds a "partition roster" and CAT SCAN11 has per-partition bases.
With one order, G1, G2 and G5 are each one theorem; `tla/ShardedOrder.tla` already shows resolver sharding under one commit order ("StrictSerializability: every committed transaction is ordered along one global version line") (OD-5).

**DEC-20. Byte-identical compaction is a lemma (all three, with different wording).**
TOUR line 112 needs it because two compactors may pick the same task. Unique epoch-qualified names (SR "Positional names") make it a retry-idempotence convenience, not a guarantee.

---

## 6. Delete / move out / fold

Verdicts: **Delete** (no guarantee needs it); **Move** (serves a guarantee another layer owns; destination named); **Fold** (becomes an instance of a kept primitive); **Lemma** (kept as a proof obligation, not a product guarantee); **Param** (a number in no safety law).
**[Codex]** marks rows whose implementation lies in the Codex lane `codex/funded-recovery-hosted-integration` (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement). Those rows are proposals for that lane, not edits for this one.

| # | Mechanism (where) | Why | Verdict |
| --- | --- | --- | --- |
| 1 | Writer fencing as a product guarantee (R-G2; MW W1–W5; CAT LOG04–LOG05, CELL03–CELL04) | Observable only through G1, G3, G16 | **Lemma** (OD-1) |
| 2 | Directory membership lease (2 s), application writer grant (3 s), serving permit `authorize_mutation` (W3), directory holder epoch that "fences routes and attachments", writer clock agreement before `seal` (MW §4.2, §4.12) | Only the journal epoch fences commits (LK G2); fresh reads confirm on a quorum (MW §4.5) | **Fold** to one fence; leases and grants are liveness; clock agreement optional health check via LK G12 (OD-2). **[Codex]** |
| 3 | Directory-managed installed-journal mode: certified decisions on "a quorum of distinct physical journals", fresh-read probes of the "active configuration", ActiveLoglet read index (SR "Certified decisions and fresh reads"; TXA "active-loglet quorum probes") | A third replication mode duplicating LK G1–G5; MW §6 "no Classic startup, keeper role, archive import, replay broker or cell-transfer relay" | **Delete** (OD-10). **[Codex]** |
| 4 | Detached replay broker, credential-separated broker, staging ledger, transfer credentials, cross-cell relay and cell-transfer generations (SR increments 5–6) | No guarantee needs a second process holding bytes; LK G14 places journals | **Delete**; object moves that remain go to the hosted platform under G6. **[Codex]** |
| 5 | Timed Store (`append_timed_original`, `TimedOriginal`, `Leaf.timing`, receiver certificate, `fundedReceiverClock`, strict physical admission), placed receiver slots, settlement capacity, "unresolved obligations charged across receipt expiry" (MW §4.9; SR rows; `db/src/multi/timed_store.rs`; `server/src/multi/activation/operator/settlement.rs`; `node/src/node/funded_mutation_clock.rs`; `flight-sql/src/v1/store/timed_append.rs`) | Only G21 needs it, and G21 composes from G2, G10, G18, LK G12 | **Move** to Bijection (OD-11). **[Codex]**, except the `flight-sql` file |
| 6 | Legacy managed funded appointments (listener refuses fresh prepare with `rtdb/funding-kernel-unavailable`) | "The Bijection Kernel owns live funding through its `sys.slots` ledger" | **Delete** (OD-12). **[Codex]** (settlement) |
| 7 | Owned and hosted-control resolver paths: `tx/src/hosted_control.rs` and `hosted_control/**`, `tx/src/resolver/hosted_control.rs`, `resolver/owned_capacity/**`, `resolver/footprint_grant*.rs`, `tx/src/replica/worlds.rs` | MW §0 retires the owned surface; platform concepts inside the pure resolver break P2's purity | **Delete** those serving retired worlds; **move** any live part to the Bijection adapter. `tx`, not Codex, but borders funding: coordinate |
| 8 | Custody placement, `ReserveReviewedCustodyPlacement`, `LandCustodyBranch`, "Original" owner, carrier reads, assertion families, world overlays (`dev/doc/rtdb-custody-release-handoff.md`; `dev/doc/rtdb-assertion-families.md`; V1A `ScopedCustodyEvidence`) | G12 needs only key domains; the rest is Bijection application semantics | **Fold** into key domains (P7); **move** placement and release to Bijection (OD-13). **[Codex]** where in Multi |
| 9 | Managed workload grants and issuers (`dev/doc/rtdb-managed-workload-grants.adoc`; V1A `ManagedWorkloadCreate`, `IndependentManagedWorkloadIssuers`, `ManagedWorkloadAssignment`) | G19 needs one capability check | **Move** to the hosted gateway |
| 10 | Clock domains: installed decision clock, idle clock frontier, receiver clock, grid readings, clock slots, acceptance-relative periods (SR Coordinates; Verus `system_time` controls `original_funded_seat`, `acceptance_relative_time`, `clock_slot_admits`) | G1.4 needs one history clock; G10's window uses it; deadlines needing physical time use LK G12 | **Delete**; acceptance-relative periods move with G21 (OD-8, OD-11). **[Codex]** for receiver parts |
| 11 | `garbage_lifetime` / XTDB garbage window (`rust/crates/maintenance/src/gc.rs`, default 24 h, "Readers register nothing") and read leases (`storage/src/read_lease.rs`; PRG "bounded monotonic leases (default 1 h)") | SR already deletes `garbage_lifetime`; G6 is reachability-based, not time-based | **Delete** (OD-7) |
| 12 | Hold families: `Hold`/`Unhold`, `Pin`/`Unpin`, `StoreHold`, checkpoint pins, residence holds, recovery custody holds, Store watch history rule T3 (MW §4.4; DBA) | G6 needs one notion of root | **Fold** into one `Hold { id, root: cut-range ∣ manifest, until }` read by journal trim and object reclamation, plus drain-released in-memory read holds; T3 becomes a Store-adapter hold; legal holds are G22. **[Codex]** |
| 13 | Receipt families: provisional intake, placed append, disposal, close, custody receipts (SR "Placed serving and search"; MW §4.12) | G3 and G5 need one thing: an acknowledgement is a cut plus an outcome, which is the await token; G10 needs receipts in `Fold` | **Fold** to one receipt `(d, p, outcome digest)`; provisional receipts become a **lemma** (no causal bound until resolved); disposal and erasure receipts are G12.3 |
| 14 | Physical and compatibility fields in tokens: storage generation, original owner, principal, clock interpretation; XTDB `TimeBasis` interchange and sealed `rtdb-sealed-snapshot-v4` (SR owner decision 3; TXA) | G4 makes generation unobservable; XTDB compatibility is not a constraint | **Delete** (OD-6) |
| 15 | Four hosted writer-handoff protocols (MW §4.12: unused owned writer fence, occupied owned writer handoff, occupied writer admission fence, logical Store writer handoff) and Store `ClaimWriter`/`FenceWriter`/`HandoffWriter` generations (OBS) | They re-implement "seal, catch up, lease" for placement concepts | **Fold** into one engine verb `handoff(d, from_epoch) → { cut, last_writer }`; placement control moves to Bijection/hosted (OD-18). **[Codex]** |
| 16 | `rtdb.store.v1` as an engine-native surface with its own replay path and `BranchIndex` (`index/src/branches.rs`; Lean `BranchIndexStore*.lean.in`); Bijection Git pinning in the RTDB build (OBS: "A fresh RTDB build needs read access to the Bijection Git repository") | Store effects can be ordinary batches; its index is a derived representation under G4 | **Move** to an adapter over SQL batches; RTDB owns and versions the proto (OD-18) |
| 17 | Provider-specific retirement routes: loose vs packed, versioned S3 tombstones, enrolled terminal S3, exact retirement retry, hosted pack retirement, last-slot census (SR increments 4–6) | All instances of P6; their number comes from reusable or ambiguous names | **Fold** into P6 once every physical name is unique forever (SR "Positional names"); packs stay only if a measured cost needs them |
| 18 | Per-publication key slots and vault slot census (SR "Shared bytes…": "A publication has a unique key slot") | G12 needs destruction per domain key generation; object keys can be derived from it | **Step 1 decides** (P·OD-6 recommends generation-derived keys); not a guarantee change |
| 19 | Salvage-specific types (`SalvagedBackup`) beside `PortableBackup` (MW §4.8) | G9 needs "install a verified cut"; the source is a parameter | **Fold** into one `VerifiedCut` path; salvage stays in Logkeeper (LK G11). **[Codex]** |
| 20 | Activation route queue and operation index (MW §4.6 "History") | G16 needs bindings and successor declarations only | **Move** to the hosted operator (OD-19). **[Codex]** |
| 21 | LK-deleted verbs still in MW §2.1: `trim_with_bookmark`, `open_keyed`, `verified_failure_domains`, `verified_ensemble`, `append_timed_original`, `sample_clock` as a safety premise | LK OD-1, OD-6, OD-7 and LK §4 | **Follow LK**. **[Codex]** |
| 22 | Byte-identical compaction output (TOUR lines 17, 112; CAT COMP06) | Nobody observes bytes; unique names make it unnecessary for G4 | **Lemma** (retry idempotence only) |
| 23 | Source/replica split in default mode (DBA header) | Owner keeps the Kafka/XTDB-style default; G1 is stated on the replica history | **Keep as intake**; no guarantee mentions the source log |
| 24 | CDC adapters (CAT CDC01–CDC12, `pg-source`, Kafka Connect transforms) and frontend protocol state machines (CAT API05–API07, API09, SESS01–SESS02, SESS06, SESS08) | They refine G3, G5, G13 at the edge | **Move** to a named adapter/frontend layer, proved as refinements; not kernel proofs |
| 25 | JVM/XTDB parity (CAT COMPAT01, COMPAT03–COMPAT06; Lean `JvmTriePendingLogs`), directory format equivalence (CAT CELL14), shared-journal stream separation (CAT LOG11) | "XTDB wire, configuration and storage compatibility is not a constraint" (SR); hard cutover (MW §0) | **Delete** as guarantees; the JVM may stay a differential test oracle (OD-20) |
| 26 | Default-mode dual write path (Classic and v1 shared fold), sealed-Kafka key admission and Local enrollment machinery (DBA header) | G12 needs one physical step over one inventory | **Fold** into P7 after cutover; needs its own step-1 audit (large) |
| 27 | Allium specs as normative (`dev/doc/*.allium`) | The normative statement becomes the Lean definitions | **Keep** as narrative, marked non-normative |
| 28 | Two erasure deadlines: provider's 120 s operational target and a signed fixed commitment (SR increment 7) | Consumers need one `D` | **Param** `D` (OD-16) |
| 29 | Retained-history audit digests in default mode (CAT LOG12) | G18 is Multi-only; no default-mode consumer | **Delete** in default mode |
| 30 | Lease durations, drift 250 ms, replay budget record counts, `stream_quota_bytes` (MW §4.2–4.3) | In no safety law; a full journal is a definite refusal (LK G3) | **Param** (OD-21; LK OD-9) |
| 31 | Partition rosters and vector cuts within one database (SR "Historical read re-admission"; CAT SCAN11) | One order per database (DEC-19) | **Delete** within a database (OD-5); keep per-database vectors across databases (G5.7) |

---

## 7. Verification consolidation (one Lean hierarchy plus Verus; TLC for bounded runs)

**Today** (`git ls-tree origin/main verification/…`): Lean 71 `.lean` files in `verification/lean` (plus `.lean.in` projections), a separate Lean package in `verification/multi`, and 8 `.lean` files in `verification/ordered-index` (three independent temporal references: `lean/History.lean`, `multi/lean/TemporalHistory.lean`, `ordered-index/Temporal.lean`, per P); Verus 76 areas; TLA 97 modules in `verification/tla` plus 15 in `verification/multi` and more in `verification/ordered-index`; one model each in Alloy, Maude and mCRL2; HyperLTL (3 files); SMT (4 files).

**Target: one Lake package `RTDB`**, each level importing only those above it:

```
RTDB.Core.History    H, batch, cut, Fold, Apply, system time          G1
RTDB.Core.Resolve    Resolve, receipts, strict serializability       G2, G10, G5.3
RTDB.Core.Temporal   Ref: ONE bitemporal reference, ERASE masking    G4, G11
RTDB.Core.Values     type join, ordering, IID byte order             G4
RTDB.Repr            α, tries, compaction, ordered index, search     G4 (P4)
RTDB.Log             P1 interface; imports Logkeeper.Kernel (LK G1–G6) as a structure
RTDB.Log.Kafka       term-claim refinement of P1 (TOUR)
RTDB.Read            bases, tokens, fresh reads, acknowledgement     G3, G5
RTDB.Recovery        P5, exact recovery, declared loss               G8, G9
RTDB.Reclaim         P6, retention safety; G7 enabledness lemmas     G6, G7
RTDB.Erase           P7, physical erasure                            G12
RTDB.Multi           noninterference, incarnations, lineage, proofs  G15–G18
```
`RTDB.Funded` (G21), if kept in RTDB at all, sits outside this hierarchy and imports `RTDB.Log`, `RTDB.Multi` and LK `Attest`/`Time`.

**Rules.**
- Safety guarantees are Lean theorems over `RTDB.Core`.
- Liveness (G7, G14, G17) is checked by TLC with explicit fairness on **one** composed `RTDB.tla`, rewritten from `tla/Kernel.tla` (DEC-15); Lean proves the enabledness lemmas. This is LK §3's split.
- **Verus link.** Each primitive P1–P7 is one Rust function in a sans-IO module (for example `tx::resolve`, `replication::apply`, `storage::ledger::grant_delete`). Its Verus area's `laws.rs` names the Lean definition it refines, and its `spec fn` mirrors that definition one-for-one in a first-order subset. A generated check emits or compares the `spec fn` from the Lean source, reusing the source-projection pattern in `verification/lean/*.py` in the other direction. A differential `#eval` of Lean against Rust backs the structural link (PRG W4's 4,096-observation temporal comparison is the template).
- Shells are covered by trace validation against `RTDB.tla` (RR R9: "one composed model"), not by Verus.

**Verdicts for the other tools.**

| Model | Verdict |
| --- | --- |
| Maude `Resolution.maude` | **Port** to `RTDB.Core.Resolve` (G2), then retire Maude |
| Alloy `Reclamation.als` | **Port** to `RTDB.Reclaim` (G6), then retire Alloy |
| mCRL2 `CheckpointDiscovery.mcrl2` | **Retire**: the selection function is already `lean/CheckpointDiscovery.lean` and Verus `checkpoint_discovery`; any interleaving goes into `RTDB.tla` |
| HyperLTL `CheckpointRecovery*` | **Retire**: G8.2 is a function equality in Lean; no hyperproperty checker needed |
| SMT `rank-*.smt2` | **Keep** as Z3 lemmas inside Verus `rank_cutoff` (DEC-16) |
| SMT `residence-clock-margin.smt2` | **Delete** with the per-slot remote settlement margin and OD-2 |
| TLA `Kernel.tla` | **Keep**, rewrite as composed `RTDB.tla` |
| TLA kept for bounded exploration, each refining `RTDB.tla` | `RecoveryReplay`, `ReclamationAuthority`/`ResidenceComposition`, `CollectorTurnover`, `ReaderIO`, `CompactionGroup`, `ShardedOrder` (G1/G2 under OD-5), takeover |
| TLA to retire with their mechanisms | `ReadCurrencyAnchor` (PRG calls it historical), `LeaseAdmission`, `WriterClockLease`, `RenewedResidenceHold`, `ActiveLogletReadIndex`, `PhysicalJournalQuorum`, broker, `Hosted*`, `Owned*`, `Terminal*`, `Archive*`, multi `RTDBCellTransfer*`, `RTDBReplayPermit`, `RTDBServing*` |
| TLA to move to Bijection | `PlacedReceiverSlots*`, `PlacedAttemptOutcome`, `FundedRecoveryEndgame`, `AudienceWriterHandoff`, `OwnedRetirementAuthorization`, `ExternalConfirmation` |
| TLA restated as properties then retired | `ErasureCustody`, `CaptureKeyRevocation`, `CaptureScheduledExpiry` → `RTDB.Erase` |
| multi Lean `Quorum`, `OrderedQuorum`, `OrderedJournal`, `FencedTermAdmission`, `RepairBoundary`, `TerminalJournal`, `RetainedJournal`, `ReplicaPromise` | **Discard** where LK's Lean owns the law (LK G1–G8); keep consumer-side lemmas as `RTDB.Log` facts |
| multi Lean `HeldWorldsOrder`, `OrderedCapacity`, `TimedEvidenceAudit`, `InstalledJournalGuards`, `ReplayPermit` | **Discard** with rows 2–5, 10; **port** `compose/NativeAcknowledgement` (G3), `compose/ForkCustody` (G12, G16), the audit half of `RetainedAudit` (G18) |
| Lean `.lean.in` Store/effect models (`OrderedEffect*`, `OrdinaryStore*`, `BranchIndex*`) | **Move** with the Store adapter (row 16), restated against P3/P4 |
| Lean `JvmTriePendingLogs` | **Discard** (row 25) |
| Verus areas on kept primitives (`system_time` restated around G1.4, `ceiling`, `interval_intersection`, `temporal_admission`, `compaction_heap`, `trie_leaf_*`, `rank_cutoff`, `search_*`, `replay_closure`, `readback_identity`, `native_acknowledgement`, `idempotency_window`, `framing_decoders`, `catalog_cut`, `catalog_reclamation`, `checkpoint_discovery`, `certified_checkpoint`, `replica_admission`) | **Keep and re-link** to Lean |
| Verus areas for removed mechanisms (`read_lease`, `owned_*`, `hosted_*`, `footprint_grant_order`, `receiver_clock`, `guarded_append_sample`, `store_append_*`, `retained_watch_*`, `retained_store_*`, `sealed_stage_audit`, `prepared_landing_basis`, `holder_handoff`, `direct_archive_plan`) | **Retire or move** with their rows; confirm each in step 1. **[Codex]** for hosted and replay areas |

Per-file verdicts above were made from file names and the mechanisms they refer to, plus the headers read for `Kernel.tla` and `ShardedOrder.tla`; step 1 confirms each.

---

## 8. Owner decisions

Each item changes an existing product guarantee, owner decision or contract. Recommendations argue from the strongest guarantee and the ideal design, not effort.

**OD-1. Writer exclusivity stops being a listed product guarantee** (changes R-G2, MW §5).
(a) Keep "one writer" listed. (b) List G1, G3, G16, G17; keep the fence as a kernel invariant with its own proofs.
**Recommend (b).** Nothing weakens; the contract states what clients can test.

**OD-2. The journal epoch is the only safety fence; leases, grants, permits, directory epochs and clock agreement are liveness** (changes MW §4.2 "Clock agreement", W3, §4.12 holder epoch, the 2 s/3 s grants).
(a) Keep them as safety preconditions. (b) Fence only by LK G2; leases decide who tries; fresh reads confirm on a quorum; LK G12 `stamp` remains an optional health check.
**Recommend (b).** A wrong directory or fast clock then costs a `Fenced` retry, never a split; system time stays monotone by G1.4 (`max(now, head + 1µs)`, MW §4.2). Cost: skew bound becomes a deployment parameter. **[Codex]**

**OD-3. Adopt strict serializability for synchronous commits and fresh reads** (CAT TX12 Candidate → guarantee; makes TOUR's claim true by statement).
(a) Causal only. (b) Fresh available in both modes; Multi default fresh (as TXA), default mode default session-causal. (c) Fresh by default everywhere.
**Recommend (b).** Strongest guarantee reachable in both modes without changing either mode's default behaviour.

**OD-4. System time strictly increases per database** (resolves SR Coordinates "nondecreasing and may tie" against SR owner decision 2 and the Verus `system_time` laws; also corrects RR README "may not lead").
(a) Strict. (b) Ties allowed with `(position, ordinal)` precedence.
**Recommend (a).** The code already enforces it; ties come only from owned publications, which row 7 deletes; `Ref` loses the "superseded equal-time event" special case.

**OD-5. One total order per database** (changes SR token "partition roster", CAT SCAN11).
(a) One order; partitions shard resolvers and indexes under it (`ShardedOrder.tla`). (b) Partition-local orders with vector cuts and no cross-partition atomicity.
**Recommend (a).**

**OD-6. Tokens are logical coordinates** (changes SR owner decision 3 "A placed SQL token seals the original owner, partition position, physical generation, historical cap and clock interpretation", and TXA's XTDB `TimeBasis` interchange and sealed-v4 generation binding).
(a) Keep. (b) `(d, c, selectors, query clock, zone)`, RTDB format, no generation, owner or principal.
**Recommend (b).** Tokens then survive compaction, moves and lossless recovery as G4 requires; physical generation never appears in client-visible tokens or errors.

**OD-7. Reader lifetime: release-based holds in both modes, with an optional declared maximum `L`** (changes PRG "Reader lifetime" interim leases, FV's open "lifetime of a previously admitted read", and the code's XTDB garbage window in `maintenance/src/gc.rs`).
(a) XTDB garbage window, time-based. (b) Holds everywhere; `L` optional with definite `rtdb/basis-retired`. (c) Holds in Multi, window in default mode.
**Recommend (b).** Today's default mode admits a read that "may find its files gone" (gc.rs doc comment), which violates G6; (b) is the only option that never fails a read for missing data.

**OD-8. Retry window in history time, advertised, and expired keys refused** (changes SR "Receipt deadlines use the installed decision clock"; strengthens OPT-1, S7).
(a) Keep the installed decision clock and silent expiry. (b) `W` in `H`'s system time, advertised in the handshake; a key carries its first-submission time and is refused after `W`.
**Recommend (b).** It deletes a clock domain and makes "never two effects" unconditional.

**OD-9. Declared loss is client-visible** (strengthens MW §4.8, today operator-visible `Completed { source_cut, loss_policy }`).
(a) Operator-only. (b) The successor publishes `s`; tokens, await tokens and status lookups above `s` return `rtdb/history-truncated` or `unknown` at once.
**Recommend (b).** **[Codex]** (recovery, lineage)

**OD-10. Delete the directory-managed installed-journal mode** (changes SR "Certified decisions and fresh reads", increments 5–7, TXA "active-loglet quorum probes").
(a) Three replication modes. (b) Two: Kafka default, Multi on Logkeeper.
**Recommend (b)**, per the product constraint and MW §6. **[Codex]**

**OD-11. Funding, settlement and the Timed Store leave RTDB** (changes R-G5, MW §4.9; coordinates with LK OD-1(d), which points the timed protocol at "RTDB records").
(a) Bijection composes G2, G10, G18 and LK G12 `stamp`; time-gated visibility is a settle row in Bijection's schema. (b) Fallback: one generic Multi primitive, a commit guarded by a quorum-time cutoff, with no funding concept. (c) Status quo.
**Recommend (a), with (b) only if Bijection needs effects invisible in RTDB before settlement.** Needs Bijection's agreement to LK's `f + 1` stamp premise. **[Codex]**

**OD-12. Delete legacy funded appointments.**
(a) Keep read-only `TxStatus` until the last receipt window ends. (b) Delete now under hard cutover.
**Recommend (b)** if no production appointment remains, else (a) then delete. **[Codex]**

**OD-13. Custody becomes key domains; placement and release protocols move to Bijection** (changes V1A custody guarantees, `rtdb-custody-release-handoff.md`; keeps PRG "Forks").
**Recommend.** The engine keeps per-domain keys and domain-scoped grants for forks. **[Codex]** where in Multi.

**OD-14. Legal holds are Bijection policy; RTDB has no legal-hold concept** (new boundary; resolves the undefined erasure-versus-hold precedence C·U4 found).
(a) Bijection never issues ERASE, floor advance, retirement or key destruction under a hold; G19 grants deny ERASE to bypassing principals. (b) Engine "erase-blocking hold". (c) Engine defers physical destruction and keeps a custodian read path (C·OD-9(b)).
**Recommend (a)** (DEC-12). Needs Bijection legal sign-off.

**OD-15. Physical erasure in default mode requires sealed log frames** (resolves RR R6 "classic unsealed" against SR increment 6 "Classic Kafka database logs seal frames before enqueueing").
(a) Sealing mandatory in default mode; G12 holds in both modes. (b) G12 is Multi-only; default mode documents that unsealed Kafka segments retain erased bytes until Kafka retention.
**Recommend (a).** Kafka retains log segments past any deadline unless frames are encrypted under destroyable keys; critical infrastructure needs erasure in its default mode.

**OD-16. One erasure deadline `D`** (changes SR increment 7's two deadlines).
**Recommend** one configured `D` per key domain, default 120 s, recorded in the erasure's evidence.

**OD-17. Verifiable history is Multi-only.**
(a) Multi only. (b) Also sign default-mode replica frames.
**Recommend (a).** Default mode stays XTDB-style; auditors who need G18 choose Multi. State it in the product contract.

**OD-18. `rtdb.store.v1` becomes an adapter over SQL batches, owned by RTDB, with one handoff verb** (changes OBS: engine-native Store replay path, `ClaimWriter`/`FenceWriter`/`HandoffWriter`, build dependency on the Bijection repository; MW §4.12 four handoffs).
**Recommend:** Store effects are ordinary batches, `BranchIndex` a derived index under G4; RTDB versions the proto and Bijection pins RTDB; one `handoff(d, from_epoch) → { cut, last_writer }`. **[Codex]**

**OD-19. The hosted operation index and route queue leave the activation stream** (changes MW §4.6 "History").
**Recommend:** root and control streams carry only bindings, lineage and successor declarations. **[Codex]**

**OD-20. Retire XTDB/JVM parity guarantees** (CAT COMPAT01, COMPAT03–COMPAT06; JVM reverse handoff).
**Recommend: retire**, confirming the existing "XTDB compatibility: not a constraint".

**OD-21. Liveness bounds are product parameters, not theorems** (lease 3 s, drift 250 ms, `D`, replay budget, activation time).
**Recommend: confirm**; publish them as SLOs measured in qualification.

**OD-22. Adopt cross-tenant noninterference for rows, scores and errors** (CAT API13 Candidate → G15, G19.3).
**Recommend: adopt**; timing is bounded by budgets, not made noninterfering.

---

## 9. Repository facts found while converging

- **Default mode violates G6 today.** `rust/crates/maintenance/src/gc.rs` (`GarbageConfig`, default `garbage_lifetime` 24 h) says "Readers register nothing, so a read of a catalog older than the window may find its files gone", while SR lists `garbage_lifetime` under "Deleted". M found this; confirmed.
- **System time.** SR Coordinates says "nondecreasing and may tie"; SR owner decision 2 and Verus `system_time` (`TIME-SYSTEM-STRICT`, `TIME-SYSTEM-MINIMAL`) enforce strict advance. RR README line 25 ("may not lead") contradicts SR and PRG ("may lead"). P's claim that automatic time is `max(now, prev + 1)` matches the Verus laws, but SR Coordinates still states plain `max(prev, observation)`.
- **Tokens.** TXA states XTDB `TimeBasis` interchange and a sealed v4 token "binding it to the issuing principal, journal history and storage generation", which conflicts with SR "XTDB … compatibility is not a constraint" and with G4.
- **Implicit fresh basis uses the installed-journal mechanism.** TXA: "An implicit linearizable basis names the exact, held, applied certified cut selected … by active-loglet quorum probes", while MW §4.5 uses LK `head(Linearizable)`. OD-10 removes the former.
- **Sealing in default mode.** RR README row R6 says "classic unsealed"; SR increment 6 says "Classic Kafka database logs seal frames before enqueueing" (OD-15).
- **`Kernel.tla` is the composed kernel model**, not a placement model (C·D21 was wrong; DEC-15).
- **`rtdb-v1.allium`** (the "stateless consumer surface") carries `ManagedWorkloadCreate`, `IndependentManagedWorkloadIssuers`, `ManagedWorkloadAssignment` and `ScopedCustodyEvidence`: platform concerns in the engine surface.
- **OBS** makes a fresh RTDB build depend on the Bijection Git repository.
- **MW §2.1** still lists verbs LK deletes or moves (`trim_with_bookmark`, `open_keyed`, `append_timed_original`, `verified_*`).
- **Two definitions of GC-1, GC-2, DUR-2, LIVE-2** exist in SR and FV, in different words; this list replaces both.
- **CAT baseline** is `e86af7f12`; several CELL and LOG items describe pre-Logkeeper designs.
- **REC's normal recovery claim** assumes "an intact quorum of the currently authoritative Logkeeper ensemble", and says "survival with only Kafka and S3 is outside the current multi-mode guarantee".
- **Verification counts** in P were confirmed: 71 `.lean` in `verification/lean`, 76 Verus areas, 97 `.tla` in `verification/tla`.

---

## 10. Traceability (old → new)

| Old | New |
| --- | --- |
| FV TX-1; CAT TX01, TX05, TX09, LOG01, LOG04–07 (mechanism), LOG09; REC S1; MW W2, I2, I3; SR Coordinates; CDC02 | G1 |
| FV TX-2; CAT TX02–04, TX10; Maude `Resolution` | G2 |
| FV DUR-1 (ack); CAT SESS10, TX06, LOG03, CDC04; REC S2 (durability); R-G1 (in model) | G3 |
| FV TIME-1, TIME-2 (DELETE/query), COMPACT-1, FTS-1, FTS-2; CAT TIME, VAL, QRY01–13, SCAN01–09, IDX, FMT, COMP (COMP06 lemma), FTS | G4 |
| FV SNAP-1; CAT SESS03–05, SESS09, TX07, TX08, TX12, SCAN07, SCAN10, SCAN11, IDX08, API10; R-G3 (linearizable); SR owner decision 3 | G5 |
| FV/SR GC-1, GC-2; CAT GC01–07, STORE03, STORE05–07, CELL13; REC S3; MW T0–T3; PRG reader lifetime | G6 |
| FV/SR LIVE-2; CAT GC04, COMP11, RES11 (storage) | G7 |
| FV DUR-1 (replay), DUR-2; REC S2, S4, S5; CAT LOG08, LOG10, STORE09–11, GC05, GC07, GC08, CELL09, COMPAT02; MW W5 | G8 |
| R-G1 (beyond model), R-G6 (successor), MW §4.8 R1–R5, LK A8 | G9 |
| FV OPT-1; REC S7; R-G4; CAT TX11, CELL08 (retry), API08, API14; RR R8 | G10 |
| FV TIME-2 (ERASE), OPT-3; CAT TIME07, TIME08; SR owner decisions 4, 6 | G11 |
| FV OPT-2; CAT GC09, GC10, STORE12; SR owner decision 5; RR R6, R7 | G12 |
| R-G7; CAT FMT04, FMT09, SESS07, API11 | G13 |
| FV LIVE-1; REC progress; CAT LOG02, SESS01, RES03–06, RES09, RES10 | G14 |
| CAT API13 (data), CELL07, CELL15 | G15 |
| R-G2 (activation); MW I1, A5, A9; CAT CELL01–05, CELL10–12, LOG11, LOG13 | G16 |
| R-G2 (writer), MW W1–W5; CAT CELL04–06, CELL08–11, RES07 | G17 |
| MW §4.11 S1–S3, I4, A6; R-G6 (signed); CAT LOG12 (Multi) | G18 |
| CAT API01–04, API12, API13 (scores/errors), CELL03 (routing); V1A managed-workload guarantees | G19 |
| CAT RES01, RES02, RES04, RES08, RES11 (idle), RES12 | G20 |
| R-G5; MW §4.9; SR funded and receiver rows | G21 |
| SR shared custody (policy); PRG Forks (policy); V1A custody guarantees | G22 |
| CAT SESS02, SESS06, SESS08, API05–07, API09; CDC01, CDC03, CDC05–12 | adapter/frontend layer (refines G3, G5, G13) |
| CAT STORE01, STORE02, STORE04, STORE08 | A-obj (assumption and provider refinement) |
| CAT COMPAT01, COMPAT03–06, CELL14, LOG11 | deleted (OD-20, row 25) |

---

## 11. Where implementation touches the Codex lane

Step 0 is this document only. Later steps would touch:

| Step | Area | Codex territory? |
| --- | --- | --- |
| Lean `RTDB.Core`/`Repr` and Verus re-links for G1, G2, G4, G10, G11 | `tx`, `replication`, `trie`, `index`, `maintenance`, `query`, `temporal` | No (but row 7's `tx/src/hosted_control` deletion borders funding: coordinate) |
| P1 Kafka refinement, P5, P6, holds in default mode, garbage-window deletion (OD-7), token change (OD-6), retry-window change (OD-8) | `replication`, `storage`, `maintenance`, `tx`, `sql`, `pgwire`, `flight-sql` | No |
| Default-mode sealing (OD-15), physical-erasure fold (row 26) | `kafka`, `crypt`, `storage`, `db` (non-Multi) | No |
| P1 Logkeeper instantiation, one fence (OD-2), hold unification (row 12), LK verb removal (row 21), `VerifiedCut` (row 19) | `db/src/multi/**`, `rust/crates/multi/**`, `server/src/multi/**`, `journal-logkeeper` | **Yes** |
| Timed Store and settlement removal (OD-11, OD-12) | `db/src/multi/timed_store.rs`, `server/src/multi/activation/**`, lineage, `node/src/node/funded_mutation_clock.rs`; `flight-sql/src/v1/store/timed_append.rs` | **Yes** (the `flight-sql` file is outside the lane) |
| Declared-loss visibility, lineage proofs (OD-9, G16, G18) | `db/src/multi/backup/**`, lineage, `server/src/multi/activation/recovery.rs` | **Yes** |
| Installed-journal mode, broker and transfer deletion (OD-10, row 4) | `server/src/multi/**`, `storage`, `crypt` | Partly (the `server/src/multi` parts) |
| Handoff verb and Store adapter (OD-18), route queue move (OD-19) | `server/src/multi/**`, `node`, `rust/crates/multi/**`, `index/src/branches.rs`, `flight-sql` store | **Yes** for the Multi and node parts |
