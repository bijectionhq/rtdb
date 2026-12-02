# Boundary 3: the temporal resolver (converged)

2026-12-02. This file merges three drafts into one design:
- `drafts/3-temporal-minimal.md` (**M**)
- `drafts/3-temporal-consumer.md` (**C**)
- `drafts/3-temporal-proof.md` (**P**)

Every repository claim below was re-checked in RTDB at the task pin `79843c049f`, using only `git show`, `git ls-tree` and `git grep`. Nothing was built or run.
`origin/main` is now `4c8543494880`. `git diff --stat 79843c049f origin/main` is empty for every path this file cites: `rust/crates/{temporal,search}`, `types/src/{time,interval_step}.rs`, `tx/src/{system_time,resolver}.rs`, `tx/src/resolver/interactive.rs`, `query/src/scan.rs`, `node/src/{session,node}.rs`, `maintenance/src/merge.rs`, `index/src/live.rs`, `verification/**`, and `dev/doc/{compaction,db}.allium` and `structural-redesign.adoc`.

**Inputs.**
- `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md`, cited as **00** (G-ids, DEC-n, OD-n, §6 row n).
- Logkeeper `verification/kernel/00-guarantees.md`. This boundary uses only LK G12 `stamp`: physical time lives outside stream state, so RTDB system time is a history coordinate and not a deadline clock.
- Logkeeper `2-takeover.md`, which now exists. From it this file borrows law K0: a guard that can only refuse leaves the laws proved over the unguarded step intact.
- Logkeeper `verification/link/`, on Logkeeper `main`: `Bridge.lean`, `Equivalences.lean`, `mappings.py`, `specs.json`, `controls.json`, `run.py`.

**Abbreviations** follow 00: SR, FV, CAT, PRG, RR. In addition:

| Short | Path at `79843c049f` |
| --- | --- |
| **TMP** | `rust/crates/temporal/src/lib.rs` (574 lines: `PolygonCalculator`, `AdmittedPolygonCalculator`, `PointSystemCoverage`, `HistoryResolver`, `visibility`, `resolve_ordered`, `event_applies_at_cut`, `CalculatorState::classify`) |
| **CST** | `rust/crates/temporal/src/ceiling_step.rs` (Verus-annotated ceiling steps) |
| **EST** | `rust/crates/temporal/src/event_step.rs` (`applies`, `recency_step`, `position_visible`) |
| **IST** | `rust/crates/types/src/{time,interval_step}.rs` |
| **STM** | `rust/crates/tx/src/system_time.rs` |
| **SCN** | `rust/crates/query/src/scan.rs` |
| **DBA**, **CPA** | `dev/doc/db.allium`, `dev/doc/compaction.allium` |

---

## 0. Verdict, and the convergence record

### 0.1 Verdict

The three drafts agree on the core, and the repository confirms it.
The temporal resolver is a pure function: it takes ordered per-entity events and a read basis and returns the visible history. Its kernel is **three primitives**:

1. **`assign`** gives a batch its system time (G1.4).
2. **`admit`** gates one event against the basis. It is the only place that knows the cut, the system-time cap, ERASE and the refusal (G5.1, G5.4, G5.5, G11).
3. **`step`** checks the event's order, emits the event's cells of the per-entity *ceiling*, then overwrites the ceiling (G4).

Everything else is derived and proved equal to the general fold: point lookups, point-system coverage, search rectangles, recency, the basis arithmetic from SQL selectors, and row projection.
Six corrections to today's code and documents follow from the guarantees:

- **(a) An ERASE beyond the read's cut refuses; it does not mask.** EST `position_visible` returns `Some(true)` for an erase at any position (`if erase { return Some(true); }`). Verus `temporal_admission/laws.rs:56` `exact_cut_excludes_a_later_position_and_applies_erasure` certifies that behaviour. The result is a silent answer that differs from `Ref(H[..c])`, which breaks G4 and G5.4. The converged rule (OD-T1) is a deterministic function of the history: a read admitted when the head is at `a`, at cut `c`, refuses if and only if it meets an entity erased in `(c, a]`.
- **(b) Strict time turns the cut into a time.** Under G1.4 strictness (00 OD-4) plus atomic batches, `(position, ordinal)` orders exactly as `(system_from, ordinal)` does, and `pos ≤ c ⇔ t ≤ t_c` (law TH1). Several mechanisms exist only for owned publications that tie in time, and 00 row 7 deletes those publications. They can therefore go: the event's separate `position`, the `i128` precedence encoding, `written_in`'s T7 tie caveat, the archive projection, and the owned position masks (OD-T3).
- **(c) Ties survive inside a batch.** Every operation of `b_i` carries `t_i`, so precedence by ordinal, and the zero-length system interval of a same-batch superseded event, are still needed. 00 OD-4's sentence "`Ref` loses the 'superseded equal-time event' special case" holds across batches only. This is correction **C1** to 00 (DEC-T3).
- **(d) `Redacted` is not a history operation.** It is a withheld payload. It leaves the kernel, and the observable rule "never substitute an older winner" becomes a payload-fetch law (TD5, OD-T6).
- **(e) Two consumer needs are unmet today.**
  - **Read-your-writes under the default valid time.** In default mode the query clock is the wall clock, so a follower whose clock is behind the cut cannot see its own acknowledged write (OD-T5).
  - **Bounded clock poisoning.** A supplied system time far in the future moves every later automatic time with it. This breaks G1.4's own accuracy clause for batches that supplied nothing, and the G10 window (OD-T4).
- **(f) Range rows are not canonical today.** A version's rows split wherever a same-batch later write chunked its span. The converged kernel keeps its ceiling in normal form, so rows are the maximal runs of a constant `_system_to` (OD-T7).

Today there are five production resolvers: `PolygonCalculator`, `AdmittedPolygonCalculator`, `PointSystemCoverage`, SCN `AsOfResolver`, and compaction's `resolve_same_time`.
There are five reference semantics: `lean/History.lean` `point`, `multi/lean/TemporalHistory.lean`, `ordered-index/Temporal.lean` `tableAt`, `lean/ExactTemporalCut.lean`, and the Python oracle `verification/run.py:2194` `write_generated_temporal_trace`.
The temporal properties are also covered by a TLA model (`tla/ExactTemporalCut.tla` plus 8 `.cfg`) and by dormant Kani harnesses (`temporal/src/proofs.rs`, `temporal/tests/proofs.rs`; no runner in `verification/` names Kani).
The target is **one** Lean reference `RTDB.Core.Temporal.Ref`, one budgeted Rust fold, and three representations, each proved by simulation. Verus covers the step functions, which are linked to the Lean steps.

### 0.2 Decisions where the drafts disagreed

| DEC | Question | M | C | P | Decision and reasoning |
| --- | --- | --- | --- | --- | --- |
| **T1** | Kernel primitives | `assign_time`, `admit`, `step` | `assign`, `select`, `resolve` | 7 step functions | **`assign`, `admit`, `step`.** C's `select` is pure arithmetic over selectors that no guarantee needs as a separate decision, so it is a derived function with laws TB1–TB6. P's seven functions are the Verus-level decomposition of `step` and `admit` (§4.1); they are not separate primitives. |
| **T2** | Event coordinate | Mandatory `(tx, ord)` | `(system_from, commit_position)` | `(system_from, ordinal)` | **`(t, ord)`, with `ord` = today's `EventPosition.ordinal` (u64, per transaction).** `system_from` must be stored anyway: it is the `_system_from` column. Under WF a stored `tx` is redundant, and redundant data creates a consistency obligation with no consumer. The read cut is already a time in the code: SCN `bounds` uses `snapshot.system_time_cap()`. Strictness is enforced where it originates (`assign`) and checked where it is consumed (Apply refuses a non-increasing `t`; `step` refuses a non-decreasing coordinate). `commit_position` is the owned-path counter (`index/src/live.rs:1684`, `:1735`, `:1978`) and goes with row 7. → OD-T3 |
| **T3** | Ties inside a batch | L21 batch normalisation | `ord` kept | Correction C1 | **Keep ordinal precedence in `Ref`; record C1 against 00 OD-4.** Considered and rejected: normalising each batch at `Resolve`. It would make `H` differ from what the client submitted, which G18 signs, and compaction still needs the normal-form lemma for L0 pages. |
| **T4** | Erase beyond the cut | Kernel `admit` → `Refuse` | Resolver has no such concept; key shell refuses after `D` | Shell `disclose` refuses on a retained later erase | **Kernel `admit`, with an explicit admission head `seen`.** This makes refusal a pure function of `(q, H[..a], c)` (TD4), which only the kernel can state. C's per-read refusal by the key shell is kept, but only for the after-`D` case (OD-T11). → OD-T1 |
| **T5** | `Redacted`, `ResolvedImage::Erased`, `rtdb.temporal/erased-assertion` | Delete | Delete | Disclosure image; merge error code | **Delete from the kernel. A withheld payload refuses at fetch (TD5), and the error code merges into `rtdb/erased-under-view`.** → OD-T6 |
| **T6** | External/CDC time hint | `Observed`, stepped | `AtLeast`, stepped | `external_time` alias, stepped | **Agreed: stepped.** All three, and SR line 33 ("stepped past the preceding system time"), contradict 00 G1.4's two-case wording. → OD-T2 |
| **T7** | Lead of a supplied time | Unbounded (SR owner decision 2) | Bound `Λ` | Unbounded | **Bound `Λ`, applied to explicit times and to hints.** An unbounded lead falsifies G1.4's accuracy clause for every later batch that supplied nothing. → OD-T4 |
| **T8** | `i64::MAX` as a system time | not addressed | ST4: never assign | OD-T6: `MAX` not addressable | **Never assign `tMax`; addressable instants are `[tMin, tMax)`.** STM `automatic_time` returns `last + 1` up to `i64::MAX`, while `tMax` means "open" in rows (SCN `Interval::new(header.system_from, Timestamp::MAX)`). It is folded into OD-T2 because a supplied `MAX`, admitted today, becomes a refusal. |
| **T9** | Query clock | Not addressed | `max(clock, t_c)` in both modes | Not addressed | **Adopt C.** Verified: `node/src/session.rs:693–696` raises the clock to the cut's time only under `#[cfg(feature = "multi")]` for journal captures. `node.rs:4724` does so only with a decision clock; otherwise it uses `query_instant()`, which is `now()`. → OD-T5 |
| **T10** | Row decomposition | Ceiling cells | Canonical coalesced rows | Equal modulo merging adjacent cells | **Canonical rows, obtained by keeping the ceiling in normal form** (no two adjacent cells with equal ceilings). Emission then yields maximal rows with no extra pass. P's "≈ modulo merging" admits two observable answers for one history, and G4 promises one. CST `overwrite` never merges today. → OD-T7 |
| **T11** | Empty valid span in a write | Drop at `Resolve` | Refuse at `Resolve` | not addressed | **Refuse.** G13 prefers a definite error to a write that silently does nothing. Spans the engine derives (for example `FOR PORTION OF` pieces) are never emitted empty. → OD-T8 |
| **T12** | The cap gates ceilings | L18 | T-NOLEAK | OD-T2 "make normative" | **Agreed; not an owner decision.** It confirms today's behaviour (EST `applies`, used by `classify` with `system_time.upper()`) and becomes law TR6. |
| **T13** | Where selector arithmetic lives | Frontend (TIME12) | `temporal::basis::select` | Frontend | **Split.** The window arithmetic (default system time = cut, a future selection collapses to the cut, `BETWEEN` inclusive, reversed bounds empty) moves out of SCN `bounds`/`dimension` (l.4134–4170) into a pure `temporal::basis`. Expression evaluation, time zones and precision stay in `query`/`expr` (TIME12). |
| **T14** | `clamp_valid_time` | Move to `select` | Move to projection | Kept in `admit_fragment` | **Projection only.** It is a property of the output window, not of visibility, so no resolver constructor takes it. |
| **T15** | Kani harnesses | Retire | Port to Verus, then retire | Retire | **Port, then retire.** The `one_split_*` facts go to Verus `cell_window`, and `three_range_recency_*` to `recency_step`. Nothing is lost when Kani goes. |
| **T16** | Erase-marker retention | Claims compaction omits markers (CPA 185) | Not addressed | Claims markers are retained | **Both were partly right.** General compaction keeps erase markers (`merge.rs` treats an erase like any event and gives it a recency), and L0 normalisation keeps the latest marker with `Interval::ALL` (`merge.rs:708–713`). It omits them only for expiring transaction-metadata tables (`merge.rs:967`; CPA line 185). → OD-T9 (owned by boundary 4) |
| **T17** | Verus area layout | 4 separate areas | Plus `temporal_point` and `temporal_basis` | One merged `temporal` area | **One area per production crate**: `temporal` (merging `ceiling` and `temporal_admission`, plus the new order, point, coverage and basis steps), and `interval_intersection` (`types`), `system_time` (`tx`) and `search_visibility` (`search`) unchanged. Areas then mirror Lean modules one to one. |
| **T18** | Verus-to-Lean link | Reverse the `lean/*.py` projection | Same | Port Logkeeper `verification/link/` | **Port the Logkeeper bridge.** It exists, has link controls, and implements 00 §7's generated check. One bridge serves both projects. |
| **T19** | Lean package path | `verification/lean/RTDB/**` | Same | New `verification/rtdb/` | **`verification/rtdb/`.** `verification/lean` has no `lakefile`: `run.py` compiles its files one by one. 00 §7's single package needs a new Lake root. The other boundaries must use the same root. |
| **T20** | Interactive transactions take their time at open (`resolver/interactive.rs:21–25`) | not addressed | not addressed | Lemma | **Keep, as lemma TS10.** Commit refuses an advanced basis, so the time assigned at open is a valid successor. |
| **T21** | Erase scope through inherited origins (DBA 32) | Move to `Resolve`/fork layer | not addressed | not addressed | **Move out of the resolver.** `Resolve` expands a unit erase into per-IID ERASE events at its own position, and origin selection stays in fork lineage. The kernel sees only entity-wide ERASE. |
| **T22** | Report `t_c` with every read | not addressed | Adopt | not addressed | → OD-T10 |
| **T23** | `bijection.at` world clock in the engine session (`session.rs:344`, `:466`, `:545`, `:673`, `:755`) | not addressed | Move to the Bijection adapter | not addressed | **Move.** It is an application concept. The adapter passes an explicit statement clock (`options.clock_time` already exists). |
| **T24** | Verus law `exact_cut_excludes…applies_erasure` | Invert into a negative control | Delete | Delete | **Invert.** The mutation "apply the later erase" must keep failing, so the old law survives as evidence that the refusal is enforced. |
| **T25** | Search `_system_to` leak under a cap | — | Recompute under the cap (step 10) | Membership only (T-F3c) | **Membership law only.** `search/src/accelerate.rs` computes no `system_to`; the scan's general fold reports it. Rectangle membership at any bounds equals the fold's, by TR4. Rows come from the fold, so TR6 covers the leak, and the search control checks membership. |
| **T26** | Law names | — | Rename Verus `RTDB-TIME-nn` (they collide with CAT `TIMEnn`) | — | **Rename** to the ids of §3. |

---

## 1. Guarantees delivered, and assumptions

### 1.1 Who observes what

| Observer | Observes | Relies on |
| --- | --- | --- |
| SQL client (pgwire, Flight SQL, ADBC, embedded) | Rows of temporal queries; `_valid_from/_to`, `_system_from/_to` (open end = `NULL`) | One bitemporal semantics on every node, tier and path (G4) |
| The same client, issuing default queries | Current rows: valid time at the query clock, system time at the cut | Reading its own writes (G5.2), which fails today in default mode (OD-T5) |
| Writing client | The batch's system time (receipt, `_system_from`) | Strict increase; a supplied time is admitted or the batch aborts (G1.4) |
| Client that erases then reinserts | Erased versions gone at every system and valid time | No resurrection (G11.1) |
| Auditor | `FOR SYSTEM_TIME AS OF u` and `ALL`; re-runs at a token | The past changes only through a recorded ERASE (TR16); `AS OF u` reveals nothing at or after `u` (TR6); an exact token answers exactly or refuses (G5.4) |
| Operator | Answers before and after compaction, recovery, failover and acceleration | Representation independence (G4 through P4) |
| Other sessions and tenants of one database | The database's system time | No session can push the clock into the future for everyone (OD-T4) |
| Bijection | Exact-cut reads (`dev/doc/rtdb-multi-bijection.md`, Funrun) | G5.4; system time is not a physical deadline clock (00 OD-11, LK G12) |

### 1.2 Guarantees this boundary delivers

| G | Clause owned here | Share |
| --- | --- | --- |
| **G1.4** | System time is assigned once per batch and strictly increases. An automatic time is `max(observation, t_{i−1}+1)`. A hint is stepped. An explicit time is admitted only if `> t_{i−1}` and within the lead bound, otherwise the batch aborts. `tMax` is never assigned. | Full for the assignment function. Carrying the recorded time to every replica is G1's log boundary. |
| **G4**, temporal part | Two independent axes; half-open intervals and sentinels; precedence by `(t, ord)`, which equals `(position, ordinal)` by TH1; correction scope; DELETE; ERASE masking at every cap; no resurrection; per-entity isolation; canonical rows; every specialised path equals the general fold (CAT TIME01–TIME11) | Full. Value, type and SQL semantics belong to other boundaries. |
| **G5.1, G5.4, G5.5**, semantic half | A read evaluates exactly `H[..c]`. A cap filters within the cut and never selects another. An exact cut answers `Ref` or refuses definitely. | Resolver half (TR5, TR13, TD1–TD4). Admission, tokens and waiting belong to the read boundary. |
| **G11.1** | Fresh views behave as if erased versions never existed, at every system and valid time | Full (A-det only) |
| **G11.2**, non-substitution half | An answer is never a substitute: it is either `Ref(H[..c])` or `rtdb/erased-under-view` | TD1, TD5. The deadline `D` and key destruction are G12's. |
| **G13.2**, local | Unsorted input, a non-increasing coordinate, an exhausted time, an empty event span and a withheld winner all give typed errors before any wrong row | Full for this boundary's inputs |
| Contributions | G2 (`assign` is the first step of `Resolve`); G5.2 (query clock, OD-T5); G8 (time is data, so replay never calls `assign`: TS9); G10.4 (the retry window is measured in `t_i`) | Consumer of this boundary |

### 1.3 Assumptions (theorem hypotheses, never axioms)

| ID | Statement | Discharged by |
| --- | --- | --- |
| **T-A1 WF(H)** | Batch times strictly increase and are addressable. All operations of a batch share `t_i` and have distinct ordinals in original order. Batches are atomic (G1.2). Put and delete spans are non-empty. | `assign` (TS1, TS6, TS7) and `Resolve` (OD-T8) establish it. Apply re-checks strictness and fails closed (`rtdb/journal-regressed` family, G1.3), which is boundary 1's obligation. `step` re-checks per entity (TF4). |
| **T-A2 Order** | The shell feeds each entity's events newest first by `(t, ord)`, with IIDs ascending | Scan, compaction and search shells. The kernel **checks** this and refuses `xtdb/unsorted-events` (TF4). Today `classify` checks `system_from` only, not the ordinal (TMP l.149–160). |
| **T-A3 Completeness** | For every IID the read scans, the representation delivers every event of `H[..c]` that can win at some point, before any value predicate (CAT SCAN01, SCAN03; TMP `resolve_ordered` "without applying value predicates") | Representation boundary (00 P4), and the shell rule "an unreadable page refuses" (G13) |
| **T-A4 Erase knowledge** | The representation consulted by a read admitted at head `a` lets the reader enumerate every ERASE with `t ∈ (t_c, t_a]` for the IIDs it scans | Compaction boundary (OD-T9) |
| **A-det** | Every function here is deterministic | 00 §1 |
| **A-clock** | Used only by G1.4 accuracy, as the observation fed into `assign`. No safety law mentions a clock (LK K0 pattern). | — |

---

## 2. The minimal kernel

### 2.1 State

The kernel has **no persistent state**. A read holds one transient state per entity, which is dropped at the next IID:
- **`Ceiling`**: a step function from valid time to a system-time ceiling. It is stored as bounds `b[0]=tMin < … < b[n]=tMax` and ceilings `c[0..n)`, as in CST `valid_ceiling`. It starts as `[tMin,tMax) ↦ tMax`. A new invariant **`Normal`**: `c[j] ≠ c[j+1]` for every `j` (DEC-T10).
- **`Cursor`**: `{ iid, last: Coord, erased: bool }` (TMP `EntityState` plus the ordinal).

`assign` reads only the predecessor's recorded time. It has no clock, no position counter, no budget, and no owned or archive mode.

### 2.2 Types

```rust
pub struct Ts(pub i64);                          // µs. tMin = i64::MIN, tMax = i64::MAX = "open"; addressable = [tMin, tMax)
pub struct Span  { lo: Ts, hi: Ts }              // half-open; windows may be empty (lo == hi); event spans are non-empty (T-A1)
pub struct Coord { t: Ts, ord: u64 }             // lexicographic; replaces EventHeader.position/commit_position (OD-T3)
pub enum   Op    { Put, Delete, Erase }          // Redacted deleted (OD-T6); Erase is entity-wide
pub struct Event { iid: Iid, at: Coord, valid: Span, op: Op }
pub struct Basis { cut: Ts, seen: Ts, cap: Ts }  // cut = t_c; seen = t_a ≥ cut (admission head); cap ≤ cut + 1, exclusive
pub struct Window { valid: Span, system: Span, clamp_valid: bool }
pub enum   Admit { Skip, Apply, Refuse }         // Refuse ⇒ rtdb/erased-under-view for the whole read
pub enum   TimeReq { Observed(Ts), Hint { hint: Ts, observed: Ts }, Explicit { requested: Ts, observed: Ts } }
pub enum   TimeRefusal { NotAfterPredecessor, LeadsTooFar, Exhausted }
```

### 2.3 Primitives (exact signatures)

```rust
// P-T1 (G1.4) rust/crates/tx/src/system_time.rs. Replaces advances, automatic_time, external_time.
pub(crate) fn assign(lead: Option<u64>, prev: Option<Ts>, req: TimeReq) -> Result<Ts, TimeRefusal>;
//   bound(o)               = o + lead, or tMax when lead = None
//   step(x)                = max(x, prev + 1), or x at genesis
//   Observed(o)            -> step(o)
//   Hint{h, o}             -> step(min(h, bound(o)))                        (stepped, never aborts)
//   Explicit{r, o}         -> r  if prev < r ∧ r ≤ bound(o)
//                             else NotAfterPredecessor / LeadsTooFar        (the batch aborts and takes assign(Observed(o)))
//   any result ≥ tMax      -> Exhausted                                     (xtdb/time-overflow; fail closed)

// P-T2 (G5.1, G5.4, G5.5, G11.1) rust/crates/temporal/src/event_step.rs. Replaces applies + position_visible.
pub(crate) fn admit(e_t: Ts, erase: bool, b: Basis, entity_erased: bool) -> Admit;
//   e_t > b.seen                 -> Skip      (outside the read's knowledge: determinism, TD4)
//   e_t > b.cut, erase           -> Refuse    (ERASE beyond the cut: never mask, never ignore; OD-T1)
//   e_t > b.cut                  -> Skip
//   entity_erased                -> Skip
//   erase                        -> Apply     (regardless of cap: TIME07)
//   e_t < b.cap                  -> Apply
//   else                         -> Skip

// P-T3 (G4) rust/crates/temporal/src/{order_step,ceiling_step}.rs
pub(crate) fn step(c: &mut Ceiling, cur: &mut Option<Cursor>, e: &Event, a: Admit,
                   emit: impl FnMut(Span /*valid piece*/, Ts /*system_to*/)) -> Result<(), Unsorted>;
//   1. order: Err(Unsorted) iff e.iid < cur.iid, or (e.iid == cur.iid and ¬(e.at < cur.last)), before any state change
//   2. new IID: reset c to [tMin,tMax) ↦ tMax and cur.erased = false
//   3. a == Apply, op == Erase: cur.erased = true
//      a == Apply, op != Erase: emit each cell of c restricted to e.valid as (piece, ceiling),
//                               then c := normalise(overwrite(c, e.valid, e.at.t))
//   4. cur.last = e.at
```

**Derived functions, proved and not primitive:**
- `visible(events, b) -> Result<Vec<Row>, TemporalError>` is the fold of `admit` then `step`. A row is `(src, valid, [src.t, system_to))`, and a row whose system span is empty is dropped. It generalises TMP `visibility`/`resolve_ordered`.
- `project(row, w: Window) -> Option<Row>` is IST `admit_fragment` with clamping. The system window's upper bound is also the basis `cap`, which is an input filter in `admit`. Its lower bound is only an output filter. TR4 and TR6 state this split.
- `basis::window(cut, clock, system: Sel, valid: Sel) -> Result<(Ts /*cap*/, Window)>` and `basis::query_clock(observed, explicit, cut) = max(explicit.unwrap_or(observed), cut)` (OD-T5). Both are the pure part of SCN `bounds`/`dimension`.
- Representations: `PointCell` (today's SCN `AsOfResolver` with `covers_history`/`skip_entity`), `Coverage` (TMP `PointSystemCoverage`), `Rectangles` (TMP `visibility` + `Rectangle::meets`, plus `search/src/rectangle.rs`), and `Recency` (EST `recency_step`). Each has an abstraction function to `Ceiling` and a simulation lemma (TF5, TF6).

**Disclosure is a shell rule, not a kernel state.** The payload fetch for a winning row maps a withheld or undecryptable payload to `rtdb/erased-under-view`. It never falls through to another version (TD5).

### 2.4 Why this is minimal

- **`assign` is forced by G1.4.** Three request kinds are the least that keep SQL's "explicit, else abort" (SR line 11), CDC's "hint, stepped" (SR line 33) and automatic smoothing.
- **A two-time basis `(cut, cap)` is forced.** `verification/lean/Minimality.lean:5` `single_system_coordinate_cannot_express_fresh_erase` proves that no read indexed by one system coordinate matches fresh-erase semantics. `seen` is forced by TD4: without it, whether a read refuses depends on which representation it happened to consult.
- **`admit` is forced** because erase and cap differ exactly here. Without it, either the cap masks erases (resurrection) or the cap selects a cut (a G5.5 violation).
- **`step` is forced by G4's range answers.** Point answers alone could use a scan, but `_system_to` and range rows need the ceiling.
- **Representations are not forced.** Each is kept only with an `α` theorem; OD-T12 lets the owner drop them.

### 2.5 Deleted, merged or moved

**[Codex]** marks the lane `codex/funded-recovery-hosted-integration` (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement).

| # | Mechanism (path at `79843c049f`) | Forced by | Verdict → destination |
| --- | --- | --- | --- |
| R1 | `PolygonCalculator` beside `AdmittedPolygonCalculator`; `HistoryResolver::new` (TMP l.179, l.464). Unbudgeted, yet reachable in production through `visibility` → `search/src/file/write.rs:258`. Other callers: `index/tests/live_index.rs:568`, `maintenance/tests/merge.rs:684`, `conformance/src/controls.rs` | G4 needs one fold | **Merge** into one budgeted `Resolver` over `step`. The shell calls `required(e)` to reserve memory, then `step`, so `step` itself is total. |
| R2 | SCN `AsOfResolver`, `covers_history`, the `skip_entity` decision (l.1178–1232); also `query/src/accelerate.rs` | — (performance) | **Move** to `temporal::repr::PointCell` with simulation TF5a. The scan keeps the merge heap. |
| R3 | `PointSystemCoverage` (TMP l.363) | — (performance) | **Keep** as `temporal::repr::Coverage` with TF5b |
| R4 | EST `position_visible` erase rule; `event_applies_at_cut` (TMP l.9); its only caller is SCN l.3738 (`owned_transaction_cut`) | Contradicts G4 and G5.4 | **Replace** with `admit` → `Refuse` (OD-T1) |
| R5 | `EventOp::Redacted`, `ResolvedImage::Erased`, `rtdb.temporal/erased-assertion` (IST l.144–149; SCN l.1219; DBA 211–217) | Owned only | **Delete**. Withholding becomes a fetch refusal (TD5, OD-T6). |
| R6 | SCN owned and archive branches: `owned_position_mask`, `owned_transaction_cut`, keyed identities, `requested_artefacts`, `archive_history` ("resolve the system dimension by transaction position", l.3683–3760), `ARCHIVE_TX_FROM/TO`, `OWNED_EVENT_POSITION_COLUMN`, `OwnedPointVersion`, `OwnedRevealed` (IST); `query/src/owned_range_order.rs` | 00 row 7 | **Delete** with row 7. Callers in `node/src/node/{owned_changes,historical_owned_read,hosted_observation}.rs` are **[Codex]**. |
| R7 | `EventHeader.position: Option<EventPosition>`, `commit_position`, `precedence`'s `i128::MIN + commit_position` encoding, `written_in`'s T7 caveat (IST l.258–290) | TH1 makes `(t, ord)` total | **Collapse** to `at: Coord` (OD-T3) |
| R8 | STM `advances`, `automatic_time`, `external_time`, plus the Store's own `automatic_time(last_sql_time, …)` (`tx/src/transact.rs:2000`) | G1.4 needs one rule | **Merge** into `assign`. The Store call moves with the Store adapter (00 OD-18). |
| R9 | STM clock-slot, grid, receiver and funded functions (`clock_slot_*`, `next_grid_reading`, `owned_deadline_is_live`, `acceptance_relative_time`, `owned_point_matches`, `accepts_clock_lineage`, `original_funded_seat`) and their Verus controls; `tx/src/decision_clock.rs` | 00 row 10, OD-8, OD-11 | **Delete** from the engine; any live part moves to Bijection. **[Codex]** for `node/src/node/funded_mutation_clock.rs` and the receiver callers. |
| R10 | SR Coordinates "Temporal SQL system time is nondecreasing and may tie" (line 31) and the equal-time sentences | 00 OD-4 | **Restate**: "strictly increasing per batch; the operations of a batch share its time and are ordered by ordinal" |
| R11 | `clamp_valid_time` threaded through `HistoryResolver` and `AsOfResolver` | — | **Move** to `project` (DEC-T14) |
| R12 | Selector arithmetic inside the async scan (SCN `bounds`, `dimension`) | Consumer-visible rules buried in an operator | **Move** to `temporal::basis` (DEC-T13) |
| R13 | Two query-clock rules (`session.rs:693–696` Multi-only; `node.rs:4724` decision-clock-only) | G5.2 needs one | **Merge** into `basis::query_clock`, called by `node` **[Codex]** (OD-T5) |
| R14 | `bijection.at` session parameter (`session.rs`) | Application concept | **Move** to the Bijection adapter **[Codex]** |
| R15 | Erase scope through inherited origins in the native rewrite (DBA 32) | G11 needs entity or unit scope; origins are lineage | **Move** to `Resolve` (per-IID expansion) and fork lineage **[Codex: lineage]** |
| R16 | Kani harnesses (`temporal/src/proofs.rs`, `tests/proofs.rs`) | — | **Port** to Verus, then **retire** |
| R17 | Python oracle `run.py:2194`; `lean/Trace.lean` against `History.point` | A fifth reference semantics | **Replace** with a Lean `#eval` generator |
| R18 | Public `Polygon`/`PolygonParts`, `xtdb/invalid-polygon`, conformance `TemporalCeilings` fixture | JVM parity (00 OD-20) | **Make internal**; the fixture becomes a JVM differential oracle only |
| R19 | Compaction same-time normalisation (`merge.rs:693` `resolve_same_time`) and recency | Compaction needs them | **Keep** as consumers of lemmas TR12 and TF6. After R6 and R7 the positioned/`Redacted` branches (`merge.rs:950–975`) go. |
| R20 | Interactive open-time assignment (`resolver/interactive.rs:21–25`) | Correct by `validate_basis` | **Keep**, proved by TS10 |

**Net result:** five resolvers, five references and three owned filters become one fold, three proved representations and one reference.

---

## 3. Core laws, the Lean model, and existing models

### 3.1 Reference definitions (`RTDB.Core`)

```lean
namespace RTDB.Core
abbrev Time := Int
def tMin : Time := -(2^63)
def tMax : Time := 2^63 - 1                         -- open end; never an instant; never assigned
def Addressable (t : Time) : Prop := tMin ≤ t ∧ t < tMax

-- RTDB/Core/History/Time.lean (system time lives with the history: 00 DEC-3)
inductive TimeReq | observed (o : Time) | hint (h o : Time) | explicit (r o : Time)
inductive TimeRefusal | notAfterPredecessor | leadsTooFar | exhausted
def bound (lead : Option Nat) (o : Time) : Time := lead.elim tMax (fun n => o + n)
def stepPast (prev : Option Time) (x : Time) : Time := prev.elim x (fun p => max x (p + 1))
def fin (t : Time) : Except TimeRefusal Time := if t < tMax then .ok t else .error .exhausted
def assign (lead : Option Nat) (prev : Option Time) : TimeReq → Except TimeRefusal Time
  | .observed o   => fin (stepPast prev o)
  | .hint h o     => fin (stepPast prev (min h (bound lead o)))
  | .explicit r o => if prev.all (· < r) then (if r ≤ bound lead o then fin r else .error .leadsTooFar)
                     else .error .notAfterPredecessor

-- RTDB/Core/Temporal/Span.lean
structure Span where lo : Time; hi : Time; ok : lo ≤ hi
def Span.mem (s : Span) (v : Time) : Prop := s.lo ≤ v ∧ v < s.hi

-- RTDB/Core/History.lean (boundary 1 owns Batch/H; restated here for the temporal fields)
inductive Op (V) | put (v : V) (s : Span) | del (s : Span) | erase
structure Batch (V) where t : Time; ops : List (Iid × Op V)
structure Event (V) where iid : Iid; t : Time; ord : Nat; op : Op V
def Event.coord (e : Event V) : Time ×ₗ Nat := (e.t, e.ord)
def events (H : List (Batch V)) : List (Event V)          -- op k of batch i ↦ ⟨iid, H[i].t, k, op⟩
def WF (H : List (Batch V)) : Prop :=
  H.Pairwise (·.t < ·.t) ∧ (∀ b ∈ H, Addressable b.t) ∧ (∀ e ∈ events H, ∀ s, e.op = .put _ s ∨ e.op = .del s → s.lo < s.hi)

-- RTDB/Core/Temporal/Ref.lean
structure Basis where cut : Time; seen : Time; cap : Time   -- cut ≤ seen, cap ≤ cut + 1
def inCut (b : Basis) (e : Event V) : Prop := e.t ≤ b.cut
def gated (b : Basis) (e : Event V) : Prop := e.op = .erase ∨ e.t < b.cap
def erasedBy (E : List (Event V)) (e : Event V) : Prop :=
  ∃ x ∈ E, x.op = .erase ∧ x.iid = e.iid ∧ e.coord < x.coord
def live (E) (b : Basis) (e : Event V) : Prop :=
  e ∈ E ∧ inCut b e ∧ gated b e ∧ e.op ≠ .erase ∧ ¬ erasedBy (E.filter (inCut b)) e   -- erase ignores the cap
def winner (E) (b) (k : Iid) (s v : Time) : Option (Event V) :=
  argmaxBy Event.coord {e | live E b e ∧ e.iid = k ∧ e.t ≤ s ∧ (span e).mem v}
def sysTo (E) (b) (e : Event V) (v : Time) : Time :=
  min tMax (inf {x.t | live E b x ∧ x.iid = e.iid ∧ e.coord < x.coord ∧ (span x).mem v})
structure Row (V) where src : Event V; valid : Span; sys : Span
-- canonical rows: for each live e, one row per maximal valid run on which sysTo is constant and > e.t
def rows (E) (b) : List (Row V)
def Erased (E) (b) (meets : Iid → Prop) : Prop :=
  ∃ x ∈ E, x.op = .erase ∧ b.cut < x.t ∧ x.t ≤ b.seen ∧ meets x.iid
def answer (E) (b) (meets) (w : Window) : Except Refusal (List (Row V)) :=
  if Erased E b meets then .error .erasedUnderView else .ok ((rows E b).filterMap (project w))
```

`rows` is defined by cells, not by a fold, so it is visibly independent of order. The fold is theorem TF3.
`meets` is the read's IID domain. It is a pure function of `(q, ctx)` fixed by the planner's normalised IID predicates (for example `_id = x`, `IN`), and is "all IIDs of the table" otherwise. It never depends on a value predicate, so it is stable under compaction.

### 3.2 Laws

Each law becomes one Lean theorem. "⇐" names what it ports, and "[new]" marks a law not yet proved anywhere. CAT ids are given for traceability.

**System time (G1.4), `RTDB.Core.History.Time`.**
- **TS1 `assign_strict`**: `assign Λ (some p) r = .ok t → p < t`. ⇐ `lean/SystemTime.lean` `chosen_time_advances`; Verus `every_automatic_assignment_advances`.
- **TS2 `observed_minimal`**: `assign Λ (some p) (.observed o) = fin (max o (p+1))` and `assign Λ none (.observed o) = fin o`. ⇐ Verus `a_stalled_clock_advances_one_tick`.
- **TS3 `explicit_iff`**: `assign Λ (some p) (.explicit r o) = .ok r ↔ p < r ∧ r ≤ bound Λ o ∧ r < tMax`. ⇐ `admitsSupplied`; Verus `a_supplied_time_must_follow_its_predecessor`, `a_supplied_time_may_lead_now` (restated with `bound`).
- **TS4 `hint_stepped`**: `assign Λ p (.hint h o) = fin (stepPast p (min h (bound Λ o)))`. A hint never aborts. ⇐ STM `external_time` spec.
- **TS5 `never_open`**: `assign … = .ok t → Addressable t`. [new; STM `automatic_time` returns `i64::MAX` today]
- **TS6 `trace_strict`**: folding `assign` over any request list, where a refused explicit request falls back to `.observed o`, yields a `Pairwise (<)` list, and a completed prefix seeds the rest. ⇐ `staged_times_increase`, `completed_prefix_can_seed_replay`.
- **TS7 `bounded_lead`**: `Λ = some n → assign Λ (some p) r = .ok t → t ≤ max (p+1) (obs r + n)`. [new]
- **TS8 `abort_fallback`**: a refused explicit request leaves the batch at `assign Λ p (.observed o)` with outcome abort. ⇐ `SystemTime.chosen`; `tx/src/resolver.rs` `supplied_time` with `smooth`.
- **TS9 `recorded_once`**: `Apply` and `Fold` never call `assign`. This is definitional in `RTDB.Core.History.apply`; a native control re-samples on replay.
- **TS10 `interactive_open_is_commit`**: if the snapshot's head equals the head at commit (`validate_basis`), the time assigned at open is a valid successor at commit. [new; DEC-T20]

**Coordinates (`RTDB.Core.History`).**
- **TH1 `cut_is_time`**: with `WF H`, `e.pos ≤ c ↔ e.t ≤ H[c].t`, and `(e.pos, e.ord) < (f.pos, f.ord) ↔ e.coord < f.coord`. It also gives `e.t = f.t ↔ e.pos = f.pos`. [new; it justifies R6, R7 and lets PRG W4 obligation 1 reduce to TR5]

**Basis (`RTDB.Core.Temporal.Basis`; G5.5, TIME12 interface).**
- **TB1** `cap ≤ cut + 1` for every output of `window`.
- **TB2** The defaults are system = point at `cut`, valid = point at `query_clock`.
- **TB3** A non-empty system selection whose lower bound is `> cut` becomes `[cut, cut+1)`. ⇐ SCN l.4140.
- **TB4** `BETWEEN a b` = `[a, b+1)`, or open when `b = tMax`; `FROM a TO b` = `[a, max a b)`; reversed `BETWEEN` gives an empty span. ⇐ SCN `dimension`; IST `Interval::between`.
- **TB5** `query_clock o x c = max (x.getD o) c ≥ c` (OD-T5).
- **TB6** Every input is a chronon. Sub-µs values are floored before `assign`/`window` (`Timestamp::from_epoch_parts`), which is a premise of the refinement map.
- **TB7 `two_coordinates_needed`** ⇐ `Minimality.lean` `single_system_coordinate_cannot_express_fresh_erase`.

**Reference semantics (`RTDB.Core.Temporal.Laws`; G4, G11.1).**
- **TR1 (TIME02)**: `¬ s.mem s.hi`. Adjacent spans partition their union. An empty span contains nothing. ⇐ `History.lean` `half_open`; `ordered-index/Temporal.lean` `coalesce_adjacent_preserves_points`.
- **TR2 (TIME03)**: `Span.all.mem t ↔ Addressable t`. A row's `valid.hi = tMax` ↔ `_valid_to IS NULL`. By TS5, `sys.hi = tMax` ↔ not superseded under the cap.
- **TR3 (TIME04, FV "a row origin contributes at most one visible answer")**: at most one row of `k` contains `(v, s)`, and it is `winner`'s when `winner` is a put. ⇐ `replay_keeps_one`.
- **TR4 (TIME01) `gate_free_winner`**: `s < b.cap → winner E b k s v = winner E {b with cap := tMax} k s v`. The cap changes only `sysTo` and the cell splitting, never a winner at an included point. Valid selection is a pure filter: `rows` under a valid window = `(rows E b).filterMap (project w)`. [new]
- **TR5 `cap_is_subcut`**: with `WF H`, `(E.filter (inCut b)).filter (gated b) ~ E.filter (·.t < b.cap) ++ E.filter (fun e => e.op = .erase ∧ b.cap ≤ e.t ∧ e.t ≤ b.cut)`. An `AS OF u` read is the cut `c' = max{t_i < u}` with the erases in `[u, c]` applied, which is exactly G11.1. It replaces `ExactTemporalCut` and PRG W4 obligation 1. [new]
- **TR6 `no_leak`**: if `E` and `E'` agree on every erase in the cut and on every non-erase event with `t < b.cap`, then `rows E b = rows E' b`, including `sysTo`. [new]
- **TR7 (TIME05) `correction_scope`**: for a newest non-erase `x`, `winner (E ++ [x]) b k s v = winner E b k s v` whenever `¬ (span x).mem v ∨ s < x.t`. ⇐ `scan_constant_between_*`.
- **TR8 (TIME06) `delete_wins`**: a winning delete gives no row, and TR7 preserves every other point. ⇐ multi `delete_at_covered_point`.
- **TR9 (TIME07, G11.1) `erase_as_if_never`**: `x ∈ E, inCut b x, x.op = .erase → rows E b = rows (E \ pre x) b`, where `pre x = {x} ∪ {e | e.iid = x.iid ∧ e.coord < x.coord}`. This holds for **every** cap. ⇐ `erase_masks_older_events`, `erased_history_cannot_change_fresh_answer`; Verus `an_erase_in_the_admitted_history_applies_beyond_the_query_time`.
- **TR10 (TIME08) `no_resurrection`**: `winner … = some e → ∀ x` in the cut erasing `k`, `x.coord < e.coord`. ⇐ multi `later_events_do_not_reveal_erased_history`.
- **TR11 (TIME09) `per_entity`**: `(rows E b).filter (·.src.iid = k) = rows (E.filter (·.iid = k)) b`. ⇐ `key_partition_preserves_answer`, multi `newest_for_iid`.
- **TR12 (C1) `same_batch`**: `e.t = x.t ∧ e.ord < x.ord ∧ live x ∧ (span x).mem v → sysTo E b e v = e.t`, so the superseded operation has no row at `v`. Its corollary `batch_normal_form` says that replacing a batch's events of one entity by their normal form (optional erase first, then disjoint puts/deletes, the later ordinal winning) preserves `rows`. ⇐ `CompactionIntervals.lean` `normalization_preserves_visible_winners`; the `History.lean` reversed-batch example.
- **TR13 (G5.1) `suffix_invariance`**: `(∀ e ∈ F, b.cut < e.t) → rows (E ++ F) b = rows E b`. ⇐ `exact_cut_suffix_invariance`, `pinned_answers_survive_publication`, `newest_prefix_irrelevant`.
- **TR14 `perm_invariance`**: `E ~ E' → rows E b = rows E' b`. Compaction, merging and file order cannot change an answer; W5 builds on it.
- **TR15 `constant_between_breakpoints`**: the winner is constant on every cell that no event endpoint crosses. ⇐ `scan_constant_between_valid_endpoints`, `…_system_commits`, multi `newest_constant_between_event_boundaries`.
- **TR16 (auditor) `settled_past`**: for `c ≤ c'` and `b.cap ≤ c + 1`, if no erase of `k` has `t ∈ (c, c']`, then `rows` restricted to `k` at `⟨c', ·, cap⟩` equals the same at `⟨c, ·, cap⟩`. [new; G1.3, G6.2]
- **TR17 (G5.2) `read_your_writes`**: a put `e` of `k` in the cut with default span `[e.t, tMax)`, with no later event of `k` in the cut covering `q = query_clock o x c` and no later erase of `k`, is returned by the default read at cut `c`. [new; needs TB5]
- **TR18 (TIME10) `canonical_rows`**: the rows of one event are pairwise disjoint; their union is `vis E b e`; and no two of them are valid-adjacent with equal `sys`. [new; OD-T7]

**Refusal and disclosure (`RTDB.Core.Temporal.Refusal`; G5.4, G11.2).**
- **TD1 `sound`**: `answer E b m w = .ok rs → rs = (rows (E.filter (inCut b)) b).filterMap (project w)`. That is `Ref(H[..c])`, never a substitute.
- **TD2 `justified`**: `answer … = .error _ → ∃ x` erasing an IID in `m` with `t ∈ (cut, seen]`.
- **TD3 `fresh_never_refuses`**: `b.seen = b.cut → answer … = .ok _`. A read admitted at its own head never refuses for this reason, and before `D` neither does a view admitted earlier, because it reads its held representation at `seen = cut` (G6, G11.2).
- **TD4 `deterministic`**: `answer` depends on `E` only through `E.filter (·.t ≤ b.seen)`, and on the query only through `m` and `w`. No representation, compaction state or clock enters.
- **TD5 `withheld_never_substitutes`**: the shell's `fetch` of a winning row's payload returns that payload or `.error erasedUnderView`, and never another row's payload. [new; replaces `Redacted`]

**Fold and representations (`RTDB.Core.Temporal.{Ceiling,Fold}`, `RTDB.Repr.Temporal`).**
- **TF1 `overwrite_spec`**: `(overwrite C S t).at v = if S.mem v then t else C.at v`; `overwrite` preserves `WF` and `Normal`. It mirrors CST `overwrite` ensures, plus the new `Normal` clause.
- **TF2 `window_exact`, `clip_exact`**: these mirror CST `cell_window`/`clip_cell` and Verus `clipping_never_skips_a_queried_point`.
- **TF3 `fold_eq_rows`** (main theorem, TIME04/TIME10): `SortedNewestFirst E → fold (admit; step) E b = .ok (rows E b)` when `¬ Erased`, and `= .error erasedUnderView` otherwise. Equality is equality of lists, not of point sets, because of `Normal`. ⇐ `lean/Ceiling.lean` `ceiling_refines_point`, `bounded_ceiling_refines_point`; multi `rangeRows_eq_ceilingRows`, `observed_range_rows_eq_chronological_replay`, `ceilingsAt_overwrite`.
- **TF4 `unsorted_refused`**: `¬ SortedNewestFirst E → fold … = .error unsorted`, before any row of the offending entity. ⇐ the `unordered_events_can_emit_twice` witness.
- **TF5 simulation**, one per representation `S` with `α_S : S.State → Ceiling` restricted to its window:
  - **(a) `PointCell`**: state `(left, right)`, the nearest breakpoints around the valid point. It applies when both windows are points. The early exit after the first covering or erase event is sound by TR7 and TR9; this is today's `skip_entity`.
  - **(b) `Coverage`**: the union of covered spans. It applies when the system window is a point. Its rows equal `rows` with `sys.hi = tMax`, because every admitted `t` lies below the point.
  - **(c) `Rectangles`**: for every `b` with `cap = tMax` and no clamping, `{r.src | r ∈ rows E b} = {r.src | r ∈ visibility E, r.meets w}`; for capped bases, membership equality holds by TR4. Verus `search_visibility`.
- **TF6 `recency_bound`**: `∀ r ∈ rows E b, min r.valid.hi r.sys.hi ≤ recency E`, and the early stop equals the full fold. ⇐ `History.lean` `ordered_recency_shortcut_refines_full_fold`, multi `Recency.lean`, Kani `three_range_recency_matches_the_direct_formula`.
- **TF7 `shell_only_refuses`** (LK K0 pattern): a shell that may return budget, cancellation or unreadable-page errors, and otherwise passes kernel output through unchanged, either returns `answer` or a typed refusal.

### 3.3 Lean module structure (in the single package of 00 §7, root `verification/rtdb/`)

```
RTDB/Core/History/Time.lean        TimeReq, assign; TS1–TS10                (G1.4)   ⇐ lean/SystemTime.lean
RTDB/Core/History.lean             Batch, events, WF, coord; TH1            (boundary 1 owns; temporal fields here)
RTDB/Core/Temporal/Span.lean       Span, mem, inter, Window, project; TR1, TR2
RTDB/Core/Temporal/Basis.lean      Basis, Sel, window, query_clock; TB1–TB7  ⇐ Minimality.lean
RTDB/Core/Temporal/Ref.lean        inCut, gated, live, winner, sysTo, rows, Erased, answer
RTDB/Core/Temporal/Laws.lean       TR3–TR18
RTDB/Core/Temporal/Refusal.lean    TD1–TD5                                  ⇐ ExactTemporalCut.lean (suffix half)
RTDB/Core/Temporal/Ceiling.lean    Ceiling, Normal, overwrite, window, clip; TF1, TF2
RTDB/Core/Temporal/Fold.lean       admit, step, fold; TF3, TF4, TF7         ⇐ lean/Ceiling.lean, multi Temporal*.lean
RTDB/Core/Temporal/Controls.lean   mutated definitions, each refuting its law
RTDB/Repr/Temporal/{PointCell,Coverage,Rectangles,Recency}.lean   TF5a–c, TF6
RTDB/Repr/Temporal/Normalize.lean  batch normal form for compaction (TR12 corollary)  ⇐ CompactionIntervals.lean
RTDB/Trace/Temporal.lean           #eval generator and replayer
RTDB/Link/Temporal.lean            equivalences to the Verus specs (§4.3)
```

Import order: `Time ← History ← Span ← Basis ← Ref ← {Laws, Refusal, Ceiling} ← Fold ← Repr`.
Rules:
- No file under `Core/Temporal` mentions owned writes, archives, clock slots or funding.
- No `sorry`.
- `#print axioms` shows only `propext`, `Classical.choice` and `Quot.sound`, the audit `run.py` already applies.
- `Iid` is an abstract linear order, instantiated by `lean/IidByteOrder.lean`.

### 3.4 Existing models: keep, port or retire

| Model | Verdict |
| --- | --- |
| `lean/History.lean` | **Port** the temporal theorems to `Ref`/`Laws` and recency to `Repr/Temporal/Recency`. **Move** the rank, BM25 and top-k lemmas (`cutoff_keeps_possible_ties`, `rankFrontier`, `idealized_bm25_term_bound`, `keeping_first_rows_preserves_top_k`) to `RTDB.Repr.Search`. Then **retire** the file. Its `point` equates commit number with system time, so it cannot state TR4–TR6. |
| `lean/Ceiling.lean` | **Port** to `Fold`; keep `unordered_events_can_emit_twice` in `Controls` |
| `lean/ExactTemporalCut.lean` | **Port** `exact_cut_suffix_invariance`, `newest_prefix_irrelevant` (TR13); **retire** the rest, including the `tied` examples (00 OD-4) and its `release`/`erased` result type (TD5) |
| `lean/SystemTime.lean` | **Port** to `Core/History/Time`; `Request.catalog` becomes `.observed` |
| `lean/Minimality.lean` | **Port** as TB7 |
| `lean/CompactionIntervals.lean` | **Keep** in `RTDB.Repr`, restated over `Ref` (TR12 corollary), for W5 |
| `lean/ObservedClockAndRetry.lean` | **Split**: the clock half retires (row 10); the retry half goes to G10's boundary |
| `lean/Trace.lean`, `traces/temporal.tsv`, Python `write_generated_temporal_trace` | **Replace** with `RTDB/Trace/Temporal.lean` |
| `multi/lean/TemporalHistory.lean`, `TemporalCeiling.lean`, `TemporalProjection.lean`, `Recency.lean` | **Port** (`rangeRows_eq_ceilingRows`, `ceilingsAt_overwrite`, `ceilingsAt_clip`, `initial_and_overwrites_cover_domain_once`, `observeRanges_clamp_valid`, recency early exit), then **retire**. This is a second Lake package with a second `Event` type. It sits next to the Codex lane, so coordinate. |
| `ordered-index/Temporal.lean` | **Port** `edits_refine_step`, `replay_checkpoint`, `replay_keeps_one` as `RTDB.Repr.OrderedIndex` refinements of `Ref` if the ordered index survives 00 OD-18; otherwise **retire** it with the index |
| TLA `tla/ExactTemporalCut.tla` + 8 `.cfg` | **Retire.** It has no concurrency, so it is a pure-function property. It also allows ties (`sql >= history[Len(history)].sql`, l.21) and forbids a lead (`sql <= at \/ Defect = "lead"`, l.22), which contradicts SR line 11. |
| Kani `temporal/src/proofs.rs`, `tests/proofs.rs` | **Port** to Verus, then **retire** (DEC-T15) |
| Verus `ceiling`, `temporal_admission` | **Merge** into area `temporal`. Add `Normal` to `overwrite`. Replace `applies` and `position_visible` with `admit`. **Invert** `exact_cut_excludes_a_later_position_and_applies_erasure` into a control (DEC-T24). **Delete** `a_tied_history_group_must_advance_within_the_covered_prefix` and the `owned_range_order` module with row 7. |
| Verus `interval_intersection` | **Keep**; re-link to `Span` and `project` |
| Verus `system_time` (36 functions) | **Keep** the time laws, restated around `assign`, and the controls `reuse_the_previous_tick*`, `admit_a_tied_timestamp*` and `collapse_equal_history_times`. **Restate** `clamp_a_future_external_time` as "clamp a hint inside `Λ`". **Delete** the clock-slot, grid, receiver, funded and owned-deadline laws and controls (R9). |
| Verus `search_visibility` | **Keep**; link to TF5c |
| Verus `retained_change_history` | Not temporal; governed by 00 rows 2–5 |
| Alloy, Maude, mCRL2, HyperLTL, SMT | None is temporal; 00 §7 verdicts are unchanged |

No temporal model remains outside Lean and Verus, and none needs TLC: this boundary has no liveness clause.

### 3.5 Traceability (old → new)

| Old | New |
| --- | --- |
| CAT TIME01 | TR4, TB7 |
| CAT TIME02 | TR1, TB4 |
| CAT TIME03 | TR2, TS5 |
| CAT TIME04 | TR3, TF3 |
| CAT TIME05 | TR7 |
| CAT TIME06 | TR8 |
| CAT TIME07 | TR9 |
| CAT TIME08 | TR10 |
| CAT TIME09 | TR11 |
| CAT TIME10 | TR18, TF3 |
| CAT TIME11 | TF5a–c |
| CAT TIME12 | TB1–TB6 (window arithmetic); time zone and precision go to the frontend boundary |
| FV TIME-1 | TR3–TR12, TF3 |
| FV TIME-2 (query and ERASE halves) | TR9, TR10, TD1–TD5 |
| FV `TemporalPointRefinement` | TR3, TF3 |
| PRG W4 obligation 1 | TH1 + TR5 |
| PRG W4 obligations 2–3 | TF3, TF5, TF7, §4.3 link |
| PRG W4 obligation 4 | TR13, TR14, TD1–TD4 |
| PRG W4 obligation 5 | §5.1 trace (the tied-times case is removed by OD-4) |
| PRG W4 obligation 6 | Leaves with 00 rows 5 and 10 |
| SR Coordinates, owner decisions 1–2 | TS1–TS8, TH1, R10, OD-T2, OD-T4 |
| New auditor needs | TR6, TR16 |
| New consumer needs | TR17, TR18 |

---

## 4. Rust shape

### 4.1 Verified kernel (pure, sans-IO, Verus; no allocation in spec, no budget `Result`)

| Function | File | Refines (Lean) |
| --- | --- | --- |
| `assign` (P-T1) | `tx/src/system_time.rs` | `History.Time.assign` |
| `admit` (P-T2) | `temporal/src/event_step.rs` | `Fold.admit` (the six branches of §2.3) |
| `classify` (P-T3 step 1; new, extracted from TMP `CalculatorState::classify`, now including the ordinal) | `temporal/src/order_step.rs` | `Fold.classify` |
| `boundary_index`, `cell_window`, `clip_cell`, `split_at`, `discard_span`, `overwrite` (+ merge of equal neighbours) (P-T3 steps 2–3) | `temporal/src/ceiling_step.rs` | `Ceiling.*` |
| `recency_step` | `temporal/src/event_step.rs` | `Repr.Temporal.Recency.step` |
| `point_step` (from SCN `AsOfResolver::resolve`), `cover_step` (from `PointSystemCoverage::visit`) | `temporal/src/repr/{point,coverage}.rs` | `Repr.Temporal.PointCell.step`, `.Coverage.step` |
| `window`, `query_clock` | `temporal/src/basis.rs` (new) | `Basis.window`, `Basis.query_clock` |
| `intersect`, `admit_fragment` (`project`) | `types/src/interval_step.rs` | `Span.inter`, `project` |
| `merge_adjacent_valid_time`, `can_shadow` | `search/src/rectangle.rs` | `Repr.Temporal.Rectangles.*` |

### 4.2 Shell (thin, not Verus; covered by §5)

- **`temporal::Resolver`**, the one budgeted fold. It owns the `Ceiling` buffers, calls `required(e)` then reserves, then calls `admit` and `step`, and keeps the `spare` buffer reuse. Its target size is under 150 lines; today TMP has three calculators in 574 lines.
- **Scan** (`query/src/scan.rs`): the merge heap, page loading, cancellation and row materialisation.
  - Obligation S1: every event of the cut for a scanned IID is presented, or the read refuses.
  - Obligation S2: the kernel checks order, so a wrong order is a refusal and never a wrong row.
  - Obligation S3: a payload that cannot be fetched refuses (TD5).
- **Write shell** (`tx/src/resolver.rs`): builds the `TimeReq` and maps `TimeRefusal` to `invalid-system-time`, `xtdb/time-overflow` and the new lead refusal. The call sites are l.774 (external), l.825 (supplied), l.838 (`smooth`), l.858, and `resolver/interactive.rs:24`.
- **Session shell** (`node/src/session.rs`) **[Codex]**: calls `query_clock` once per read and passes `seen` with the basis.
- **Compaction and search**: call `visible` with `Basis { cut: tMax−1, seen: tMax−1, cap: tMax }`. This applies to `maintenance/src/merge.rs` (the non-positioned branch) and `search/src/file/write.rs:258`.

TF7 is the only argument for the shell: it can only refuse.

### 4.3 Verus-to-Lean link (ported Logkeeper `verification/link/`, entries in `specs.json`)

| Verus `spec fn` / contract | Lean definition | Representation note |
| --- | --- | --- |
| `increasing`, `valid_ceiling`, `covers`, `meets`, `contains` (CST) | `Ceiling.Increasing`, `.WF`, `.Covers`, `.Meets`, `Span.mem` | `Seq<Timestamp>` ↦ `List Int`; `i64::MIN/MAX` ↦ `tMin/tMax` |
| new `normal(ceilings)` | `Ceiling.Normal` | adjacent values differ |
| `overwrite` ensures | `Ceiling.overwrite` (pointwise `at`) | `link_overwrite : VerusPost ↔ ∀ v, at' v = …` |
| `admit` ensures | `Fold.admit` | case-for-case on six branches; `Option<i64>` cap `None` ↦ `tMax` |
| `classify` ensures | `Fold.classify` | `(i64, u64)` ↦ `Time ×ₗ Nat` |
| `recency_step` | `Recency.step` | — |
| `point_step`, `cover_step` invariants | `α_pt`, `α_cov` | equality of abstraction functions |
| `window`, `query_clock` | `Basis.window`, `Basis.query_clock` | evaluated selectors only |
| `expected_intersection`, `admit_fragment` | `Span.inter`, `project` | `None` ↔ empty |
| `assign` | `History.Time.assign` | `Option<u64>` lead; `Err` ↦ `.error` |
| `merge_adjacent_valid_time`, `can_shadow` | `Rectangles.merge`, `.shadows` | `[i64; 4]` ↦ structure |

Each entry has three link controls: flip one comparison on the Verus side, drop one conjunct, and change the Lean definition. Each must break `lake build RTDB.Link`.

The chain of trust has four links:
1. Verus proves each Rust step meets its `spec fn`.
2. The link proves each `spec fn` equal to the Lean step.
3. Lean proves that the fold of the steps equals `rows`, and `answer` (TF3, TF5).
4. The shell loop is covered by the Lean-generated trace replayed through every Rust path (§5.1), and by TF7.

---

## 5. Other evidence

### 5.1 Native replay: one Lean-generated trace for every path

`RTDB/Trace/Temporal.lean` evaluates `answer` by `#eval` and emits TSV rows of these kinds:
- `batch <t>`
- `put|delete|erase <ord> <iid> <lo> <hi> [<v>]`
- `expect-row <cut> <seen> <cap> <W> <iid> <src> <vlo> <vhi> <slo> <shi>`
- `expect-point …`
- `expect-refuse …`
- `time <prev> <kind> <args> <Λ> <result>`

Generation keeps the seed `0x52544442` (`run.py:2195`) and checks the observation count on both sides, as `run.py:2189` does today. It covers:
- batches with ≥ 2 operations on one IID, in both orders (TR12);
- times distinct from positions, with gaps;
- caps strictly inside the cut, with erases in `[cap, cut]` (TR5, TR6);
- `seen > cut` with erases in `(cut, seen]` (TD1–TD4);
- `tMin`/`tMax` and empty windows;
- same-batch adjacent spans (TR18);
- FV A04/A05, and PRG W4's 10/20/15/40 correction;
- assign traces with `Explicit` far in the future, at `i64::MAX − 1`, ties, `Λ` bounds and abort fallbacks.

It must emit at least 4,096 point rows and at least 1,024 row and refusal rows.

The trace is consumed in four places:
- Lean replays its own output, comparing `fold` with `rows`.
- `rust/crates/temporal/tests/visibility.rs` runs it through `Resolver`, `PointCell`, `Coverage` (where applicable) and `visibility` + `meets`. This replaces `the_production_resolver_agrees_with_the_reference_trace`, which sets `position: None` and filters the cut by system time.
- `rust/crates/tx` runs the time rows through `assign`.
- `rust/crates/query` replays the point rows through the scan with pruning on and off. That is a SCAN02 replay owned by the scan boundary, sharing this trace.

### 5.2 Differential tests

- Path equivalence (TIME11): all applicable paths emit equal row lists per generated history and window.
- Old against new coordinate: before R7 deletes `position`, run the fold under `(t, position)` order and under `(t, ord)` order, and require equal output. This is TH1's executable witness.
- `maintenance` `merge`: `rows` before and after compaction, at every cut and window (TR14, TR12), shared with W5.
- `search` `rectangle`: judged-visible documents equal fold rows at random capped bounds (TF5c).
- `node` **[Codex]**: a default-mode follower whose clock is 10 ms behind the leader reads its own write under the default valid time (TR17). It fails on `79843c049f` by construction of `session.rs`/`node.rs`.
- Optional: the JVM as an oracle for tie-free histories, ignoring row coalescing (00 OD-20).

### 5.3 Negative controls (each mutation must fail the named check)

| # | Mutation | Must fail | Exists? |
| --- | --- | --- | --- |
| N1 | `admit`: `t < cap` → `t ≤ cap` | Verus `admit`; TR4 rows at `s = cap−1` | yes (`admit_upper_endpoint`) |
| N2 | Erase treated as ordinary (gated by the cap) | TR9 rows; Verus | yes (`erase_as_ordinary_event`) |
| N3 | **Erase beyond the cut applied (today's `position_visible`)** | TD1, `expect-refuse` rows; Verus control | new (inverted law, DEC-T24) |
| N4 | Erase beyond the cut skipped silently | TD1/TD2 (absence instead of refusal) | new |
| N5 | Events with `t > seen` refuse | TD4 | new |
| N6 | `overwrite` skipped for non-empty spans, or for deletes | TF1, TR8 | yes (`skip-write-with-weakened-contract`) |
| N7 | `clip_cell` widens | TF2 | yes (`clip-widens-cell`) |
| N8 | `split_at` gives the new cell `tMax` | TF3 row bounds | new |
| N9 | `overwrite` does not merge equal neighbours | TR18, `Normal` | new |
| N10 | `classify` ignores the ordinal (today's code) or accepts an equal coordinate | TR12 in-batch rows; Verus `classify` | new |
| N11 | Ceiling not reset at an IID change | TR11 | new |
| N12 | Ceilings from events at or above the cap | TR6 | new |
| N13 | `PointCell` forgets its `left`/`right` update; `covers_history` weakened | TF5a | new |
| N14 | `cover_step` merges touching spans with `<` | TF5b | new |
| N15 | `recency_step` stops on `≤` | TF6 | yes (Verus) |
| N16 | `assign` reuses the previous tick | TS1 | yes (`reuse_the_previous_tick`) |
| N17 | `assign` admits an explicit tie | TS3 | yes (`admit_a_tied_timestamp`) |
| N18 | `assign` returns `tMax` | TS5 | new |
| N19 | `assign` admits an explicit time beyond `o + Λ`, or does not clamp a hint | TS7 | new (restates `clamp_a_future_external_time`) |
| N20 | `query_clock` without `max(·, cut)` | TB5; native TR17 | new |
| N21 | `window` maps a future `AT x` to `x` instead of the cut | TB3 | new |
| N22 | Fetch failure falls through to an older winner | TD5 | new |
| N23 | Replay re-samples system time | TS9 (native) | new |
| N24 | A value predicate filters input events before resolution | trace row lifted from `temporal/tests/polygons.rs` `a_correction_failing_the_value_predicate_still_supersedes_the_old_price` | new |
| N25 | The scan skips an unreadable page | S1/S3 (native, fault-injected `ObjectStore`) | new |
| L1–L3 per link entry | flip a comparison / drop a conjunct / change the Lean definition | `lake build RTDB.Link` | new |

### 5.4 Repository conflicts found (beyond 00 §9)

1. **Erase beyond the cut is silently applied.** EST l.48–49 and Verus `temporal_admission/laws.rs:56` do this, used only by SCN l.3738 (`owned_transaction_cut`). G4, G5.4 and G11.2 forbid it (OD-T1).
2. **`tMax` is assignable.** STM `automatic_time` returns `last.checked_add(1)`, which can be `i64::MAX`, and `advances` admits a supplied `i64::MAX`. But `Timestamp::MAX` means "open" in rows (SCN l.1216) and in compaction (`merge.rs:689`). The next automatic assignment then fails with `xtdb/time-overflow`, so the database stops accepting writes (TS5).
3. **Read-your-writes differs by mode.** `session.rs:693–696` raises the query clock only for Multi journal captures, and `node.rs:4724` only with a decision clock (OD-T5).
4. **External time has two rules in the documents.** SR line 33 and STM `external_time` step a hint, while 00 G1.4 says a client-supplied time "otherwise … aborts". `resolve_external` (`resolver.rs:774`) steps and `supplied_time` (l.825) aborts (OD-T2).
5. **SR says "Successor smoothing … Deleted"** (line 92), yet `automatic_time` smoothing is live and required by G1.4. The SR row means head-derived time reservations; reword it. This is not a design change.
6. **`ExactTemporalCut.tla` forbids a lead** (l.22), contradicting SR line 11, and allows ties (l.21), contradicting 00 OD-4. RR README's stale "may not lead" (00 §9) has the same origin.
7. **Ordering check ignores the ordinal.** TMP `classify` rejects only `system_from >` last; two same-time events in the wrong ordinal order pass and resolve wrongly (N10).
8. **Rows are not canonical.** CST `overwrite` never merges equal neighbours, so an older version's rows split at the boundary between two adjacent same-batch writes (OD-T7).
9. **The Rust differential conflates cut with system time** (`temporal/tests/visibility.rs`), and the "4,096 observations" PRG W4 cites are point-only, with expectations computed in Python (`run.py:2194`).
10. **Erase markers are omitted for expiring transaction-metadata tables** (`merge.rs:967`; CPA line 185). A re-admitted cut below that erase cannot detect it (OD-T9).
11. **Kani is a ninth tool** with no runner (`git grep -i kani` finds nothing in `run.py`, `README.adoc` or `PROGRAMME.md`).
12. **Law-id collision**: Verus `RTDB-TIME-nn` against CAT `TIMEnn` (DEC-T26).

---

## 6. Implementation steps

> **RTDB README revision 2 (2026-12-02).** This table is a **work list, not ownership**. `README.md` sections G.2, G.2b and G.2c, and section 0, override every file list, path, owner column, Codex-lane mark and toolchain below. G.2b maps each step here to its workstream and records any rewrite.

Rules:
- Start from `origin/main` (AGENTS.md).
- Tidy first: commits that preserve behaviour are separate from behaviour changes.
- Rust gates are crate-scoped, `cargo test --locked -p <crate> <filter>`, never `--workspace`.
- **No Gradle.**
- Format changed files only.
- Lean gates are `lake build` on the touched modules, plus the axiom audit.
- Verus gates run one area via `run.py --only <area>` (added in S5) with `BIJECTION_LOCAL_EXECUTION=owner-authorized` (PRG ground rules). Every declared control must fail at its declared function.

**[Codex]** marks steps that touch the Codex lane: `server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement.

| # | Step | Files (exclusive during the step) | Gate | Codex? |
| --- | --- | --- | --- | --- |
| S0 | Document the decisions: SR Coordinates (R10; lines 31, 33, 92), CAT TIME → §3.5 ids, FV "Point and range answers" (canonical rows), PRG W4, DBA 32 and 211–217, CPA 185, RR README line 25 | `dev/doc/{structural-redesign.adoc,rtdb-engine-proof-properties.md,rtdb-formal-verification-design.adoc,db.allium,compaction.allium}`, `verification/{PROGRAMME.md,redesign/README.md}` | Doc only, no build. A reviewer checks that every SR Coordinates sentence follows from TS*, TH1 or TR12. | No |
| S1 | Lean root and reference: `Core/History/Time`, `Core/History` (temporal fields), `Span`, `Basis`, `Ref`, `Laws`, `Refusal`, with TS*, TH1, TB*, TR*, TD* | new `verification/rtdb/**` (lakefile, toolchain `leanprover--lean4---v4.36.0` as in PRG) | `lake build RTDB.Core`; no `sorry`; axiom audit; every `Controls` witness checks | No |
| S2 | Lean `Ceiling`, `Fold`, `Repr/Temporal/*`; TF1–TF7 | `verification/rtdb/RTDB/{Core/Temporal/{Ceiling,Fold},Repr/Temporal}/**` | `lake build RTDB`; axiom audit; the reordered-input witness is rejected | No |
| S3 | Lean trace generator; retire the Python `expect` computation and `lean/Trace.lean` | `verification/rtdb/RTDB/Trace/Temporal.lean`, `verification/run.py` (temporal block l.2172–2246 only), `verification/traces/temporal.tsv` | Lean self-replay passes with the expected counts; `cargo test --locked -p rtdb-temporal --test visibility` passes on the new trace (`RTDB_TEMPORAL_TRACE`) | No |
| S4 | `tidy:` merge `PolygonCalculator` into one budgeted `Resolver`; split `required`/`step`; route `visibility`, `resolve_ordered` and the test callers through it (R1) | `rust/crates/temporal/src/lib.rs`, `conformance/src/controls.rs`, `index/tests/live_index.rs`, `maintenance/tests/merge.rs` | `cargo test --locked -p rtdb-temporal`; `-p rtdb-conformance controls`; `-p rtdb-index live_index`; `-p rtdb-maintenance merge`; `git grep PolygonCalculator` is empty | No |
| S5 | Verus area `temporal` (merge `ceiling` and `temporal_admission`, minus `owned_range_order`); new `order_step.rs` `classify` with the ordinal; port the Kani facts; add `run.py --only` | `verification/verus/temporal/**` (delete the two old dirs), `rust/crates/temporal/src/{event_step,order_step,ceiling_step,lib}.rs`, `temporal/{src,tests}/proofs.rs` (delete), `verification/run.py` (argument parsing only) | `run.py --only temporal` meets the recomputed `min_verified_functions`; N1, N2, N6, N7, N10, N15 fail at their functions; `cargo test --locked -p rtdb-temporal` | No |
| S6 | Move `AsOfResolver`/`covers_history` to `temporal::repr::PointCell` and `PointSystemCoverage` to `repr::Coverage`, with Verus simulation invariants; clamp moves to `project` (R2, R3, R11) | `rust/crates/temporal/src/repr/**`, `query/src/scan.rs` (l.1178–1232 and the call at l.3692; test l.4754 moves), `query/src/accelerate.rs` | `cargo test --locked -p rtdb-temporal`; `cargo test --locked -p rtdb-query point_and_history`; N13 and N14 fail | No |
| S7 | `temporal::basis::{window, query_clock}`; SCN `bounds` calls `window` (R12) | `rust/crates/temporal/src/basis.rs`, `query/src/scan.rs` (l.4134–4170 only) | `cargo test --locked -p rtdb-query bounds`; Verus `temporal` with N21 failing | No |
| S8 | `refactor:` `assign` replaces `advances`/`automatic_time`/`external_time` with `lead = None` (no behaviour change); then `fix:` TS5 (never `tMax`) (R8) | `rust/crates/tx/src/{system_time,resolver}.rs`, `tx/src/resolver/interactive.rs`, `verification/verus/system_time/**` | `cargo test --locked -p rtdb-tx system_time`; Verus `system_time` with N16–N18 failing | No (`transact.rs:2000` Store call: leave it until 00 OD-18) |
| S9 | Verus-to-Lean link: port Logkeeper `verification/link/` and add the §4.3 entries | new `verification/link/**`, `verification/rtdb/RTDB/Link/Temporal.lean` | link `run.py` passes; every L1–L3 control fails | No |
| S10 | `admit` with `seen` and `Refuse` (OD-T1); invert the Verus law. The owned caller keeps today's mask behind an explicit deprecated flag until S14. | `rust/crates/temporal/src/{event_step,lib}.rs`, `verification/verus/temporal/**`, `query/src/scan.rs` (basis plumbing) | `cargo test --locked -p rtdb-temporal admit`; trace `expect-refuse` rows pass; N3–N5 fail | No |
| S11 | Canonical rows: `Normal` in `overwrite` (OD-T7) | `rust/crates/temporal/src/ceiling_step.rs`, `verification/verus/temporal/**` | Lean row trace passes; N9 fails; `cargo test --locked -p rtdb-temporal`; `-p rtdb-maintenance merge` | No |
| S12 | Lead bound `Λ` (OD-T4): per-database setting, refusal code, hint clamp | `rust/crates/tx/src/{system_time,resolver}.rs`, `rust/crates/config` (setting only) | `cargo test --locked -p rtdb-tx supplied_time`; N19 fails | No |
| S13 | One query clock in both modes (OD-T5); `seen` passed with the basis; move `bijection.at` out (R13, R14) | `rust/crates/node/src/{session,node}.rs`, Bijection adapter | `cargo test --locked -p rtdb-node <ryw_follower_clock_behind>` passes, and fails with N20 applied | **Yes** (`node`) |
| S14 | Delete the owned, archive and redacted temporal paths (R4 flag, R5, R6); error-code merge (OD-T6). Runs after 00 row 7 and OD-13. | `rust/crates/{temporal,types/src/time.rs,query/src/{scan,context,owned_range_order}.rs}`; callers `node/src/node/{owned_changes,historical_owned_read,hosted_observation}.rs`, `db/src/multi/{pipeline,timed_store}.rs`, `server/src/multi.rs`, `search/src/{lane,lane/logical}.rs` | `git grep -E "Redacted\|event_applies_at_cut\|ARCHIVE_TX_FROM\|owned_transaction_cut"` empty outside history; `cargo test --locked -p rtdb-temporal`, `-p rtdb-types`, `-p rtdb-query`, `-p rtdb-search`; the `node`/`db`/`server` tests run on the Codex side | **Yes** (node, db/multi, server/multi callers) |
| S15 | Coordinate collapse (OD-T3): `EventHeader { iid, at: Coord, valid_time, op }`; delete `position`, `commit_position`, the `i128` precedence and `written_in` T7; refuse old files at open. Runs after S14 and 00 OD-4. | `rust/crates/types/src/time.rs`, `format/src/{data,entity_directory,entity_history,envelope}.rs`, `index/src/live.rs`, `index/src/branches/**`, `maintenance/src/merge.rs`, `search/src/**` (`search_position`), `replication/src/serving/classic.rs`, `node/src/ordered_index/projection.rs` | The old-against-new differential (§5.2) passes first; then `cargo test --locked -p rtdb-types`, `-p rtdb-format`, `-p rtdb-index`, `-p rtdb-maintenance merge`, `-p rtdb-search`, `-p rtdb-query` | **Yes** (`node/src/ordered_index`) |
| S16 | System-time shrink (R9): delete the clock-slot, grid, receiver, funded and owned functions and their Verus laws. Runs after 00 OD-8, OD-11, OD-12. | `rust/crates/tx/src/{system_time,decision_clock}.rs`, `tx/src/resolver/{hosted_control,prepared_landing}.rs`, `tx/src/transact/funding/**`, `verification/verus/system_time/**`; callers `node/src/node/funded_mutation_clock.rs`, `node/src/receiver_clock.rs`, `crypt/src/receiver_clock.rs` | `cargo test --locked -p rtdb-tx system_time`; Verus `system_time` with only the time laws; `git grep -E "clock_slot\|original_funded_seat\|acceptance_relative_time"` empty outside Bijection | **Yes** (node, settlement) |
| S17 | Empty valid spans refused at `Resolve` (OD-T8); unit erase expanded to per-IID events (R15) | `rust/crates/tx/src/resolver.rs` (`interval` helpers, erase expansion); origin selection in fork lineage | `cargo test --locked -p rtdb-tx resolver`; the kernel's `lo < hi` precondition holds on the trace | **Yes** for the lineage half |
| S18 | Retire the superseded models (§3.4) | `verification/lean/{History,Ceiling,ExactTemporalCut,SystemTime,Minimality,Trace}.lean` (after the port), `verification/multi/lean/{Temporal*,Recency}.lean`, `verification/ordered-index/Temporal.lean`, `verification/tla/ExactTemporalCut*`, the `run.py` cases | `run.py` names no retired file (grep check); `lake build RTDB` stays green; the §3.5 table is complete | `verification/multi` sits next to the lane: coordinate |

**Ordering.**
- S0–S12 are free of the Codex lane and can start now. S1, S2 and S4 can run in parallel.
- S10 lands as soon as OD-T1 is accepted, and S11 and S12 after OD-T7 and OD-T4.
- S13–S17 are handed to the Codex lane, or wait until it releases `node` and `db/multi`.
- S18 follows S1–S9.

---

## 7. Owner decisions

Each of these changes an existing product guarantee, an owner decision or specified behaviour. Recommendations argue from the strongest guarantee.

**OD-T1. A read admitted at head `a` with cut `c < a` refuses `rtdb/erased-under-view` if and only if it meets an entity erased in `(c, a]`.**
This changes EST `position_visible`, the Verus law `exact_cut_excludes_a_later_position_and_applies_erasure` and the owned exact-cut behaviour. It also clarifies G11.2: "a view admitted at a cut `< e`" means admitted *before* `e` commits, and a token re-admitted after `e` is a new admission.
- (a) Refuse deterministically (TD1–TD4).
- (b) Answer from whatever bytes remain until `D`, then refuse.
- (c) Status quo: apply the later erase and return absence.

**Recommend (a).** (c) silently violates G4 and G5.4. (b) makes the answer depend on compaction timing, and so on the representation, which G4 forbids. Views admitted before `e` keep their answers until `D`, because they read their held representation at `seen = cut` (TD3). **[Codex]** for the node callers.

**OD-T2. Restate G1.4 with three request kinds and an addressable domain** (refines 00 G1.4; confirms SR line 33 against 00's two-case wording):
- automatic: `max(observation, prev+1)`;
- external hint: stepped past `prev`, with the source time kept as provenance (`xt.txs.source_log_time`, DBA);
- explicit SQL `SYSTEM_TIME`: `> prev`, otherwise the batch aborts.

No assignment may equal `Timestamp::MAX`. `AS OF MAX` is an invalid argument.
- (a) Adopt.
- (b) Every supplied time aborts if it does not advance.

**Recommend (a).** Under (b), CDC sources whose clocks are coarser than RTDB's tick (`kafka` connect, `pg-source`) abort batches they cannot resubmit. Refusing `MAX` replaces a later write outage (conflict 5.4.2) with an immediate definite error.

**OD-T3. The event coordinate is `(system_from, ordinal)`. `EventPosition.transaction`, `commit_position` and the `Option` are deleted.** This changes RTDB's storage format and SR owner decision 1's "Owned publications use distinct history coordinates".
- (a) Collapse to `(t, ord)` (TH1), after 00 row 7 and OD-4.
- (b) Keep a mandatory `(tx, ord)` beside `t`.
- (c) Status quo (`Option` with fallback).

**Recommend (a).** It is the least state that makes precedence total. The cut is already a time in the code, and (b) stores a redundant field whose agreement with `t` would itself need checking. Hard cutover is allowed: XTDB storage compatibility is not a constraint, and nothing is deployed. **[Codex]** for `node/src/ordered_index`.

**OD-T4. Bound the lead of a supplied system time** (changes SR owner decision 2, "as in XTDB, it may lead the source-log append observation", and PRG "Future system time").
- (a) Unbounded (today).
- (b) A per-database `Λ`, default 0: an explicit time is admitted only if `prev < r ≤ observed + Λ`, and a hint is clamped to `observed + Λ` before stepping.
- (c) No supplied system time at all.

**Recommend (b).**
- With (a), one session supplying `9999-12-31` moves every later batch into year 9999. G1.4's accuracy clause then fails for batches that supplied nothing, default-valid reads stop seeing new rows, and the G10 window (measured in system time, 00 OD-8) expires every in-flight key.
- (c) removes ordered backfill, which (b) keeps, because backfill satisfies `prev < r ≤ now`.
- Gating the setting by a capability is a hosted-layer option (G19), not a kernel rule.

**OD-T5. The query clock never precedes the cut's system time, in both modes** (changes default-mode behaviour; generalises the Multi rule in `session.rs:693–696`).
- (a) Wall clock in default mode (today).
- (b) `q = max(explicit or observed clock, t_c)` everywhere.

**Recommend (b).** Without it, a follower whose clock is behind fails read-your-writes for every plain `INSERT`, because the default `valid_from` is the batch's system time (`resolver.rs:1549`). The cost: a read's `CURRENT_TIMESTAMP` may lead the reader's wall clock by up to the skew, which G1.4 already allows. **[Codex]** (`node`).

**OD-T6. Delete `EventOp::Redacted`; one client error, `rtdb/erased-under-view`, replaces `rtdb.temporal/erased-assertion`** (changes DBA 211–217 and a client-visible error code).
**Recommend.** The observable "never substitute an older winner" is kept by TD5, and G11.2 names this code. It depends on 00 row 7 and OD-13.

**OD-T7. Canonical row decomposition** (FV leaves it open; CAT TIME10).
- (a) Ceiling cells as today.
- (b) One row per maximal valid run of constant `_system_to`.

**Recommend (b).** Clients count and read these rows. Under (b) they depend only on where a version is visible, not on how a later batch chunked its spans, so every representation gives identical rows, as G4 promises. Keeping the ceiling `Normal` costs one comparison per overwrite. XTDB row parity is not a constraint (00 OD-20).

**OD-T8. A PUT or DELETE whose valid span is empty is refused at `Resolve`** (changes XTDB-inherited no-op events; CPA "no empty valid time").
- (a) Refuse with a definite error.
- (b) Drop silently.
- (c) Keep as no-op events (today).

**Recommend (a).** It is invisible to every query (TR1), so (b) and (c) acknowledge a write that does nothing. G13 prefers a definite answer, and the kernel loses three zero-width special cases. Engine-derived pieces are never emitted empty, so ordinary DML is unaffected.

**OD-T9. Compaction keeps ERASE markers, or an equivalent erase index, while any admissible cut lies below them** (changes CPA line 185 and `merge.rs:967` for expiring transaction-metadata tables). Owned by boundary 4.
- (a) Keep markers until the retention floor passes `e`.
- (b) Omit them and refuse every read below `e` on that table.
- (c) Status quo.

**Recommend (a).** It is the only option that is sound (T-A4, TD1) and precise. (c) lets a re-admitted token silently answer absence.

**OD-T10. Every read reply carries `(d, c, t_c)`** (extends G5's reply; complements 00 OD-6).
**Recommend.** An auditor running `AS OF x` with `x > t_c` gets the exact answer over `H[..c]` (TB3), but it is not settled until `t_c ≥ x` (TR16). Only the reply can say which case applies.

**OD-T11. Wording of G11.2 after `D`.** This is delegated to the erasure boundary, and stated here because TD5 depends on it.
Physical erasure destroys a key generation (00 G12.4), so after `D` an old view may fail on pages of entities it did not erase.
- (a) Amend G11.2 to "a read that needs material destroyed by the erasure fails; it never returns erased bytes and never substitutes".
- (b) Keep "needs erased material", and require the erasure boundary to re-key surviving material before `D`.

**Recommend (b) as the target and (a) as the interim statement.** Per-entity precision is the stronger guarantee, but it is the erasure boundary's mechanism, not the resolver's.

**OD-T12. Specialised paths exist only with an `α` theorem.**
- (a) Keep `PointCell`, `Coverage` and `Rectangles` with TF5.
- (b) Delete them and run the general fold everywhere.

**Recommend (a).** The default SQL query is the point-cell case. (b) is the fallback if a simulation proof stalls; no guarantee depends on the choice.

**Corrections and confirmations recorded for the owner (not new decisions):**
- **C1** (DEC-T3): 00 OD-4's "`Ref` loses the 'superseded equal-time event' special case" holds only across batches. Within a batch it remains (TR12).
- This boundary depends on 00 OD-4 (strict time), OD-6 (logical tokens), OD-8 (window in history time), OD-11 and OD-12 (funding out), OD-13 (custody), OD-16 (one `D`), OD-18 (Store adapter), OD-20 (JVM parity retired), and rows 7 and 10.
