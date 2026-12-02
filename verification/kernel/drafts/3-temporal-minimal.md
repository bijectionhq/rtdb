# Boundary 3: the temporal resolver (minimalist draft)

2026-12-02. RTDB at the task pin `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`. Nothing was built or run.
`origin/main` has since moved one commit, to `4a06298adb`. `git diff --stat 79843c049f 4a06298adb` touches `tx/src/transact/address_close*`, `db/src/multi/pipeline.rs`, `node/src/multi_serving.rs`, `index/.../closure_fence.rs` and two allium files. It does not touch `rust/crates/temporal`, `rust/crates/types/src/time.rs`, `rust/crates/tx/src/system_time.rs`, `rust/crates/query/src/scan.rs` or any temporal verification file, so nothing below depends on that drift.

Inputs: `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md` (cited as **00**, with its G-ids, DEC-n, OD-n and section-6 rows). Logkeeper's `00-guarantees.md` is not needed here: this boundary is a pure function and makes no assumption about the log beyond G1.

Source abbreviations follow 00: **SR** `dev/doc/structural-redesign.adoc`, **FV** `dev/doc/rtdb-formal-verification-design.adoc`, **CAT** `dev/doc/rtdb-engine-proof-properties.md`, **PRG** `verification/PROGRAMME.md`, **DBA** `dev/doc/db.allium`, **CPA** `dev/doc/compaction.allium`.

---

## 0. The answer in one paragraph

The hypothesis holds, with three corrections.
First, **the resolver needs three primitives, not one**: `assign_time` (G1.4), `admit` (basis filter), and `step` (one ceiling fold).
"Visible history", point reads, range reads, the as-of path, the coverage path, compaction polygons and search rectangles are all *derived*: a fold of `step` over admitted events, then a pure filter `select`.
Second, **under strict system time (OD-4) the system-time axis is not an independent ordering**. It is a strictly monotone label on positions.
Every tie, tie-break and "equal-time" rule in today's code (`EventHeader::precedence`, `written_in`, the T7 comments, `ExactTemporalCut.tla`'s tie configurations, the archive path that "resolves the system dimension by transaction position") exists only for owned publications that share a time. Row 7 of 00 deletes them, so this code is deleted with it.
Third, **an ERASE beyond the read's cut must refuse, not mask**. Today `temporal::event_step::position_visible` applies a later erase to an earlier exact cut (`if erase { return Some(true); }`), and a Verus law certifies that behaviour (`exact_cut_excludes_a_later_position_and_applies_erasure`). The result is a silent answer different from `Ref(H[..c])`, which breaks G4 and G5.4. The minimal kernel instead returns `ErasedUnderView`, and the Verus law becomes a negative control.
Everything owned, redacted, archived, clock-slot, funded or receiver-related leaves the resolver. The kernel is about 250 lines of sans-IO Rust that refine about 150 lines of Lean definitions.

---

## 1. What this boundary delivers, and what it assumes

### 1.1 Guarantees delivered (from 00 §3)

| G-id | Clause delivered here | What the clause means (observable) |
| --- | --- | --- |
| **G1.4** | System time assignment | `t_i` strictly increases with position. Automatic time is `max(observation, t_{i−1} + 1µs)`. An explicit time is admitted only if it is `> t_{i−1}`, may lead the observation, and otherwise aborts the batch. |
| **G4** (temporal part) | `Ref`'s bitemporal semantics | Two axes, half-open intervals, sentinels, precedence by `(position, ordinal)`, correction scope, DELETE, ERASE masking, no resurrection, per-entity isolation. Also: every specialised path returns the same answer (TIME01–TIME11; 00 §3 G4 "Replaces: CAT TIME01–TIME12"). |
| **G5.1, G5.4, G5.5** (semantic half) | What a basis *means* | A read is evaluated over exactly `H[..c]`. A system-time cap filters within the cut and never selects another cut. An exact cut either returns the cut's answer or refuses definitely. |
| **G11.1** | Fresh-view masking | Every read at a cut `≥ e` behaves as if the erased versions never existed, at every system and valid time. |
| **G11.2 / G5.4** (refusal half) | No substitution | A read at a cut `< e` that meets an entity erased at `e` refuses with `rtdb/erased-under-view`. It never returns absence or an older winner. |
| **G13** (local) | Fail closed | Unsorted input, time overflow and an unresolvable basis become definite errors and never a partial answer. |

**Not delivered here, though they are consumers or neighbours:** G6/G7 (holds and retention), G12 (key destruction), the `α`-preservation of compaction and indexes (P4, the representation boundary), G5.2/G5.3 (token issuance and fresh admission), and TIME12's frontend normalisation (§2.6).

### 1.2 Assumptions (premises this boundary does not prove)

| ID | Premise | Discharged by |
| --- | --- | --- |
| **T-A1 Positions** | Every event carries its original `(tx, ord)`. `tx` strictly increases along the history, including an inherited fork prefix. Within a batch, `ord` is the original operation order. | G1 (history boundary). Today the field is `Option` (`types/src/time.rs` `EventHeader.position`); OD-T3 makes it mandatory. |
| **T-A2 Strict time** | `t` is a strictly increasing function of `tx` (G1.4, OD-4). All events of one batch share its `t`. | `assign_time` (this boundary) plus G1. |
| **T-A3 Input order** | The shell feeds each entity's events newest first, by `(tx, ord)` descending, with IIDs ascending. | Scan, compaction and search shells. The kernel *checks* this and fails closed (L22). It does not assume it silently. |
| **T-A4 Coverage** | The representation a read consults contains, for every entity in scope, every event of `H[..c]` that can win at some point, plus every ERASE marker with position `> c` whose material it no longer holds. | Representation boundary (P4, compaction). §5.4 lists the conflicting CPA line. |
| **A-det** | Pure, deterministic functions. | 00 §1. No clock and no I/O is used in any safety law here. A-clock enters only through G1.4's *accuracy* clause, which no law depends on. |

---

## 2. The minimal kernel

### 2.1 State

There is no persistent state. The kernel is two folds:
- `prev : Option<Ts>`, the system time of the predecessor batch, which is an input to `assign_time`;
- `Ceiling`, per entity: a step function from valid time to "system time at which this point was last overwritten by a newer admitted event". It starts at `[MIN, MAX) ↦ MAX`, and the stream resets it at each new IID.

One erase flag per entity (`erased`) is the only other fold state. It is set by an admitted ERASE and makes every older event of that entity inadmissible.

### 2.2 Types

```rust
pub struct Ts(pub i64);                  // µs; i64::MIN / i64::MAX are the open-bound sentinels (TIME03)
pub struct Span { lo: Ts, hi: Ts }       // half-open [lo, hi), lo <= hi; empty iff lo == hi (TIME02)
pub struct Pos  { tx: TxId, ord: u32 }   // mandatory (OD-T3); total order
pub enum   Op   { Put, Delete, Erase }   // Redacted deleted (OD-T4)
pub struct Event { iid: Iid, pos: Pos, t: Ts, valid: Span, op: Op }   // Erase ignores `valid` (entity-wide)
pub struct Basis { cut: TxId, cap: Ts }  // cap is the exclusive system-time upper bound; Ts::MAX = uncapped
pub struct Rect  { valid: Span, system: Span }
pub enum   Admit { Skip, Apply, Refuse(ErasedUnderView) }
pub enum   TimeReq { Observed(Ts), Explicit { requested: Ts, observed: Ts } }
pub enum   TimeVerdict { Assigned(Ts), Aborted(Ts /* fallback time the aborted batch still occupies */) }
```

### 2.3 Primitives (exact signatures)

```rust
// P-T1  (G1.4)  rtdb_tx::system_time
pub fn assign_time(prev: Option<Ts>, req: TimeReq) -> Option<TimeVerdict>;
//   Observed(o)            -> Assigned(max(o, prev + 1))
//   Explicit{r, o}, prev<r -> Assigned(r)                    (may lead o)
//   Explicit{r, o}, else   -> Aborted(max(o, prev + 1))      (batch aborts with `invalid-system-time`)
//   None iff prev == Some(Ts::MAX) and a step is needed      (`xtdb/time-overflow`, fail closed)

// P-T2  (G5.1, G5.4, G5.5, G11)  rtdb_temporal::admit
pub fn admit(e: &Event, b: Basis, entity_erased: bool) -> Admit;
//   entity_erased                     -> Skip
//   e.pos.tx >  b.cut, op == Erase    -> Refuse(ErasedUnderView)
//   e.pos.tx >  b.cut                 -> Skip
//   op == Erase                       -> Apply   (regardless of cap: TIME07)
//   e.t < b.cap                       -> Apply
//   else                              -> Skip

// P-T3  (G4)  rtdb_temporal::step
pub fn step(c: &mut Ceiling, e: &Event, emit: impl FnMut(Span, Ts)) ;
//   Precondition: e admitted, op != Erase, e newer-first order.
//   Emits each maximal cell of `c` restricted to e.valid as (valid_piece, system_to).
//   Then overwrites c on e.valid with e.t.
```

Two derived functions are proved from P-T2/P-T3 and are not separate primitives:

```rust
// D1  the reference-shaped entry point (generalises today's `temporal::visibility`)
pub fn visible<'a>(newest_first: impl Iterator<Item = &'a Event>, b: Basis)
    -> Result<Vec<(Pos, Rect, Image)>, TemporalError>;     // Image = Value | Absent
//   fold of admit + step; Rect.system = [e.t, system_to); empty system spans are dropped

// D2  the query window, today's `TemporalBounds::admit_fragment` (types/src/interval_step.rs)
pub fn select(r: Rect, window: Rect, clamp_valid: bool) -> Option<Rect>;
```

The system window splits into two parts.
Its **upper** bound is the cap, which is an *input* filter in `admit`. Events at or after the cap do not close rectangles, so `_system_to` reads as open for anything superseded after the cap; this is today's behaviour (`lib.rs` `CalculatorState::classify` passes `bounds.system_time.upper()` to `event_step::applies`).
Its **lower** bound is only an *output* filter, in `select`.
L18 states that split as a theorem.

### 2.4 What is deleted, merged or moved

"Forced by" names the guarantee that would need the mechanism. A dash means none does.

| # | Mechanism today (path at `79843c049f`) | Forced by | Verdict | Destination |
| --- | --- | --- | --- | --- |
| T1 | `PolygonCalculator` and `AdmittedPolygonCalculator` (`temporal/src/lib.rs`): two copies of the same fold, one with a memory budget | G4 needs one | **Merge** into one `step` fold. Allocation (`try_reserve`, `MemoryReservation`) moves to the shell and becomes a definite `ResourceExhausted` refusal. | `temporal::Resolver` (shell) over `temporal::step` (kernel) |
| T2 | `PointSystemCoverage` (`lib.rs`) | — (performance) | **Keep as a representation of `Ceiling`**, with `α_cov(C) = {v : C(v) ≠ MAX}` and a refinement theorem (L17b). It is not a second resolver. | `temporal::repr::Coverage` |
| T3 | `AsOfResolver` and `covers_history`/`skip_entity` early exit (`query/src/scan.rs` 1178–1240) | — (performance) | **Move** into the temporal crate as `repr::PointCell`: the ceiling restricted to the cell around one valid point, with `α_pt`. The early exit becomes lemma L17c (a covering applied event makes every older event emit nothing). | `temporal::repr::PointCell` |
| T4 | `EventOp::Redacted`, `ResolvedImage::Erased`, `rtdb.temporal/erased-assertion` (`types/src/time.rs`, `lib.rs`, `scan.rs` `AsOfResolver`) | — (owned assertions only; DBA 211–217 "In an owned IID bucket") | **Delete** (OD-T4). Withholding a winner's bytes becomes a *payload-fetch* refusal after resolution (L25), not a temporal op. | Payload shell (`query`) |
| T5 | `event_applies_at_cut` + `position_visible` "erase beyond cut applies" (`event_step.rs`; caller `scan.rs` 3738 via `owned_transaction_cut`) | Contradicts G4, G5.4 | **Replace** by `admit` → `Refuse` (L19, L20). | `temporal::admit` |
| T6 | `owned_position_mask`, `owned_transaction_cut`, keyed owned identities, `requested_artefacts` in the scan's temporal loop (`scan.rs` 3690–3790) | — (row 7 owned surface) | **Delete** with row 7. The scan keeps one call: `admit` then `step`. | — |
| T7 | `archive_history`: "resolve the system dimension by transaction position" (`scan.rs` 3684–3688, 3754–3758); `ARCHIVE_TX_FROM/TO` (`types/src/time.rs`) | — (`Archive*` retired in 00 §7) | **Delete**. Under T-A2, position and time are order-isomorphic, so the projection adds nothing. | — |
| T8 | `EventHeader::precedence` `(system_from, order)` with `commit_position` fallback; `written_in` "tied transactions share a system time (T7)"; `Option<EventPosition>` | T-A1, T-A2 make `pos` alone total | **Delete** `commit_position` and the `Option`. Precedence is `pos` (OD-T3). | `types` |
| T9 | Clock-slot, grid, receiver, funded-seat and owned-deadline functions in `tx/src/system_time.rs` (`next_grid_reading`, `clock_slot_*`, `acceptance_relative_time`, `original_funded_seat`, `owned_deadline_is_live`, `owned_point_matches`, `accepts_clock_lineage`) | — (00 row 10; OD-8, OD-11) | **Delete** from the engine. Any live part moves to the Bijection adapter. `system_time.rs` keeps only `assign_time`. | Bijection (OD-11) **[Codex-bordering]** |
| T10 | Three time rules (`automatic_time`, `external_time`, resolver `supplied_time`) plus the Store's own `automatic_time(last_sql_time, sample)` (`tx/src/transact.rs` 2000) | G1.4 needs one | **Merge** into `assign_time(prev, TimeReq)`. An external/CDC hint is `Observed` (stepped); a SQL `SYSTEM_TIME` option is `Explicit` (abort). See OD-T2. The Store path moves with the Store adapter (OD-18). | `tx::system_time` |
| T11 | `TimedJournalCutoff`, `OwnedPointVersion`, `OwnedRevealed`, `OWNED_EVENT_POSITION_COLUMN` (`types/src/time.rs`) | — | **Delete** from `types::time` (rows 7, 10; OD-11). | Bijection or nowhere |
| T12 | Public `Polygon`, `PolygonParts`, `xtdb/invalid-polygon`, conformance `TemporalCeilings` fixture (`conformance/src/controls.rs` 88–110) | JVM/XTDB parity, which is not a constraint (OD-20) | **Make internal.** `Polygon::recency` stays as compaction's input (§3.4 lemma). The fixture is retired or kept only as a JVM differential oracle (OD-20). | `temporal` (private) |
| T13 | Empty valid-interval special cases ("an empty valid-time interval produces one zero-width range", the `pending` empty check, CPA 177 "no empty valid time") | — (invisible at every point, L9c) | **Move to Resolve**: empty-span PUT/DELETE are dropped before they enter `H` (OD-T5). The kernel may then require `lo < hi` for non-erase events. | `tx` resolver |
| T14 | Erase "scope" via inherited origins (DBA 32, 184: "excludes events with selected inherited origins") | G11 scope "entities or a whole unit" | **Move out of the resolver**. `Resolve` expands a unit erase into per-IID ERASE events at its own position, and origin filtering stays a fork/custody concern (G12, G16). The temporal kernel sees only entity-wide ERASE. | `tx` resolver / fork layer **[Codex: lineage]** |
| T15 | Kani harness `temporal/src/proofs.rs` (two `#[kani::proof]`s on `PolygonView`) | — | **Retire**. A ninth tool not in the eight-tool inventory; Verus `cell_window`/`clip_cell` already state these points for all inputs. | — |
| T16 | `clamp_valid_time` threaded through every resolver constructor | TIME10 projection only | **Move** to `select` only (it already is the `clamp_valid` argument of `admit_fragment`). Resolvers no longer take it. | `select` |

**What remains in the temporal crate:** `Ceiling` (data), `step`, `admit`, `visible`, and two representations (`Coverage`, `PointCell`), each with an `α`. Everything else in the crate is the shell.

### 2.5 Why this is minimal (each primitive is forced, and none is redundant)

- **`assign_time` is forced by G1.4.** Without it there is no system-time axis. Merging the three rules into one function with two request kinds is the least that keeps both XTDB's "explicit may lead, else abort" (SR owner decision 2) and CDC's "corrected external hint ... stepped past" (SR Coordinates).
- **A two-coordinate basis `(cut, cap)` is forced.** `verification/lean/Minimality.lean` already proves `single_system_coordinate_cannot_express_fresh_erase`: no read indexed by one system coordinate matches `point (admit h horizon) system` once ERASE exists. So `cut` cannot be folded into `cap` or the reverse. Valid time is the third, independent selector (TIME01).
- **`admit` is forced by G5.5 and G11.1.** It is where the erase rule differs from the cap rule. Without it the cap would either mask erases (resurrection) or select a cut (G5.5 violation).
- **`step` is forced by G4's range answers.** Point answers alone could use History.lean's `scan`. The rectangle and range outputs (TIME10) need the ceiling.
- **Representations and the early exit are not forced.** They are kept only because each one carries an `α` theorem. If an owner prefers zero optional paths, T2 and T3 can be deleted with no guarantee lost (OD-T6).

### 2.6 TIME12 is not in the kernel

TIME12 (time-zone conversion, precision, defaults) is `basis_of(ctx) : Ctx → Basis × Rect`, owned by `plan`/`expr`/`sql`.
Its laws are stated here so that boundary can prove them:
- (a) open bounds map to the `MIN`/`MAX` sentinels;
- (b) the conversion is monotone;
- (c) the default valid point is the *recorded* query clock (G1.4 "CURRENT_TIMESTAMP uses the recorded query clock"), and the default cap is `MAX`;
- (d) nanosecond inputs floor to µs on both endpoints (`Timestamp::from_epoch_parts`).
The kernel only ever sees `Ts`.

---

## 3. Core laws (ready to become Lean theorems)

### 3.1 Reference definitions (`RTDB.Core.Temporal.Ref`)

These are declarative and contain no ceiling.

```lean
abbrev Ts := Int                                   -- theorems quantify over `Repr i64` where Rust is linked
structure Span where lo : Ts; hi : Ts; ok : lo ≤ hi
def Span.mem (s : Span) (v : Ts) : Prop := s.lo ≤ v ∧ v < s.hi
structure Pos where tx : Nat; ord : Nat  deriving DecidableEq, Ord
inductive Op (V) | put (v : V) | del | erase
structure Ev (V) where iid : Nat; pos : Pos; t : Ts; valid : Span; op : Op V
structure Basis where cut : Nat; cap : Ts

-- H is supplied by RTDB.Core.History: `events H : List Ev` oldest first, with
-- StrictTime H : ∀ e e' ∈ events H, e.pos.tx < e'.pos.tx → e.t < e'.t   (T-A2)
-- SameBatchTime H : e.pos.tx = e'.pos.tx → e.t = e'.t

def lastErase (H) (b : Basis) (k) : Option Pos :=
  ((events H).filter (fun e => e.iid = k ∧ e.op = .erase ∧ e.pos.tx ≤ b.cut)).map (·.pos) |>.max?

def admitted (H) (b : Basis) (k) (e : Ev V) : Prop :=
  e.iid = k ∧ e.op ≠ .erase ∧ e.pos.tx ≤ b.cut ∧ e.t < b.cap ∧ (∀ p ∈ lastErase H b k, p < e.pos)

-- system_to of e at valid point v: the time of the next newer admitted event covering v
def sysTo (H) (b) (e : Ev V) (v : Ts) : Ts :=
  ((events H).filter (fun e' => admitted H b e.iid e' ∧ e.pos < e'.pos ∧ e'.valid.mem v)).map (·.t) |>.minD Ts.max

-- the visible event at the bitemporal point (v, τ), if any
def visibleAt (H) (b) (k) (v τ : Ts) : Option (Ev V) :=
  ((events H).filter (fun e => admitted H b k e ∧ e.valid.mem v ∧ e.t ≤ τ ∧ τ < sysTo H b e v)).getLast?

def pointRef (H) (b) (k) (v τ) : Option V := (visibleAt H b k v τ).bind valueOf
```

### 3.2 Laws

Each law is a theorem statement. `[exists: file/theorem]` marks a law already proved in some form; `[new]` marks one not proved yet. The G-ids and CAT TIME-ids it discharges are listed with it.

**System time (G1.4)** in `RTDB.Core.Time`:
- **L1 `assign_strict`**: `assign_time prev req = some v → ∀ p ∈ prev, p < v.time`. [exists: `lean/SystemTime.lean` `chosen_time_advances`]
- **L2 `assign_observed_minimal`**: `assign_time (some p) (.observed o) = some (.assigned (max o (p+1)))` when `p < Ts.max`. [exists in Verus `system_time/laws.rs` `every_automatic_assignment_advances`, `a_stalled_clock_advances_one_tick`; new in Lean as an equation]
- **L3 `assign_explicit`**: `p < r → assign_time (some p) (.explicit r o) = some (.assigned r)` (it may lead `o`). `¬ p < r → assign_time (some p) (.explicit r o) = some (.aborted (max o (p+1)))`. [exists: `admitsSupplied`, `chosen`; Verus `a_supplied_time_must_follow_its_predecessor`, `a_supplied_time_may_lead_now`]
- **L4 `assign_overflow_closed`**: `assign_time prev req = none ↔ prev = some Ts.max ∧ (req needs a step)`. [new]
- **L5 `trace_strict`**: folding `assign_time` over any request list yields a `Pairwise (<)` list, and a completed prefix seeds the rest. [exists: `staged_times_increase`, `completed_prefix_can_seed_replay`]

**Basis (G5.1, G5.4, G5.5, TIME01)** in `RTDB.Core.Temporal.Basis`:
- **L6 `cap_is_a_positional_subcut`** *(the key simplification)*: under `StrictTime H`, for non-erase events with `tx ≤ c`, `e.t < s ↔ e.pos.tx ≤ k(H,c,s)`, where `k = max {i ≤ c | t_i < s}`. Consequence: the kernel needs no tie rule. [new]
- **L7 `axes_independent`** (TIME01): `lastErase H ⟨c, s⟩ k = lastErase H ⟨c, s'⟩ k`, and `pointRef H b k v τ` depends on the valid selector only through `v`. [new]
- **L18 `cap_is_input_filter`** (G5.5): `visible (events H) ⟨c, s⟩ = visible ((events H).filter (fun e => e.op = .erase ∨ e.t < s)) ⟨c, Ts.max⟩`, and the result depends on `H` only through `H[..c]` apart from the refusal of L19. [new]
- **L19 `exact_cut_suffix`** (G5.4): if every event of `suf` has `tx > c`, then
  `resolve (H ++ suf) ⟨c,s⟩ = if (∃ e ∈ suf, e.op = .erase ∧ e.iid ∈ scope) then .error ErasedUnderView else resolve H ⟨c,s⟩`.
  [partial: `lean/ExactTemporalCut.lean` `exact_cut_suffix_invariance` covers the erase-free case; `History.lean` `pinned_answers_survive_publication`]
- **L20 `refusal_sound_and_justified`** (G4 with G11.2): `resolve R ⟨c,s⟩ = .ok ans → ans = Ref (H[..c]) ⟨c,s⟩`, and `resolve R ⟨c,s⟩ = .error ErasedUnderView → ∃ erase e ∈ R, e.pos.tx > c ∧ e.iid ∈ scope`. These hold for every representation `R` that satisfies T-A4. [new]

**Semantics (G4, G11.1)** in `RTDB.Core.Temporal.Ref`:
- **L9 endpoints** (TIME02, TIME03):
  - (a) `¬ s.mem s.hi` [exists: `History.lean` `half_open`];
  - (b) adjacent spans `[a,b)`, `[b,c)` share no point and their union is `[a,c)` [exists: `ordered-index/Temporal.lean` `coalesce_adjacent_preserves_points`];
  - (c) an empty span is a member of nothing;
  - (d) `⟨MIN, MAX⟩.mem v` for every `v < MAX`; `MAX` is not an instant, so `Timestamp::next(MAX)` errors.
- **L11 `correction_scope`** (TIME05): appending a batch whose only event for `k` is `put/del` over `S` at time `t'` leaves `pointRef · k v τ` unchanged for every `v ∉ S` and for every `τ < t'`. [new as stated; pieces exist: `scan_constant_between_valid_endpoints`, `scan_constant_between_system_commits`]
- **L12 `delete_semantics`** (TIME06): the same statement as L11, with `pointRef = none` on `S × [t', ∞)` where the delete wins. [exists for points: multi `TemporalHistory.lean` `delete_at_covered_point`]
- **L13 `erase_masks_at_every_cap`** (TIME07, G11.1): if an ERASE of `k` has `tx ≤ c`, then for every `s, v, τ`, `visibleAt H ⟨c,s⟩ k v τ = some e → lastErase < e.pos`. [exists: `erase_masks_older_events`, `erased_history_cannot_change_fresh_answer`, multi `later_events_do_not_reveal_erased_history`]
- **L14 `no_resurrection`** (TIME08): a winner after an erase is an event positioned after the erase, *and* its contribution equals its contribution in the history with every pre-erase event of `k` deleted. [exists in part: `erased_history_cannot_change_fresh_answer`]
- **L15 `entity_isolation`** (TIME09): `visible` restricted to `k` = `visible` of `H` filtered to `k`. [exists: `History.lean` `key_partition_preserves_answer`, multi `newest_for_iid`]
- **L21 `batch_normalisation`**: within one batch, an event superseded at `v` by a later-ordinal event of the same entity has an empty system span at `v`. So `visible H = visible (normaliseBatches H)`. This is the law compaction relies on (CPA 176–180) and is now stated once. [exists in part: `CompactionIntervals.lean` `normalization_preserves_visible_winners`]
- **L24 `unique_winner`**: for each `(k, v, τ)` at most one event is visible (FV "a row origin contributes at most one visible answer"). [exists in part: `ordered-index/Temporal.lean` `replay_keeps_one`]

**Operational refinement (G4)** in `RTDB.Core.Temporal.Ceiling`:
- **L8 `step_fold_refines_ref`** (TIME04, *the main theorem*): for histories satisfying T-A1/T-A2, and inputs ordered per T-A3,
  `∀ (v, τ), (∃ (p, R) ∈ visible (newestFirst (events H)) b, R.valid.mem v ∧ R.system.mem τ ∧ ev p = e) ↔ visibleAt H b k v τ = some e`.
  [exists in pieces across three files: `lean/Ceiling.lean` `ceiling_refines_point`/`bounded_ceiling_refines_point`; multi `TemporalProjection.lean` `observed_range_rows_eq_chronological_replay`; `TemporalCeiling.lean` `ceilingsAt_overwrite`. The point half is proved; the *rectangle* statement is new]
- **L16 `rectangles_partition`** (TIME10): the output rectangles of one event are pairwise disjoint. Every `(v, τ)` in their union has that event as `visibleAt`. Each rectangle's four endpoints are exactly `e.valid ∩ cell` and `[e.t, sysTo)`. [new]
- **L22 `order_required`** (G13): an input that violates T-A3 yields `.error UnsortedEvents` before any emission for the offending event. The negative witness is `lean/Ceiling.lean` `unordered_events_can_emit_twice`. [exists (witness); new (error law)]

**Projection and specialisations (TIME11)** in `RTDB.Core.Temporal.Select` and `RTDB.Repr.Temporal`:
- **L17a `range_is_select`**: `rangeAnswer H b W clamp = (visible … b).filterMap (select · W clamp)` [exists in Verus: `interval_intersection` `admission_preserves_the_answer_inside_the_query`]. `pointAnswer = rangeAnswer` with the point window `[v,v+1) × [τ,τ+1)` [new].
- **L17b `coverage_refines`**: when `b.cap = s+1` and the window's system part is `[s, s+1)`, the Coverage path emits exactly `{(e, (piece, [e.t, MAX))) | (e, (piece, [e.t, sysTo))) ∈ visible, sysTo = MAX}`. Reason: every admitted `t` is `≤ s`, so a rectangle meets `[s,s+1)` iff its `sysTo = MAX`. [new]
- **L17c `pointcell_refines_and_early_exit`**: with a point valid and point system window, `PointCell` emits the unique L24 winner's rectangle clipped to its ceiling cell. Once an applied event covers `v` (or an ERASE is applied), no older event of that entity can emit. This justifies `skip_entity` (DBA 211). [new; pieces: `History.lean` `ordered_recency_shortcut_refines_full_fold`]
- **L25 `withheld_payload_never_substitutes`** (G11.2, G12, SR "cannot substitute an earlier winner"): `answer = winner.bind fetch`, where `fetch p = none` gives `.error ErasedUnderView`. It is never `winner'` for any `p' ≠ p`. [new; replaces the `Redacted` mechanism]

**Supporting lemma for the representation boundary (not a G4 law here):**
- **L26 `recency_bound`**: `Polygon::recency` is an upper bound on every `sysTo` it summarises. The early stop is equivalent to the full fold. [exists: `History.lean` `bounded_valid_ends_cannot_raise_recency`, `ordered_recency_shortcut_refines_full_fold`; Verus `recency_step`]. W5/compaction consumes it.

### 3.3 Lean module structure

This sits inside 00 §7's single Lake package `RTDB`.

```
RTDB/Core/Time.lean                  Ts, Span, sentinels, assign_time           L1–L5, L9          (port lean/SystemTime.lean)
RTDB/Core/History.lean               (History boundary) H, Pos, events, StrictTime, SameBatchTime
RTDB/Core/Temporal/Ref.lean          lastErase, admitted, sysTo, visibleAt, pointRef               L7, L11–L15, L21, L24
RTDB/Core/Temporal/Basis.lean        admit, cut×cap, refusal                    L6, L18, L19, L20   (port ExactTemporalCut.lean, Minimality.lean)
RTDB/Core/Temporal/Ceiling.lean      Ceiling as cells, overwrite, step, visible  L8, L16, L22       (merge lean/Ceiling.lean + multi/TemporalCeiling + TemporalProjection)
RTDB/Core/Temporal/Select.lean       meets, select, point/range answers          L17a, L25
RTDB/Repr/Temporal/Coverage.lean     α_cov                                       L17b
RTDB/Repr/Temporal/PointCell.lean    α_pt, early exit                            L17c
RTDB/Repr/Temporal/Recency.lean      recency                                     L26               (move from History.lean)
RTDB/Core/Temporal/Trace.lean        #eval oracle and TSV driver                 (port lean/Trace.lean)
```

Rules: `Ref` imports nothing operational. `Ceiling` imports `Ref` and proves L8 against it. `Repr` imports `Ceiling`. No file under `Core/Temporal` mentions owned, archive, clock slots or funding.

### 3.4 Existing models: keep, port or retire

There are four independent temporal references today, plus a Python oracle, a TLA model and a Kani harness.

| Model | Verdict | Why |
| --- | --- | --- |
| `verification/lean/History.lean` (temporal half: `Fact`, `point`, `scan`, erase theorems, key partition, constancy lemmas) | **Port** into `Ref`/`Ceiling`, adding positions/ordinals and real times. **Move** the search/rank half (`cutoff_keeps_possible_ties`, `rankFrontier`, bm25, top-k) to `RTDB.Repr.Search`. | It conflates commit number and system time (`event.commit ≤ system`). That is valid only under L6, which the port proves explicitly. |
| `verification/lean/Ceiling.lean` | **Port** into `Core/Temporal/Ceiling.lean`. | Point refinement and the negative witness `unordered_events_can_emit_twice`. |
| `verification/multi/lean/TemporalHistory.lean`, `TemporalCeiling.lean`, `TemporalProjection.lean` (a separate Lean package) | **Port** the range/projection theorems, which are the strongest existing (`observed_range_rows_eq_chronological_replay`, `ceilingsAt_overwrite`). Then **delete** the package's temporal files. | Second independent reference; it has system time as `Int` but no positions. |
| `verification/ordered-index/Temporal.lean` | **Port** `edits_refine_step`, `replay_checkpoint` and `replay_keeps_one` as `RTDB.Repr.OrderedIndex` refinements of `Ref`. **Delete** its own `step`/`tableAt` reference. | Third independent reference. Its erase is `step … .erase => none`, the same semantics in a different encoding. |
| `verification/lean/ExactTemporalCut.lean` | **Port** `exact_cut_suffix_invariance` and `newest_prefix_irrelevant` into `Basis` (L19). **Delete** the `tied` examples (OD-4). | Its `Result.erased` and `release hidden` become L25. |
| `verification/lean/SystemTime.lean` | **Port** to `Core/Time.lean`. Rename `Request.catalog` to `Observed`. | `chosen` already matches L3. |
| `verification/lean/Minimality.lean` | **Port** as `Basis.two_coordinates_needed`. | It is the minimality proof of `Basis`. |
| `verification/lean/CompactionIntervals.lean` | **Keep**. Re-import from `Ref` and give it to W5/compaction; it proves L21's normalisation. | |
| `verification/lean/Trace.lean`, `verification/traces/temporal.tsv` | **Port and keep** as the differential driver (extended format, §5.1). | |
| Python oracle `write_generated_temporal_trace` in `verification/run.py` (2194–2235) | **Retire as an oracle**. Keep the generator; Lean `#eval` computes `expect` rows. | It is a fourth reference with its own erase rule (`break` on erase). |
| TLA `verification/tla/ExactTemporalCut.tla` and its 8 `.cfg`s (`Tie`, `TieReach`, `Lead`, `Cap`, `Survivor`, `BackdatedReach`, `ErasureReach`) | **Retire**. | It has no concurrency: a pure selection function checked by TLC. `Tie*` die with OD-4; `Lead` is L3; `Cap` is L18; `ErasureReach`/`Survivor` are L19/L20. 00 §7 keeps TLC for liveness only. |
| Kani `temporal/src/proofs.rs` | **Retire** (T15). | |
| Conformance `TemporalCeilings` JVM fixture | **Retire**, or keep as a JVM differential oracle only (OD-20). | |
| Verus `ceiling` (`ceiling_step.rs`: `boundary_index`, `cell_window`, `clip_cell`, `split_at`, `discard_span`, `overwrite`; 5 controls) | **Keep and re-link** to `Ceiling.lean`. | Already proves pointwise overwrite. |
| Verus `interval_intersection` (`interval_step.rs`) | **Keep and re-link** to `Select.lean`. | |
| Verus `temporal_admission` | **Keep**, rewritten around `admit`. **Drop** the `owned_range_order` module and the `CORRESPONDENCE` list's owned/hosted files (`query/src/owned_range.rs`, `owned_journal.rs`, `node/.../owned_changes.rs`, `hosted_observation.rs`). **Invert** `exact_cut_excludes_a_later_position_and_applies_erasure` into a negative control. | |
| Verus `system_time` (36 functions, 16 controls) | **Keep about 8 functions** (`assign_time` and helpers) and the controls `reuse_the_previous_tick*`, `admit_a_tied_timestamp*`, `clamp_a_future_external_time`, `collapse_equal_history_times`. **Delete** the 12 controls on funded, receiver, grid and owned clocks (T9). **[Codex-bordering]** | |
| Verus `retained_change_history` | Not temporal (Multi change feed). **Out of scope**; 00 rows 2–5 govern it. | |

---

## 4. Rust shape

### 4.1 Verified kernel (pure, sans-IO, Verus-checked)

| Function | Crate/file | Inputs, outputs | Verus obligation |
| --- | --- | --- | --- |
| `assign_time` | `tx/src/system_time.rs` | `Option<i64>`, `TimeReq` → `Option<TimeVerdict>` | `ensures out == spec_assign(prev, req)` (mirror of Lean `assign`) |
| `admit` | `temporal/src/event_step.rs` | `(tx, op, t, cut, cap, erased)` → `Admit` | `ensures out == spec_admit(...)` |
| `overwrite`, `cell_window`, `clip_cell` | `temporal/src/ceiling_step.rs` | ceiling vectors | existing `ensures` (pointwise) |
| `step` | `temporal/src/ceiling_step.rs` (new, about 30 lines) | `&mut (bounds, ceilings)`, `Event` → emitted `(lo, hi, sys_to)*` into a caller buffer | `ensures` each emitted triple is a cell of `old(c)` restricted to `e.valid`, the triples tile `e.valid` in order, and `final(c) == spec_overwrite(old(c), e.valid, e.t)` |
| `select` | `types/src/interval_step.rs` (`admit_fragment`) | | existing |
| `Coverage::visit`, `PointCell::visit` | `temporal/src/repr.rs` (new; T2, T3) | | `ensures α_cov(final) == spec_overwrite_cov(α_cov(old), …)` and the emitted set as in L17b/c |
| `recency_step` | `temporal/src/event_step.rs` | | existing (W5 consumer) |

### 4.2 Shell (thin, not Verus; covered by differential tests)

- `temporal::Resolver`: owns `Ceiling` storage and `MemoryBudget` reservations, checks T-A3 (`xtdb/unsorted-events`), resets at IID change, keeps the `erased` flag, and calls `admit` then `step`. Target size is under 120 lines. Today's `lib.rs` is 574 lines with three calculators.
- Scan (`query/src/scan.rs`): heap-merges heads, calls `Resolver`, and calls `select`. After T6/T7 the temporal part of `ResolvedScan` loses its owned, archive and keyed branches.
- Payload fetch: maps `fetch = none` to `ErasedUnderView` (L25).
- Compaction (`maintenance/src/merge.rs` 699, 962) and search (`search/src/file/write.rs` 258) call `visible` with `Basis { cut: MAX, cap: MAX }`.
- The node ordered index (`node/src/ordered_index/projection.rs` 171) calls `Resolver` with a point cap. **[Codex territory]**

### 4.3 Verus-to-Lean link equivalences

The domain map is `Int` ↔ `i64`. Lean theorems that are linked carry the hypothesis `InI64 x := i64::MIN ≤ x ≤ i64::MAX`, and the sentinels are those bounds. Overflow appears only in `assign_time` (L4).

| Lean definition | Verus `spec fn` | Equivalence to check (generated) |
| --- | --- | --- |
| `Ceiling := List Cell`, `Cell = (Span, Ts)`, contiguous from `MIN` to `MAX` | `valid_ceiling(bounds, ceilings)` (`ceiling_step.rs`) | `cells C = zip (bounds.windows 2) ceilings`; `valid_ceiling ↔ Contiguous C ∧ Increasing` |
| `Ceiling.at C v` | `covers(bounds, j, v) ⇒ ceilings[j]` | `Ceiling.at C v = ceilings[j] ↔ covers(bounds, j, v)` |
| `Ceiling.overwrite C S t` | `overwrite` ensures | pointwise: `at (overwrite C S t) v = if S.mem v then t else at C v` (the Verus ensures clause *is* this) |
| `Ceiling.step` emission | `step` ensures | list equality of emitted triples |
| `Basis.admit` | `admit` ensures (replaces `applies` + `position_visible`) | case-for-case equality on the 6 branches of §2.3 |
| `Time.assign` | `assign_time` ensures (replaces `advances`/`automatic_time`/`external_time`) | equality |
| `Span.mem`, `Span.inter` | `contains`, `expected_intersection` (`interval_step.rs`) | equality |
| `Select.select` | `admit_fragment` ensures | equality |
| `α_cov`, `α_pt` | `Coverage`/`PointCell` invariants | equality of abstraction functions |

**Mechanism.** Each Verus `laws.rs` names its Lean counterpart in a structured comment (`// lean: RTDB.Core.Temporal.Ceiling.overwrite`). A projection script, following the existing `verification/lean/*.py` pattern in the reverse direction, emits a Lean `def` from each first-order `spec fn` body. Lean then proves `emitted = canonical` by `rfl` or `simp`. A renamed or edited `spec fn` makes the Lean check fail.
The structural link is backed by the differential trace (§5.1): the same TSV runs through Lean `#eval` and through Rust `visible`/`select` and each specialised path.

---

## 5. Other evidence

### 5.1 Differential tests (Lean `#eval` is the only oracle)

- **D-1 generated histories.** Extend the TSV format of `verification/traces/temporal.tsv` with `batch tx t`, `ord`, explicit and observed times, `cap`, `cut`, and range windows. The generator produces 128 cases × 32 observations, the seed `0x52544442` template (`run.py` 2194). Lean computes every `expect` row. `rust/crates/temporal/tests/visibility.rs` checks `visible`+`select`, `Coverage`, `PointCell` and the shell `Resolver` against them. This replaces the current single-path `the_production_resolver_agrees_with_the_reference_trace`, which feeds `position: None` and equates cut with system time.
- **D-2 path equivalence (TIME11).** For each generated history and window, all applicable paths emit equal row multisets (crate test in `temporal`).
- **D-3 time traces (G1.4).** Random `TimeReq` sequences through Rust `assign_time` versus Lean `Time.assign` (crate test in `tx`).
- **D-4 fixtures (PRG W4 item 5):** the 10/20/15/40 correction; erase-and-reinsert (`temporal.tsv` case 1); erase beyond cut, which must refuse; an explicit time that ties its predecessor, which must abort; a CDC hint that ties, which must be stepped; same-batch put-then-erase and erase-then-put (`History.lean` examples).

### 5.2 Native replays (owned by neighbouring boundaries; listed because they consume these laws)

- The same history across live index, L0, compacted output and recovered checkpoint gives equal answers at every retained cut. This is G4 via P4; the compaction boundary owns it.
- An exact token issued at `c`, then an ERASE at `e > c`, then compaction, then re-admission gives `rtdb/erased-under-view` and never absence (L19, L20, T-A4).

### 5.3 Negative controls (each mutation must fail the named law)

| Mutation (file) | Must fail | Exists? |
| --- | --- | --- |
| `contains` uses `≤ hi` (`interval_step.rs`) | L9a, L17a | yes (`admit_touching_ranges`) |
| Erase respects the cap (`event_step.rs` `applies`: drop `erase ||`) | L13 | yes (`erase_as_ordinary_event`) |
| **Erase beyond the cut applies (today's `position_visible`)** | **L19, L20** | **new: inverts the current positive law** |
| Erase beyond the cut is skipped silently | L20 (absence instead of refusal) | new |
| `overwrite` no-op on non-empty spans | L8 | yes (`skip-write-with-weakened-contract`) |
| `clip_cell` widens | L16 | yes (`clip-widens-cell`) |
| Within-batch order reversed (sort by `t` only) | L21, L8 | new (`History.lean` example as a Rust control) |
| `assign_time` returns `prev` on a stalled clock | L1 | yes (`reuse_the_previous_tick`) |
| Explicit `r ≤ prev` admitted | L3 | yes (`admit_a_tied_timestamp`) |
| Future CDC hint clamped to now | L2 | yes (`clamp_a_future_external_time`) |
| Cap used as cut (events with `t ≥ cap` skip erase too) | L18, L13 | new |
| Ceiling not reset at IID change | L15 | new |
| Coverage merges touching spans with `<` instead of `≤` | L17b | new |
| `PointCell` ignores the right breakpoint | L17c | new |
| Unsorted input accepted | L22 | new |
| Fetch failure falls through to an older winner | L25 | new |

### 5.4 Repository conflicts found (beyond 00 §9)

1. **Erase beyond the cut is silently applied.** Today's rule is `event_step::position_visible` together with Verus `temporal_admission` `exact_cut_excludes_a_later_position_and_applies_erasure`. G4 and G5.4 require `Ref(H[..c])` or a refusal. Only the owned exact-cut path (`scan.rs` 3738) uses it.
2. **Compaction omits erase markers.** CPA line 185: "Its merge consumes ordered erase events to exclude older puts, then omits those erase events from the complete successor". Line 187 says the L0 normalisation *retains* the latest erase marker. Once logical tokens re-admit over newer representations (OD-6), an output without the marker makes a cut `< e` silently answer absence, which violates T-A4. Resolved by OD-T7.
3. **Two rules for an external time.** `tx/src/resolver.rs` `resolve_external` steps a non-advancing hint (`external_time`). `supplied_time` aborts. G1.4's text in 00 says a client-supplied time "otherwise ... aborts". SR Coordinates says a "corrected external hint ... stepped". Resolved by OD-T2.
4. **The Rust differential conflates cut with system time.** The test `visibility.rs` sets `position: None, commit_position: 0` and filters the cut by `system_from <= horizon`, so it never exercises L18 or L19.
5. **SR Mechanisms says "Successor smoothing … Deleted"**, but `automatic_time` smoothing is live and required by G1.4. The SR row most likely means promoted-writer time reservations. Clarify the wording; there is no design change.

---

## 6. Implementation steps

These are ordered and tidy-first. Every Rust gate is crate-scoped (`cargo test --locked -p <crate> <filter>`), with no Gradle and no workspace builds (RTDB `AGENTS.md` "Fast iteration mode").
Lean gates run `lean`/`lake build` on the touched modules only. Verus gates run the single area directly with its `area.json` flags, plus its controls, prefixed `BIJECTION_LOCAL_EXECUTION=owner-authorized` (PRG ground rules). `run.py` has no area filter today, and S9 adds one.
**[Codex]** marks a step that touches the Codex lane's territory (`server/src/multi/**`, `db/src/multi/**`, `crates/multi/**`, `node`, recovery, lineage, settlement).

| Step | Files (exclusive ownership during the step) | Change | Acceptance gate |
| --- | --- | --- | --- |
| **S1** Lean reference | `verification/lean/RTDB/Core/Time.lean`, `RTDB/Core/Temporal/{Ref,Basis,Select}.lean` (new) | Definitions of §3.1. Prove L1–L7, L9, L11–L15, L18, L21, L24, and the erase-free half of L19. | `lake build RTDB.Core.Temporal`; `#print axioms` shows only `propext`, `Classical.choice`, `Quot.sound`; the existing `temporal.tsv` 13 observations match through the new `Trace.lean` |
| **S2** Lean ceiling | `RTDB/Core/Temporal/Ceiling.lean`, `RTDB/Repr/Temporal/{Coverage,PointCell,Recency}.lean` | Port from `lean/Ceiling.lean` and the multi `Temporal*`. Prove L8, L16, L17, L20, L22, L26. | `lake build`; axiom audit; Lean rejects the reordered-input witness |
| **S3** Rust tidy: one fold | `rust/crates/temporal/src/{lib.rs,ceiling_step.rs,event_step.rs}` | `tidy:`. Merge `PolygonCalculator` and `AdmittedPolygonCalculator` into one `Resolver` over a new pure `step`. Allocation moves to the shell. No behaviour change. | `cargo test --locked -p rtdb-temporal`; the Verus `ceiling` area verifies ≥ 18 functions plus the new `step`; all 5 existing controls fail as declared |
| **S4** `admit` with refusal | `temporal/src/event_step.rs`, `temporal/src/lib.rs`; `verification/verus/temporal_admission/**` | `refactor:` then `fix:`. Add `admit` → `Admit`. Implement `event_applies_at_cut` through it, keeping today's behaviour for the owned caller behind an explicit, deprecated flag until S8. Invert the Verus law into a control. | `cargo test --locked -p rtdb-temporal admit`; `temporal_admission` verifies; the new control `apply_erase_beyond_cut` fails at `admit` |
| **S5** Derived paths into temporal | `temporal/src/repr.rs` (new), `query/src/scan.rs` (`AsOfResolver`, `covers_history`, `skip_entity` only) | Move `AsOfResolver` into `temporal::repr::PointCell` and `PointSystemCoverage` into `repr::Coverage`, with Verus `α` invariants. `clamp_valid_time` moves to `select` (T16). | `cargo test --locked -p rtdb-temporal`; `cargo test --locked -p rtdb-query scan` (filtered to temporal/as-of tests); D-2 path equivalence passes |
| **S6** One time rule | `tx/src/system_time.rs` (`advances`, `automatic_time`, `external_time` → `assign_time`), `tx/src/resolver.rs` (774, 825–838), `tx/src/resolver/interactive.rs` (24); `verification/verus/system_time/**` | `refactor:`. Callers use `TimeReq::{Observed, Explicit}`. Clock-slot and funded functions stay untouched in this step. | `cargo test --locked -p rtdb-tx system_time`; D-3; Verus `system_time` verifies with controls `reuse_the_previous_tick*`, `admit_a_tied_timestamp*`, `clamp_a_future_external_time` failing |
| **S7** Differential harness | `rust/crates/temporal/tests/visibility.rs`, `verification/lean/RTDB/Core/Temporal/Trace.lean`, `verification/run.py` (generator only) | D-1 format and the Lean oracle. Delete the Python `expect` computation. | `cargo test --locked -p rtdb-temporal --test visibility` with `RTDB_TEMPORAL_TRACE` set to the Lean-checked generated trace; Lean reports `N trace observations match` |
| **S8** Delete owned/archive/redacted temporal paths **[Codex]** | `query/src/scan.rs` (T6, T7), `temporal` (T4, T5 flag), `types/src/time.rs` (T4, T8, T11), `query/src/owned_range_order.rs`; callers in `node/src/node/{owned_changes,historical_owned_read,hosted_observation}.rs`, `node/src/ordered_index/projection.rs`, `db/src/multi/{pipeline,timed_store}.rs`, `server/src/multi.rs`, `search/src/{file,lane/logical,rank_family}.rs`, `format/src/{entity_history,entity_directory,data,envelope}.rs` | Runs only after 00 row 7 and OD-11/OD-13 land. The temporal boundary removes the API. The row-7 owner, the Codex lane for `node`/`db/multi`/`server/multi`, deletes the callers. | Per crate: `cargo test --locked -p rtdb-temporal`, `-p rtdb-types`, `-p rtdb-query scan`, `-p rtdb-search`, `-p rtdb-format`; the `node`/`db`/`server` crate tests are run by the Codex lane on its side |
| **S9** Mandatory positions (OD-T3) **[Codex]** | `types/src/time.rs` (`EventHeader`), writers in `index`, `maintenance/src/merge.rs`, `format`, `search`, `node` | `refactor!` of the internal format: `position: EventPosition` with no `Option`; delete `commit_position`; precedence = `pos`. Old files without positions are refused with a definite error (hard cutover). | Per crate: `-p rtdb-types`, `-p rtdb-index`, `-p rtdb-maintenance merge`, `-p rtdb-format`, `-p rtdb-search`; `node` by the Codex lane |
| **S10** Time-function deletions (T9, T10 Store part) **[Codex-bordering: settlement]** | `tx/src/system_time.rs` (clock-slot/funded functions), `tx/src/decision_clock.rs`, `tx/src/resolver/{hosted_control,prepared_landing}.rs`, `tx/src/transact/funding/**`, `node/src/node/funded_mutation_clock.rs`, `node/src/receiver_clock.rs`, `crypt/src/receiver_clock.rs` | Runs after OD-8, OD-11 and OD-12. The engine keeps only `assign_time`. | `cargo test --locked -p rtdb-tx`, filtered to `system_time` and `resolution`; Verus `system_time` re-run at ≤ 10 functions; `node`/`crypt` by their owners |
| **S11** Verus↔Lean link | `verification/lean/link_verus.py` (new), `verification/verus/{ceiling,interval_intersection,temporal_admission,system_time}/laws.rs` (link comments), `verification/run.py` (`--only <area>` flag) | §4.3 generator. | Link check passes for the 4 areas; editing any linked `spec fn` body makes it fail |
| **S12** Retire | `verification/tla/ExactTemporalCut*`, `verification/lean/{History (temporal half),Ceiling,ExactTemporalCut,SystemTime,Minimality}.lean`, `verification/multi/lean/Temporal*.lean`, `verification/ordered-index/Temporal.lean` (after the port), `temporal/src/proofs.rs`, the `run.py` cases `exact_temporal_cut_cases` | `tidy:` | `run.py` no longer references the files (grep-based check); `lake build RTDB` passes |
| **S13** Docs | CAT §1 (TIME01–12 → L-ids), FV TIME-1/TIME-2 and "Temporal resolution" row, SR Coordinates (strict; two request kinds), PRG W4, DBA 211–217 and 471–479, CPA 185 | Documentation only: no build. | Review |

Steps S1–S7 and S11 are free of the Codex lane, as is S12 except for `verification/multi/lean/Temporal*`. That package lives in Multi's verification tree, so coordinate with the Codex lane to avoid a file collision.

---

## 7. Owner decisions

Each of these changes an existing product guarantee, owner decision or specified behaviour. The recommendation argues from the strongest guarantee.

**OD-T1. An exact cut re-admitted after an ERASE beyond it refuses deterministically.** This changes `event_step::position_visible` and the Verus law, and clarifies SR owner decision 4 and G11.2.
- (a) Refuse `rtdb/erased-under-view` whenever the read meets an entity erased after its cut (L19).
- (b) Answer from whatever bytes remain until `D`, then refuse.
- (c) Status quo: apply the later erase and return absence.

**Recommend (a).** (c) silently violates G4 and G5.4. (b) makes the answer depend on compaction timing and so on the representation, which G4 forbids, and it brings `D` into a pure function. Views admitted *before* the erase still keep their answers until `D` (G11.2), because their held representation never contains the later marker. Only re-admissions refuse.

**OD-T2. External/CDC time hints are observations (stepped); only SQL explicit system time aborts.** This refines G1.4's text in 00 and confirms SR Coordinates against SR owner decision 2's wording.
- (a) Two request kinds, as in `assign_time`.
- (b) Every supplied time aborts if it does not advance.

**Recommend (a).** Under (b), CDC sources with tied or regressing source clocks (`kafka/src/connect/docs.rs`, `pg-source`) would abort batches they cannot resubmit. The source time is kept as provenance (`xt.txs.source_log_time`, DBA 478).

**OD-T3. Every stored event carries its original position; `commit_position` and `position: None` are deleted.** This changes RTDB's own storage format, not XTDB's.
- (a) Mandatory; files without positions are refused at open.
- (b) Keep the `Option` with a fallback precedence.

**Recommend (a).** Illegal states become unrepresentable (AGENTS.md). Precedence becomes `pos` alone. Hard cutover is acceptable because XTDB storage compatibility is not a constraint (SR). It needs confirmation that no deployed RTDB store must be read in place. **[Codex]** for `node`.

**OD-T4. Delete per-assertion redaction (`EventOp::Redacted`) from the temporal kernel.** This changes DBA 211–217 and `visibility.rs` `redaction_refuses_only_where_the_original_assertion_wins`.
- (a) Delete it. Withheld bytes refuse at payload fetch (L25).
- (b) Keep a fourth op.

**Recommend (a)**, with row 7 and OD-13. The observable behaviour, "never substitute an older winner", is kept by L25.

**OD-T5. PUT and DELETE with an empty valid span are dropped at Resolve.** This changes the XTDB-inherited no-op events; CPA 177.
- (a) Drop at Resolve, so they never enter `H`.
- (b) Refuse with a definite error.
- (c) Keep them as no-op events.

**Recommend (a).** It is unobservable to every query (L9c), it removes three special cases, and it does not break clients. (b) is stricter, but it changes SQL behaviour for no guarantee. Change feeds stop showing such events; state this in the change-feed contract.

**OD-T6. Specialised resolver paths exist only with an `α` theorem.**
- (a) Keep `Coverage` and `PointCell` as proved representations.
- (b) Delete both and run the general fold everywhere.

**Recommend (a).** The default SQL query (valid and system both at now) is the point-cell case, and the proof cost is two small refinement lemmas. (b) is the fallback if either proof stalls. No guarantee depends on the choice.

**OD-T7. Compaction retains ERASE markers while any cut below the erase is still above the retention floor.** This changes CPA line 185. It is a mechanism change, but it alters storage footprint and a specified behaviour.
- (a) Retain markers until the floor passes `e`.
- (b) Omit markers and refuse every read at `c < e` against that output for the whole table.
- (c) Status quo.

**Recommend (a).** It is the only option that is both sound (L20) and precise. (c) silently breaks G4 for logical tokens (OD-6), and (b) over-refuses. Owned by the compaction boundary (W5).

**Confirmations this boundary depends on (decided in 00, not re-opened here):** OD-4 (strict time), OD-6 (logical tokens), OD-20 (retire JVM parity, so the `Polygon` fixture goes), and rows 7 and 10 (owned and clock-domain deletion).
