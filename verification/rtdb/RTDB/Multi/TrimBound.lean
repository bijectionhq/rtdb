import RTDB.Multi.StageOneTrim

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §8 "Trim, stage 1", the full bound (trim-ledger-control-frames, the coordinator's ruling of 2026-12-08 on
`RTDB.Multi.TrimAdmission` (d)): the ledger counts every frame on home's shared log, control frames counted and never
refused, and the log above the trim point stays within
`2U + control_allowance_bytes + rollover + 2 × max_batch_bytes`.

The gate (`Gate`) is the `TrimLedger` of `RTDB.Multi.StageOneTrim` with its reservations (`reserved`) and whether a flush
round has recorded a root it has not yet trimmed (`inRound`). Its measure is `held`: every frame the ledger has not
forgotten (`sumAll`, the log the last trim kept) and every reservation. `above ≤ sumAll ≤ held`.

One `Step` is one code path of `TrimLedger`/`TrimGate`/`Home`:
- `reserveFit`, `reserveOver`: `reserve_batch` of a shard other than home, outside a flush round, admitted by
  `admit_batch` (`admitsBatch`): the batch's frames and bytes under the cap (`batch_cap`), `admit` (under `2U` or the
  laggard), and the fit (`held + bytes ≤ 2U`) unless it is the laggard's or nothing is held;
- `land`: the batch's frames counted at the tail (`appended_batch`, or `Home::count_appended`), converting exactly its
  reservation (both count `frame_bytes`);
- `release`: a reservation dropped (`Reservation::drop`) on a refusal, an error or a lost outcome;
- `homeData`: a batch of home's own writer, counted at the tail, never reserved, capped or refused;
- `control`: a control frame home appends (`control_appended`): counted, never refused;
- `root`: a root recorded (`rooted`, `rooted_at`) below the tail, opening a flush round;
- `trim`: the round's trim (`TrimGate::trim`), which forgets every frame below the trim point and closes the round.

Each step is labelled by the bytes it adds beyond what the fit check bounds (`Excess`): none for a fitting batch, a
landing, a release, a root or a trim; the batch's bytes for a batch admitted without fitting (`batch`), which is the
laggard's or one over an empty log (`an_unfit_batch_is_the_laggard_s_or_over_an_empty_log`) and is under
`max_batch_bytes` (`an_unfit_batch_is_within_max_batch_bytes`); home's own batch (`homeData`); a control frame
(`control`).

- `held_grows_only_by_what_the_fit_check_does_not_bound` (one step) and `a_run_grows_only_by_what_the_fit_check_does_not_bound`
  (any run): from any `M ≥ 2U` holding the gate, a run leaves `held ≤ M + ` the bytes of its labels, and keeps the
  ledger well formed, its roots below its tail, and trimmed whenever no round is open.
- `a_settled_trimmed_gate_opens_within_2u`: a trimmed gate with nothing reserved that `must_flush` names no shard of holds
  less than `2U`.
- `the_log_above_the_trim_point_stays_within_the_full_bound`: a run opening within `2U` whose control frames number at
  most `CONTROL_FRAMES_PER_ROUND + MAX_GROUP_FRAMES`, each within `CONTROL_FRAME_BYTES_MAX`, and with at most two batches
  admitted unfit or of home's own writer, home's within `max_batch_bytes`, ends with
  `above ≤ held ≤ 2U + control_allowance_bytes + 2 × max_batch_bytes`;
  `home_s_retained_log_stays_within_the_full_bound` adds a segment's rollover for the log a drop keeps below the point.

The model above (`Gate`, `Step`, `Run`) is RT-B's, of the ledger before the trim-premise fixes: it measures the log
from the roots' candidate trim point, lets home's data batches pass unchecked and forbids admission inside a round. Its
run bound rested on three premises the code did not establish. The second part (`LGate`, `LStep`, `LRun`) models the
gate as it stands after e7816550d9, 1e1455a412, 58eb0287a0, 6d8fe3b63b, 7bfe4abf2e, ca26efdc35 and 2c39f0f50e, and
discharges them (and 54b6c07121, the round-wide exemption):
- (1) at most two unfit or home batches: home's data batches are admitted as any shard's, capped and fit-checked
  (`home_s_data_batch_passes_the_cap_and_the_fit`), and only a batch whose every frame the count counts as control skips
  the gate (`a_batch_skips_the_gate_only_if_every_frame_counts_as_control`,
  `a_batch_with_a_data_frame_passes_through_the_gate`); a fitting batch or one over an empty log brings the gate to at
  most `max(2U, max_batch_bytes)`, and a round lands at most one unchecked batch, whatever its shard and however the
  laggard changes within it (`a_round_lands_at_most_one_unchecked_batch_whatever_its_shard`; the exemption is one flag
  for the whole gate, 54b6c07121);
- (2) opening within `2U`: the gate is latched closed exactly while the log above the committed trim point is at or
  above `2U` (`the_gate_is_closed_exactly_while_the_log_is_at_or_above_2u`, `closed_iff_at_or_above_2u`), only a
  successful drop reopens it (`only_a_successful_drop_reopens_the_gate`), a closed gate admits no bytes but the
  laggard's one unchecked batch (`a_closed_gate_admits_only_the_exempt_laggard`,
  `a_closed_gate_admits_no_bytes_but_the_unchecked_batch`, `a_closed_round_grows_only_by_its_control_frames_and_the_unchecked_batch`),
  and a closed gate asks a trim round (`a_closed_gate_asks_a_trim_round`), a closed own gate its shard's flush
  (`a_closed_own_gate_asks_its_shard_s_flush`); so a round either opens open, under `2U`, or adds to a refusing log;
- (3) no admission inside a round: the gate measures from the committed trim point, which only a successful drop moves
  (`only_a_successful_drop_moves_the_ledger_s_trim_point`), equal to the point the log was last dropped below
  (`LInv.floors`), so a root frees nothing (`a_root_frees_nothing`) and a failed round leaves the ledger as it was
  (`a_failed_round_leaves_the_ledger_as_it_was`).
`the_log_above_the_committed_trim_point_stays_within_the_full_bound` is the full bound for a round opening open with its
writers at rest. Each log's gate is an `LGate` over that log's frames alone (`an_own_gate_takes_only_a_root_of_its_own_log`,
`a_root_of_home_s_log_never_enters_an_own_gate`).

Premises of the second part: the laggard is any value after a step that moves a root or a frame (an over-approximation of
`laggard()`); the control count of a round is the one `control_appended` debug-asserts; the round opens with its writers
at rest (`enforce_trim` rests them before its roots and resumes them after `trim_home_log`); the classification is one
predicate (`shard::control::is_control_frame`, by content, ca26efdc35), read by both `is_control_batch` and
`count_appended`. Arithmetic is on naturals: the code's saturating operations are taken not to saturate.

Production correspondence (`shells/trim-bound.json`, with `shells/stage-one-trim.json`, `shells/home-trim.json`,
`shells/trim-admission.json`): `rust/crates/shard/src/owner/flush.rs` `TrimLedger::{admit, admit_batch,
reserve_batch, unreserve, appended_batch, control_appended, batch_cap, max_batch_bytes, control_frame_bytes_max,
control_allowance_bytes, trim}`, `TrimGate::{submit, trim}`, `Reservation`, `batch_bytes`, `frame_bytes`;
`rust/crates/shard/src/multi/home.rs` `Home::count_appended`; `rust/crates/shard/src/multi/sharded.rs`
`Sharded::enforce_trim` (rest before the roots), `shard_enforce_trim` (the trim after them). The second part:
`TrimLedger::{enter, admit, exempt, admission, reserve_batch, end_round, commit_trim, closed, above, committed_trim}`,
`TrimGate::{submit, begin_trim, commit_trim}`, `is_control_batch` (`flush.rs`); `shard::control::is_control_frame`;
`Home::count_appended`; `Sharded::{trim_pending, must_flush, root_in_own_log, flush_shard, trim_own}`,
`trim_home_log` (`sharded.rs`). Shell rules: `shells/stage-one-trim.json` (`a round lands at most one unchecked batch,
whatever its shard` in its four parts, whose per-shard mutant is
`LiveControls.keying_the_exemption_per_shard_lands_a_second_unchecked_batch_in_the_round`, and the unit test
`a_round_lands_one_unchecked_batch_even_when_the_laggard_changes_mid_round`, `home's data batches pass the cap and the fit
check`, `the gate stays closed while the log is above 2U`, `the ledger's trim point advances only after a successful
drop`, `the log above the trim point is every frame the log still holds`), `shells/home-trim.json` (the closed gate's
trim round, home's commit after its drop, one definition of a control frame), `shells/own-wake.json` (`an own log's trim
point advances only when a drop was made`, `an own-log gate counts only frames its own log holds`),
`shells/trim-bound.json`; their mutants are the `LiveControls`.
-/

namespace RTDB.Multi.TrimBound

open RTDB.Multi.StageOneTrim

/-! ## The constants -/

/-- `TrimLedger::batch_cap`: a batch of `frames` frames holds at most `U` and each frame's encoding overhead. -/
def batchCap (u ovh frames : Nat) : Nat := u + ovh * frames

/-- `max_batch_bytes`: the cap at `MAX_FRAMES_PER_BATCH` (= `MAX_GROUP_FRAMES`, `mgf`). -/
def maxBatch (u ovh mgf : Nat) : Nat := batchCap u ovh mgf

/-- `CONTROL_FRAME_BYTES_MAX` (`control_frame_bytes_max`): the largest control frame seen, or a batch's cap. -/
def controlFrameBytesMax (largest maxb : Nat) : Nat := max largest maxb

/-- `control_allowance_bytes`: `CONTROL_FRAMES_PER_ROUND + MAX_GROUP_FRAMES` frames at `CONTROL_FRAME_BYTES_MAX`. -/
def controlAllowance (cpr mgf largest maxb : Nat) : Nat := (cpr + mgf) * controlFrameBytesMax largest maxb

theorem a_batch_under_its_cap_is_within_max_batch_bytes (u ovh frames mgf : Nat) (few : frames ≤ mgf) :
    batchCap u ovh frames ≤ maxBatch u ovh mgf := by
  have h : ovh * frames ≤ ovh * mgf := Nat.mul_le_mul (Nat.le_refl ovh) few
  show u + ovh * frames ≤ u + ovh * mgf
  omega

/-! ## The ledger's roots stay below its tail, and an append keeps it trimmed -/

/-- Every recorded root lies below the tail: `rooted` records a position of the log already appended. -/
def RootsBelow (L : Ledger) : Prop := ∀ s ∈ L.shards, L.root s < L.tail

theorem mem_grown (L : Ledger) (s x : Nat) (hx : x ∈ (if s ∈ L.shards then L.shards else L.shards ++ [s])) :
    x ∈ L.shards ∨ x = s := by
  by_cases hs : s ∈ L.shards
  · rw [ite_eq_left hs] at hx
    exact Or.inl hx
  · rw [ite_eq_right hs] at hx
    rcases List.mem_append.mp hx with m | m
    · exact Or.inl m
    · exact Or.inr (List.mem_singleton.mp m)

theorem mem_grow (L : Ledger) (s x : Nat) (hx : x ∈ L.shards) :
    x ∈ (if s ∈ L.shards then L.shards else L.shards ++ [s]) := by
  split
  · exact hx
  · exact List.mem_append.mpr (Or.inl hx)

theorem appended_tail (L : Ledger) (s b : Nat) : (L.appended s L.tail b).tail = L.tail + 1 := by
  show max L.tail (L.tail + 1) = L.tail + 1
  exact Nat.max_eq_right (by omega)

theorem appended_root_of_mem (L : Ledger) (s b x : Nat) (hx : x ∈ L.shards) :
    (L.appended s L.tail b).root x = L.root x := by
  show (if x = s ∧ s ∉ L.shards then L.tail - 1 else L.root x) = L.root x
  have n : ¬ (x = s ∧ s ∉ L.shards) := fun ⟨e, h⟩ => h (e ▸ hx)
  rw [ite_eq_right n]

theorem appended_keeps_roots_below (L : Ledger) (s b : Nat) (rb : RootsBelow L) :
    RootsBelow (L.appended s L.tail b) := by
  intro x hx
  rw [appended_tail]
  show (if x = s ∧ s ∉ L.shards then L.tail - 1 else L.root x) < L.tail + 1
  by_cases c : x = s ∧ s ∉ L.shards
  · rw [ite_eq_left c]
    omega
  · rw [ite_eq_right c]
    rcases mem_grown L s x hx with m | e
    · have := rb x m
      omega
    · have hs : s ∈ L.shards := by
        by_cases hs : s ∈ L.shards
        · exact hs
        · exact absurd ⟨e, hs⟩ c
      have := rb s hs
      rw [e]
      omega

theorem rooted_keeps_roots_below (L : Ledger) (s through : Nat) (rb : RootsBelow L) (below : through < L.tail) :
    RootsBelow (L.rooted s through) := by
  intro x hx
  show (if x = s then (if s ∈ L.shards then max (L.root s) through else through) else L.root x) < L.tail
  by_cases e : x = s
  · rw [ite_eq_left e]
    by_cases hs : s ∈ L.shards
    · rw [ite_eq_left hs, Nat.max_def]
      have := rb s hs
      split <;> omega
    · rw [ite_eq_right hs]
      exact below
  · rw [ite_eq_right e]
    rcases mem_grown L s x hx with m | e'
    · exact rb x m
    · exact absurd e' e

theorem appended_hasAbove_of (L : Ledger) (s b x : Nat) (hx : x ∈ L.shards) (h : L.hasAbove x = true) :
    (L.appended s L.tail b).hasAbove x = true := by
  unfold Ledger.hasAbove at h ⊢
  obtain ⟨f, hf, hp⟩ := List.any_eq_true.mp h
  refine List.any_eq_true.mpr ⟨f, List.mem_append.mpr (Or.inl hf), ?_⟩
  unfold Ledger.aboveRoot at hp ⊢
  rw [appended_root_of_mem L s b x hx]
  exact hp

/-- A frame entered at the tail keeps a trimmed ledger trimmed: every frame still lies at or above the trim point, so the
log above it is every frame the ledger holds. -/
theorem appended_keeps_trimmed (L : Ledger) (s b : Nat) (wf : L.WF) (tr : L.Trimmed) (rb : RootsBelow L)
    (pos : 0 < L.tail) : (L.appended s L.tail b).Trimmed := by
  intro f hf
  have toMin : ∀ x, x ∈ (L.appended s L.tail b).shards →
      (L.appended s L.tail b).trimPoint ≤ (L.appended s L.tail b).replayStart x :=
    fun x hx => minOver_le _ _ _ x hx
  rcases List.mem_append.mp hf with old | new
  · have lt : f.lsn < L.tail := (wf f old).2
    have ge : L.trimPoint ≤ f.lsn := tr f old
    rcases minOver_attained L.replayStart L.tail L.shards with e | ⟨x, hx, hxs⟩
    · exfalso
      have same : L.trimPoint = L.tail := e
      omega
    · have hxs' : L.replayStart x = L.trimPoint := hxs
      have has : L.hasAbove x = true := by
        cases hh : L.hasAbove x with
        | true => rfl
        | false =>
          exfalso
          have tailStart : L.replayStart x = L.tail := by
            unfold Ledger.replayStart
            simp [hh]
          omega
      have rs : L.replayStart x = L.root x + 1 := by
        unfold Ledger.replayStart
        rw [ite_eq_left has]
      have has' := appended_hasAbove_of L s b x hx has
      have rs' : (L.appended s L.tail b).replayStart x = L.root x + 1 := by
        unfold Ledger.replayStart
        rw [ite_eq_left has', appended_root_of_mem L s b x hx]
      have le := toMin x (mem_grow L s x hx)
      omega
  · have e : f = ⟨L.tail, s, b⟩ := List.mem_singleton.mp new
    rw [e]
    show (L.appended s L.tail b).trimPoint ≤ L.tail
    have rootLow : (L.appended s L.tail b).root s < L.tail := by
      show (if s = s ∧ s ∉ L.shards then L.tail - 1 else L.root s) < L.tail
      by_cases hs : s ∈ L.shards
      · rw [ite_eq_right (fun c => c.2 hs)]
        exact rb s hs
      · rw [ite_eq_left ⟨rfl, hs⟩]
        omega
    have has' : (L.appended s L.tail b).hasAbove s = true := by
      unfold Ledger.hasAbove
      refine List.any_eq_true.mpr ⟨⟨L.tail, s, b⟩, List.mem_append.mpr (Or.inr (List.mem_singleton.mpr rfl)), ?_⟩
      unfold Ledger.aboveRoot
      simp [rootLow]
    have rs : (L.appended s L.tail b).replayStart s = (L.appended s L.tail b).root s + 1 := by
      unfold Ledger.replayStart
      rw [ite_eq_left has']
    have memS : s ∈ (L.appended s L.tail b).shards := by
      show s ∈ (if s ∈ L.shards then L.shards else L.shards ++ [s])
      split
      · assumption
      · exact List.mem_append.mpr (Or.inr (List.mem_singleton.mpr rfl))
    have le := toMin s memS
    omega

/-! ## The gate and its steps -/

structure Gate where
  /-- The ledger. -/
  L : Ledger
  /-- `reserved_bytes`: the batches admitted and not yet counted or released. -/
  reserved : Nat
  /-- A flush round has recorded a root and has not yet trimmed. -/
  inRound : Bool

/-- What the gate holds: every frame its ledger has not forgotten, and every reservation. -/
def held (G : Gate) : Nat := G.L.sumAll + G.reserved

/-- The fit `admit_batch` checks: the log above the trim point, the reservations and the batch within `2U`. -/
def fits (G : Gate) (b : Nat) : Bool := decide (G.L.above + G.reserved + b ≤ 2 * G.L.u)

/-- `TrimLedger::admit_batch` for a batch of a shard `s` other than home: under the cap, `admit` (under `2U` or the
laggard), and the fit unless it is the laggard's or nothing is held. -/
def admitsBatch (ovh mgf : Nat) (G : Gate) (s frames b : Nat) : Bool :=
  decide (frames ≤ mgf) && decide (b ≤ batchCap G.L.u ovh frames)
    && (decide (G.L.above < 2 * G.L.u) || decide (G.L.laggard = some s))
    && (decide (G.L.laggard = some s) || decide (G.L.above + G.reserved = 0) || fits G b)

inductive Kind where
  /-- Bounded by the fit check, or adding nothing. -/
  | fit
  /-- A shard batch admitted without fitting. -/
  | batch
  /-- A batch of home's own writer. -/
  | homeData
  /-- A control frame of home. -/
  | control
  deriving DecidableEq, Repr

structure Excess where
  kind : Kind
  bytes : Nat
  deriving DecidableEq, Repr

inductive Step (ovh mgf : Nat) : Gate → Gate → Excess → Prop
  | reserveFit (G : Gate) (s frames b : Nat) (notHome : s ≠ 0) (rest : G.inRound = false)
      (admitted : admitsBatch ovh mgf G s frames b = true) (fit : fits G b = true) :
      Step ovh mgf G { G with reserved := G.reserved + b } ⟨.fit, 0⟩
  | reserveOver (G : Gate) (s frames b : Nat) (notHome : s ≠ 0) (rest : G.inRound = false)
      (admitted : admitsBatch ovh mgf G s frames b = true) (over : fits G b = false) :
      Step ovh mgf G { G with reserved := G.reserved + b } ⟨.batch, b⟩
  | land (G : Gate) (s b : Nat) (converts : b ≤ G.reserved) :
      Step ovh mgf G { G with L := G.L.appended s G.L.tail b, reserved := G.reserved - b } ⟨.fit, 0⟩
  | release (G : Gate) (b : Nat) : Step ovh mgf G { G with reserved := G.reserved - b } ⟨.fit, 0⟩
  | homeData (G : Gate) (b : Nat) : Step ovh mgf G { G with L := G.L.appended 0 G.L.tail b } ⟨.homeData, b⟩
  | control (G : Gate) (b : Nat) : Step ovh mgf G { G with L := G.L.appended 0 G.L.tail b } ⟨.control, b⟩
  | root (G : Gate) (s through : Nat) (below : through < G.L.tail) :
      Step ovh mgf G { G with L := G.L.rooted s through, inRound := true } ⟨.fit, 0⟩
  | trim (G : Gate) : Step ovh mgf G { G with L := G.L.trim, inRound := false } ⟨.fit, 0⟩

/-- The gate's ledger is well formed, its roots lie below its tail, its tail is past 0, and it is trimmed whenever no
round is open. -/
structure Good (G : Gate) : Prop where
  wf : G.L.WF
  roots : RootsBelow G.L
  pos : 0 < G.L.tail
  trimmed : G.inRound = false → G.L.Trimmed

/-- A label's bytes: none when the fit check bounds the step, and a batch admitted unfit within `max_batch_bytes`. -/
def LabelOk (u ovh mgf : Nat) (x : Excess) : Prop :=
  (x.kind = .fit → x.bytes = 0) ∧ (x.kind = .batch → x.bytes ≤ maxBatch u ovh mgf)

theorem fit_label_ok (u ovh mgf : Nat) : LabelOk u ovh mgf ⟨.fit, 0⟩ :=
  ⟨fun _ => rfl, fun h => by cases h⟩

theorem admitted_parts {ovh mgf : Nat} {G : Gate} {s frames b : Nat} (admitted : admitsBatch ovh mgf G s frames b = true) :
    frames ≤ mgf ∧ b ≤ batchCap G.L.u ovh frames ∧
      (G.L.laggard = some s ∨ G.L.above + G.reserved = 0 ∨ fits G b = true) := by
  simp only [admitsBatch, Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq] at admitted
  obtain ⟨⟨⟨hfr, hcap⟩, -⟩, hfit⟩ := admitted
  refine ⟨hfr, hcap, ?_⟩
  rcases hfit with (h | h) | h
  · exact Or.inl h
  · exact Or.inr (Or.inl h)
  · exact Or.inr (Or.inr h)

/-- A batch the gate admits that does not fit is the laggard's, or is admitted over a gate holding nothing above the
trim point. -/
theorem an_unfit_batch_is_the_laggard_s_or_over_an_empty_log {ovh mgf : Nat} {G : Gate} {s frames b : Nat}
    (admitted : admitsBatch ovh mgf G s frames b = true) (over : fits G b = false) :
    G.L.laggard = some s ∨ G.L.above + G.reserved = 0 := by
  rcases (admitted_parts admitted).2.2 with h | h | h
  · exact Or.inl h
  · exact Or.inr h
  · rw [over] at h
    cases h

/-- Every batch the gate admits is within `max_batch_bytes`. -/
theorem an_unfit_batch_is_within_max_batch_bytes {ovh mgf : Nat} {G : Gate} {s frames b : Nat}
    (admitted : admitsBatch ovh mgf G s frames b = true) : b ≤ maxBatch G.L.u ovh mgf := by
  obtain ⟨hfr, hcap, -⟩ := admitted_parts admitted
  exact Nat.le_trans hcap (a_batch_under_its_cap_is_within_max_batch_bytes G.L.u ovh frames mgf hfr)

theorem appended_gate_good (G : Gate) (s b : Nat) (good : Good G) :
    Good { G with L := G.L.appended s G.L.tail b } := by
  refine ⟨appended_keeps_wf G.L s b good.wf, appended_keeps_roots_below G.L s b good.roots, ?_, ?_⟩
  · show 0 < (G.L.appended s G.L.tail b).tail
    rw [appended_tail]
    omega
  · intro rest
    exact appended_keeps_trimmed G.L s b good.wf (good.trimmed rest) good.roots good.pos

theorem appended_gate_good' (G : Gate) (s b r : Nat) (good : Good G) :
    Good { G with L := G.L.appended s G.L.tail b, reserved := r } := by
  have h := appended_gate_good G s b good
  exact ⟨h.wf, h.roots, h.pos, h.trimmed⟩

/-! ## The step and the run -/

/-- One step from a gate held within some `M ≥ 2U` leaves it within `M` and the step's label's bytes. -/
theorem held_grows_only_by_what_the_fit_check_does_not_bound {ovh mgf : Nat} {G G' : Gate} {x : Excess}
    (st : Step ovh mgf G G' x) (good : Good G) (M : Nat) (hM : 2 * G.L.u ≤ M) (hh : held G ≤ M) :
    Good G' ∧ G'.L.u = G.L.u ∧ held G' ≤ M + x.bytes ∧ LabelOk G.L.u ovh mgf x := by
  unfold held at hh
  cases st with
  | reserveFit s frames b notHome rest admitted fit =>
    refine ⟨⟨good.wf, good.roots, good.pos, good.trimmed⟩, rfl, ?_, fit_label_ok _ _ _⟩
    have e := trimmed_sumAll G.L (good.trimmed rest)
    have f : G.L.above + G.reserved + b ≤ 2 * G.L.u := of_decide_eq_true fit
    show G.L.sumAll + (G.reserved + b) ≤ M + 0
    omega
  | reserveOver s frames b notHome rest admitted over =>
    refine ⟨⟨good.wf, good.roots, good.pos, good.trimmed⟩, rfl, ?_, ?_⟩
    · show G.L.sumAll + (G.reserved + b) ≤ M + b
      omega
    · exact ⟨fun h => (by cases h), fun _ => an_unfit_batch_is_within_max_batch_bytes admitted⟩
  | land s b converts =>
    refine ⟨appended_gate_good' G s b (G.reserved - b) good, rfl, ?_, fit_label_ok _ _ _⟩
    have e := sumAll_appended G.L s G.L.tail b
    show (G.L.appended s G.L.tail b).sumAll + (G.reserved - b) ≤ M + 0
    omega
  | release b =>
    refine ⟨⟨good.wf, good.roots, good.pos, good.trimmed⟩, rfl, ?_, fit_label_ok _ _ _⟩
    show G.L.sumAll + (G.reserved - b) ≤ M + 0
    omega
  | homeData b =>
    refine ⟨appended_gate_good G 0 b good, rfl, ?_, ⟨fun h => (by cases h), fun h => by cases h⟩⟩
    have e := sumAll_appended G.L 0 G.L.tail b
    show (G.L.appended 0 G.L.tail b).sumAll + G.reserved ≤ M + b
    omega
  | control b =>
    refine ⟨appended_gate_good G 0 b good, rfl, ?_, ⟨fun h => (by cases h), fun h => by cases h⟩⟩
    have e := sumAll_appended G.L 0 G.L.tail b
    show (G.L.appended 0 G.L.tail b).sumAll + G.reserved ≤ M + b
    omega
  | root s through below =>
    refine ⟨⟨rooted_keeps_wf G.L s through good.wf, rooted_keeps_roots_below G.L s through good.roots below,
      good.pos, fun h => by cases h⟩, rfl, ?_, fit_label_ok _ _ _⟩
    have e : (G.L.rooted s through).sumAll = G.L.sumAll := rfl
    show (G.L.rooted s through).sumAll + G.reserved ≤ M + 0
    omega
  | trim =>
    refine ⟨⟨trim_keeps_wf G.L good.wf, good.roots, good.pos, fun _ => trim_trims G.L good.wf⟩, rfl, ?_,
      fit_label_ok _ _ _⟩
    have le : G.L.trim.sumAll ≤ G.L.sumAll := sumBytes_filter_le _ _
    show G.L.trim.sumAll + G.reserved ≤ M + 0
    omega

inductive Run (ovh mgf : Nat) : Gate → Gate → List Excess → Prop
  | done (G : Gate) : Run ovh mgf G G []
  | step (G G₁ G₂ : Gate) (x : Excess) (xs : List Excess) :
      Step ovh mgf G G₁ x → Run ovh mgf G₁ G₂ xs → Run ovh mgf G G₂ (x :: xs)

def total : List Excess → Nat
  | [] => 0
  | x :: xs => x.bytes + total xs

/-- A run from a gate held within some `M ≥ 2U` leaves it within `M` and the bytes of its labels. -/
theorem a_run_grows_only_by_what_the_fit_check_does_not_bound {ovh mgf : Nat} {G G' : Gate} {xs : List Excess}
    (r : Run ovh mgf G G' xs) : Good G → ∀ M, 2 * G.L.u ≤ M → held G ≤ M →
      Good G' ∧ G'.L.u = G.L.u ∧ held G' ≤ M + total xs ∧ ∀ x ∈ xs, LabelOk G.L.u ovh mgf x := by
  induction r with
  | done G =>
    intro good M hM hh
    refine ⟨good, rfl, ?_, fun x hx => by simp at hx⟩
    show held G ≤ M + 0
    omega
  | step G G₁ G₂ x xs st r ih =>
    intro good M hM hh
    obtain ⟨good₁, u₁, h₁, lab⟩ := held_grows_only_by_what_the_fit_check_does_not_bound st good M hM hh
    obtain ⟨good₂, u₂, h₂, labs⟩ := ih good₁ (M + x.bytes) (by rw [u₁]; omega) h₁
    refine ⟨good₂, u₂.trans u₁, ?_, ?_⟩
    · show held G₂ ≤ M + (x.bytes + total xs)
      omega
    · intro y hy
      rcases List.mem_cons.mp hy with e | m
      · rw [e]
        exact lab
      · rw [← u₁]
        exact labs y m

/-- A trimmed gate with nothing reserved that `must_flush` names no shard of holds less than `2U`. -/
theorem a_settled_trimmed_gate_opens_within_2u (G : Gate) (good : Good G) (rest : G.inRound = false) (pos : 0 < G.L.u)
    (settled : G.L.mustFlush = []) (none_ : G.reserved = 0) : held G < 2 * G.L.u := by
  have below := settled_below_2u G.L good.wf pos settled
  have e := trimmed_sumAll G.L (good.trimmed rest)
  unfold held
  omega

/-! ## The full bound -/

def Kind.ctrl : Kind → Nat
  | .control => 1
  | _ => 0

def Kind.big : Kind → Nat
  | .batch => 1
  | .homeData => 1
  | _ => 0

def Kind.weight (c m : Nat) : Kind → Nat
  | .fit => 0
  | .control => c
  | .batch => m
  | .homeData => m

def ctrlCount : List Excess → Nat
  | [] => 0
  | x :: xs => x.kind.ctrl + ctrlCount xs

def batchCount : List Excess → Nat
  | [] => 0
  | x :: xs => x.kind.big + batchCount xs

theorem weight_split (c m : Nat) : ∀ k : Kind, k.weight c m = k.ctrl * c + k.big * m
  | .fit => by simp [Kind.weight, Kind.ctrl, Kind.big]
  | .control => by simp [Kind.weight, Kind.ctrl, Kind.big]
  | .batch => by simp [Kind.weight, Kind.ctrl, Kind.big]
  | .homeData => by simp [Kind.weight, Kind.ctrl, Kind.big]

theorem total_le_counts (c m : Nat) : ∀ (xs : List Excess), (∀ x ∈ xs, x.bytes ≤ x.kind.weight c m) →
    total xs ≤ ctrlCount xs * c + batchCount xs * m
  | [] => fun _ => Nat.zero_le _
  | x :: xs => fun h => by
    have hx := h x (by simp)
    have rest := total_le_counts c m xs (fun y hy => h y (by simp [hy]))
    have w := weight_split c m x.kind
    show x.bytes + total xs ≤ (x.kind.ctrl + ctrlCount xs) * c + (x.kind.big + batchCount xs) * m
    rw [Nat.add_mul, Nat.add_mul]
    omega

theorem item_within (u ovh mgf cf : Nat) (x : Excess) (ok : LabelOk u ovh mgf x) (ctl : x.kind = .control → x.bytes ≤ cf)
    (home : x.kind = .homeData → x.bytes ≤ maxBatch u ovh mgf) : x.bytes ≤ x.kind.weight cf (maxBatch u ovh mgf) := by
  obtain ⟨hfit, hbatch⟩ := ok
  cases h : x.kind with
  | fit =>
    have z := hfit h
    show x.bytes ≤ 0
    omega
  | control =>
    show x.bytes ≤ cf
    exact ctl h
  | batch =>
    show x.bytes ≤ maxBatch u ovh mgf
    exact hbatch h
  | homeData =>
    show x.bytes ≤ maxBatch u ovh mgf
    exact home h

/-- The full bound: a run opening within `2U`, with at most `CONTROL_FRAMES_PER_ROUND + MAX_GROUP_FRAMES` control frames
each within `CONTROL_FRAME_BYTES_MAX`, and at most two batches admitted unfit or of home's own writer, home's within
`max_batch_bytes`, ends with the log above the trim point within
`2U + control_allowance_bytes + 2 × max_batch_bytes`, and so does every frame the ledger has not forgotten. -/
theorem the_log_above_the_trim_point_stays_within_the_full_bound {u ovh mgf cpr largest : Nat} {G G' : Gate}
    {xs : List Excess} (r : Run ovh mgf G G' xs) (good : Good G) (hu : G.L.u = u) (opens : held G ≤ 2 * u)
    (controls : ctrlCount xs ≤ cpr + mgf) (controlSize : ∀ x ∈ xs, x.kind = .control → x.bytes ≤ largest)
    (unchecked : batchCount xs ≤ 2) (homeSize : ∀ x ∈ xs, x.kind = .homeData → x.bytes ≤ maxBatch u ovh mgf) :
    G'.L.above ≤ G'.L.sumAll ∧
      held G' ≤ 2 * u + controlAllowance cpr mgf largest (maxBatch u ovh mgf) + 2 * maxBatch u ovh mgf := by
  obtain ⟨good', u', h', labs⟩ :=
    a_run_grows_only_by_what_the_fit_check_does_not_bound r good (2 * u) (by omega) opens
  have labs' : ∀ x ∈ xs, LabelOk u ovh mgf x := by
    rw [← hu]
    exact labs
  have items : ∀ x ∈ xs, x.bytes ≤ x.kind.weight (controlFrameBytesMax largest (maxBatch u ovh mgf)) (maxBatch u ovh mgf) :=
    fun x hx => item_within u ovh mgf _ x (labs' x hx)
      (fun h => Nat.le_trans (controlSize x hx h) (Nat.le_max_left _ _)) (homeSize x hx)
  have sum := total_le_counts _ _ xs items
  have c1 : ctrlCount xs * controlFrameBytesMax largest (maxBatch u ovh mgf) ≤
      (cpr + mgf) * controlFrameBytesMax largest (maxBatch u ovh mgf) := Nat.mul_le_mul controls (Nat.le_refl _)
  have c2 : batchCount xs * maxBatch u ovh mgf ≤ 2 * maxBatch u ovh mgf := Nat.mul_le_mul unchecked (Nat.le_refl _)
  refine ⟨above_le_sumAll _, ?_⟩
  show held G' ≤ 2 * u + (cpr + mgf) * controlFrameBytesMax largest (maxBatch u ovh mgf) + 2 * maxBatch u ovh mgf
  omega

/-- Home's retained log: a drop takes whole segments, so it keeps at most one segment's `rollover` below the trim point
beyond the frames the ledger holds; the retained bytes are then within the full bound. -/
theorem home_s_retained_log_stays_within_the_full_bound {u ovh mgf cpr largest : Nat} {G G' : Gate}
    {xs : List Excess} (r : Run ovh mgf G G' xs) (good : Good G) (hu : G.L.u = u) (opens : held G ≤ 2 * u)
    (controls : ctrlCount xs ≤ cpr + mgf) (controlSize : ∀ x ∈ xs, x.kind = .control → x.bytes ≤ largest)
    (unchecked : batchCount xs ≤ 2) (homeSize : ∀ x ∈ xs, x.kind = .homeData → x.bytes ≤ maxBatch u ovh mgf)
    (retained rollover : Nat) (segments : retained ≤ G'.L.sumAll + rollover) :
    retained ≤ 2 * u + controlAllowance cpr mgf largest (maxBatch u ovh mgf) + rollover + 2 * maxBatch u ovh mgf := by
  have b := (the_log_above_the_trim_point_stays_within_the_full_bound r good hu opens controls controlSize unchecked
    homeSize).2
  have s : G'.L.sumAll ≤ held G' := Nat.le_add_right _ _
  omega

/-! ## Controls -/

namespace Controls

/-- Shard 1's frame of 12 bytes above its root; `U` = 10. -/
def busy : Ledger := { u := 10, tail := 2, shards := [1], root := fun _ => 0, frames := [⟨1, 1, 12⟩] }

/-- Mutation: the fit read on the log above the trim point alone, without the reservations (`admit_batch` before
reserve-before-answer): two batches of 6 admitted at once each fit, and together hold 24 past `2U` = 20 with no
excess. -/
def fitsAboveOnly (G : Gate) (b : Nat) : Bool := decide (G.L.above + b ≤ 2 * G.L.u)

theorem ignoring_reservations_admits_past_2u :
    fitsAboveOnly ⟨busy, 6, false⟩ 6 = true ∧ fits ⟨busy, 6, false⟩ 6 = false ∧ busy.sumAll + 6 + 6 > 2 * busy.u := by
  decide

/-- Mutation: `CONTROL_FRAME_BYTES_MAX` the largest control frame seen, not at least a batch's cap: an `Apply` share as
large as a batch passes the allowance. -/
def controlAllowanceSeen (cpr mgf largest : Nat) : Nat := (cpr + mgf) * largest

theorem an_allowance_at_the_largest_frame_seen_misses_a_batch_sized_share :
    80 * maxBatch 10 1 64 ≤ controlAllowance 16 64 1 (maxBatch 10 1 64) ∧
      ¬ (80 * maxBatch 10 1 64 ≤ controlAllowanceSeen 16 64 1) := by
  decide

/-- Mutation: no cap on a shard batch: over an empty log a batch of 1000 bytes is admitted past `max_batch_bytes`. -/
def admitsBatchUncapped (G : Gate) (s b : Nat) : Bool :=
  (decide (G.L.above < 2 * G.L.u) || decide (G.L.laggard = some s))
    && (decide (G.L.laggard = some s) || decide (G.L.above + G.reserved = 0) || fits G b)

def empty : Ledger := { u := 10, tail := 1, shards := [], root := fun _ => 0, frames := [] }

theorem an_uncapped_batch_passes_max_batch_bytes :
    admitsBatchUncapped ⟨empty, 0, false⟩ 1 1000 = true ∧ admitsBatch 1 2 ⟨empty, 0, false⟩ 1 2 1000 = false ∧
      maxBatch 10 1 2 < 1000 := by
  decide

/-- Shard 1's frame of 15 bytes at 1, shard 2 idle; `U` = 10. -/
def lagging : Ledger := { u := 10, tail := 2, shards := [1, 2], root := fun _ => 0, frames := [⟨1, 1, 15⟩] }

/-- Mutation: a batch admitted while a round is open, after a root and before its trim (a round failing after a root,
its lanes resumed): the root lifts the trim point above the 15 bytes the log still holds, so a batch of 20 fits, and the
gate then holds 35 past `2U` = 20 with no excess; trimmed first, it holds 20. -/
theorem admitting_inside_a_round_passes_2u :
    fits ⟨lagging.rooted 1 1, 0, true⟩ 20 = true ∧ (lagging.rooted 1 1).sumAll + 20 > 2 * lagging.u ∧
      (lagging.rooted 1 1).trim.sumAll + 20 ≤ 2 * lagging.u := by
  decide

end Controls

/-! ## The gate as it stands after the trim-premise fixes

e7816550d9 (the laggard's one unchecked batch per round), 1e1455a412 (home's data batches capped and fit-checked),
58eb0287a0 (the gate latched closed at `2U`) and 6d8fe3b63b (the trim point committed only after a successful drop).
`LGate` reads `TrimLedger` by what admission and the bound read; the laggard, which the code derives from the roots and
the frames, is any value a step that moves a root or a frame leaves (an over-approximation). -/

/-- `TrimLedger` after the fixes: `above()` (the bytes of the frames at or above the committed trim point `floor`,
`committed_trim`), `reserved_bytes`, the latch `closed`, whether the round's one exemption is `spent` (one flag for the
whole gate, 54b6c07121), the `laggard`, the
round's `control` frames, and `logFloor`, the point home's log was last dropped below. -/
structure LGate where
  u : Nat
  above : Nat
  reserved : Nat
  closed : Bool
  spent : Bool
  laggard : Option Nat
  floor : Nat
  logFloor : Nat
  control : Nat

/-- What the gate holds: the log above the committed trim point and every reservation. -/
def lheld (G : LGate) : Nat := G.above + G.reserved

/-- `TrimLedger::exempt`: the laggard, while the round's one exemption is unspent, whichever shard spent it. -/
def lexempt (G : LGate) (s : Nat) : Bool := decide (G.laggard = some s) && !G.spent

/-- `TrimLedger::admission` for a batch of shard `s` (home's data batches included, 1e1455a412): `none` refused, `some e`
admitted, `e` whether only the exemption admits it. The cap, then `admit` (open, or exempt), then the fit or an empty
log, then the exemption. -/
def ladmission (ovh mgf : Nat) (G : LGate) (s b frames : Nat) : Option Bool :=
  if mgf < frames ∨ batchCap G.u ovh frames < b then none
  else if G.closed = true ∧ lexempt G s = false then none
  else if lheld G = 0 ∨ lheld G + b ≤ 2 * G.u then some false
  else if lexempt G s = true then some true
  else none

/-- `enter`'s latch: closed once the log above the committed trim point reaches `2U`. -/
def closeAt (u a : Nat) (c : Bool) : Bool := c || decide (2 * u ≤ a)

/-- `commit_trim`'s latch: reopened, here only, once the log left is under `2U`. -/
def reopenAt (u kept : Nat) (c : Bool) : Bool := c && !decide (kept < 2 * u)

inductive LLabel where
  | quiet
  | fitted
  | unchecked (s b : Nat)
  | control (b : Nat)
  | roundEnd
  | trimmed (p : Nat)
  deriving DecidableEq

def spentAfter (e : Bool) (spent : Bool) : Bool :=
  match e with
  | true => true
  | false => spent

def reserveLabel (e : Bool) (s b : Nat) : LLabel :=
  match e with
  | true => .unchecked s b
  | false => .fitted

/-- One code path of `TrimLedger`/`TrimGate`/`Sharded`:
- `reserve`: `reserve_batch` (a batch only the exemption admits spends the round's one exemption, whatever its shard);
- `land`: a data frame or batch counted (`appended`, `appended_batch`), converting its reservation, through `enter`;
- `release`: a reservation dropped (`Reservation::drop`, `unreserve`);
- `control`: a control frame counted (`control_appended`, through `enter`), never refused;
- `root`: a root recorded (`rooted`, `rooted_at`): it moves the laggard and nothing the gate holds;
- `endRound`: `begin_trim`'s `end_round` (the exemption and the control count start again; nothing else restores the
  exemption, a failed `enforce_trim` included);
- `dropped`: the drop of home's log below the candidate `p` succeeded, then `commit_trim(p)` forgets the frames below it;
- `dropFailed`: the drop failed, and nothing is committed. -/
inductive LStep (ovh mgf : Nat) : LGate → LGate → LLabel → Prop
  | reserve (G : LGate) (s b frames : Nat) (e : Bool) (adm : ladmission ovh mgf G s b frames = some e) :
      LStep ovh mgf G { G with reserved := G.reserved + b, spent := spentAfter e G.spent } (reserveLabel e s b)
  | land (G : LGate) (b : Nat) (lag : Option Nat) (converts : b ≤ G.reserved) :
      LStep ovh mgf G { G with
        above := G.above + b
        reserved := G.reserved - b
        closed := closeAt G.u (G.above + b) G.closed
        laggard := lag } .quiet
  | release (G : LGate) (b : Nat) : LStep ovh mgf G { G with reserved := G.reserved - b } .quiet
  | control (G : LGate) (b : Nat) (lag : Option Nat) :
      LStep ovh mgf G { G with
        above := G.above + b
        closed := closeAt G.u (G.above + b) G.closed
        laggard := lag
        control := G.control + 1 } (.control b)
  | root (G : LGate) (lag : Option Nat) : LStep ovh mgf G { G with laggard := lag } .quiet
  | endRound (G : LGate) : LStep ovh mgf G { G with spent := false, control := 0 } .roundEnd
  | dropped (G : LGate) (p kept : Nat) (lag : Option Nat) (forgets : kept ≤ G.above) :
      LStep ovh mgf G { G with
        above := kept
        floor := max G.floor p
        logFloor := max G.logFloor p
        closed := reopenAt G.u kept G.closed
        laggard := lag } (.trimmed p)
  | dropFailed (G : LGate) : LStep ovh mgf G G .quiet

inductive LRun (ovh mgf : Nat) : LGate → LGate → List LLabel → Prop
  | idle (G : LGate) : LRun ovh mgf G G []
  | step (G G₁ G₂ : LGate) (l : LLabel) (ls : List LLabel) :
      LStep ovh mgf G G₁ l → LRun ovh mgf G₁ G₂ ls → LRun ovh mgf G G₂ (l :: ls)

/-! ### Admission -/

theorem ladmission_cases {ovh mgf : Nat} {G : LGate} {s b frames : Nat} {e : Bool}
    (h : ladmission ovh mgf G s b frames = some e) :
    frames ≤ mgf ∧ b ≤ batchCap G.u ovh frames ∧ (G.closed = false ∨ lexempt G s = true) ∧
      ((e = false ∧ (lheld G = 0 ∨ lheld G + b ≤ 2 * G.u)) ∨ (e = true ∧ lexempt G s = true)) := by
  unfold ladmission at h
  by_cases c1 : mgf < frames ∨ batchCap G.u ovh frames < b
  · rw [ite_eq_left c1] at h
    cases h
  · rw [ite_eq_right c1] at h
    have parts := not_or.mp c1
    have cap : frames ≤ mgf ∧ b ≤ batchCap G.u ovh frames := ⟨Nat.le_of_not_lt parts.1, Nat.le_of_not_lt parts.2⟩
    by_cases c2 : G.closed = true ∧ lexempt G s = false
    · rw [ite_eq_left c2] at h
      cases h
    · rw [ite_eq_right c2] at h
      have gate : G.closed = false ∨ lexempt G s = true := by
        cases hc : G.closed with
        | false => exact Or.inl rfl
        | true =>
          cases he : lexempt G s with
          | true => exact Or.inr rfl
          | false => exact absurd ⟨hc, he⟩ c2
      by_cases c3 : lheld G = 0 ∨ lheld G + b ≤ 2 * G.u
      · rw [ite_eq_left c3] at h
        have same : false = e := Option.some.inj h
        exact ⟨cap.1, cap.2, gate, Or.inl ⟨same.symm, c3⟩⟩
      · rw [ite_eq_right c3] at h
        by_cases c4 : lexempt G s = true
        · rw [ite_eq_left c4] at h
          have same : true = e := Option.some.inj h
          exact ⟨cap.1, cap.2, gate, Or.inr ⟨same.symm, c4⟩⟩
        · rw [ite_eq_right c4] at h
          cases h

/-- (1b, 1e1455a412) Home's data batch is admitted as any shard's: under the cap, and fitting (or over an empty log),
unless it is the laggard's one unchecked batch of the round. -/
theorem home_s_data_batch_passes_the_cap_and_the_fit {ovh mgf : Nat} {G : LGate} {b frames : Nat} {e : Bool}
    (adm : ladmission ovh mgf G 0 b frames = some e) :
    frames ≤ mgf ∧ b ≤ batchCap G.u ovh frames ∧
      (lheld G = 0 ∨ lheld G + b ≤ 2 * G.u ∨ (e = true ∧ G.laggard = some 0 ∧ G.spent = false)) := by
  obtain ⟨hfr, hcap, -, kinds⟩ := ladmission_cases adm
  refine ⟨hfr, hcap, ?_⟩
  rcases kinds with ⟨_, f⟩ | ⟨he, ex⟩
  · rcases f with f | f
    · exact Or.inl f
    · exact Or.inr (Or.inl f)
  · have ex' : G.laggard = some 0 ∧ G.spent = false := by simpa [lexempt] using ex
    exact Or.inr (Or.inr ⟨he, ex'⟩)

/-- `is_control_batch`: home's batch whose every frame is a control frame (`home::is_control_frame`, `isControl`)
skips the gate; `count_appended` counts a frame as control by the same `isControl`. -/
def gateSkips {F : Type} (isControl : F → Bool) (shard : Nat) (frames : List F) : Bool :=
  decide (shard = 0) && frames.all isControl

/-- (1b) A batch skips the gate only if it is home's and the count counts every frame of it as control, so nothing
the gate does not reserve escapes the ledger's control count. -/
theorem a_batch_skips_the_gate_only_if_every_frame_counts_as_control {F : Type} (isControl : F → Bool) (shard : Nat)
    (frames : List F) (skips : gateSkips isControl shard frames = true) :
    shard = 0 ∧ ∀ f ∈ frames, isControl f = true := by
  have parts : shard = 0 ∧ frames.all isControl = true := by simpa [gateSkips] using skips
  exact ⟨parts.1, List.all_eq_true.mp parts.2⟩

/-- (1b) A batch with one data frame is a data batch: it goes through the cap and the fit. -/
theorem a_batch_with_a_data_frame_passes_through_the_gate {F : Type} (isControl : F → Bool) (shard : Nat)
    (frames : List F) {f : F} (hf : f ∈ frames) (data : isControl f = false) :
    gateSkips isControl shard frames = false := by
  cases h : gateSkips isControl shard frames with
  | false => rfl
  | true =>
    have counted := (a_batch_skips_the_gate_only_if_every_frame_counts_as_control isControl shard frames h).2 f hf
    rw [data] at counted
    cases counted

/-! ### (2) The latch -/

/-- The latch and the trim point: closed exactly while the log above the committed trim point is at or above `2U`, and
the committed trim point is where home's log was last dropped below. -/
structure LInv (G : LGate) : Prop where
  high : G.closed = true → 2 * G.u ≤ G.above
  low : G.closed = false → G.above < 2 * G.u
  floors : G.floor = G.logFloor

theorem closeAt_high {u a0 a : Nat} {c : Bool} (grow : a0 ≤ a) (hi : c = true → 2 * u ≤ a0) :
    closeAt u a c = true → 2 * u ≤ a := by
  intro h
  cases c with
  | true => exact Nat.le_trans (hi rfl) grow
  | false =>
    have h' : 2 * u ≤ a := by simpa [closeAt] using h
    exact h'

theorem closeAt_low {u a : Nat} {c : Bool} : closeAt u a c = false → a < 2 * u := by
  intro h
  cases c with
  | true => simp [closeAt] at h
  | false =>
    have h' : ¬ (2 * u ≤ a) := by simpa [closeAt] using h
    exact Nat.lt_of_not_le h'

theorem reopenAt_high {u kept : Nat} {c : Bool} : reopenAt u kept c = true → 2 * u ≤ kept := by
  intro h
  have h' : c = true ∧ ¬ (kept < 2 * u) := by simpa [reopenAt] using h
  exact Nat.le_of_not_lt h'.2

theorem reopenAt_low {u kept a : Nat} {c : Bool} (le : kept ≤ a) (lo : c = false → a < 2 * u) :
    reopenAt u kept c = false → kept < 2 * u := by
  intro h
  cases c with
  | false => exact Nat.lt_of_le_of_lt le (lo rfl)
  | true =>
    have h' : kept < 2 * u := by simpa [reopenAt] using h
    exact h'

/-- A new ledger (`TrimLedger::new`) holds the latch. -/
theorem a_new_ledger_holds_the_latch (u : Nat) (pos : 0 < u) : LInv ⟨u, 0, 0, false, false, none, 0, 0, 0⟩ := by
  refine ⟨fun h => (by cases h), fun _ => ?_, rfl⟩
  show 0 < 2 * u
  omega

theorem a_step_keeps_the_latch_and_the_trim_point {ovh mgf : Nat} {G G' : LGate} {l : LLabel}
    (st : LStep ovh mgf G G' l) (inv : LInv G) : LInv G' := by
  cases st with
  | reserve s b frames e adm => exact ⟨inv.high, inv.low, inv.floors⟩
  | land b lag converts =>
    refine ⟨?_, ?_, inv.floors⟩
    · show closeAt G.u (G.above + b) G.closed = true → 2 * G.u ≤ G.above + b
      exact closeAt_high (Nat.le_add_right _ _) inv.high
    · show closeAt G.u (G.above + b) G.closed = false → G.above + b < 2 * G.u
      exact closeAt_low
  | release b => exact ⟨inv.high, inv.low, inv.floors⟩
  | control b lag =>
    refine ⟨?_, ?_, inv.floors⟩
    · show closeAt G.u (G.above + b) G.closed = true → 2 * G.u ≤ G.above + b
      exact closeAt_high (Nat.le_add_right _ _) inv.high
    · show closeAt G.u (G.above + b) G.closed = false → G.above + b < 2 * G.u
      exact closeAt_low
  | root lag => exact ⟨inv.high, inv.low, inv.floors⟩
  | endRound => exact ⟨inv.high, inv.low, inv.floors⟩
  | dropped p kept lag forgets =>
    refine ⟨?_, ?_, ?_⟩
    · show reopenAt G.u kept G.closed = true → 2 * G.u ≤ kept
      exact reopenAt_high
    · show reopenAt G.u kept G.closed = false → kept < 2 * G.u
      exact reopenAt_low forgets inv.low
    · show max G.floor p = max G.logFloor p
      rw [inv.floors]
  | dropFailed => exact inv

/-- (2, 58eb0287a0) Over any run the gate is closed exactly while the log above the committed trim point is at or above
`2U`, and (3) the committed trim point is the point home's log was last dropped below. -/
theorem the_gate_is_closed_exactly_while_the_log_is_at_or_above_2u {ovh mgf : Nat} {G G' : LGate} {ls : List LLabel}
    (r : LRun ovh mgf G G' ls) : LInv G → LInv G' := by
  induction r with
  | idle G => exact fun inv => inv
  | step G G₁ G₂ l ls st r ih => exact fun inv => ih (a_step_keeps_the_latch_and_the_trim_point st inv)

theorem closed_iff_at_or_above_2u {G : LGate} (inv : LInv G) : G.closed = true ↔ 2 * G.u ≤ G.above := by
  constructor
  · exact inv.high
  · intro h
    cases hc : G.closed with
    | true => rfl
    | false => exact absurd h (Nat.not_le_of_lt (inv.low hc))

/-- (2) Only a successful drop reopens the gate: no root, admission, landing or round end does. -/
theorem only_a_successful_drop_reopens_the_gate {ovh mgf : Nat} {G G' : LGate} {l : LLabel}
    (st : LStep ovh mgf G G' l) (was : G.closed = true) (now : G'.closed = false) : ∃ p, l = .trimmed p := by
  cases st with
  | reserve s b frames e adm =>
    have c : G.closed = false := now
    rw [was] at c
    cases c
  | land b lag converts =>
    have c : closeAt G.u (G.above + b) G.closed = false := now
    rw [was] at c
    simp [closeAt] at c
  | release b =>
    have c : G.closed = false := now
    rw [was] at c
    cases c
  | control b lag =>
    have c : closeAt G.u (G.above + b) G.closed = false := now
    rw [was] at c
    simp [closeAt] at c
  | root lag =>
    have c : G.closed = false := now
    rw [was] at c
    cases c
  | endRound =>
    have c : G.closed = false := now
    rw [was] at c
    cases c
  | dropped p kept lag forgets => exact ⟨p, rfl⟩
  | dropFailed =>
    rw [was] at now
    cases now

/-- (2) A closed gate admits a batch only by the exemption. -/
theorem a_closed_gate_admits_only_the_exempt_laggard {ovh mgf : Nat} {G : LGate} {s b frames : Nat} {e : Bool}
    (closed : G.closed = true) (adm : ladmission ovh mgf G s b frames = some e) : lexempt G s = true := by
  obtain ⟨-, -, gate, -⟩ := ladmission_cases adm
  rcases gate with h | h
  · rw [closed] at h
    cases h
  · exact h

/-- (2) What a closed gate admits without the exemption's spend holds no bytes: the log above the trim point is at or
above `2U`, so no batch fits and the log is not empty. -/
theorem a_closed_gate_admits_no_bytes_but_the_unchecked_batch {ovh mgf : Nat} {G : LGate} {s b frames : Nat}
    (inv : LInv G) (pos : 0 < G.u) (closed : G.closed = true) (adm : ladmission ovh mgf G s b frames = some false) :
    b = 0 := by
  obtain ⟨-, -, -, kinds⟩ := ladmission_cases adm
  have high := inv.high closed
  rcases kinds with ⟨_, fitted⟩ | ⟨h, _⟩
  · unfold lheld at fitted
    omega
  · cases h

/-- `Sharded::trim_pending`: a flush is due, or the gate is closed. -/
def trimPending (due : Bool) (G : LGate) : Bool := due || G.closed

/-- (2) A closed gate asks a trim round even when no shard is due to flush (`shard_enforce_trim` then trims home's log
with no flush), so no closed gate waits on a flush that is not due. -/
theorem a_closed_gate_asks_a_trim_round (due : Bool) {G : LGate} (closed : G.closed = true) :
    trimPending due G = true := by
  simp [trimPending, closed]

/-! ### (3) The trim point moves only with a successful drop -/

/-- (3, 6d8fe3b63b) Every step but a successful drop leaves the committed trim point where it was and forgets nothing. -/
theorem only_a_successful_drop_moves_the_ledger_s_trim_point {ovh mgf : Nat} {G G' : LGate} {l : LLabel}
    (st : LStep ovh mgf G G' l) (notDrop : ∀ p, l ≠ .trimmed p) : G'.floor = G.floor ∧ G.above ≤ G'.above := by
  cases st with
  | reserve s b frames e adm => exact ⟨rfl, Nat.le_refl _⟩
  | land b lag converts => exact ⟨rfl, Nat.le_add_right _ _⟩
  | release b => exact ⟨rfl, Nat.le_refl _⟩
  | control b lag => exact ⟨rfl, Nat.le_add_right _ _⟩
  | root lag => exact ⟨rfl, Nat.le_refl _⟩
  | endRound => exact ⟨rfl, Nat.le_refl _⟩
  | dropped p kept lag forgets => exact absurd rfl (notDrop p)
  | dropFailed => exact ⟨rfl, Nat.le_refl _⟩

/-- (3) A root, which raises the candidate trim point, frees nothing the gate holds and leaves the latch: what an
admission reads is measured from the committed trim point, so admitting inside a round is sound (the premise "no
admission inside a round" is gone). -/
theorem a_root_frees_nothing (G : LGate) (lag : Option Nat) :
    lheld { G with laggard := lag } = lheld G ∧ ({ G with laggard := lag } : LGate).floor = G.floor ∧
      ({ G with laggard := lag } : LGate).closed = G.closed :=
  ⟨rfl, rfl, rfl⟩

/-- (3) A round whose flush, publish or drop failed (its end, then no commit) leaves the ledger's bytes, trim point and
latch as they were. -/
theorem a_failed_round_leaves_the_ledger_as_it_was (G : LGate) :
    lheld { G with spent := false, control := 0 } = lheld G ∧ ({ G with spent := false, control := 0 } : LGate).floor = G.floor ∧
      ({ G with spent := false, control := 0 } : LGate).closed = G.closed :=
  ⟨rfl, rfl, rfl⟩

/-! ### (1a) One unchecked batch per round, whatever its shard -/

def uncheckedOf : LLabel → Nat
  | .unchecked _ _ => 1
  | _ => 0

def uncheckedCount : List LLabel → Nat
  | [] => 0
  | l :: ls => uncheckedOf l + uncheckedCount ls

theorem step_spends {ovh mgf : Nat} {G G' : LGate} {l : LLabel} (st : LStep ovh mgf G G' l)
    (notEnd : l ≠ .roundEnd) :
    (G.spent = true → G'.spent = true) ∧ (uncheckedOf l = 1 → G.spent = false ∧ G'.spent = true) ∧ uncheckedOf l ≤ 1 := by
  cases st with
  | reserve t b frames e adm =>
    cases e with
    | false =>
      refine ⟨fun h => h, fun h => ?_, ?_⟩
      · simp [reserveLabel, uncheckedOf] at h
      · simp [reserveLabel, uncheckedOf]
    | true =>
      have ex : lexempt G t = true := by
        rcases (ladmission_cases adm).2.2.2 with ⟨h, _⟩ | ⟨_, h⟩
        · cases h
        · exact h
      have ex' : G.laggard = some t ∧ G.spent = false := by simpa [lexempt] using ex
      exact ⟨fun _ => rfl, fun _ => ⟨ex'.2, rfl⟩, by simp [reserveLabel, uncheckedOf]⟩
  | land b lag converts => exact ⟨fun h => h, fun h => (by simp [uncheckedOf] at h), by simp [uncheckedOf]⟩
  | release b => exact ⟨fun h => h, fun h => (by simp [uncheckedOf] at h), by simp [uncheckedOf]⟩
  | control b lag => exact ⟨fun h => h, fun h => (by simp [uncheckedOf] at h), by simp [uncheckedOf]⟩
  | root lag => exact ⟨fun h => h, fun h => (by simp [uncheckedOf] at h), by simp [uncheckedOf]⟩
  | endRound => exact absurd rfl notEnd
  | dropped p kept lag forgets => exact ⟨fun h => h, fun h => (by simp [uncheckedOf] at h), by simp [uncheckedOf]⟩
  | dropFailed => exact ⟨fun h => h, fun h => (by simp [uncheckedOf] at h), by simp [uncheckedOf]⟩

/-- (1a, e7816550d9 and 54b6c07121) Within a round (no `end_round`), the gate lands at most one batch the fit check would
refuse, whatever its shard and however the laggard changes (a root raised by a failed `enforce_trim` included), and none
once the round's exemption is spent. -/
theorem a_round_lands_at_most_one_unchecked_batch_whatever_its_shard {ovh mgf : Nat} {G G' : LGate}
    {ls : List LLabel} (r : LRun ovh mgf G G' ls) :
    (∀ l ∈ ls, l ≠ .roundEnd) → uncheckedCount ls ≤ (if G.spent = true then 0 else 1) := by
  induction r with
  | idle G => exact fun _ => Nat.zero_le _
  | step G G₁ G₂ l ls st r ih =>
    intro noEnd
    have rest := ih (fun k hk => noEnd k (List.mem_cons_of_mem _ hk))
    obtain ⟨keep, once, atMost⟩ := step_spends st (noEnd l List.mem_cons_self)
    show uncheckedOf l + uncheckedCount ls ≤ (if G.spent = true then 0 else 1)
    by_cases hs : G.spent = true
    · rw [ite_eq_left hs]
      rw [ite_eq_left (keep hs)] at rest
      have notOne : uncheckedOf l ≠ 1 := fun h => by
        have unspent := (once h).1
        rw [hs] at unspent
        cases unspent
      omega
    · rw [ite_eq_right hs]
      by_cases one : uncheckedOf l = 1
      · rw [ite_eq_left (once one).2] at rest
        omega
      · have r1 : uncheckedCount ls ≤ 1 := by
          by_cases h1 : G₁.spent = true
          · rw [ite_eq_left h1] at rest
            omega
          · rw [ite_eq_right h1] at rest
            exact rest
        omega

/-! ### The bound -/

def LLabel.bytes : LLabel → Nat
  | .unchecked _ b => b
  | .control b => b
  | _ => 0

def lbytes : List LLabel → Nat
  | [] => 0
  | l :: ls => l.bytes + lbytes ls

/-- What one fitting batch, or one over an empty log, can bring the gate to. -/
def lbound (ovh mgf u : Nat) : Nat := max (2 * u) (maxBatch u ovh mgf)

theorem a_live_step_grows_only_by_its_unchecked_batch_or_control_frame {ovh mgf : Nat} {G G' : LGate} {l : LLabel}
    (st : LStep ovh mgf G G' l) (M : Nat) (hM : lbound ovh mgf G.u ≤ M) (hh : lheld G ≤ M) :
    G'.u = G.u ∧ lheld G' ≤ M + l.bytes ∧ (∀ t b, l = .unchecked t b → b ≤ maxBatch G.u ovh mgf) := by
  have hM' : max (2 * G.u) (maxBatch G.u ovh mgf) ≤ M := hM
  have k1 : 2 * G.u ≤ M := Nat.le_trans (Nat.le_max_left _ _) hM'
  have k2 : maxBatch G.u ovh mgf ≤ M := Nat.le_trans (Nat.le_max_right _ _) hM'
  unfold lheld at hh
  cases st with
  | reserve s b frames e adm =>
    obtain ⟨hfr, hcap, -, kinds⟩ := ladmission_cases adm
    have big : b ≤ maxBatch G.u ovh mgf :=
      Nat.le_trans hcap (a_batch_under_its_cap_is_within_max_batch_bytes G.u ovh frames mgf hfr)
    cases e with
    | false =>
      have fitted : lheld G = 0 ∨ lheld G + b ≤ 2 * G.u := by
        rcases kinds with ⟨_, f⟩ | ⟨h, _⟩
        · exact f
        · cases h
      unfold lheld at fitted
      refine ⟨rfl, ?_, fun t b' h => by simp [reserveLabel] at h⟩
      show G.above + (G.reserved + b) ≤ M + 0
      omega
    | true =>
      refine ⟨rfl, ?_, fun t b' h => ?_⟩
      · show G.above + (G.reserved + b) ≤ M + b
        omega
      · have h' : LLabel.unchecked s b = LLabel.unchecked t b' := h
        injection h' with _ hb
        rw [← hb]
        exact big
  | land b lag converts =>
    refine ⟨rfl, ?_, fun t b' h => by simp at h⟩
    show G.above + b + (G.reserved - b) ≤ M + 0
    omega
  | release b =>
    refine ⟨rfl, ?_, fun t b' h => by simp at h⟩
    show G.above + (G.reserved - b) ≤ M + 0
    omega
  | control b lag =>
    refine ⟨rfl, ?_, fun t b' h => by simp at h⟩
    show G.above + b + G.reserved ≤ M + b
    omega
  | root lag =>
    refine ⟨rfl, ?_, fun t b' h => by simp at h⟩
    show G.above + G.reserved ≤ M + 0
    omega
  | endRound =>
    refine ⟨rfl, ?_, fun t b' h => by simp at h⟩
    show G.above + G.reserved ≤ M + 0
    omega
  | dropped p kept lag forgets =>
    refine ⟨rfl, ?_, fun t b' h => by simp at h⟩
    show kept + G.reserved ≤ M + 0
    omega
  | dropFailed =>
    refine ⟨rfl, ?_, fun t b' h => by simp at h⟩
    show G.above + G.reserved ≤ M + 0
    omega

theorem a_live_run_grows_only_by_its_unchecked_batches_and_control_frames {ovh mgf : Nat} {G G' : LGate}
    {ls : List LLabel} (r : LRun ovh mgf G G' ls) : ∀ M, lbound ovh mgf G.u ≤ M → lheld G ≤ M →
      G'.u = G.u ∧ lheld G' ≤ M + lbytes ls ∧
        (∀ l ∈ ls, ∀ t b, l = .unchecked t b → b ≤ maxBatch G.u ovh mgf) := by
  induction r with
  | idle G =>
    intro M hM hh
    refine ⟨rfl, ?_, fun l hl => by simp at hl⟩
    show lheld G ≤ M + 0
    omega
  | step G G₁ G₂ l ls st r ih =>
    intro M hM hh
    obtain ⟨u₁, h₁, lab⟩ := a_live_step_grows_only_by_its_unchecked_batch_or_control_frame st M hM hh
    obtain ⟨u₂, h₂, labs⟩ := ih (M + l.bytes) (by rw [u₁]; exact Nat.le_trans hM (Nat.le_add_right _ _)) h₁
    refine ⟨u₂.trans u₁, ?_, ?_⟩
    · show lheld G₂ ≤ M + (l.bytes + lbytes ls)
      omega
    · intro k hk t b e
      rcases List.mem_cons.mp hk with same | later
      · rw [same] at e
        exact lab t b e
      · rw [← u₁]
        exact labs k later t b e

def ctlOf : LLabel → Nat
  | .control _ => 1
  | _ => 0

def ctlCount : List LLabel → Nat
  | [] => 0
  | l :: ls => ctlOf l + ctlCount ls

theorem lbytes_within (cf mb : Nat) : ∀ (ls : List LLabel),
    (∀ l ∈ ls, ∀ b, l = .control b → b ≤ cf) → (∀ l ∈ ls, ∀ t b, l = .unchecked t b → b ≤ mb) →
      lbytes ls ≤ ctlCount ls * cf + uncheckedCount ls * mb
  | [], _, _ => Nat.zero_le _
  | l :: ls, hc, hu => by
    have rest := lbytes_within cf mb ls (fun k hk => hc k (List.mem_cons_of_mem _ hk))
      (fun k hk => hu k (List.mem_cons_of_mem _ hk))
    have headBound : l.bytes ≤ ctlOf l * cf + uncheckedOf l * mb := by
      cases l with
      | quiet => simp [LLabel.bytes]
      | fitted => simp [LLabel.bytes]
      | unchecked t b =>
        have hb := hu _ List.mem_cons_self t b rfl
        simp [LLabel.bytes, ctlOf, uncheckedOf, hb]
      | control b =>
        have hb := hc _ List.mem_cons_self b rfl
        simp [LLabel.bytes, ctlOf, uncheckedOf, hb]
      | roundEnd => simp [LLabel.bytes]
      | trimmed p => simp [LLabel.bytes]
    show l.bytes + lbytes ls ≤ (ctlOf l + ctlCount ls) * cf + (uncheckedOf l + uncheckedCount ls) * mb
    rw [Nat.add_mul, Nat.add_mul]
    omega

/-- The full bound, the three run premises discharged: a round (no `end_round` inside it) that opens with the gate open
(by the latch, the log above the committed trim point is then under `2U`, 58eb0287a0) and its writers at rest (no
reservation), whose control frames number at most `CONTROL_FRAMES_PER_ROUND + MAX_GROUP_FRAMES` each within
`CONTROL_FRAME_BYTES_MAX`, ends with the log above the committed trim point within `2U + control_allowance_bytes + 2 × max_batch_bytes`: one batch
for a fitting batch or one over an empty log, and the round's one unchecked batch, whatever its shard (e7816550d9,
54b6c07121). Home's data batches
are batches like any shard's (1e1455a412), and an admission inside the round reads the committed trim point
(6d8fe3b63b). -/
theorem the_log_above_the_committed_trim_point_stays_within_the_full_bound {ovh mgf cpr largest : Nat}
    {G G' : LGate} {ls : List LLabel} (r : LRun ovh mgf G G' ls) (inv : LInv G) (opens : G.closed = false)
    (atRest : G.reserved = 0) (noEnd : ∀ l ∈ ls, l ≠ .roundEnd) (controls : ctlCount ls ≤ cpr + mgf)
    (controlSize : ∀ l ∈ ls, ∀ b, l = .control b → b ≤ largest) :
    G'.above ≤ lheld G' ∧
      lheld G' ≤ 2 * G.u + controlAllowance cpr mgf largest (maxBatch G.u ovh mgf) + 2 * maxBatch G.u ovh mgf := by
  have below : lheld G ≤ 2 * G.u + maxBatch G.u ovh mgf := by
    have under := inv.low opens
    unfold lheld
    omega
  have hM : lbound ovh mgf G.u ≤ 2 * G.u + maxBatch G.u ovh mgf := by
    show max (2 * G.u) (maxBatch G.u ovh mgf) ≤ 2 * G.u + maxBatch G.u ovh mgf
    exact Nat.max_le.mpr ⟨Nat.le_add_right _ _, Nat.le_add_left _ _⟩
  obtain ⟨u', h', labs⟩ := a_live_run_grows_only_by_its_unchecked_batches_and_control_frames r _ hM below
  have within := lbytes_within (controlFrameBytesMax largest (maxBatch G.u ovh mgf)) (maxBatch G.u ovh mgf) ls
    (fun l hl b e => Nat.le_trans (controlSize l hl b e) (Nat.le_max_left _ _))
    (fun l hl t b e => labs l hl t b e)
  have once := a_round_lands_at_most_one_unchecked_batch_whatever_its_shard r noEnd
  have once' : uncheckedCount ls ≤ 1 := Nat.le_trans once (by split <;> omega)
  have c1 : ctlCount ls * controlFrameBytesMax largest (maxBatch G.u ovh mgf) ≤
      (cpr + mgf) * controlFrameBytesMax largest (maxBatch G.u ovh mgf) := Nat.mul_le_mul controls (Nat.le_refl _)
  have c2 : uncheckedCount ls * maxBatch G.u ovh mgf ≤ 1 * maxBatch G.u ovh mgf :=
    Nat.mul_le_mul once' (Nat.le_refl _)
  refine ⟨Nat.le_add_right _ _, ?_⟩
  show lheld G' ≤ 2 * G.u + (cpr + mgf) * controlFrameBytesMax largest (maxBatch G.u ovh mgf) +
    2 * maxBatch G.u ovh mgf
  omega

/-- A round that opens closed admits no bytes but the laggard's one unchecked batch, so it adds to a refusing log at most
its control frames and that batch until a successful drop reopens the gate. -/
theorem a_closed_round_grows_only_by_its_control_frames_and_the_unchecked_batch {ovh mgf : Nat} {G G' : LGate}
    {l : LLabel} (st : LStep ovh mgf G G' l) (inv : LInv G) (pos : 0 < G.u) (closed : G.closed = true) :
    lheld G' ≤ lheld G + l.bytes := by
  unfold lheld
  cases st with
  | reserve s b frames e adm =>
    cases e with
    | false =>
      have noBytes := a_closed_gate_admits_no_bytes_but_the_unchecked_batch inv pos closed adm
      show G.above + (G.reserved + b) ≤ G.above + G.reserved + 0
      omega
    | true =>
      show G.above + (G.reserved + b) ≤ G.above + G.reserved + b
      omega
  | land b lag converts =>
    show G.above + b + (G.reserved - b) ≤ G.above + G.reserved + 0
    omega
  | release b =>
    show G.above + (G.reserved - b) ≤ G.above + G.reserved + 0
    omega
  | control b lag =>
    show G.above + b + G.reserved ≤ G.above + G.reserved + b
    omega
  | root lag =>
    show G.above + G.reserved ≤ G.above + G.reserved + 0
    omega
  | endRound =>
    show G.above + G.reserved ≤ G.above + G.reserved + 0
    omega
  | dropped p kept lag forgets =>
    show kept + G.reserved ≤ G.above + G.reserved + 0
    omega
  | dropFailed =>
    show G.above + G.reserved ≤ G.above + G.reserved + 0
    omega

/-! ### Each log's gate (7bfe4abf2e, 2c39f0f50e)

Home's ledger and each own log's gate are each an `LGate` over the frames of the log it gates alone: home's counts home's
shared log, an own gate its shard's own log, and each step above is a step of one of them. A root enters an own gate only
when it names a position of that own log (`Sharded::root_in_own_log`: its frontier above the shard's `Stream`); a root of
home's log is home's ledger's (`rooted_at`). An own gate's trim point is committed only after a real drop of the own log
(`trim_own`: no drop made, nothing committed), so its `dropped` steps are real drops like home's. -/

/-- `Sharded::root_in_own_log`: a root names the own log when its frontier lies above the shard's `Stream`. -/
def rootInOwnLog (frontier since : Nat) : Bool := decide (since < frontier)

/-- (2c39f0f50e) An own gate takes a root only of its own log: a root at or below the shard's `Stream`, a position of
home's log, never enters it, so it never covers own frames from a position the own log does not hold. -/
theorem an_own_gate_takes_only_a_root_of_its_own_log {frontier since : Nat}
    (taken : rootInOwnLog frontier since = true) : since < frontier :=
  of_decide_eq_true taken

theorem a_root_of_home_s_log_never_enters_an_own_gate {frontier since : Nat} (homeLog : frontier ≤ since) :
    rootInOwnLog frontier since = false := by
  unfold rootInOwnLog
  exact decide_eq_false (Nat.not_lt.mpr homeLog)

/-- `Sharded::must_flush` for an own gate: its shard is asked to flush when the gate names it, or when the gate is
closed. -/
def ownFlushAsked (gateDue : Bool) (G : LGate) : Bool := gateDue || G.closed

/-- (2c39f0f50e) A closed own gate asks its shard's flush, whatever its own frames above its root: the flush roots in the
own log, and the trim after it, a real drop, is the only step that reopens the gate
(`only_a_successful_drop_reopens_the_gate`). -/
theorem a_closed_own_gate_asks_its_shard_s_flush (gateDue : Bool) {G : LGate} (closed : G.closed = true) :
    ownFlushAsked gateDue G = true := by
  simp [ownFlushAsked, closed]

namespace LiveControls

/-- `U` = 10, 19 above the committed trim point, shard 1 the laggard having spent its exemption. -/
def spentLaggard : LGate := ⟨10, 19, 0, false, true, some 1, 0, 0, 0⟩

/-- Mutation (before e7816550d9; "the exemption without its spent test"): the laggard is exempt on every batch. -/
def lexemptUnspent (G : LGate) (s : Nat) : Bool := decide (G.laggard = some s)

def ladmissionUnspent (ovh mgf : Nat) (G : LGate) (s b frames : Nat) : Option Bool :=
  if mgf < frames ∨ batchCap G.u ovh frames < b then none
  else if G.closed = true ∧ lexemptUnspent G s = false then none
  else if lheld G = 0 ∨ lheld G + b ≤ 2 * G.u then some false
  else if lexemptUnspent G s = true then some true
  else none

theorem an_exemption_never_spent_lands_a_second_unchecked_batch :
    ladmissionUnspent 1 2 spentLaggard 1 5 1 = some true ∧ ladmission 1 2 spentLaggard 1 5 1 = none := by
  decide

/-- Mutation (before 54b6c07121; the shell's "key the exemption per shard"): the exemption is spent per shard, `spentBy`
the shards that spent it. Shard 1 spent the round's exemption, a failed `enforce_trim` raised its root, and shard 2 is
the laggard now: keyed per shard, shard 2 lands a second unchecked batch in the round; gate-wide, it is refused. -/
def lexemptPerShard (spentBy : List Nat) (G : LGate) (s : Nat) : Bool :=
  decide (G.laggard = some s) && decide (s ∉ spentBy)

def ladmissionPerShard (spentBy : List Nat) (ovh mgf : Nat) (G : LGate) (s b frames : Nat) : Option Bool :=
  if mgf < frames ∨ batchCap G.u ovh frames < b then none
  else if G.closed = true ∧ lexemptPerShard spentBy G s = false then none
  else if lheld G = 0 ∨ lheld G + b ≤ 2 * G.u then some false
  else if lexemptPerShard spentBy G s = true then some true
  else none

/-- `U` = 10, 19 above the committed trim point, the round's exemption spent by shard 1, shard 2 the laggard now. -/
def laggardMoved : LGate := ⟨10, 19, 0, false, true, some 2, 0, 0, 0⟩

theorem keying_the_exemption_per_shard_lands_a_second_unchecked_batch_in_the_round :
    ladmissionPerShard [1] 1 2 laggardMoved 2 5 1 = some true ∧ ladmission 1 2 laggardMoved 2 5 1 = none := by
  decide

/-- Mutation (before 1e1455a412): home's data batches skip the cap and the fit. -/
def ladmissionHomeFree (ovh mgf : Nat) (G : LGate) (s b frames : Nat) : Option Bool :=
  if s = 0 then some false else ladmission ovh mgf G s b frames

/-- `U` = 10, 19 above the trim point, shard 1 the laggard; home's batch of 40 bytes in two frames. -/
def openNearFull : LGate := ⟨10, 19, 0, false, false, some 1, 0, 0, 0⟩

theorem a_home_batch_skipping_the_cap_and_the_fit_passes_2u :
    ladmissionHomeFree 1 2 openNearFull 0 40 2 = some false ∧ ladmission 1 2 openNearFull 0 40 2 = none ∧
      2 * 10 < 19 + 40 := by
  decide

/-- `U` = 10, 25 above the committed trim point, the gate closed, shard 1 the laggard. -/
def overFull : LGate := ⟨10, 25, 0, true, false, some 1, 0, 0, 0⟩

/-- Mutation (before 58eb0287a0 and 6d8fe3b63b; "the gate reads the derived log size", "reopens on a root"): the gate
reads the log above the roots' candidate trim point (5 bytes) and is open, though 25 bytes lie above the committed
one: shard 2's batch of 10 is admitted past `2U`. -/
def ladmissionSeen (seen : Nat) (ovh mgf : Nat) (G : LGate) (s b frames : Nat) : Option Bool :=
  ladmission ovh mgf { G with above := seen, closed := false } s b frames

theorem reading_the_candidate_trim_point_admits_past_2u :
    ladmissionSeen 5 1 2 overFull 2 10 1 = some false ∧ ladmission 1 2 overFull 2 10 1 = none ∧
      2 * 10 < 25 + 10 := by
  decide

/-- Mutation (before 58eb0287a0's liveness): a trim round only when a flush is due; a closed gate with none due is
never trimmed, so it never reopens. -/
def trimPendingFlushOnly (due : Bool) (G : LGate) : Bool := due

theorem a_closed_gate_asking_no_round_never_reopens :
    trimPendingFlushOnly false overFull = false ∧ trimPending false overFull = true := by
  decide

/-- Mutation (before 6d8fe3b63b; "advance before the drop"): the round's begin commits the candidate, and the drop then
fails: the ledger's trim point passes the log's, the gate reopens, and the frames the log still holds are forgotten. -/
def beginCommits (G : LGate) (p kept : Nat) : LGate :=
  { G with spent := false, control := 0, above := kept, floor := max G.floor p, closed := reopenAt G.u kept G.closed }

theorem committing_before_the_drop_hides_frames_the_log_still_holds :
    (beginCommits overFull 8 5).floor = 8 ∧ (beginCommits overFull 8 5).logFloor = 0 ∧
      (beginCommits overFull 8 5).closed = false ∧ (beginCommits overFull 8 5).above < overFull.above := by
  decide

/-- Mutation (before 2c39f0f50e; "every root is the own gate's"): a root of home's log, at a position above every own
frame, is taken by the own gate. -/
def rootAnywhere (frontier since : Nat) : Bool := true

theorem taking_a_root_of_home_s_log_into_an_own_gate :
    rootAnywhere 3 7 = true ∧ rootInOwnLog 3 7 = false := by
  decide

/-- Mutation (before 2c39f0f50e; "no ask from a closed gate"): a closed own gate with nothing of its own due asks no
flush, so no root of its own log comes and it never reopens. -/
def ownFlushAskedDueOnly (gateDue : Bool) (G : LGate) : Bool := gateDue

theorem a_closed_own_gate_asking_no_flush_never_reopens :
    ownFlushAskedDueOnly false overFull = false ∧ ownFlushAsked false overFull = true := by
  decide

end LiveControls

end RTDB.Multi.TrimBound
