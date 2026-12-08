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

Premises, not proved here (see the task's question): the run opens within `2U` (a settled round does, by
`a_settled_trimmed_gate_opens_within_2u`, but a round past `2U` is not shown to end within it); the control count is the
one `control_appended` asserts; at most two unfit or home batches land between two rounds (the laggard is admitted unfit
on every batch, and home's own writer is neither capped nor fit-checked); no shard batch is admitted while a round is
open (`enforce_trim` rests every writer before it roots and the writer loop resumes them only after the trim, but a
round failing after a root resumes them untrimmed). Arithmetic is on naturals: the code's saturating operations are
taken not to saturate.

Production correspondence (`shells/trim-bound.json`, with `shells/stage-one-trim.json`, `shells/home-trim.json`,
`shells/trim-admission.json`): `rust/crates/writer/src/multi/shard/flush.rs` `TrimLedger::{admit, admit_batch,
reserve_batch, unreserve, appended_batch, control_appended, batch_cap, max_batch_bytes, control_frame_bytes_max,
control_allowance_bytes, trim}`, `TrimGate::{submit, trim}`, `Reservation`, `batch_bytes`, `frame_bytes`;
`rust/crates/writer/src/multi/shard/home.rs` `Home::count_appended`; `rust/crates/writer/src/multi/shard/sharded.rs`
`Sharded::enforce_trim` (rest before the roots), `shard_enforce_trim` (the trim after them).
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
  · rw [if_pos hs] at hx
    exact Or.inl hx
  · rw [if_neg hs] at hx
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
  rw [if_neg n]

theorem appended_keeps_roots_below (L : Ledger) (s b : Nat) (rb : RootsBelow L) :
    RootsBelow (L.appended s L.tail b) := by
  intro x hx
  rw [appended_tail]
  show (if x = s ∧ s ∉ L.shards then L.tail - 1 else L.root x) < L.tail + 1
  by_cases c : x = s ∧ s ∉ L.shards
  · rw [if_pos c]
    omega
  · rw [if_neg c]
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
  · rw [if_pos e]
    by_cases hs : s ∈ L.shards
    · rw [if_pos hs, Nat.max_def]
      have := rb s hs
      split <;> omega
    · rw [if_neg hs]
      exact below
  · rw [if_neg e]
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
        rw [if_pos has]
      have has' := appended_hasAbove_of L s b x hx has
      have rs' : (L.appended s L.tail b).replayStart x = L.root x + 1 := by
        unfold Ledger.replayStart
        rw [if_pos has', appended_root_of_mem L s b x hx]
      have le := toMin x (mem_grow L s x hx)
      omega
  · have e : f = ⟨L.tail, s, b⟩ := List.mem_singleton.mp new
    rw [e]
    show (L.appended s L.tail b).trimPoint ≤ L.tail
    have rootLow : (L.appended s L.tail b).root s < L.tail := by
      show (if s = s ∧ s ∉ L.shards then L.tail - 1 else L.root s) < L.tail
      by_cases hs : s ∈ L.shards
      · rw [if_neg (fun c => c.2 hs)]
        exact rb s hs
      · rw [if_pos ⟨rfl, hs⟩]
        omega
    have has' : (L.appended s L.tail b).hasAbove s = true := by
      unfold Ledger.hasAbove
      refine List.any_eq_true.mpr ⟨⟨L.tail, s, b⟩, List.mem_append.mpr (Or.inr (List.mem_singleton.mpr rfl)), ?_⟩
      unfold Ledger.aboveRoot
      simp [rootLow]
    have rs : (L.appended s L.tail b).replayStart s = (L.appended s L.tail b).root s + 1 := by
      unfold Ledger.replayStart
      rw [if_pos has']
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
  | reserveFit G s frames b notHome rest admitted fit =>
    refine ⟨⟨good.wf, good.roots, good.pos, good.trimmed⟩, rfl, ?_, fit_label_ok _ _ _⟩
    have e := trimmed_sumAll G.L (good.trimmed rest)
    have f : G.L.above + G.reserved + b ≤ 2 * G.L.u := of_decide_eq_true fit
    show G.L.sumAll + (G.reserved + b) ≤ M + 0
    omega
  | reserveOver G s frames b notHome rest admitted over =>
    refine ⟨⟨good.wf, good.roots, good.pos, good.trimmed⟩, rfl, ?_, ?_⟩
    · show G.L.sumAll + (G.reserved + b) ≤ M + b
      omega
    · exact ⟨fun h => by cases h, fun _ => an_unfit_batch_is_within_max_batch_bytes admitted⟩
  | land G s b converts =>
    refine ⟨appended_gate_good' G s b (G.reserved - b) good, rfl, ?_, fit_label_ok _ _ _⟩
    have e := sumAll_appended G.L s G.L.tail b
    show (G.L.appended s G.L.tail b).sumAll + (G.reserved - b) ≤ M + 0
    omega
  | release G b =>
    refine ⟨⟨good.wf, good.roots, good.pos, good.trimmed⟩, rfl, ?_, fit_label_ok _ _ _⟩
    show G.L.sumAll + (G.reserved - b) ≤ M + 0
    omega
  | homeData G b =>
    refine ⟨appended_gate_good G 0 b good, rfl, ?_, ⟨fun h => by cases h, fun h => by cases h⟩⟩
    have e := sumAll_appended G.L 0 G.L.tail b
    show (G.L.appended 0 G.L.tail b).sumAll + G.reserved ≤ M + b
    omega
  | control G b =>
    refine ⟨appended_gate_good G 0 b good, rfl, ?_, ⟨fun h => by cases h, fun h => by cases h⟩⟩
    have e := sumAll_appended G.L 0 G.L.tail b
    show (G.L.appended 0 G.L.tail b).sumAll + G.reserved ≤ M + b
    omega
  | root G s through below =>
    refine ⟨⟨rooted_keeps_wf G.L s through good.wf, rooted_keeps_roots_below G.L s through good.roots below,
      good.pos, fun h => by cases h⟩, rfl, ?_, fit_label_ok _ _ _⟩
    have e : (G.L.rooted s through).sumAll = G.L.sumAll := rfl
    show (G.L.rooted s through).sumAll + G.reserved ≤ M + 0
    omega
  | trim G =>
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

end RTDB.Multi.TrimBound
