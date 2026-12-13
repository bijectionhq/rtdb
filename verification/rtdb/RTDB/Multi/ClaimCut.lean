import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §13 A4 (§4, §6.2, V1, V5, V6): `claim_cut` validates a claim basis across shards at `v − 1` and refuses undone
cuts.

`claim_cut(meta, reads, head, basis)`:
(a) for a basis of this database, `check_not_undone(basis.position())` runs first: a basis inside an in-place restore's
undone interval is refused `CUT_UNDONE`, on every shard and at N = 1;
(b) without cross-shard reads, or for a basis of another database, it is `exact`: a basis above the head or of another
database is refused `rtdb/unknown-basis`, the head's own basis takes the head's time, any other takes its retained
batch time (`Timestamp::MIN` at position 0, refused when none is retained);
(c) when the decision at `v` read every shard complete through `below = v − 1`, a basis above `below` is refused
`rtdb/unknown-basis`, and one at or below takes the newest batch time at or below it across every shard: `split_keys`
sends `ReadKey::CutTime` to every placed shard, home and the decider, and `ReadSet::adopt` merges the shards' times by
`max`; position 0 maps to `Timestamp::MIN` and a missing time is refused.

Coordinator ruling (2026-12-08), half (b) of the placed cross-shard move's premise: a write deciding on the moved row's
NEW place's shard reads the OLD place only through this cross-shard read at `v − 1`: the row's point key goes to the
shard owning the old place (`split_keys`'s `Point` arm), read there at `v − 1`, and the claim's cut time is read on that
shard too. So a claim validated on the new place's shard sees every write at the old place in `(basis, v − 1]`, and a
concurrent write there cannot be missed (no resurrection at the old place through a stale claim).

Production correspondence: `claim_cut`, `exact` and the claim checks are bound in `shells/funded-clock-range.json`
(`test_placed_claim_checks_point_erasure_valid_boundaries_and_compound_ranges`); the fan-out and the merge in
`shells/claim-across.json`:
- `rust/crates/shard/src/owner/writer/cross.rs`: `split_keys` (`cutTimeShards`, `pointShard`; `readOn` models the point read), `resolve_across` (`read_across` at
  `peers.before`, the peers' reads adopted), `peer_context` (`before = v − 1`).
- `rust/crates/fold-persisted/src/persisted/read_set.rs`: `ReadSet::adopt` (`mergeCutTimes`), `ReadSet::cut_time`.
- `rust/crates/tx/src/transact/state.rs`: `claim_cut`, `exact`.

Positions are naturals, times integers; `Timestamp::MIN` is `timeMin`.
-/

namespace RTDB.Multi.ClaimCut

/-- `Timestamp::MIN`. -/
def timeMin : Int := -9223372036854775808

/-- `claim_cut`'s answer. -/
inductive Answer where
  | undone
  | unknown
  | cut (time : Int)
  deriving DecidableEq, Repr

/-- The decision's head: its database, position and time. -/
structure Head where
  db : Nat
  position : Nat
  time : Int

/-- `exact(reads, head, basis)`. -/
def exact (head : Head) (db pos : Nat) (batchTime : Nat → Option Int) : Answer :=
  if db ≠ head.db ∨ head.position < pos then .unknown
  else if pos = head.position then .cut head.time
  else match batchTime pos with
    | some t => .cut t
    | none => if pos = 0 then .cut timeMin else .unknown

/-- `claim_cut(meta, reads, head, basis)`. -/
def claimCut (undone : Nat → Bool) (across : Option Nat) (head : Head) (db pos : Nat) (batchTime : Nat → Option Int)
    (cutTime : Nat → Option Int) : Answer :=
  if db = head.db ∧ undone pos = true then .undone
  else match (if db = head.db then across else none) with
    | none => exact head db pos batchTime
    | some below =>
      if below < pos then .unknown
      else match cutTime pos with
        | some t => .cut t
        | none => if pos = 0 then .cut timeMin else .unknown

theorem an_undone_basis_is_refused_on_every_shard {undone : Nat → Bool} {across : Option Nat} {head : Head} {pos : Nat}
    (batchTime cutTime : Nat → Option Int) (hit : undone pos = true) :
    claimCut undone across head head.db pos batchTime cutTime = .undone := by
  have h : head.db = head.db ∧ undone pos = true := ⟨rfl, hit⟩
  unfold claimCut
  rw [ite_eq_left h]

theorem without_cross_shard_reads_the_claim_is_exact {undone : Nat → Bool} {head : Head} {db pos : Nat}
    (batchTime cutTime : Nat → Option Int) (kept : ¬ (db = head.db ∧ undone pos = true)) :
    claimCut undone none head db pos batchTime cutTime = exact head db pos batchTime := by
  unfold claimCut
  rw [ite_eq_right kept]
  by_cases same : db = head.db
  · rw [ite_eq_left same]
    all_goals rfl
  · rw [ite_eq_right same]
    all_goals rfl

theorem a_foreign_basis_is_exact_whatever_was_read_across {undone : Nat → Bool} {across : Option Nat} {head : Head}
    {db pos : Nat} (batchTime cutTime : Nat → Option Int) (foreign : db ≠ head.db) :
    claimCut undone across head db pos batchTime cutTime = .unknown := by
  have kept : ¬ (db = head.db ∧ undone pos = true) := fun h => foreign h.1
  unfold claimCut
  rw [ite_eq_right kept, ite_eq_right foreign]
  show exact head db pos batchTime = .unknown
  have h : db ≠ head.db ∨ head.position < pos := Or.inl foreign
  unfold exact
  rw [ite_eq_left h]

theorem a_basis_above_the_read_version_is_refused {undone : Nat → Bool} {head : Head} {pos below : Nat}
    (batchTime cutTime : Nat → Option Int) (kept : undone pos = false) (above : below < pos) :
    claimCut undone (some below) head head.db pos batchTime cutTime = .unknown := by
  have notUndone : ¬ (head.db = head.db ∧ undone pos = true) := by
    intro h
    rw [kept] at h
    cases h.2
  unfold claimCut
  rw [ite_eq_right notUndone, ite_eq_left rfl]
  show (if below < pos then Answer.unknown else _) = Answer.unknown
  rw [ite_eq_left above]

theorem a_basis_at_or_below_the_read_version_takes_the_cross_shard_time {undone : Nat → Bool} {head : Head}
    {pos below : Nat} {t : Int} (batchTime cutTime : Nat → Option Int) (kept : undone pos = false) (within : pos ≤ below)
    (merged : cutTime pos = some t) :
    claimCut undone (some below) head head.db pos batchTime cutTime = .cut t := by
  have notUndone : ¬ (head.db = head.db ∧ undone pos = true) := by
    intro h
    rw [kept] at h
    cases h.2
  have notAbove : ¬ below < pos := by omega
  unfold claimCut
  rw [ite_eq_right notUndone, ite_eq_left rfl]
  show (if below < pos then Answer.unknown else
    match cutTime pos with
    | some t => Answer.cut t
    | none => if pos = 0 then Answer.cut timeMin else Answer.unknown) = Answer.cut t
  rw [ite_eq_right notAbove, merged]
  all_goals rfl

theorem a_missing_cross_shard_time_above_zero_is_refused {undone : Nat → Bool} {head : Head} {pos below : Nat}
    (batchTime cutTime : Nat → Option Int) (kept : undone pos = false) (within : pos ≤ below) (missing : cutTime pos = none)
    (positive : 0 < pos) :
    claimCut undone (some below) head head.db pos batchTime cutTime = .unknown := by
  have notUndone : ¬ (head.db = head.db ∧ undone pos = true) := by
    intro h
    rw [kept] at h
    cases h.2
  have notAbove : ¬ below < pos := by omega
  have nonzero : ¬ pos = 0 := by omega
  unfold claimCut
  rw [ite_eq_right notUndone, ite_eq_left rfl]
  show (if below < pos then Answer.unknown else
    match cutTime pos with
    | some t => Answer.cut t
    | none => if pos = 0 then Answer.cut timeMin else Answer.unknown) = Answer.unknown
  rw [ite_eq_right notAbove, missing]
  show (if pos = 0 then Answer.cut timeMin else Answer.unknown) = Answer.unknown
  rw [ite_eq_right nonzero]

/-! ## The fan-out and the merge -/

/-- `split_keys`'s `CutTime` arm: every placed shard, home and the deciding shard. -/
def cutTimeShards (placed : List Nat) (own : Nat) : List Nat := placed ++ [0, own]

/-- `split_keys`'s `Point` arm for a placed table: the shard owning the row's place. -/
def pointShard (owner : Nat → Nat) (place : Nat) : Nat := owner place

/-- `ReadSet::adopt` over the shards' cut times: the newest of those present. -/
def mergeCutTimes : List (Option Int) → Option Int
  | [] => none
  | none :: rest => mergeCutTimes rest
  | some t :: rest => match mergeCutTimes rest with
    | some u => some (max t u)
    | none => some t

theorem every_placed_shard_reads_the_cut_time {placed : List Nat} {own s : Nat} (hs : s ∈ placed) :
    s ∈ cutTimeShards placed own :=
  List.mem_append.mpr (Or.inl hs)

theorem the_merged_cut_time_is_at_least_every_shard_s : ∀ (times : List (Option Int)) (t : Int), some t ∈ times →
    ∃ m, mergeCutTimes times = some m ∧ t ≤ m := by
  intro times
  induction times with
  | nil =>
    intro t h
    cases h
  | cons x rest ih =>
    intro t h
    rcases List.mem_cons.mp h with same | later
    · rw [← same]
      show ∃ m, (match mergeCutTimes rest with
        | some u => some (max t u)
        | none => some t) = some m ∧ t ≤ m
      cases mergeCutTimes rest with
      | some u => exact ⟨max t u, rfl, Int.le_max_left t u⟩
      | none => exact ⟨t, rfl, Int.le_refl t⟩
    · obtain ⟨m, hm, le⟩ := ih t later
      cases x with
      | none =>
        exact ⟨m, hm, le⟩
      | some y =>
        refine ⟨max y m, ?_, Int.le_trans le (Int.le_max_right y m)⟩
        show (match mergeCutTimes rest with
          | some u => some (max y u)
          | none => some y) = some (max y m)
        rw [hm]
        all_goals rfl

/-! ## The ruling's half (b): a claim on the new place's shard sees the old place -/

/-- A claim over a row is unchanged iff no write of the row read for it lies above its basis. -/
def unchanged (basis : Nat) (writes : List Nat) : Bool := writes.all (fun w => decide (w ≤ basis))

/-- The writes of the row at `place` a decider reads on `shard` at `below`: the shard holds the place's writes only if it
owns the place. -/
def readOn (owner : Nat → Nat) (writesAt : Nat → List Nat) (shard place below : Nat) : List Nat :=
  if owner place = shard then (writesAt place).filter (fun w => decide (w ≤ below)) else []

/-- A write at the old place in `(basis, v − 1]` fails a claim validated on the new place's shard: the point is read on
the old place's owner at `v − 1`. -/
theorem a_write_at_the_old_place_fails_the_claim_on_the_new_place_s_shard {owner : Nat → Nat}
    {writesAt : Nat → List Nat} {old basis v w : Nat} (landed : w ∈ writesAt old) (after : basis < w)
    (beforeDecision : w ≤ v - 1) :
    unchanged basis (readOn owner writesAt (pointShard owner old) old (v - 1)) = false := by
  unfold readOn pointShard
  rw [ite_eq_left rfl]
  unfold unchanged
  apply Bool.eq_false_iff.mpr
  intro all
  rw [List.all_eq_true] at all
  have seen : w ∈ (writesAt old).filter (fun x => decide (x ≤ v - 1)) :=
    List.mem_filter.mpr ⟨landed, decide_eq_true beforeDecision⟩
  have := of_decide_eq_true (all w seen)
  omega

/-! ## Controls -/

namespace Controls

/-- Mutation: `check_not_undone` skipped. -/
def claimCutSkippingUndone (across : Option Nat) (head : Head) (db pos : Nat) (batchTime cutTime : Nat → Option Int) :
    Answer :=
  claimCut (fun _ => false) across head db pos batchTime cutTime

theorem skipping_the_undone_check_accepts_an_undone_basis :
    claimCutSkippingUndone (some 9) ⟨1, 10, 50⟩ 1 4 (fun _ => none) (fun _ => some 40) = .cut 40 ∧
      claimCut (fun p => decide (p = 4)) (some 9) ⟨1, 10, 50⟩ 1 4 (fun _ => none) (fun _ => some 40) = .undone := by
  decide

/-- Mutation: the `pos > below` check dropped. -/
def acrossIgnoringBelow (cutTime : Nat → Option Int) (pos : Nat) : Answer :=
  match cutTime pos with
  | some t => .cut t
  | none => if pos = 0 then .cut timeMin else .unknown

theorem dropping_the_bound_accepts_a_basis_at_the_decision :
    acrossIgnoringBelow (fun _ => some 40) 10 = .cut 40 ∧
      claimCut (fun _ => false) (some 9) ⟨1, 10, 50⟩ 1 10 (fun _ => none) (fun _ => some 40) = .unknown := by
  decide

/-- Mutation: a missing retained time above zero taken as `Timestamp::MIN`. -/
theorem falling_back_to_min_accepts_an_unknown_cut :
    claimCut (fun _ => false) (some 9) ⟨1, 10, 50⟩ 1 4 (fun _ => none) (fun _ => none) = .unknown := by
  decide

/-- Mutation: the claim's cut time read on the deciding shard only; another shard's newer batch is missed. -/
theorem reading_the_cut_time_on_one_shard_takes_an_older_time :
    mergeCutTimes [some 30] = some 30 ∧ mergeCutTimes [some 30, some 45, none] = some 45 := by
  decide

/-- Mutation: the old place's point read on the deciding shard (the new place's), which holds none of its writes. -/
theorem reading_the_old_place_on_the_new_shard_misses_the_write :
    unchanged 3 (readOn (fun _ => 1) (fun _ => [5]) 2 7 9) = true ∧
      unchanged 3 (readOn (fun _ => 1) (fun _ => [5]) (pointShard (fun _ => 1) 7) 7 9) = false := by
  decide

end Controls

end RTDB.Multi.ClaimCut
