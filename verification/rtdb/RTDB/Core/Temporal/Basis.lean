import RTDB.Core.Temporal.Span

namespace RTDB.Core.Temporal

open RTDB.Core (tMax)

structure Basis where
  cut : Int
  seen : Int
  cap : Int
  deriving DecidableEq, Repr

inductive Sel where
  | default
  | all
  | at (time : Int)
  | fromTo (lo hi : Int)
  | between (lo hi : Int)
  deriving DecidableEq, Repr

/-- X1f': the observed statement instant floored at the read cut. A pinned `SET CLOCK_TIME` instant never reaches
this floor: `StatementInstant::pinned` bypasses it. -/
def query_clock (observed : Int) (cut : Int) : Int :=
  max observed cut

theorem query_clock_ge_cut : cut ≤ query_clock observed cut :=
  Int.le_max_right ..

def point (t : Int) : Span :=
  ⟨t, min tMax (t + 1)⟩

def dimension (fallback : Int) : Sel → Span
  | .default => point fallback
  | .all => .all
  | .at t => point t
  | .fromTo lo hi => ⟨lo, max lo hi⟩
  | .between lo hi => ⟨lo, if hi < lo then lo else min tMax (hi + 1)⟩

def capSystem (cut : Int) (requested : Span) : Span :=
  let cutCap := (point cut).hi
  if requested.nonempty && cut < requested.lo then
    point cut
  else
    let hi := min cutCap requested.hi
    ⟨min requested.lo hi, hi⟩

def systemWindowCap (cut lo hi : Int) : Int :=
  (capSystem cut ⟨lo, hi⟩).hi

def window (cut clock : Int) (system valid : Sel) (clampValid : Bool) : Window :=
  ⟨dimension clock valid, capSystem cut (dimension cut system), clampValid⟩

theorem cap_le_cut_successor :
    (window cut clock system valid clampValid).system.hi ≤ cut + 1 := by
  unfold window capSystem
  split
  · exact Int.min_le_right _ _
  · exact Int.le_trans (Int.min_le_left _ _) (Int.min_le_right _ _)

theorem defaults (ordered : cut < tMax) :
    window cut clock .default .default clampValid =
      ⟨point clock, point cut, clampValid⟩ := by
  have cap : cut ≤ min tMax (cut + 1) :=
    Int.le_min.mpr ⟨Int.le_of_lt ordered, by omega⟩
  simp [window, dimension, capSystem, point, Int.min_eq_left cap]

theorem clamp_after_cut {requested : Span} (nonempty : requested.nonempty) (future : cut < requested.lo) :
    capSystem cut requested = point cut := by
  simp [capSystem, nonempty, future]

theorem reversed_between (reversed : hi < lo) :
    dimension fallback (.between lo hi) = ⟨lo, lo⟩ := by
  simp [dimension, reversed]

theorem from_to :
    dimension fallback (.fromTo lo hi) = ⟨lo, max lo hi⟩ :=
  rfl

theorem chronon_floor_bounds (nanoseconds : Int) :
    1000 * (nanoseconds / 1000) ≤ nanoseconds ∧
      nanoseconds < 1000 * (nanoseconds / 1000 + 1) := by
  omega

def Covers (applied requested : Cut) : Prop :=
  applied.incarnation = requested.incarnation ∧ requested.through ≤ applied.through

theorem covers_reflexive (cut : Cut) : Covers cut cut := ⟨rfl, Nat.le_refl _⟩

theorem covers_transitive (later : Covers selected observed) (earlier : Covers observed prior) :
    Covers selected prior :=
  ⟨later.1.trans earlier.1, Nat.le_trans earlier.2 later.2⟩

def mergeTokens (left right : Cut) : Option Cut :=
  if left.incarnation = right.incarnation then
    some ⟨left.incarnation, max left.through right.through⟩
  else none

theorem covers_the_merge {left right : Cut} (compatible : left.incarnation = right.incarnation) :
    Covers applied ⟨left.incarnation, max left.through right.through⟩ ↔
      Covers applied left ∧ Covers applied right := by
  simp only [Covers, Nat.max_le]
  constructor
  · rintro ⟨same, l, r⟩
    exact ⟨⟨same, l⟩, ⟨same.trans compatible, r⟩⟩
  · rintro ⟨⟨same, l⟩, ⟨_, r⟩⟩
    exact ⟨same, l, r⟩

theorem covering_read_index_preserves_a_prior_installation {Replica : Type}
    {install probe : Replica → Prop} {installed sampled : Replica → Cut}
    (intersection : ∃ replica, install replica ∧ probe replica)
    (hasPrior : ∀ replica, install replica → Covers (installed replica) prior)
    (monotone : ∀ replica, probe replica → Covers (sampled replica) (installed replica))
    (dominates : ∀ replica, probe replica → Covers selected (sampled replica)) :
    Covers selected prior := by
  obtain ⟨replica, written, read⟩ := intersection
  exact covers_transitive (dominates replica read)
    (covers_transitive (monotone replica read) (hasPrior replica written))

theorem covering_read_preserves_recorded_prefix {Slot : Type} {earlier later : List Slot}
    {requested selected : Cut} (logGrowth : earlier <+: later)
    (recorded : requested.through ≤ earlier.length) (covered : Covers selected requested) :
    earlier.take requested.through <+: later.take selected.through := by
  obtain ⟨suffix, rfl⟩ := logGrowth
  rw [← List.take_append_of_le_length (l₂ := suffix) recorded]
  exact List.take_prefix_take_left covered.2

theorem handoffs_preserve_recorded_prefix {Slot : Type} (frontier : Nat → Cut)
    (records : Nat → List Slot) (handoffs : Nat)
    (installed : ∀ i < handoffs, Covers (frontier (i + 1)) (frontier i) ∧
      records i <+: records (i + 1))
    (recorded : ∀ i ≤ handoffs, (frontier i).through ≤ (records i).length) :
    Covers (frontier handoffs) (frontier 0) ∧
      (records 0).take (frontier 0).through <+: (records handoffs).take (frontier handoffs).through := by
  induction handoffs with
  | zero => exact ⟨covers_reflexive _, List.prefix_rfl⟩
  | succ previous ih =>
    obtain ⟨covered, grown⟩ := installed previous (Nat.lt_succ_self previous)
    have priorRecorded := fun i before => recorded i (Nat.le_trans before (Nat.le_succ previous))
    obtain ⟨fromStart, fromStartPrefix⟩ :=
      ih (fun i before => installed i (Nat.lt_succ_of_lt before)) priorRecorded
    exact ⟨covers_transitive covered fromStart,
      fromStartPrefix.trans (covering_read_preserves_recorded_prefix grown
        (priorRecorded previous (Nat.le_refl previous)) covered)⟩

theorem merge_tokens_covers {left right merged : Cut} (result : mergeTokens left right = some merged) :
    Covers applied merged ↔ Covers applied left ∧ Covers applied right := by
  by_cases same : left.incarnation = right.incarnation
  · simp only [mergeTokens, ite_eq_left same, Option.some.injEq] at result
    exact result ▸ covers_the_merge same
  · simp [mergeTokens, same] at result

theorem foreign_incarnation_refused {available requested : Cut}
    (foreign : available.incarnation ≠ requested.incarnation) : ¬ Covers available requested :=
  fun covered => foreign covered.1

namespace LegacyBasis

def coversPositions : List Int → List Int → Prop
  | [], [] => True
  | available :: rest, requested :: tail => requested ≤ available ∧ coversPositions rest tail
  | _, _ => False

def mergePositions (left right : List Int) : List Int := List.zipWith max left right

theorem covers_merged_positions (available left right : List Int) (sameCount : left.length = right.length) :
    coversPositions available (mergePositions left right) ↔
      coversPositions available left ∧ coversPositions available right := by
  induction left generalizing right available with
  | nil =>
    cases right with
    | nil => cases available <;> simp [mergePositions, coversPositions]
    | cons _ _ => simp at sameCount
  | cons l left inductionHypothesis =>
    cases right with
    | nil => simp at sameCount
    | cons r right =>
      cases available with
      | nil => simp [mergePositions, coversPositions]
      | cons a available =>
        have tails := inductionHypothesis available right (Nat.succ.inj sameCount)
        change (max l r ≤ a ∧ coversPositions available (mergePositions left right)) ↔
          (l ≤ a ∧ coversPositions available left) ∧ (r ≤ a ∧ coversPositions available right)
        rw [Int.max_le, tails]
        exact ⟨fun ⟨⟨lo, hi⟩, lhs, rhs⟩ => ⟨⟨lo, lhs⟩, ⟨hi, rhs⟩⟩,
          fun ⟨⟨lo, lhs⟩, hi, rhs⟩ => ⟨⟨lo, hi⟩, lhs, rhs⟩⟩

structure WireTime where
  seconds : Int
  nanos : Nat
  deriving DecidableEq

def epoch : WireTime := ⟨0, 0⟩

def encodeTime (time : Option WireTime) : WireTime := time.getD epoch

def decodeTime (wire : WireTime) : Option WireTime :=
  if wire = epoch then none else some wire

theorem round_trip_time (time : Option WireTime) :
    decodeTime (encodeTime time) = if time = some epoch then none else time := by
  cases time with
  | none => simp [encodeTime, decodeTime]
  | some time => by_cases zero : time = epoch <;> simp [encodeTime, decodeTime, zero]

theorem round_trip_time_basis (times : List (Option WireTime)) :
    (times.map encodeTime).map decodeTime =
      times.map (fun time => if time = some epoch then none else time) := by
  simp [List.map_map, Function.comp_def, round_trip_time]

theorem mergePositions_sound (xs ys : List Int) (aligned : xs.length = ys.length) :
    (mergePositions xs ys).length = xs.length := by
  simp [mergePositions, aligned]

theorem epoch_sound (t : WireTime) : decodeTime t = none ↔ t = epoch := by
  by_cases h : t = epoch <;> simp [decodeTime, h]

theorem encodeTime_sound {t : Option WireTime} :
    encodeTime t = epoch ↔ t = none ∨ t = some epoch := by
  cases t <;> simp [encodeTime]

theorem decodeTime_sound (wire : WireTime) : encodeTime (decodeTime wire) = wire := by
  by_cases same : wire = epoch <;> simp [decodeTime, encodeTime, same]

end LegacyBasis

theorem query_clock_sound (observed cut bound : Int) :
    query_clock observed cut ≤ bound ↔ observed ≤ bound ∧ cut ≤ bound := by
  unfold query_clock
  omega

theorem point_sound {p t : Int} : (point t).mem p ↔ p = t ∧ t < tMax := by
  simp only [point, Span.mem, Int.lt_min]
  constructor
  · rintro ⟨le, bounded, hi⟩
    exact ⟨Int.le_antisymm (Int.lt_add_one_iff.mp hi) le, Int.lt_of_le_of_lt le bounded⟩
  · rintro ⟨rfl, bounded⟩
    exact ⟨Int.le_refl _, bounded, by omega⟩

theorem dimension_sound (fallback lo hi p : Int) :
    (dimension fallback (.between lo hi)).mem p ↔ lo ≤ p ∧ p ≤ hi ∧ p < tMax := by
  simp only [dimension, Span.mem]
  split
  · rename_i reversed
    constructor
    · exact fun ⟨h, rest⟩ => False.elim (Int.not_lt_of_ge h rest)
    · exact fun ⟨h, rest, _⟩ => False.elim (Int.not_lt_of_ge (Int.le_trans h rest) reversed)
  · rw [Int.lt_min]
    constructor <;> rintro ⟨a, b, c⟩ <;> exact ⟨a, by omega, by omega⟩

theorem capSystem_sound (requested : Span) (cut : Int) :
    (capSystem cut requested).hi ≤ min tMax (cut + 1) := by
  unfold capSystem
  split
  · exact Int.le_refl _
  · exact Int.min_le_left ..

theorem systemWindowCap_sound (cut lo hi p : Int) (h : p < systemWindowCap cut lo hi) :
    p ≤ cut ∧ p < tMax := by
  have cap := Int.le_min.mp (capSystem_sound ⟨lo, hi⟩ cut)
  unfold systemWindowCap at h
  omega

theorem window_sound (cut clock : Int) (system valid : Sel) (clamp : Bool) (t : Int)
    (visible : (window cut clock system valid clamp).system.mem t) :
    t ≤ cut ∧ t < tMax := by
  have cap := Int.le_min.mp (capSystem_sound (dimension cut system) cut)
  simp only [window, Span.mem] at visible
  omega

/-- A common reading frontier exists exactly for mergeable tokens. -/
theorem mergeTokens_sound (left right : Cut) :
    (mergeTokens left right).isSome = true ↔ ∃ applied, Covers applied left ∧ Covers applied right := by
  constructor
  · intro h
    obtain ⟨m, hm⟩ := Option.isSome_iff_exists.mp h
    exact ⟨m, (merge_tokens_covers hm).mp (covers_reflexive _)⟩
  · rintro ⟨_, l, r⟩
    simp [mergeTokens, l.1.symm.trans r.1]

end RTDB.Core.Temporal
