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

def query_clock (observed : Int) (explicit : Option Int) (cut : Int) : Int :=
  max (explicit.getD observed) cut

theorem query_clock_ge_cut : cut ≤ query_clock observed explicit cut :=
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

end RTDB.Core.Temporal
