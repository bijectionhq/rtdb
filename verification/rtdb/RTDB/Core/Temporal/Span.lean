import RTDB.Core.History.Time

namespace RTDB.Core.Span

def mem (span : Span) (t : Int) : Prop := span.lo ≤ t ∧ t < span.hi

instance (span : Span) (t : Int) : Decidable (span.mem t) :=
  inferInstanceAs (Decidable (_ ∧ _))

def all : Span := ⟨tMin, tMax⟩

def nonempty (span : Span) : Bool := span.lo < span.hi

def inter (left right : Span) : Span :=
  let lo := max left.lo right.lo
  ⟨lo, max lo (min left.hi right.hi)⟩

theorem mem_inter {left right : Span} {t : Int} : (left.inter right).mem t ↔ left.mem t ∧ right.mem t := by
  change (max left.lo right.lo ≤ t ∧
    t < max (max left.lo right.lo) (min left.hi right.hi)) ↔
      (left.lo ≤ t ∧ t < left.hi) ∧ (right.lo ≤ t ∧ t < right.hi)
  by_cases ordered : max left.lo right.lo ≤ min left.hi right.hi
  · rw [Int.max_eq_right ordered, Int.max_le, Int.lt_min]
    constructor
    · rintro ⟨⟨startLeft, startRight⟩, ⟨endLeft, endRight⟩⟩
      exact ⟨⟨startLeft, endLeft⟩, ⟨startRight, endRight⟩⟩
    · rintro ⟨⟨startLeft, endLeft⟩, ⟨startRight, endRight⟩⟩
      exact ⟨⟨startLeft, startRight⟩, ⟨endLeft, endRight⟩⟩
  · rw [Int.max_eq_left (Int.le_of_not_le ordered)]
    constructor
    · rintro ⟨starts, ends⟩
      exact False.elim (Int.not_lt.mpr starts ends)
    · rintro ⟨⟨startLeft, endLeft⟩, ⟨startRight, endRight⟩⟩
      have starts := Int.max_le.mpr ⟨startLeft, startRight⟩
      have ends := Int.lt_min.mpr ⟨endLeft, endRight⟩
      exact False.elim (ordered (Int.le_trans starts (Int.le_of_lt ends)))

theorem half_open (span : Span) : ¬ span.mem span.hi := by
  simp [mem]

theorem empty (span : Span) (h : span.hi ≤ span.lo) : ¬ span.mem t := by
  intro included
  exact Int.not_lt.mpr (Int.le_trans h included.1) included.2

theorem adjacent (a b c t : Int) (ordered : a ≤ b ∧ b ≤ c) :
    (Span.mk a c).mem t ↔ (Span.mk a b).mem t ∨ (Span.mk b c).mem t := by
  change (a ≤ t ∧ t < c) ↔ (a ≤ t ∧ t < b) ∨ (b ≤ t ∧ t < c)
  omega

theorem all_mem : all.mem t ↔ Addressable t := Iff.rfl

end RTDB.Core.Span

namespace RTDB.Core.Temporal

structure Window where
  valid : Span
  system : Span
  clampValid : Bool
  deriving DecidableEq, Repr

structure Row (Key Value : Type) where
  iid : Key
  coord : Coord
  value : Value
  valid : Span
  system : Span
  deriving DecidableEq, Repr

def Row.time (row : Row Key Value) : Int := row.coord.t

def Row.ordinal (row : Row Key Value) : Nat := row.coord.ord

def project (window : Window) (row : Row Key Value) : Option (Row Key Value) :=
  let valid := row.valid.inter window.valid
  if valid.nonempty && (row.system.inter window.system).nonempty then
    some (if window.clampValid then { row with valid } else row)
  else none

end RTDB.Core.Temporal
