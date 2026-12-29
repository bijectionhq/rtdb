import RTDB.Read.WireEvidence

namespace RTDB.Read.AdapterPage

inductive Fault where
  | opening
  | interval

def openingTime (head : Bool) (tables : Nat) (complete : Bool) (lo hi : Option Int) :
    Except Fault Unit :=
  if lo = none ∧ hi = none then .ok ()
  else if ¬ (head = true ∧ tables = 0 ∧ complete = true) then .error .opening
  else match hi with
    | none => .ok ()
    | some upper => match lo with
      | none => .error .interval
      | some lower => if lower ≤ upper then .ok () else .error .interval

theorem upper_requires_lower (lo : Option Int) (upper : Int) :
    openingTime true 0 true lo (some upper) = .ok () ↔
      ∃ lower, lo = some lower ∧ lower ≤ upper := by
  cases lo with
  | none => simp [openingTime]
  | some lower => by_cases h : lower ≤ upper <;> simp [openingTime, h]

def based (speculative : Bool) (head : Option Nat) (evidence : Bool) (position : Nat) : Prop :=
  if speculative then head = some position ∧ ¬ evidence = true else head = none

def answersEach (recorded unwitnessed : Bool) (asked answered : Nat) : Prop :=
  asked = answered ∧ WireEvidence.permitted unwitnessed recorded

def cutTime (position : Nat) (time : Int) : Option Int :=
  if position = 0 then none else some time

def continuesAt (same : Bool) (position : Nat) (time : Int) (told : Option Int) : Prop :=
  same = true ∧ told = cutTime position time

def mayStop (resumes membership ordered : Bool) : Prop :=
  resumes = true ∧ ordered = true ∧ membership = false

def unranked (resume metadata : Bool) : Prop := resume = false ∧ metadata = false

def fragment (hasSection rows ranked metadata : Bool) : Prop :=
  hasSection = true ∧ rows = false ∧ unranked ranked metadata

theorem speculative_head_unique {head : Option Nat} {evidence : Bool} {a b : Nat}
    (first : based true head evidence a) (second : based true head evidence b) :
    a = b ∧ evidence = false := by
  simp [based] at first second
  exact ⟨Option.some.inj (first.1.symm.trans second.1), first.2⟩

theorem continuation_without_time (position : Nat) (time : Int) :
    continuesAt true position time none ↔ position = 0 := by
  by_cases h : position = 0 <;> simp [continuesAt, cutTime, h]

def stands (other : Bool) (position cut : Nat) : Prop :=
  0 < position ∧ (other = true ∨ position ≤ cut)

def untouched (committed decided edited : Bool) : Prop :=
  committed = true ∧ decided = false ∧ edited = false

def asSent (sent : Option Bool) (isNull : Bool) : Prop := sent.getD isNull = true

inductive Order where
  | storage
  | unseen
  | keyed

def rowOrder (primary hidden : Bool) : Order :=
  if primary then .storage else if hidden then .unseen else .keyed

def visibleTies (same : Bool) (place start : Option Bool) : Prop :=
  same = true ∧ place ≠ some false ∧ start ≠ some false

def regionPrefix (cell : Nat) (place row : List UInt8) : Nat × List UInt8 × List UInt8 :=
  (cell, row, place)

def regionPosition (before beyond : Option Bool) : Prop :=
  before ≠ some true ∧ beyond ≠ some true

theorem local_row_at_cut {position cut : Nat} {decided edited : Bool}
    (present : stands false position cut) (original : untouched true decided edited) :
    0 < position ∧ position ≤ cut ∧ decided = false ∧ edited = false := by
  simp [stands] at present
  exact ⟨present.1, present.2, original.2⟩

theorem prefix_identity (a b : Nat) (p q i j : List UInt8) :
    regionPrefix a p i = regionPrefix b q j ↔ a = b ∧ i = j ∧ p = q := by
  simp [regionPrefix]

def pageLimit (asked : Option Nat) (ceiling : Nat) : Option Nat :=
  match asked with
  | none => if 0 < ceiling then some ceiling else none
  | some n => if 0 < n ∧ n ≤ ceiling then some n else none

def plain (same staged continued : Bool) : Prop :=
  same = true ∧ staged = false ∧ continued = false

def ofPage (database : Bool) (position requested : Nat) (table : Bool) : Prop :=
  database = true ∧ position = requested ∧ table = true

theorem accepted_limit {asked : Option Nat} {ceiling n : Nat}
    (accepted : pageLimit asked ceiling = some n) :
    0 < n ∧ n ≤ ceiling ∧ pageLimit (some n) ceiling = some n := by
  have bounds : 0 < n ∧ n ≤ ceiling := by
    cases asked with
    | none =>
      by_cases h : 0 < ceiling
      · simp [pageLimit, h] at accepted
        subst n
        exact ⟨h, Nat.le_refl _⟩
      · simp [pageLimit, h] at accepted
    | some bytes =>
      by_cases h : 0 < bytes ∧ bytes ≤ ceiling
      · simp [pageLimit, h] at accepted
        subst n
        exact h
      · simp [pageLimit, h] at accepted
  exact ⟨bounds.1, bounds.2, by simp [pageLimit, bounds]⟩

end RTDB.Read.AdapterPage
