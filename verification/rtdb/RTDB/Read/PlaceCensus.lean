import Std

set_option autoImplicit false

namespace RTDB.Read.PlaceCensus

inductive Evidence (H K : Type) where
  | invalid
  | range (hold : H) (through : Option K)
  | continuation (after : K)
  | whole

def pageEnd {H K : Type} (hold : Option H) (more : Bool) (last : Option K) : Evidence H K :=
  match hold, more, last with
  | _, true, none => .invalid
  | some h, true, some k => .range h (some k)
  | some h, false, _ => .range h none
  | none, true, some k => .continuation k
  | none, false, _ => .whole

theorem held_evidence_uses_the_emitted_key {H K : Type} (h : H) (more : Bool) (k : K) :
    pageEnd (some h) more (some k) = .range h (if more then some k else none) := by
  cases more <;> rfl

theorem whole_only_at_plain_end {H K : Type} (hold : Option H) (more : Bool) (last : Option K) :
    pageEnd hold more last = .whole ↔ hold = none ∧ more = false := by
  cases hold <;> cases more <;> cases last <;> simp [pageEnd]

/-- A retained cursor identifies one timed cut and one inventory. -/
def retained (cut context : Bool) : Prop := cut = true ∧ context = true

/-- No part of the future traversal can precede the lower bound of its hold. -/
def heldCut (lower current : Nat) : Prop :=
  ∀ page : Nat, current ≤ page → lower ≤ page

/-- A named enrollment permits advancing to a later cut of the same database. -/
def held (database : Bool) (previous current : Nat) (context : Bool) : Prop :=
  database = true ∧ previous ≤ current ∧ context = true

/-- The sealed range must remain inside the enrollment and publication bounds. -/
def admissible (enrollment : Bool) (lower witness upper : Nat) (table : Bool) : Prop :=
  enrollment = true ∧ lower ≤ witness ∧ witness ≤ upper ∧ table = true

/-- All indices of the requested page lie within the budget. -/
def pageFits (requested capacity : Nat) : Prop :=
  ∀ i : Nat, i < requested → i < capacity

/-- A continuation carries a nonempty key inside the key budget. -/
def namesPlace (length capacity : Nat) : Prop :=
  0 < length ∧ pageFits length capacity

/-- Every version protected by the hold remains available. -/
def kept (lower floor : Nat) : Prop :=
  ∀ v : Nat, lower ≤ v → floor ≤ v

/-- A continuation adds at least one byte to the header and fits the token budget. -/
theorem cursor_bounds (header length capacity : Nat) (valid : namesPlace length capacity) :
    header < header + length ∧ header + length ≤ header + capacity := by
  have nonempty := valid.1
  have last := valid.2 capacity
  omega

/-- A smaller page cannot require an index outside the original budget. -/
theorem smaller_page (requested capacity smaller : Nat)
    (fits : pageFits requested capacity) (reduced : smaller ≤ requested) :
    pageFits smaller capacity :=
  fun i hi => fits i (Nat.lt_of_lt_of_le hi reduced)

theorem held_page_retained (lower floor first page : Nat) (database context : Bool)
    (live : kept lower floor) (start : heldCut lower first)
    (resume : held database first page context) :
    floor ≤ page :=
  live page (start page resume.2.1)

theorem admitted_witness_retained (lower floor witness upper : Nat) (enrollment table : Bool)
    (live : kept lower floor) (accepted : admissible enrollment lower witness upper table) :
    floor ≤ witness :=
  live witness accepted.2.1

/-- Regardless of the traversal mode, resuming after a context change is impossible. -/
theorem context_preserved (cut database context : Bool) (previous current : Nat)
    (accepted : retained cut context ∨ held database previous current context) :
    context = true := by
  rcases accepted with plain | named
  · exact plain.2
  · exact named.2.2

/-- Given unchanged table and enrollment evidence at publication, an intermediate page
between an admitted witness and the predecessor is also inside the hold. -/
theorem intermediate_page (enrollment database context table : Bool) (lower first page upper : Nat)
    (valid : admissible enrollment lower first upper table)
    (advance : held database first page context) (bounded : page ≤ upper) :
    admissible enrollment lower page upper table :=
  ⟨valid.1, Nat.le_trans valid.2.1 advance.2.1, bounded, valid.2.2.2⟩

end RTDB.Read.PlaceCensus
