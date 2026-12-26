import Std

set_option autoImplicit false

namespace RTDB.Read.PlaceCensus

inductive TableChoice (T : Type) where
  | unknown
  | restricted
  | read (table : T)

def selectTable {T : Type} (found : Option (T × Bool)) (whole : Bool) : TableChoice T :=
  match found with
  | some (table, false) => if whole then .read table else .restricted
  | _ => .unknown

theorem a_complete_census_reads_only_the_live_declaration {T : Type}
    (found : Option (T × Bool)) (whole : Bool) (table : T) :
    selectTable found whole = .read table ↔ found = some (table, false) ∧ whole = true := by
  rcases found with _ | ⟨entry, dropped⟩
  · simp [selectTable]
  · cases dropped <;> cases whole <;> simp [selectTable]

def retainedPin {P : Type} (pin : Option (Int × P)) (floor : Int) : Option P :=
  match pin with
  | none => none
  | some (time, held) => if floor ≤ time then some held else none

theorem a_rising_floor_cannot_restore_an_enrollment {P : Type} (pin : Option (Int × P))
    (before after : Int) (rising : before ≤ after) (gone : retainedPin pin before = none) :
    retainedPin pin after = none := by
  rcases pin with _ | ⟨time, held⟩
  · rfl
  · by_cases kept : after ≤ time
    · simp [retainedPin, Int.le_trans rising kept] at gone
    · simp [retainedPin, kept]

def dataTag (present : Bool) : UInt8 := if present then 1 else 0

def timeWord (time : Int) : Nat := (time % ↑((2 : Nat) ^ 64)).toNat

theorem data_tag_reveals_presence (present : Bool) : dataTag present = 1 ↔ present = true := by
  cases present <;> decide

theorem signed_time_survives_the_stamp {time : Int} (lo : -(2^63) ≤ time) (hi : time < 2^63) :
    (if timeWord time < 2^63 then (timeWord time : Int) else (timeWord time : Int) - 2^64) = time := by
  change -9223372036854775808 ≤ time at lo
  change time < 9223372036854775808 at hi
  change (if (time % 18446744073709551616).toNat < 9223372036854775808 then
    ((time % 18446744073709551616).toNat : Int) else
    ((time % 18446744073709551616).toNat : Int) - 18446744073709551616) = time
  split <;> omega

#print axioms data_tag_reveals_presence
#print axioms signed_time_survives_the_stamp

def capTag : Option Bool → UInt8
  | none => 0
  | some false => 1
  | some true => 2

theorem distinct_cap_shapes_have_distinct_tags (left right : Option Bool)
    (same : capTag left = capTag right) : left = right := by
  rcases left with _ | (_ | _) <;> rcases right with _ | (_ | _) <;> revert same <;> decide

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
