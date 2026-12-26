import RTDB.Query.Binary64

namespace RTDB.Query.TextScoring

def retainedSize (requested available : Nat) : Nat := min requested available

/-- Ties here mean identical scoring inputs. Distinct inputs need evidence of a strict gap. -/
def pairSafe (tied : Bool) (separated : Option Bool) : Prop :=
  tied = true ∨ separated = some true

theorem an_outsider_is_past_the_request {requested available index : Nat}
    (present : index < available) (outside : retainedSize requested available ≤ index) :
    requested ≤ index := by
  unfold retainedSize at outside
  omega

/-- The endpoints abstract an ordered score scale. Touching endpoints are insufficient. -/
theorem distinct_scores_stay_ordered {lower upper kept outsider : Nat}
    (safe : pairSafe false (some (decide (upper < lower))))
    (left : lower ≤ kept) (right : outsider ≤ upper) : outsider < kept := by
  simp [pairSafe] at safe
  omega

theorem missing_score_requires_identical_inputs (tied : Bool) :
    pairSafe tied none ↔ tied = true := by
  simp [pairSafe]

/-- Weight words are carried unchanged until the first floating point operation. -/
def initial (scores : Bool) (absent : Nat) : Nat := if scores then absent else 0

def expanded (found : Option Nat) (absent : Nat) : Nat := found.getD absent

def firstMatch (scores : Bool) : Option Nat := if scores then some 1 else none

/-- Count a batch of occurrences in one unsigned 32-bit term slot. -/
def occurrences (previous more : Nat) : Nat := min (previous + more) 4294967295

theorem split_occurrences (previous left right : Nat) :
    occurrences (occurrences previous left) right = occurrences previous (left + right) := by
  unfold occurrences
  omega

theorem first_count_agrees_with_expansion :
    some (occurrences 0 1) = firstMatch true := by
  rfl

def slot (term frequency : Nat) : Option Nat := if frequency = 0 then none else some term

def contributing (bits : Nat) : Option Nat :=
  if Binary64.magnitude bits = 0 then none else some bits

/-- An unseen expansion has the exact operand's initial weight when it starts a count.
An excluded token starts no count and its exact operand contributes nothing. -/
theorem first_occurrence (scores : Bool) (absent : Nat) :
    (firstMatch scores).bind (fun _ => contributing (expanded none absent)) =
      contributing (initial scores absent) := by
  cases scores <;> simp [firstMatch, initial, expanded, contributing, Binary64.magnitude]

/-- A published zero suppresses even a nonzero fallback. -/
theorem published_weight (bits absent : Nat) :
    contributing (expanded (some bits) absent) = some bits ↔ Binary64.magnitude bits ≠ 0 := by
  by_cases zero : Binary64.magnitude bits = 0 <;> simp [expanded, contributing, zero]

/-- An absent term never selects an index, even when a weight is available. -/
theorem selected_term (term frequency bits : Nat) :
    (slot term frequency).bind (fun _ => contributing bits) = some bits ↔
      frequency ≠ 0 ∧ Binary64.magnitude bits ≠ 0 := by
  by_cases zero : frequency = 0 <;> by_cases weight : Binary64.magnitude bits = 0 <;>
    simp [slot, contributing, zero, weight]

end RTDB.Query.TextScoring
