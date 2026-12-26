import RTDB.Link.Generated
import RTDB.Query.TextScoring

namespace RTDB.Link.text_scoring

open RTDB.Query

theorem link_positive_average (bits : Nat) :
    positive_average bits ↔ Binary64.strictlyPositive bits := by
  exact (Binary64.strictlyPositive_iff bits).symm

theorem link_retained (requested available : Nat) :
    retained requested available = TextScoring.retainedSize requested available := by
  unfold retained TextScoring.retainedSize
  split <;> omega

theorem link_keeps_order (tied : Bool) (separated : Option Bool) :
    keeps_order tied separated ↔ TextScoring.pairSafe tied separated := by
  cases separated with
  | none => simp [keeps_order, TextScoring.pairSafe]
  | some above => cases above <;> simp [keeps_order, TextScoring.pairSafe]

theorem link_weighted (scores : Bool) (bits : Nat) :
    weighted scores bits = TextScoring.initial scores bits := by
  cases scores <;> simp [weighted, TextScoring.initial]

theorem link_known_or (found : Option Nat) (absent : Nat) :
    known_or found absent = TextScoring.expanded found absent := by
  cases found <;> simp [known_or, TextScoring.expanded]

theorem link_first_match (scores : Bool) :
    first_match scores = TextScoring.firstMatch scores := by
  cases scores <;> simp [first_match, TextScoring.firstMatch]

theorem link_increment (previous : Nat) (fits : previous ≤ 4294967295) :
    increment previous = TextScoring.occurrences previous 1 := by
  unfold increment counted TextScoring.occurrences
  split <;> omega

theorem link_term_index (term frequency : Nat) :
    term_index term frequency = TextScoring.slot term frequency := by
  simp [term_index, TextScoring.slot]

theorem link_nonzero_weight (bits : Nat) :
    nonzero_weight bits = TextScoring.contributing bits := by
  have zero : (bits = 0 ∨ bits = 9223372036854775808) ↔ Binary64.magnitude bits = 0 := by
    unfold Binary64.magnitude
    split <;> omega
  simp only [nonzero_weight, TextScoring.contributing, zero]

#print axioms link_positive_average
#print axioms link_retained
#print axioms link_keeps_order
#print axioms link_weighted
#print axioms link_known_or
#print axioms link_first_match
#print axioms link_increment
#print axioms link_term_index
#print axioms link_nonzero_weight

end RTDB.Link.text_scoring
