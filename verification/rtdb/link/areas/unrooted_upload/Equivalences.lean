import RTDB.Link.Generated
import RTDB.Erase.Unrooted

namespace RTDB.Link.unrooted_upload

open RTDB.Erase

theorem link_reader_takes (birth pinned : Bool) (owner reader : Nat) (published : Bool) :
    reader_takes birth pinned owner reader published ↔ Unrooted.readerTakes birth pinned owner reader published := by
  simp [reader_takes, Unrooted.readerTakes, or_assoc]

theorem link_still_published (observed registered : Nat) (published : Bool) :
    still_published observed registered published ↔ Unrooted.stillPublished observed registered published := by
  simp [still_published, Unrooted.stillPublished]

theorem link_over (epoch registered : Nat) (lapsed : Bool) :
    over epoch registered lapsed ↔ Unrooted.ended epoch registered lapsed := by
  simp [over, Unrooted.ended]

theorem link_waiting (epoch registered : Nat) (lapsed : Bool) :
    waiting epoch registered lapsed ↔ Unrooted.eligible epoch registered lapsed := by
  simp [waiting, Unrooted.eligible, link_over]

theorem link_revisit_at (told : Bool) (due later : Int) :
    revisit_at told due later = Unrooted.revisit told due later := by
  cases told <;> simp [revisit_at, Unrooted.revisit]

theorem link_sooner (held : Option Int) (candidate : Int) :
    sooner held candidate = Unrooted.earlier held candidate := by
  cases held with
  | none =>
    unfold sooner Unrooted.earlier
    dsimp only [Option.getD]
    rw [Int.min_eq_left (by omega : candidate ≤ candidate)]
  | some held =>
    unfold sooner Unrooted.earlier
    dsimp only [Option.getD]
    by_cases h : held ≤ candidate
    · rw [ite_eq_left h, Int.min_eq_left h]
    · rw [ite_eq_right h, Int.min_eq_right (by omega : candidate ≤ held)]

#print axioms link_reader_takes
#print axioms link_still_published
#print axioms link_over
#print axioms link_waiting
#print axioms link_revisit_at
#print axioms link_sooner

end RTDB.Link.unrooted_upload
