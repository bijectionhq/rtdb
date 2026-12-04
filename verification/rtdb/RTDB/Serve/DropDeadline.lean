import Std

namespace RTDB.Serve.DropDeadline

def maxMicros : Int := 9223372036854775807
def minMicros : Int := -9223372036854775808

def deadline (lower legalBound : Int) : Int := min maxMicros (lower + legalBound)

def record (before : Option Int) (lower legalBound : Int) : Option Int :=
  before.orElse (fun () => some (deadline lower legalBound))

theorem first_drop_records_its_witnessed_deadline (lower legalBound : Int) :
    record none lower legalBound = some (deadline lower legalBound) := rfl

theorem any_later_drop_returns_the_first_record (original lower legalBound : Int) :
    record (some original) lower legalBound = some original := rfl

theorem widening_the_drop_witness_can_only_advance_the_deadline {earlier later legalBound : Int}
    (widened : earlier ≤ later) : deadline earlier legalBound ≤ deadline later legalBound := by
  unfold deadline
  exact Int.le_min.mpr ⟨Int.min_le_left _ _, Int.le_trans (Int.min_le_right _ _) (by omega)⟩

structure DropProof where
  replyDeadline : Int
  proofDeadline : Int
  deriving DecidableEq

def dropped (stored : Option Int) : Option DropProof :=
  stored.map (fun due => ⟨due, due⟩)

theorem drop_evidence_uses_the_same_record_for_both_deadlines {stored : Option Int} {answer : DropProof}
    (answered : dropped stored = some answer) :
    stored = some answer.replyDeadline ∧ answer.proofDeadline = answer.replyDeadline := by
  cases stored with
  | none => simp [dropped] at answered
  | some due =>
      have equals : (⟨due, due⟩ : DropProof) = answer := by simpa [dropped] using answered
      subst answer
      exact ⟨rfl, rfl⟩

inductive Pass where
  | gone | remaining | deferred | failed
  deriving DecidableEq

def pagingFrom (stored margin : Int) : Int := max minMicros (stored - margin)

def withinMargin (stored margin : Int) (witnessUpper : Option Int) : Bool :=
  match witnessUpper with
  | none => true
  | some upper => decide (pagingFrom stored margin ≤ upper)

inductive DeadlineRead where
  | found (deadline : Int)
  | absent
  | unreadable

def judged (pass : Pass) (read : DeadlineRead) (margin : Int) (witnessUpper : Option Int) : Pass × Bool :=
  (pass, if pass = .gone then false else match read with
    | .found due => withinMargin due margin witnessUpper
    | .absent => false
    | .unreadable => true)

theorem judgement_preserves_the_pass (pass : Pass) (read : DeadlineRead) (margin : Int)
    (witnessUpper : Option Int) : (judged pass read margin witnessUpper).1 = pass := rfl

theorem gone_never_pages (read : DeadlineRead) (margin : Int) (witnessUpper : Option Int) :
    (judged .gone read margin witnessUpper).2 = false := by simp [judged]

theorem an_unfinished_pass_with_a_deadline_pages_at_its_margin {pass : Pass} (unfinished : pass ≠ .gone)
    (stored margin : Int) (witnessUpper : Option Int) :
    (judged pass (.found stored) margin witnessUpper).2 = true ↔
      witnessUpper = none ∨ ∃ upper, witnessUpper = some upper ∧ pagingFrom stored margin ≤ upper := by
  cases witnessUpper <;> simp [judged, unfinished, withinMargin]

theorem a_failed_register_read_pages_every_unfinished_outcome (pass : Pass) (margin : Int)
    (witnessUpper : Option Int) :
    (judged pass .unreadable margin witnessUpper).2 = true ↔ pass ≠ .gone := by
  by_cases gone : pass = .gone <;> simp [judged, gone]

theorem an_absent_drop_record_never_supplies_a_deadline (pass : Pass) (margin : Int)
    (witnessUpper : Option Int) : (judged pass .absent margin witnessUpper).2 = false := by
  by_cases gone : pass = .gone <;> simp [judged, gone]

theorem widening_the_disposal_witness_can_only_page_earlier {stored margin lower wider : Int}
    (widened : lower ≤ wider) (pages : withinMargin stored margin (some lower) = true) :
    withinMargin stored margin (some wider) = true := by
  have reached : pagingFrom stored margin ≤ lower := of_decide_eq_true pages
  exact decide_eq_true (Int.le_trans reached widened)

end RTDB.Serve.DropDeadline
