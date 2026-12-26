import Std
import RTDB.Reclaim.Kernel

namespace RTDB.Serve.DropDeadline

def maxMicros : Int := 9223372036854775807
def minMicros : Int := -9223372036854775808

/-- The configured bound is already rounded up to whole microseconds by the clock.
An unrepresentable first promise refuses the drop. A later order keeps the original promise. -/
def deadline (lower : Int) (legalBound : Nat) : Option Int :=
  if minMicros ≤ lower ∧ lower + legalBound ≤ maxMicros then some (lower + legalBound) else none

def record (before : Option Int) (lower : Int) (legalBound : Nat) : Option Int :=
  before.orElse (fun () => deadline lower legalBound)

theorem first_drop_records_its_witnessed_deadline (lower : Int) (legalBound : Nat) :
    record none lower legalBound = deadline lower legalBound := rfl

theorem any_later_drop_returns_the_first_record (original lower : Int) (legalBound : Nat) :
    record (some original) lower legalBound = some original := rfl

theorem a_deadline_beyond_the_range_records_nothing {lower : Int} {bound : Nat}
    (outside : maxMicros < lower + bound) : record none lower bound = none := by
  rw [first_drop_records_its_witnessed_deadline]
  have impossible : ¬ lower + bound ≤ maxMicros := by omega
  simp [deadline, impossible]

theorem widening_the_drop_witness_can_only_advance_the_deadline {earlier later first second : Int}
    {bound longer : Nat} (widened : earlier ≤ later) (extended : bound ≤ longer)
    (a : deadline earlier bound = some first) (b : deadline later longer = some second) :
    first ≤ second := by
  unfold deadline at a b
  split at a
  · split at b
    · have ha := Option.some.inj a
      have hb := Option.some.inj b
      omega
    · contradiction
  · contradiction

/-! A fresh drop: the issuer supplies a statement, the database supplies the
authenticated predecessor line, current restore, suspension and fork origin.
Writer epoch, quarantine and counter checks have already succeeded here.
The truth of an issuer's external clearance remains an explicit premise. -/
inductive Authority where
  | noneStands (database position : Nat) (fence : Option Nat)
  | released (digest : Nat) (fence : Option Nat)
  | targetOnly
  | parentEnd (parent position : Nat)
  deriving DecidableEq

structure Statement where
  dropped : Nat
  listed : Nat
  restore : Option Nat
  decision : Authority

structure Head where
  database : Nat
  predecessors : List Nat
  restore : Option Nat
  fence : Option Nat
  barred : Bool
  parent : Option Nat

def overFence (head : Head) (told read : Option Nat) : Prop :=
  RTDB.Reclaim.Kernel.dropFence told read head.fence head.barred = true

def justified (head : Head) : Authority → Prop
  | .targetOnly => True
  | .parentEnd parent _ => head.parent = some parent
  | .released _ told => overFence head told none
  | .noneStands db pos told => overFence head told (if db = head.database then some pos else none)

def admits (head : Head) (s : Statement) : Prop :=
  s.dropped = head.database ∧ (s.listed = head.database ∨ s.listed ∈ head.predecessors) ∧
  s.restore = head.restore ∧ justified head s.decision

/-- Only authority over a register can supply a ruling for the family.
An end in the parent has to be checked as evidence for one fork instead. -/
def familyRuling : Authority → Prop
  | .noneStands .. | .released .. => True
  | .targetOnly | .parentEnd .. => False

theorem admitted_scope {head : Head} {s : Statement} (yes : admits head s) :
    s.dropped = head.database ∧ s.restore = head.restore ∧
    (s.listed = head.database ∨ s.listed ∈ head.predecessors) :=
  ⟨yes.1, yes.2.2.1, yes.2.1⟩

theorem an_end_names_the_origin {head : Head} {s : Statement} {parent pos : Nat}
    (yes : admits head s) (ended : s.decision = .parentEnd parent pos) :
    head.parent = some parent ∧ ¬ familyRuling s.decision := by
  have bound := yes.2.2.2
  rw [ended] at bound ⊢
  exact ⟨bound, fun impossible => impossible⟩

theorem a_target_only_order_never_clears_the_family : ¬ familyRuling .targetOnly :=
  fun impossible => impossible

theorem a_read_of_the_target_reaches_its_fence {head : Head} {s : Statement} {pos cut : Nat}
    (yes : admits head s) (read : s.decision = .noneStands head.database pos (some cut)) :
    head.fence = some cut ∧ cut ≤ pos := by
  have bound := yes.2.2.2
  rw [read] at bound
  cases h : head.fence with
  | none => simp [justified, overFence, h, RTDB.Reclaim.Kernel.dropFence] at bound
  | some held =>
      have facts : cut = held ∧ cut ≤ pos := by
        simpa [justified, overFence, h, RTDB.Reclaim.Kernel.dropFence] using bound
      exact ⟨congrArg some facts.1.symm, facts.2⟩

theorem a_different_register_has_its_own_positions (head : Head) (db pos cut : Nat)
    (other : db ≠ head.database) :
    justified head (.noneStands db pos (some cut)) ↔ head.fence = some cut := by
  cases h : head.fence <;> simp [justified, overFence, other, h, RTDB.Reclaim.Kernel.dropFence, eq_comm]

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
