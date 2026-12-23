import Std

/-!
# A failed audit withdraws what earlier passes proved

Each pass of an erase leaves records: that it wrote, that its audit passed or failed, and which passes' records it had read
before it began. They carry no order in time that a reader could trust, so a proof counts by what its pass had read.

`a_failure_refutes_every_earlier_proof` is the reason. An audit that fails finds an erased row, so what an audit before it
said of all later times is false. `what_counts_is_refuted_by_no_audit` says that no audit refutes a walk that counts, and
`a_counting_walk_holds` that such a walk holds as long as every pass that wrote is on record.

`a_failure_withdraws_a_walk` and `a_failure_withdraws_every_audit` are the rule for both kinds of proof, and
`an_audit_that_read_every_failure_restores` shows that a failure holds no erase for ever.

`a_passed_audit_alone_proves_nothing` is the history of a reader that asks only whether some audit passed.
-/

namespace RTDB.Erase.FailedAudit

/-- Whether a pass stands against a proof: it owes an answer, and the proof does not give one. -/
def stands (owed answered : Bool) : Bool := owed && !answered

/-- What the records of one erase say of its passes. `read p q` says that `p` had read the records of `q` before it began,
or that both are one pass. -/
structure Records (Pass : Type) where
  failed : Pass → Prop
  wrote : Pass → Prop
  passed : Pass → Prop
  read : Pass → Pass → Prop

variable {Pass : Type}

/-- An audit that passed came after the pass `q`. -/
def Records.Answered (r : Records Pass) (q : Pass) : Prop := ∃ p, r.passed p ∧ r.read p q

/-- `Audits::reached`: an audit failed and nothing answers it. -/
def Records.Reached (r : Records Pass) : Prop := ∃ q, r.failed q ∧ ¬ r.Answered q

/-- The filter of `EraseEvidence::walks`: the walk of `p` answers each pass that failed or wrote. -/
def Records.WalkCounts (r : Records Pass) (p : Pass) : Prop :=
  r.passed p ∧ ∀ q, r.failed q ∨ r.wrote q → r.read p q

/-- When the passes audited and wrote, and when a root that somebody can read held an erased row. -/
structure World (r : Records Pass) where
  audited : Pass → Nat
  written : Pass → Nat
  reachable : Nat → Prop
  clean : ∀ p, r.passed p → ¬ reachable (audited p)
  found : ∀ q, r.failed q → reachable (audited q)
  after_failures : ∀ p q, r.read p q → r.failed q → audited q ≤ audited p
  after_writes : ∀ p q, r.read p q → r.wrote q → written q ≤ audited p

/-- **An audit that fails refutes what each audit before it said of the time after it.** -/
theorem a_failure_refutes_every_earlier_proof {r : Records Pass} (w : World r) {p q : Pass}
    (failed : r.failed q) (earlier : w.audited p ≤ w.audited q) :
    ¬ ∀ t, w.audited p ≤ t → ¬ w.reachable t :=
  fun held => held (w.audited q) earlier (w.found q failed)

/-- **No audit refutes a walk that counts.** Each one that failed came before it. -/
theorem what_counts_is_refuted_by_no_audit {r : Records Pass} (w : World r) {p : Pass} (counts : r.WalkCounts p) :
    ∀ q, r.failed q → w.audited q ≤ w.audited p :=
  fun q failed => w.after_failures p q (counts.2 q (Or.inl failed)) failed

/-- **A walk that counts holds from its audit on**, where only a pass on record can bring an erased row back (`stays`). -/
theorem a_counting_walk_holds {r : Records Pass} (w : World r) {p : Pass} (counts : r.WalkCounts p)
    (stays : ∀ s t, s ≤ t → ¬ w.reachable s → w.reachable t → ∃ q, r.wrote q ∧ s < w.written q) :
    ∀ t, w.audited p ≤ t → ¬ w.reachable t := by
  intro t later back
  obtain ⟨q, wrote, past⟩ := stays (w.audited p) t later (w.clean p counts.1) back
  have before := w.after_writes p q (counts.2 q (Or.inr wrote)) wrote
  omega

/-- **A failure that a walk had not read takes the walk back.** -/
theorem a_failure_withdraws_a_walk {r : Records Pass} {p q : Pass} (failed : r.failed q) (unread : ¬ r.read p q) :
    ¬ r.WalkCounts p :=
  fun counts => unread (counts.2 q (Or.inl failed))

/-- **A failure that no passed audit had read takes every audit back.** -/
theorem a_failure_withdraws_every_audit {r : Records Pass} {q : Pass} (failed : r.failed q)
    (unread : ∀ p, r.passed p → ¬ r.read p q) : r.Reached :=
  ⟨q, failed, fun ⟨p, passed, read⟩ => unread p passed read⟩

/-- **An audit that passes after it read every failure restores the proof.** -/
theorem an_audit_that_read_every_failure_restores {r : Records Pass} {p : Pass} (passed : r.passed p)
    (read : ∀ q, r.failed q → r.read p q) : ¬ r.Reached :=
  fun ⟨q, failed, unanswered⟩ => unanswered ⟨p, passed, read q failed⟩

/-- Where nothing is reached, some audit that passed came after each one that failed. -/
theorem a_passed_audit_follows_each_failure {r : Records Pass} (w : World r) (settled : ¬ r.Reached) {q : Pass}
    (failed : r.failed q) : ∃ p, r.passed p ∧ w.audited q ≤ w.audited p := by
  apply Classical.byContradiction
  intro alone
  exact settled ⟨q, failed, fun ⟨p, passed, read⟩ => alone ⟨p, passed, w.after_failures p q read failed⟩⟩

/-- `Audits::reached` over the answers of a decision for each pass. -/
theorem reached_iff (r : Records Pass) (failed answered : Pass → Bool) (says_failed : ∀ q, failed q = true ↔ r.failed q)
    (says_answered : ∀ q, answered q = true ↔ r.Answered q) :
    (∃ q, stands (failed q) (answered q) = true) ↔ r.Reached := by
  constructor
  · intro ⟨q, held⟩
    simp [stands] at held
    refine ⟨q, (says_failed q).1 held.1, fun yes => ?_⟩
    have other := (says_answered q).2 yes
    simp [held.2] at other
  · intro ⟨q, fails, unanswered⟩
    refine ⟨q, ?_⟩
    have missing : answered q = false := by
      cases same : answered q with
      | false => rfl
      | true => exact absurd ((says_answered q).1 same) unanswered
    simp [stands, (says_failed q).2 fails, missing]

/-- The filter of walks over the answers of a decision for each pass. -/
theorem walk_counts_iff (r : Records Pass) (p : Pass) (owes named : Pass → Bool)
    (says_owes : ∀ q, owes q = true ↔ (r.failed q ∨ r.wrote q)) (says_named : ∀ q, named q = true ↔ r.read p q) :
    (∀ q, stands (owes q) (named q) = false) ↔ ∀ q, r.failed q ∨ r.wrote q → r.read p q := by
  constructor
  · intro free q owed
    have held := free q
    simp [stands, (says_owes q).2 owed] at held
    exact (says_named q).1 held
  · intro all q
    cases owed : owes q with
    | false => simp [stands]
    | true =>
      have read := (says_named q).2 (all q ((says_owes q).1 owed))
      simp [stands, read]

/-- Pass 1 passed its audit. Pass 2 read none of its records, and its audit failed. -/
def refuted : Records Nat where
  failed q := q = 2
  wrote _ := False
  passed p := p = 1
  read p q := p = q

/-- **That some audit passed proves nothing.** A reader that asks only this settles the erase over the row that pass 2
found, and takes the walk of pass 1 for a proof. -/
theorem a_passed_audit_alone_proves_nothing :
    (∃ p, refuted.passed p) ∧ refuted.Reached ∧ ¬ refuted.WalkCounts 1 := by
  refine ⟨⟨1, show (1 : Nat) = 1 from rfl⟩, ⟨2, show (2 : Nat) = 2 from rfl, ?_⟩, ?_⟩
  · intro ⟨p, passed, read⟩
    have one : p = 1 := passed
    have two : p = 2 := read
    omega
  · intro counts
    have same : (1 : Nat) = 2 := counts.2 2 (Or.inl (show (2 : Nat) = 2 from rfl))
    omega

end RTDB.Erase.FailedAudit
