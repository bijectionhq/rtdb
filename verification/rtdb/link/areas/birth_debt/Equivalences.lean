import RTDB.Link.Generated
import RTDB.System.Multi.RecoveredImage

/-! `writer/src/pipeline/fork/owed_step.rs` `stands`, by which Verus area `birth_debt` says what a root owes, is membership in
Lean `RecoveredImage.outstanding`. Production holds the version of the first resolution where Lean holds the ledger. -/

namespace RTDB.Link.birth_debt

open RTDB.System.Multi.RecoveredImage (Closure Ledger pays outstanding)

/-- `first` is the version of the first entry by which `db` resolved the debt. -/
def FirstPaid (db : Nat) (ledger : Ledger) (debt : Closure) (first : Option Nat) : Prop :=
  ∀ through, ledger.entries.any (pays db through ledger debt) = true ↔ ∃ version, first = some version ∧ version ≤ through

theorem link_stands {db : Nat} {ledger : Ledger} {debt : Closure} {first : Option Nat}
    (paid : FirstPaid db ledger debt first) (through : Nat) :
    stands first through ↔ ledger.entries.any (pays db through ledger debt) = false := by
  rw [← Bool.not_eq_true, paid through]
  cases first <;> simp [stands]

theorem link_outstanding {db : Nat} {ledger : Ledger} {debt : Closure} {birth : List Closure} {first : Option Nat}
    (owed : debt ∈ birth) (paid : FirstPaid db ledger debt first) (through : Nat) :
    stands first through ↔ debt ∈ outstanding db through ledger birth := by
  rw [link_stands paid through, outstanding, List.mem_filter]
  cases ledger.entries.any (pays db through ledger debt) <;> simp [owed]

#print axioms link_stands
#print axioms link_outstanding

end RTDB.Link.birth_debt
