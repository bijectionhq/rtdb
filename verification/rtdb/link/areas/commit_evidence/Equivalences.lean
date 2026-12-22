import RTDB.Link.Generated
import RTDB.Log.CommitEvidence

/-! `history/src/writer_evidence/commit.rs` `attested`, the contract of `attests` in the dependency area `packet_cover`, is
Lean `RTDB.Log.CommitEvidence.attests`. `Claims.shown` is not linked: the Rust `shown` reads verified seals, and its contract
is stated over them. -/

namespace RTDB.Link.commit_evidence

open RTDB.Log

def standingOf : Bool → Standing
  | true => .Committed
  | false => .SignedOnly

theorem link_attested {C : Type} [Nonempty C] (signed : Option C) (shown : Bool) :
    attested signed shown = (CommitEvidence.attests signed shown).map standingOf := by
  cases signed <;> cases shown <;> simp [attested, CommitEvidence.attests, standingOf]

#print axioms link_attested

end RTDB.Link.commit_evidence
