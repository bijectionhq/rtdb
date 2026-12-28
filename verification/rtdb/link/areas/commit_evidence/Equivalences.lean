import RTDB.Link.Generated
import RTDB.Log.CommitEvidence

/-! The commit proof checks the optional path before verification and the signed frame identity afterwards.
`attested` describes the standing of a signed decision.
`Claims.shown` remains separate because the Rust contract reads verified seals. -/

namespace RTDB.Link.commit_evidence

open RTDB.Log

theorem link_admits_envelope_spec (envelope : Option (Nat × Nat)) (pathKind : Nat) :
    admits_envelope_spec envelope pathKind ↔ CommitEvidence.admitsEnvelope envelope pathKind := by
  rcases envelope with _ | ⟨kind, size⟩ <;> simp [admits_envelope_spec, CommitEvidence.admitsEnvelope]

theorem link_matches_frame_spec (actual expected : Vector UInt8 16 × Nat × Vector UInt8 32) :
    matches_frame_spec actual expected ↔ CommitEvidence.matchesFrame actual expected := by
  simp [matches_frame_spec, CommitEvidence.matchesFrame]

#print axioms link_admits_envelope_spec
#print axioms link_matches_frame_spec

def standingOf : Bool → Standing
  | true => .Committed
  | false => .SignedOnly

theorem link_attested {C : Type} [Nonempty C] (signed : Option C) (shown : Bool) :
    attested signed shown = (CommitEvidence.attests signed shown).map standingOf := by
  cases signed <;> cases shown <;> simp [attested, CommitEvidence.attests, standingOf]

#print axioms link_attested

end RTDB.Link.commit_evidence
