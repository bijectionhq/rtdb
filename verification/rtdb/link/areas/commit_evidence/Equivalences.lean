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

theorem link_for_reply_spec {R : Type} [Nonempty R] (requested : Bool) (quorum standard : R) :
    for_reply_spec requested quorum standard = CommitEvidence.replyRequirement requested quorum standard := by
  cases requested <;> simp [for_reply_spec, CommitEvidence.replyRequirement]

theorem link_vote_path_spec {P : Type} [Nonempty P] (sameSegment sameBatch : Bool) (direct linked : P) :
    vote_path_spec sameSegment sameBatch direct linked = CommitEvidence.votePath sameSegment sameBatch direct linked := by
  cases sameSegment <;> cases sameBatch <;> rfl

theorem checked_vote_path {S : Type} (sameSegment sameBatch : Bool) (voted : S) (path : List S) :
    vote_path_spec sameSegment sameBatch [] [voted] = some path ↔
      sameSegment = true ∧ path = (if sameBatch then [] else [voted]) := by
  rw [link_vote_path_spec]
  exact CommitEvidence.vote_path_exact sameSegment sameBatch voted path

theorem quorum_exactly_when_requested {R : Type} [Nonempty R] (requested : Bool) {quorum standard : R}
    (distinct : standard ≠ quorum) :
    for_reply_spec requested quorum standard = quorum ↔ requested = true := by
  rw [link_for_reply_spec]
  exact CommitEvidence.quorum_required_iff requested distinct

#print axioms link_for_reply_spec
#print axioms link_vote_path_spec
#print axioms checked_vote_path
#print axioms quorum_exactly_when_requested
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
