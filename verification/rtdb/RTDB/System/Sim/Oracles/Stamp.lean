import RTDB.Core.History
import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

open RTDB.Core (Digest)

structure StampSigner where
  keeper : Nat
  key : Digest
  deriving DecidableEq

structure VerifiedAnchorRoster where
  journal : Nat
  rosterAt : Nat
  members : List StampSigner

structure AcceptedStamp where
  roster : VerifiedAnchorRoster
  challenge : Digest
  signers : List StampSigner
  lowerMicros : Int
  upperMicros : Int

inductive StampAnswer where
  | refused
  | accepted (evidence : AcceptedStamp)

structure StampObservation where
  requestedChallenge : Digest
  answer : StampAnswer

private def enrolled (roster : VerifiedAnchorRoster) (signers : List StampSigner) : Prop :=
  ∀ signer ∈ signers, signer ∈ roster.members

private def evidenceCheck (anchors : List Nat) (requested : Digest) (stamp : AcceptedStamp) : Bool :=
  decide (stamp.roster.journal ∈ anchors ∧ stamp.challenge = requested ∧ stamp.lowerMicros ≤ stamp.upperMicros ∧
    stamp.roster.members.length / 2 < stamp.signers.length ∧
    (stamp.signers.map StampSigner.keeper).Nodup ∧ (stamp.signers.map StampSigner.key).Nodup) &&
  stamp.signers.all fun signer => decide (signer ∈ stamp.roster.members)

private def acceptableEvidence (anchors : List Nat) (requested : Digest) (stamp : AcceptedStamp) : Prop :=
  (stamp.roster.journal ∈ anchors ∧ stamp.challenge = requested ∧ stamp.lowerMicros ≤ stamp.upperMicros ∧
    stamp.roster.members.length / 2 < stamp.signers.length ∧
    (stamp.signers.map StampSigner.keeper).Nodup ∧ (stamp.signers.map StampSigner.key).Nodup) ∧
  enrolled stamp.roster stamp.signers

private theorem evidenceCheck_iff (anchors : List Nat) (requested : Digest) (stamp : AcceptedStamp) :
    evidenceCheck anchors requested stamp = true ↔ acceptableEvidence anchors requested stamp := by
  simp only [evidenceCheck, acceptableEvidence, enrolled, Bool.and_eq_true, List.all_eq_true, decide_eq_true_eq]

private def checkStamp (anchors : List Nat) (observation : StampObservation) : Bool :=
  match observation.answer with
  | .refused => true
  | .accepted evidence => evidenceCheck anchors observation.requestedChallenge evidence

private def holdsFor (anchors : List Nat) (observation : StampObservation) : Prop :=
  match observation.answer with
  | .refused => True
  | .accepted evidence => acceptableEvidence anchors observation.requestedChallenge evidence

private theorem checkStamp_iff (anchors : List Nat) (observation : StampObservation) :
    checkStamp anchors observation = true ↔ holdsFor anchors observation := by
  cases answer : observation.answer <;> simp [checkStamp, holdsFor, answer, evidenceCheck_iff]

def signedTimeQuorum (anchors : List Nat) : Oracle (List StampObservation) where
  name := .stamp
  Holds := fun observations => (observations.map StampObservation.requestedChallenge).Nodup ∧
    ∀ observation ∈ observations, holdsFor anchors observation
  check := fun observations => decide (observations.map StampObservation.requestedChallenge).Nodup &&
    observations.all (checkStamp anchors)
  decides := by
    intro observations
    simp only [Bool.and_eq_true, decide_eq_true_eq, List.all_eq_true, checkStamp_iff]
  antecedent := fun observations => observations.any fun observation =>
    match observation.answer with
    | .refused => false
    | .accepted _ => true

private def digest (byte : UInt8) : Digest := Vector.replicate 32 byte
private def member (id : Nat) (byte : UInt8) : StampSigner := ⟨id, digest byte⟩
private def roster : VerifiedAnchorRoster := ⟨7, 42, [member 0 1, member 1 2, member 2 3]⟩
private def observed : AcceptedStamp := ⟨roster, digest 9, [member 0 1, member 2 3], 90, 99⟩

example : (signedTimeQuorum [7]).check [⟨digest 9, .accepted observed⟩] = true := by decide

theorem wrong_stamp_challenge_rejected :
    (signedTimeQuorum [7]).check [⟨digest 8, .accepted observed⟩] = false := by decide

theorem reused_stamp_challenge_rejected :
    (signedTimeQuorum [7]).check [⟨digest 9, .accepted observed⟩, ⟨digest 9, .accepted observed⟩]
      = false := by decide

theorem outside_anchor_set_rejected :
    (signedTimeQuorum [8]).check [⟨digest 9, .accepted observed⟩] = false := by decide

theorem too_few_stamp_signers_rejected : (signedTimeQuorum [7]).check
    [⟨digest 9, .accepted { observed with signers := [member 0 1] }⟩] = false := by decide

theorem repeated_stamp_signer_rejected : (signedTimeQuorum [7]).check
    [⟨digest 9, .accepted { observed with signers := [member 0 1, member 0 1] }⟩] = false := by decide

end RTDB.System.Sim
