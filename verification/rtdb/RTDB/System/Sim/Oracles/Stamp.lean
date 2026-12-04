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

structure WitnessMember where
  keeper : Nat
  zone : String
  deriving DecidableEq

structure KeeperTimeSample where
  member : WitnessMember
  cell : String
  nonce : Digest
  micros : Int

structure WitnessedTime where
  lowerMicros : Int
  upperMicros : Int
  acknowledgments : List (Nat × Int)
  samples : List KeeperTimeSample

structure WitnessObservation where
  cell : String
  nonce : Digest
  members : List WitnessMember
  reply : Option WitnessedTime

private def validWitness (observation : WitnessObservation) (reply : WitnessedTime) : Prop :=
  let samples := reply.samples
  (samples.map fun sample => sample.member.keeper).Nodup ∧
  2 ≤ (samples.map fun sample => sample.member.zone).eraseDups.length ∧
  reply.acknowledgments = samples.map (fun sample => (sample.member.keeper, sample.micros)) ∧
  (∀ sample ∈ samples, sample.member ∈ observation.members ∧
    sample.cell = observation.cell ∧ sample.nonce = observation.nonce ∧
    reply.lowerMicros ≤ sample.micros ∧ sample.micros ≤ reply.upperMicros) ∧
  (∃ sample ∈ samples, sample.micros = reply.lowerMicros) ∧
  (∃ sample ∈ samples, sample.micros = reply.upperMicros)

private instance (observation : WitnessObservation) (reply : WitnessedTime) :
    Decidable (validWitness observation reply) := by
  unfold validWitness
  infer_instance

private def witnessHolds (observation : WitnessObservation) : Prop :=
  match observation.reply with
  | none => True
  | some reply => validWitness observation reply

private instance (observation : WitnessObservation) : Decidable (witnessHolds observation) := by
  unfold witnessHolds
  cases observation.reply <;> infer_instance

/-- Observations carry the signed samples accepted by the keeper identity verifier for each call. -/
def signedKeeperWitness : Oracle (List WitnessObservation) where
  name := .stamp
  Holds := fun observations =>
    (observations.map fun observation => (observation.cell, observation.nonce)).Nodup ∧
    ∀ observation ∈ observations, witnessHolds observation
  check := fun observations =>
    decide (observations.map fun observation => (observation.cell, observation.nonce)).Nodup &&
    observations.all fun observation => decide (witnessHolds observation)
  decides := by
    intro observations
    simp only [Bool.and_eq_true, List.all_eq_true, decide_eq_true_eq]
  antecedent := fun observations => observations.any fun observation => observation.reply.isSome

private def keeperA : WitnessMember := ⟨1, "a"⟩
private def keeperB : WitnessMember := ⟨2, "b"⟩
private def sampleA : KeeperTimeSample := ⟨keeperA, "cell-a", digest 9, 90⟩
private def sampleB : KeeperTimeSample := ⟨keeperB, "cell-a", digest 9, 99⟩
private def signedTime : WitnessedTime := ⟨90, 99, [(1, 90), (2, 99)], [sampleA, sampleB]⟩
private def witnessRound : WitnessObservation := ⟨"cell-a", digest 9, [keeperA, keeperB], some signedTime⟩

example : signedKeeperWitness.check [witnessRound] = true := by decide

theorem keeper_witness_wrong_cell_rejected :
    signedKeeperWitness.check [{ witnessRound with cell := "cell-b" }] = false := by decide

theorem keeper_witness_wrong_nonce_rejected :
    signedKeeperWitness.check [{ witnessRound with nonce := digest 8 }] = false := by decide

theorem keeper_witness_reused_nonce_rejected :
    signedKeeperWitness.check [witnessRound, witnessRound] = false := by decide

theorem keeper_witness_unlisted_member_rejected :
    signedKeeperWitness.check [{ witnessRound with members := [keeperA] }] = false := by decide

theorem keeper_witness_same_zone_rejected :
    let sameZone : WitnessMember := ⟨2, "a"⟩
    let reply := { signedTime with samples := [sampleA, { sampleB with member := sameZone }] }
    signedKeeperWitness.check [{ witnessRound with members := [keeperA, sameZone], reply := some reply }] =
      false := by decide

theorem keeper_witness_repeated_keeper_rejected :
    let repeated : WitnessMember := ⟨1, "b"⟩
    let samples := [sampleA, { sampleB with member := repeated }]
    let reply := { signedTime with acknowledgments := [(1, 90), (1, 99)], samples := samples }
    signedKeeperWitness.check [{ witnessRound with members := [keeperA, repeated], reply := some reply }] =
      false := by decide

theorem keeper_witness_widened_interval_rejected :
    signedKeeperWitness.check [{ witnessRound with reply := some { signedTime with lowerMicros := 89 } }] =
      false := by decide

theorem keeper_witness_changed_acknowledgment_rejected :
    signedKeeperWitness.check [{ witnessRound with
      reply := some { signedTime with acknowledgments := [(1, 91), (2, 99)] } }] = false := by decide

example : signedKeeperWitness.antecedent [{ witnessRound with reply := none }] = false := by decide

end RTDB.System.Sim
