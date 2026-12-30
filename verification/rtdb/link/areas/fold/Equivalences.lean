import RTDB.Core.Fold
import RTDB.Link.Generated
import RTDB.Log.Port
import RTDB.Log.ReplayOrder
import RTDB.Read.Ack
import RTDB.Recovery.Cover
import RTDB.Read.Readiness
import RTDB.Recovery.Tail
import RTDB.System.Multi.PublicationStep
import RTDB.System.Multi.NativeOpening

namespace RTDB.Link.fold

theorem link_may_acknowledge (position durable applied : Nat) (readback : Bool) :
    may_acknowledge position durable applied readback ↔
      RTDB.Read.Ack.mayAcknowledge position durable applied readback = true := by
  simp [may_acknowledge, RTDB.Read.Ack.mayAcknowledge, and_assoc]


def tagReadiness : RTDB.Recovery.Readiness.Verdict → Nat
  | .regressed => 0
  | .writable _ => 1
  | .fresh _ => 2
  | .replaying _ _ => 3
  | .atCut _ => 4

theorem link_readiness_code
    (cut head : Nat) (linearizable : Bool) (sealedMine : Option Nat) (target : Nat) (writer : Bool) :
    readiness_code cut head linearizable sealedMine target writer =
      tagReadiness (RTDB.Recovery.Readiness.readiness cut head linearizable sealedMine target writer) := by
  simp [readiness_code, RTDB.Recovery.Readiness.readiness, tagReadiness]
  split <;> (try split) <;> (try split) <;> (try split) <;> simp_all

/-! The replay reader of `rtdb-tx` `replay::replay_order` against
`RTDB.Log.ReplayOrder`. Inputs are `u64`, hence the bounds. -/

theorem link_following (head : Nat) :
    following head = RTDB.Log.ReplayOrder.following head := by
  unfold following RTDB.Log.ReplayOrder.following
  have cast : ((head : Int) + 1) = ((head + 1 : Nat) : Int) := by omega
  rw [cast]
  split
  · rw [clipUnsigned_nat 64 _ (by omega)]
  · rfl

theorem link_resume (applied target : Nat) (recorded : Bool) (bounded : target < 2 ^ 64) :
    resume applied target recorded = RTDB.Recovery.Tail.resume applied target recorded := by
  unfold resume RTDB.Recovery.Tail.resume
  split
  · rfl
  split
  · rfl
  by_cases same : applied = target
  · simp [same]
  · have cast : ((applied : Int) + 1) = ((applied + 1 : Nat) : Int) := by omega
    rw [ite_eq_right same, ite_eq_right (Ne.symm same), cast, clipUnsigned_nat 64 _ (by omega)]

theorem link_anchor_matches (applied position : Nat) (digest : Option Bool)
    (heldEpoch readEpoch : Nat) (record sections : Bool) :
    anchor_matches applied position digest heldEpoch readEpoch record sections ↔
      RTDB.Recovery.Tail.anchorMatches applied position digest heldEpoch readEpoch record sections = true := by
  rw [RTDB.Recovery.Tail.anchor_matches_iff]
  have same : (position = applied) ↔ applied = position := eq_comm
  cases digest <;> simp [anchor_matches, and_assoc, same]

theorem link_publication_slot_spec (admitted requested : Nat) :
    publication_slot_spec admitted requested ↔
      RTDB.System.Multi.PublicationStep.sameSlot admitted requested = true := by
  simp [publication_slot_spec, RTDB.System.Multi.PublicationStep.sameSlot]

theorem link_pending_metadata_spec (change : Option Nat) (frontier : Nat) :
    pending_metadata_spec change frontier =
      RTDB.System.Multi.PublicationStep.pendingMetadata change frontier := by
  cases change with
  | none => rfl
  | some version =>
    by_cases newer : frontier < version <;>
      simp [pending_metadata_spec, RTDB.System.Multi.PublicationStep.pendingMetadata, Option.filter, newer]

theorem link_publication_positioned (applied through frontier : Nat) (cut : Option Nat) :
    publication_positioned applied through frontier cut ↔
      RTDB.System.Multi.PublicationStep.positioned applied through frontier cut = true := by
  cases cut <;> simp [publication_positioned, RTDB.System.Multi.PublicationStep.positioned] <;> omega

theorem link_publication_on_stream (through applied frontier : Nat) (version : Option Nat) :
    publication_on_stream through applied frontier version ↔
      RTDB.System.Multi.NativeOpening.onStream through applied frontier version = true := by
  cases version <;> simp [publication_on_stream, RTDB.System.Multi.NativeOpening.onStream]

theorem link_publication_facts_admit (positioned rowsLive conflicting renamesDirty chainMatches timeMatches : Bool) :
    publication_facts_admit positioned rowsLive conflicting renamesDirty chainMatches timeMatches ↔
      RTDB.System.Multi.PublicationStep.factsAdmit positioned rowsLive conflicting renamesDirty chainMatches
        timeMatches = true := by
  cases positioned <;> cases rowsLive <;> cases conflicting <;> cases renamesDirty <;> cases chainMatches <;>
    cases timeMatches <;> simp [publication_facts_admit, RTDB.System.Multi.PublicationStep.factsAdmit]

theorem link_publication_lease_within (lease floor : Int) :
    publication_lease_within lease floor ↔ RTDB.System.Multi.PublicationStep.leaseWithin lease floor = true := by
  simp [publication_lease_within, RTDB.System.Multi.PublicationStep.leaseWithin]

theorem link_admits_checkpoint (predecessor through : Nat) :
    admits_checkpoint predecessor through ↔
      RTDB.Recovery.Cover.admitsCheckpoint predecessor through = true := by
  simp [admits_checkpoint, RTDB.Recovery.Cover.admitsCheckpoint]

theorem link_admits_entry (next position currentEpoch entryEpoch : Nat) :
    admits_entry next position currentEpoch entryEpoch ↔
      RTDB.Log.ReplayOrder.admits next position currentEpoch entryEpoch = true := by
  simp [admits_entry, RTDB.Log.ReplayOrder.admits]

theorem link_after_trim (requestedFrom : Nat) (verify : Option Nat) (target floor : Nat) :
    after_trim requestedFrom verify target floor =
      RTDB.Log.ReplayOrder.afterTrim requestedFrom verify target floor := by
  unfold after_trim RTDB.Log.ReplayOrder.afterTrim
  have same : ((floor : Int) = (requestedFrom : Int) + 1) ↔ floor = requestedFrom + 1 := by omega
  have checkpoint : ((floor : Int) - 1 ≤ (target : Int)) ↔ floor - 1 ≤ target := by omega
  simp only [same, checkpoint, and_assoc]

#print axioms link_following
#print axioms link_resume
#print axioms link_admits_checkpoint
#print axioms link_after_trim

end RTDB.Link.fold
