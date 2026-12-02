import RTDB.Recovery.Readiness
import RTDB.Read.Ack

namespace RTDB.Read.Fresh

open RTDB.Recovery.Readiness RTDB.Read.Ack

structure HeadObservation where
  invoked : Nat
  head : Nat

def CoversAcks (ackAt : Nat → Nat → Prop) (view : HeadObservation) : Prop :=
  ∀ ackTime position, ackTime < view.invoked → ackAt ackTime position → position ≤ view.head

theorem fresh_read_covers
    {ackAt : Nat → Nat → Prop} {view : HeadObservation}
    {admittedAt applied target : Nat} {sealedMine : Option Nat} {writer : Bool}
    (ordered : admittedAt ≤ view.invoked)
    (covers : CoversAcks ackAt view)
    (fresh : readiness applied view.head true sealedMine target writer = .fresh applied) :
    ∀ ackTime position, ackTime < admittedAt → ackAt ackTime position → position ≤ applied := by
  intro ackTime position before admitted
  have honest := (readiness_honest applied view.head target true writer sealedMine).2.1 applied fresh
  rw [honest.2.2]
  exact covers ackTime position (Nat.lt_of_lt_of_le before ordered) admitted

theorem token_above_head_detected
    (token head : Nat) (ahead : head < token) :
    readiness token head true none token false = .regressed :=
  (readiness_regressed_iff_linearizable_below token head token true false none).2
    ⟨rfl, ahead⟩

theorem ack_in_every_recovery
    {atPosition durable applied installed : Nat} {readback : Bool}
    (ack : mayAcknowledge atPosition durable applied readback = true)
    (cover : durable ≤ installed) :
    0 < atPosition ∧ atPosition ≤ installed := by
  rcases (ack_gate atPosition durable applied readback).1 ack with ⟨positive, known, _⟩
  exact ⟨positive, Nat.le_trans known cover⟩


theorem acknowledged_record_persists
    (earlier later : List Entry) (position durable applied installed : Nat)
    (readback : Bool) (acked : mayAcknowledge position durable applied readback = true)
    (grows : earlier <+: later) (durableBefore : durable ≤ earlier.length)
    (installedThrough : durable ≤ installed) :
    ∃ entry, earlier[position - 1]? = some entry ∧
      (later.take installed)[position - 1]? = some entry := by
  obtain ⟨suffix, rfl⟩ := grows
  obtain ⟨positive, bounded, _⟩ := (ack_gate position durable applied readback).1 acked
  have withinEarlier : position - 1 < earlier.length := by omega
  have withinInstalled : position - 1 < installed := by omega
  refine ⟨earlier[position - 1], List.getElem?_eq_getElem withinEarlier, ?_⟩
  simp only [List.getElem?_take, withinInstalled, ↓reduceIte]
  exact List.getElem?_append_left withinEarlier ▸ List.getElem?_eq_getElem withinEarlier

def confirmBarrier (appendedAt readAt : Nat) (exactFrame : Bool) : Option Nat :=
  if 0 < appendedAt ∧ appendedAt = readAt ∧ exactFrame = true then some readAt else none

end RTDB.Read.Fresh
