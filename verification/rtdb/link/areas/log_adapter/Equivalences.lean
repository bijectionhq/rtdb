import RTDB.Link.Generated
import RTDB.Log.Adapter

namespace RTDB.Link.log_adapter

open RTDB.Log

theorem link_cursor_database (identity number : Nat) :
    cursor_database identity number ↔ Adapter.cursorDatabase identity number := by
  rfl

theorem link_cursor_through (position through : Nat) :
    cursor_through position through ↔ Adapter.cursorThrough position through := by
  rfl

theorem link_cursor_next (position : Nat) (next : Option Nat) :
    cursor_next position next ↔ Adapter.cursorNext position next := by
  unfold Adapter.cursorNext
  split <;> cases next <;> simp [cursor_next] <;> unfold Adapter.maxPosition at * <;> omega

theorem link_scope_allowed (cluster owner : Bool) :
    scope_allowed cluster owner ↔ Adapter.servesScope cluster owner := by
  rfl

theorem link_read_allowed (start stop : Nat) :
    read_allowed start stop ↔ Adapter.readable start stop := by
  rfl

theorem link_proof_allowed (kind empty : Bool) :
    proof_allowed kind empty ↔ Adapter.usableProof kind empty := by
  simp [proof_allowed, Adapter.usableProof]

theorem link_header_present (bytes header : Nat) (tagged : Bool) :
    header_present bytes header tagged ↔ Adapter.frameHeld bytes header tagged := by
  simp [header_present, Adapter.frameHeld, and_comm]

theorem link_frame_named (database : Bool) (named position : Nat) :
    frame_named database named position ↔ Adapter.frameStands database named position := by
  simp [frame_named, Adapter.frameStands, eq_comm]

theorem link_batch_member (database epoch : Bool) :
    batch_member database epoch ↔ Adapter.joinsBatch database epoch := by
  rfl

theorem link_batch_slot (start index : Nat) (result : Option Nat) :
    batch_slot start index result ↔ Adapter.batchPosition start index result := by
  unfold Adapter.batchPosition
  split <;> cases result <;> simp [batch_slot] <;> unfold Adapter.maxPosition at * <;> omega

theorem link_park_allowed (missing : Bool) (cut : Nat) :
    park_allowed missing cut ↔ Adapter.parkable missing cut := by
  simp [park_allowed, Adapter.parkable, Adapter.maxPosition]

def decisionOf : Adapter.Decision → Admission
  | .refused => .Refused
  | .rolled => .Rolled
  | .sent => .Sent

theorem link_append_decision (database epoch generation : Bool) :
    append_decision database epoch generation = decisionOf (Adapter.admission database epoch generation) := by
  cases database <;> cases epoch <;> cases generation <;>
    simp [append_decision, decisionOf, Adapter.admission]

def standingOf : Adapter.Standing → Standing
  | .inProcess => .InProcess
  | .member => .Member
  | .reader => .Reader

theorem link_certificate_standing (writer : Bool) :
    certificate_standing writer = standingOf (Adapter.standingOf writer) := by
  cases writer <;> simp [certificate_standing, standingOf, Adapter.standingOf]

theorem link_change_allowed (standing : Adapter.Standing) :
    change_allowed (standingOf standing) = Adapter.mayChange standing := by
  cases standing <;> simp [change_allowed, standingOf, Adapter.mayChange]

theorem link_packet_end (start count : Nat) (single : Bool) (result : Option Nat) :
    packet_end start count single result ↔ Adapter.packetLast start count single result := by
  unfold Adapter.packetLast
  split
  · rename_i valid
    unfold Adapter.batchPosition
    split <;> cases result <;> simp [packet_end, valid.1] <;> unfold Adapter.maxPosition at * <;> omega
  · cases single <;> cases result <;> simp_all [packet_end] <;> omega

theorem link_packet_confirmed (last through : Nat) (database : Bool) :
    packet_confirmed last through database ↔ Adapter.packetCursor last through database := by
  rfl

theorem link_packet_slot (start last position : Nat) (result : Option Nat) :
    packet_slot start last position result ↔ Adapter.packetOffset start last position result := by
  cases result <;> simp only [packet_slot, Adapter.packetOffset] <;> (try split) <;> simp <;> omega

theorem link_wire_size (bytes : Nat) (result : Option Nat) :
    wire_size bytes result ↔ Adapter.packetSize bytes result := by
  cases result <;> simp only [wire_size, Adapter.packetSize] <;> (try split) <;> simp <;> omega

theorem link_payload_held (bytes remaining : Nat) :
    payload_held bytes remaining ↔ Adapter.payloadFits bytes remaining := by
  rfl

#print axioms link_cursor_database
#print axioms link_cursor_through
#print axioms link_cursor_next
#print axioms link_scope_allowed
#print axioms link_read_allowed
#print axioms link_proof_allowed
#print axioms link_header_present
#print axioms link_frame_named
#print axioms link_batch_member
#print axioms link_batch_slot
#print axioms link_park_allowed
#print axioms link_append_decision
#print axioms link_certificate_standing
#print axioms link_change_allowed
#print axioms link_packet_end
#print axioms link_packet_confirmed
#print axioms link_packet_slot
#print axioms link_wire_size
#print axioms link_payload_held

end RTDB.Link.log_adapter
