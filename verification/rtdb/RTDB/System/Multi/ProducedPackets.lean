import RTDB.System.Multi.ProducedSuffix

set_option autoImplicit false

namespace RTDB.System.Multi.ProducedPackets

open _root_.Logkeeper.Ideal
open ProducedSuffix SuccessorRun

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

variable {R : Type} (r : ProducedSuffix.Run R)

/-- Compare the producer's predecessor with the *prior* keeper state.
The case split describes the heterogeneous controls, never their admission. -/
theorem predecessor (i : Nat) (hi : i < 7) :
    let n := 8+i
    let prev := history (controlState r.row r.first r.data r.suffix n) n
    ∃ body, r.owner (n+1) = some (prev, body) ∧
      r.suffix (n+1) = r.codec.emit (n+1) prev body := by
  have choices : i = 0 ∨ i = 1 ∨ i = 2 ∨ i = 3 ∨ i = 4 ∨ i = 5 ∨ i = 6 := by omega
  rcases choices with rfl | rfl | rfl | rfl | rfl | rfl | rfl
  · exact ⟨.table r.gates.a.entry, rfl, rfl⟩
  · exact ⟨.sectionAt r.initial.publish, rfl, rfl⟩
  · exact ⟨.sectionAt r.initial.cover, rfl, rfl⟩
  · exact ⟨.cut r.frozenTip, rfl, rfl⟩
  · exact ⟨.table r.gates.b.entry, rfl, rfl⟩
  · exact ⟨.sectionAt r.nextRoot.publish, rfl, rfl⟩
  · exact ⟨.sectionAt r.nextRoot.cover, rfl, rfl⟩

/-- At each live reservation the owner reads the exact record from the
reported history. Ticket time is the ideal clock of this same run.
The retained owner is required even if a cold reader sees the same bytes. -/
theorem durable (i : Nat) (hi : i < 7) :
    let n := 8+i
    let s := controlState r.row r.first r.data r.suffix n
    let t := controlState r.row r.first r.data r.suffix (n+1)
    let op := controlOp r.row r.first r.data r.suffix n
    let binding := controlAck r.row r.first r.data r.suffix n (by omega) (by omega)
    (r.gates.through i hi).reserve.window.position = n+1 ∧
    Steps HistoryA.hash [] s t ∧ Committed t 2 (n+1) ∧ Acked t 2 (n+1) ∧
    _root_.Logkeeper.DurableTime.Acknowledged liveGen.members (binding.opSyncedAt op)
      2 HistoryA.votes (Int.ofNat (s.now + 3)) ∧
    ∃ body, r.owner (n+1) = some (history s n, body) ∧
      r.codec.read r.owner (history t (n+1)) = some body := by
  intro n s t op binding
  have position : (r.gates.through i hi).reserve.window.position = n+1 := by
    rw [← r.liveReserve i hi, RootPublication.Reservation.next]
  obtain ⟨_,path,committed,ack,slot⟩ :=
    PublishedSuccessor.reserved_control r.input (8+i) (by omega) (by omega)
  rw [RootPublication.Reservation.next] at path committed ack slot
  obtain ⟨body,owner,emitted⟩ := predecessor r i hi
  refine ⟨position,path,committed,ack,
    (control_durability r.row r.first r.data r.suffix n (by omega) (by omega)).1,
    body,owner,?_⟩
  have record : history t (n+1) = r.codec.emit (n+1) (history s n) body :=
    Eq.trans slot emitted
  rw [record]
  exact r.codec.read_emit r.owner _ _ _ owner

/-- A delayed cover for the predecessor can itself be committed in the
last slot. It cannot consume the intended second coverage report. -/
theorem crossed_report :
    Committed (through15 r.row r.first r.data r.crossed.suffix) 2 15 ∧
    r.crossed.current = none ∧
    chainTo HistoryA.hash [] r.crossed.rows 15 ≠
      (controlOp r.row r.first r.data r.suffix 14).chainDigest := by
  refine ⟨r.crossed_cover.1,r.crossed_cover.2.1,?_⟩
  intro digest
  have same : r.eleven = r.fifteen :=
    (control_durability r.row r.first r.data r.suffix 14 (by decide) (by decide)).2
      r.crossed.rows digest
  have first : r.codec.position r.eleven = some 11 :=
    r.codec.section_pos 11 r.ten r.initial.cover
  have second : r.codec.position r.fifteen = some 15 :=
    r.codec.section_pos 15 r.fourteen r.nextRoot.cover
  rw [same, second] at first
  cases first

end
end RTDB.System.Multi.ProducedPackets
