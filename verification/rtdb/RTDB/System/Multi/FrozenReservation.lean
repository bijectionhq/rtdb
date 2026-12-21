import RTDB.System.Multi.FrozenPredecessor
import RTDB.System.Multi.ServingReservation
import RTDB.System.Multi.TableCommit
import RTDB.System.Multi.ProducedSuffix

set_option autoImplicit false

namespace RTDB.System.Multi.FrozenPredecessor

open Compose (DatabaseId)
open ServingAuthority (Samples Eligible Live)
open RecoveredImage (Packet)
open _root_.Logkeeper.Ideal

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {V : Type} {db : DatabaseId} {x : Samples}

/-- Observe the applied log at the call, without assuming its pending cut,
    dirty bit, stamp or cursor. The seat can separately have been withdrawn. -/
structure ReplayAtNine (w : Schedule.W) : Prop where
  base : w.base.rs = installed.rs
  entries : w.log = [.boundary, .tx (.at .sibling 222)]
  replayed : Schedule.replay Schedule.verify w.base.rs w.log = some w.rs

theorem projected : ReplayAtNine writer := ⟨rfl, rfl, pending.2.1⟩

theorem ReplayAtNine.state {w : Schedule.W} (h : ReplayAtNine w) : w.rs = writer.rs := by
  have observed := h.replayed
  rw [h.base, h.entries] at observed
  exact Option.some.inj (observed.symm.trans pending.2.1)

theorem atNine (h : ReplayAtNine (x.occupant 9 db ⟨0, 2⟩ 2))
    (current : Eligible (x.grants 9) db ⟨0, 2⟩ 2)
    (serving : (x.occupant 9 db ⟨0, 2⟩ 2).phase = .serving) : Live x db 0 :=
  ⟨current, serving, (congrArg Schedule.RS.lsn h.state).trans writer_tip⟩

/-- Apply the handler on the sampled occupant, preserving all other writer fields.
    The file here is the one-table projection. Admission of its actual object
    and the lease, catalog and erasure checks remain with the upload owner. -/
theorem ReplayAtNine.batches {w : Schedule.W} (h : ReplayAtNine w) (serving : w.phase = .serving) :
    Schedule.Appends w (.file .batches) ∧
    (Schedule.advance w (.file .batches)).rs = Schedule.absorb writer.rs (.file .batches) ∧
    w.rs.cut = some ⟨selected.stop, recovered.stamp, true⟩ := by
  have allowed : Schedule.canAppend Schedule.fixed w ∧ w.rs.cut.isSome = true :=
    ⟨⟨serving, Or.inl (by rw [h.state] <;> rfl)⟩, by rw [h.state] <;> rfl⟩
  have step : Schedule.advance w (.file .batches) = w.emit (.file .batches) := by
    change w.onControl Schedule.fixed (.file .batches) = _
    rw [Schedule.W.onControl, ite_eq_left allowed]
  refine ⟨?_, ?_, ?_⟩
  · unfold Schedule.Appends
    rw [step]
    exact ⟨rfl, rfl⟩
  · rw [step]
    exact congrArg (fun rs => Schedule.absorb rs (.file .batches)) h.state
  · rw [h.state] <;> rfl

/-- Withdrawal changes neither the retained packets nor the pending stamp.
    It still prevents the handler from emitting the table. -/
theorem withdrawn :
    let stopped := Schedule.step Schedule.fixed writer .withdraw
    ReplayAtNine stopped ∧ stopped.rs = writer.rs ∧
    Schedule.advance stopped (.file .batches) = stopped ∧
    ¬ Schedule.Appends stopped (.file .batches) := by
  intro stopped
  refine ⟨⟨rfl, rfl, pending.2.1⟩, rfl, rfl, ?_⟩
  intro appended
  have length : 2 = 3 := congrArg List.length appended.1
  cases length

/-- The issued B supplies both the batch clock for the retained log
    and the decision that clears the reservation window. -/
theorem decision {A C : Type} {codec : Record.Codec V A C} {data : Core.Framed V}
    {tx : Core.Resolve.Retained.Tx A} {ops : List (Core.Op V)}
    (parsed : codec.read HistoryA.basis data = some (.tx tx ops))
    (key : tx.request.slot.ticket = List.replicate 31 (9 : UInt8)) (version : tx.pos = 48)
    (time : tx.time = 222) (answer : ∃ a, tx.decision = .applied a) :
    observe (some data) = some (some 222) ∧
    RTDB.Writer.Window.acknowledge (FlushSettlement.stage FlushSettlement.opened tx)
      (FlushSettlement.ticket tx) = FlushSettlement.drained := by
  obtain ⟨_, _, b, body, assigned, keyed, _, _⟩ := Record.transaction parsed
  refine ⟨?_, (FlushSettlement.issued_projection tx key version time answer).2⟩
  simp [observe, body, keyed, ← assigned, time]

/-- At the selected call, read the routed seat from the winning turn.
    A successful opening does not discharge either of the two current-seat
    observations or any later IO obligation. -/
theorem reserved (row : Nat → Packet V) (first : Packet V) (data : Core.Framed V)
    {A C : Type} {codec : Record.Codec V A C}
    {tx : Core.Resolve.Retained.Tx A} {ops : List (Core.Op V)}
    (parsed : codec.read HistoryA.basis data = some (.tx tx ops))
    (key : tx.request.slot.ticket = List.replicate 31 (9 : UInt8)) (version : tx.pos = 48)
    (time : tx.time = 222) (answer : ∃ a, tx.decision = .applied a)
    {turn : Compose.SuccessorClaim.Turn} {delivery : Compose.SuccessorClaim.Delivery}
    {calls : List Compose.Request}
    (won : Compose.SuccessorClaim.Won (SuccessorRun.takeover row) turn delivery calls
      2 2 2 db ⟨0, 2⟩ .none 2 6 1)
    (prior : (RecoveredA.retained row).records.map observe = clocks.map some)
    (control : observe first = some none)
    (h : ReplayAtNine (x.occupant 9 db ⟨0, 2⟩ 2))
    (current : Eligible (x.grants 9) db ⟨0, 2⟩ 2)
    (serving : (x.occupant 9 db ⟨0, 2⟩ 2).phase = .serving) :
    let seat := turn.seat 2 2 (Compose.SuccessorClaim.recipient delivery turn.nonce 2 calls 2)
    let r := (atNine h current serving).reserve
    let s := SuccessorRun.throughB row first (some data)
    seat = some ((2, 2), 2) ∧
    startWriter .segment SuccessorRun.liveGen.base (SuccessorRun.takeover row).frontier
      (RecoveredA.retained row).records.length (SuccessorRun.takeover row).frontier six =
        some selected ∧
    Acked s 2 8 ∧ ((List.range 8).map (fun i => history s (i+1))).map observe =
      (clocks ++ [none, some 222]).map some ∧
    r.window.position = s.wlen 2 + 1 ∧
    Schedule.HeldPrefix r.writer
      (RTDB.Writer.Window.acknowledge (FlushSettlement.stage FlushSettlement.opened tx)
        (FlushSettlement.ticket tx)) 2 2 2 8 (some 2) ∧
    r.writer.rs = writer.rs ∧
    Schedule.Appends r.writer (.file .batches) ∧
    r.writer.rs.cut = some ⟨selected.stop, recovered.stamp, true⟩ ∧
    ∃ g, x.grants 9 db ⟨0, 2⟩ 2 = some g ∧ g.retired < 2 ∧
      RTDB.Writer.SuspensionKind.admits g.admission .publication = true := by
  intro seat r s
  obtain ⟨batch, settled⟩ := decision parsed key version time answer
  obtain ⟨ack, records, _, next⟩ := throughB row first (some data) prior control batch
  obtain ⟨appends, _, cut⟩ := h.batches serving
  exact ⟨won.leased, (opening row).2.2, ack, records, r.next.trans next.symm,
    by rw [settled]; exact r.held, h.state, appends, cut, current.publication⟩

/-- The upload consumes the reservation on the sampled writer.
    Agreement of every field of that writer with the illustrative one is unnecessary. -/
theorem commit {digest : Nat} (job : TableCommit.First digest)
    (grant : x.grants 9 = job.work.current)
    (h : ReplayAtNine (x.occupant 9 job.work.db ⟨0, 2⟩ 2))
    (serving : (x.occupant 9 job.work.db ⟨0, 2⟩ 2).phase = .serving) :
    ∃ call : Live x job.work.db 0,
      call.reserve.writer.rs = writer.rs ∧
      Schedule.Appends call.reserve.writer (.file .batches) ∧
      job.work.commit call.reserve {} (TableCommit.boundaryUpload digest) = some job.entry := by
  have current : Eligible (x.grants 9) job.work.db ⟨0, 2⟩ 2 := by
    rw [grant]
    exact job.work.grant
  refine ⟨atNine h current serving, h.state, (h.batches serving).1, ?_⟩
  rw [TableCommit.Work.prepared]
  have first := job.committed
  rw [TableCommit.Work.prepared] at first
  exact first

/-- Specialize to the producer's actual scoped reader and reservation.
    The existing first-window binding supplies the sample correspondence.
    Neither an additional replay witness nor an externally decoded table is needed. -/
theorem produced (r : ProducedSuffix.Run (Packet V)) (data : Core.Framed V)
    (same : r.data = some data)
    {A C : Type} {codec : Record.Codec V A C}
    {tx : Core.Resolve.Retained.Tx A} {ops : List (Core.Op V)}
    (parsed : codec.read HistoryA.basis data = some (.tx tx ops))
    (key : tx.request.slot.ticket = List.replicate 31 (9 : UInt8)) (version : tx.pos = 48)
    (time : tx.time = 222) (answer : ∃ a, tx.decision = .applied a)
    {turn : Compose.SuccessorClaim.Turn} {delivery : Compose.SuccessorClaim.Delivery}
    {calls : List Compose.Request}
    (won : Compose.SuccessorClaim.Won (SuccessorRun.takeover r.row) turn delivery calls
      2 2 2 r.gates.db ⟨0, 2⟩ .none 2 6 1)
    (prior : (RecoveredA.retained r.row).records.map observe = clocks.map some)
    (control : observe r.first = some none) :
    let call := r.gates.through 0 (by decide)
    let s := SuccessorRun.throughB r.row r.first r.data
    turn.seat 2 2 (Compose.SuccessorClaim.recipient delivery turn.nonce 2 calls 2) =
      some ((2, 2), 2) ∧
    Acked s 2 8 ∧ call.reserve.window.position = s.wlen 2 + 1 ∧
    Schedule.HeldPrefix call.reserve.writer
      (RTDB.Writer.Window.acknowledge (FlushSettlement.stage FlushSettlement.opened tx)
        (FlushSettlement.ticket tx)) 2 2 2 8 (some 2) ∧
    call.reserve.writer.rs.cut = some ⟨selected.stop, recovered.stamp, true⟩ ∧
    Schedule.Appends call.reserve.writer (.file .batches) ∧
    r.codec.read r.owner (r.suffix 9) =
      (r.gates.a.work.commit call.reserve {} (TableCommit.boundaryUpload r.material.oldDigest)).map
        ProducedSuffix.Control.table := by
  intro call s
  have observed : ReplayAtNine (r.gates.samples.occupant 9 r.gates.db ⟨0, 2⟩ 2) := by
    change ReplayAtNine (r.gates.through 0 (by decide)).reserve.writer
    rw [← r.gates.firstWindow]
    exact projected
  obtain ⟨seat, _, ack, _, position, held, _, appends, cut, _⟩ :=
    reserved (x := r.gates.samples) r.row r.first data parsed key version time answer
      won prior control observed call.eligible call.serving
  have eq : s = SuccessorRun.throughB r.row r.first (some data) :=
    congrArg (SuccessorRun.throughB r.row r.first) same
  refine ⟨seat, eq.symm ▸ ack, ?_, held, cut, appends, ?_⟩
  · rw [eq]
    exact position
  · have window : call.reserve = r.gates.a.reserve := r.gates.firstWindow.symm
    rw [window, r.gates.a.committed]
    exact r.readNine

end

end RTDB.System.Multi.FrozenPredecessor
