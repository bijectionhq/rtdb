import RTDB.System.Multi.ProducedGates
import RTDB.System.Multi.NativeReplay
import RTDB.System.Multi.UploadedSuccessor

set_option autoImplicit false

namespace RTDB.System.Multi.ProducedSuffix.Run

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootPolicy RootRef Transfer)
open RTDB.Log.RootObservation (Scope)
open _root_.Logkeeper.Composition.Published
open SuccessorRun (controlState throughB through15)

noncomputable section

set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

variable {R : Type} (r : Run R)

/-- Even retaining the same cached grant cannot account for this trace
with the occupant absent at ten or the first receipt unavailable. -/
theorem missing_observation :
    r.gates.delivery.seat 10 r.gates.db ≠ none ∧
    r.gates.delivery.receivedAt r.gates.db 2 ≠ none := by
  have ten : r.gates.delivery.seat 10 r.gates.db = some (⟨0, 2⟩, 2) :=
    r.gates.delivery.occupied 1 (by decide)
  rw [ten, r.gates.delivery.received]
  exact ⟨Option.some_ne_none _, Option.some_ne_none _⟩

/-- Reserve from each live occupant and consume the resulting packet.
The first state is the retained writer's committed B, before either root edit. -/
theorem packets :
    Steps HistoryA.hash [] (throughB r.row r.first r.data)
      (through15 r.row r.first r.data r.suffix) ∧
    ∀ i, ∀ h : i < 7,
      let p := (r.gates.through i h).reserve.window.position
      let s := controlState r.row r.first r.data r.suffix (8+i)
      let t := controlState r.row r.first r.data r.suffix p
      r.gates.delivery.seat p r.gates.db = some (⟨0, 2⟩, 2) ∧
      s.wlen 2 = 8+i ∧ Steps HistoryA.hash [] s t ∧ Committed t 2 p ∧
        Acked t 2 p ∧ history t p = r.suffix p := by
  refine ⟨(SuccessorRun.steps11 r.row r.first r.data r.suffix).trans
    (SuccessorRun.steps15 r.row r.first r.data r.suffix), ?_⟩
  intro i hi
  have sent := PublishedSuccessor.reserved_control r.input (8+i) (by omega) (by omega)
  dsimp only at sent
  rw [r.liveReserve i hi] at sent
  refine ⟨?_, sent⟩
  rw [(r.gates.through i hi).position]
  exact r.gates.delivery.occupied i hi

/-- The mask is sampled at staging, while resolution needs a current read.
The successful keeper path alone does not force any delivery.
The first header uses its own masking sample. -/
theorem received [DecidableEq R]
    (freshHead : Scope Nat → Option Nat)
    (held : freshHead (RegisterObservation.putScope r.input) = some r.input.mark)
    (sample : Scope Nat) (same : sample = RegisterObservation.scope r.input)
    (pin : Option (List R)) (allowed : pin = none ∨ pin = some r.input.candidate.ref.root)
    (pending : List (UploadedSuccessor.Upload R)) (keys : List (RootRef Nat (List R)))
    (policy : RootPolicy Nat (List R)) (noRoot : List R)
    (admits : policy.admits r.input.db r.input.candidate.evidence 11 r.input.seal.chain)
    (named : r.input.digest r.input.written ≠ noRoot) :
    let book := RegisterObservation.book r.input
    let disk := UploadedSuccessor.disk r.input r.gates.firstMark pending
      (RegisterObservation.resolveAt r.input sample pin) keys
    Ordered r ∧ Committed (through15 r.row r.first r.data r.suffix) 2 15 ∧
    (book.value.roots 6).winner = some (r.input.tag r.input.old) ∧
    (book.value.roots 11).winner = some r.input.written.catalog ∧
    (freshHead (RegisterObservation.putScope r.input)).map (fun n => min n 11) =
      some r.input.object.bytes.mask ∧
    (Transfer disk policy r.input.digest noRoot r.input.candidate r.input.object ↔
      r.input.candidate.ref ∈ keys) := by
  intro book disk
  have path := r.ordered
  have slots := RegisterObservation.transitionFor r.input.old r.input.base.catalog
    (r.input.tag r.input.old) r.input.written.catalog r.input.earlier r.input.later
    path.decoded.early path.decoded.late r.input.prior book rfl rfl
  have read := RegisterObservation.sampled r.input path.decoded freshHead held sample same pin allowed
  have sent := r.packets.2 6 (by decide)
  dsimp only at sent
  rw [RootPublication.Reservation.next] at sent
  exact ⟨path, sent.2.2.2.1, slots.2.2.2.2.1, slots.2.2.2.2.2, read.2.2.1,
    UploadedSuccessor.transfer_iff r.input r.gates.firstMark pending
      (RegisterObservation.resolveAt r.input sample pin) keys policy noRoot path.decoded
      read.2.2.2.2 admits named⟩

/-- Compare the two readers on the same retained occurrences.
Only projected material effects agree. The cold reader gets neither the
predecessor nor the owner function and need not recover the complete seal. -/
theorem retained_agreement {V A : Type} (run : Run (NativeControl.Slot V))
    (e : NativeControl.Encoding V) (same : run.codec = NativeControl.codec e) :
    let cold := NativeReplay.surviving run
    ∃ frames : List (Core.Framed V),
      [run.input.rows 12, run.input.rows 13, run.input.rows 14, run.input.rows 15] =
        frames.map some ∧
      RecoveredImage.linkedA 11 frames = true ∧
      frames.mapM ((cold.reader (A := A) e).read HistoryA.basis) =
        frames.mapM ((NativeControl.recordCodec (A := A) e run.owner).read HistoryA.basis) ∧
      frames.mapM ((cold.reader (A := A) e).read HistoryA.basis) =
        some [.control 52 .noop, .control 53 (.material (.catalog (.publication
          (CheckpointMaterial.output run.input.file)))), .control 54 .noop, .control 55 .noop] := by
  intro cold
  obtain ⟨a,b,c,d,rows,_,_,_,_,links,parsed⟩ :=
    (NativeReplay.trimmed (A := A) run e same).1
  obtain ⟨w,x,y,z,prior,_,_,_,_,_,historical⟩ := NativeReplay.four (A := A) run e same
  have eq := rows.symm.trans prior
  have ha := Option.some.inj (List.cons.inj eq).1
  have tail := (List.cons.inj eq).2
  have hb := Option.some.inj (List.cons.inj tail).1
  have rest := (List.cons.inj tail).2
  have hc := Option.some.inj (List.cons.inj rest).1
  have hd := Option.some.inj (List.cons.inj (List.cons.inj rest).2).1
  subst w
  subst x
  subst y
  subst z
  exact ⟨[a,b,c,d], rows, links, parsed.trans historical.symm, parsed⟩

end
end RTDB.System.Multi.ProducedSuffix.Run
