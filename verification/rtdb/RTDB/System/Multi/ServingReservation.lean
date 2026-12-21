import RTDB.System.Multi.ServingAuthority
import RTDB.System.Multi.FlushSettlement
import RTDB.System.Compose.ControlEmission

set_option autoImplicit false

namespace RTDB.System.Multi.ServingAuthority

open Compose (DatabaseId SessionId)
open Writer.SuspensionKind (admits)

noncomputable section

/-- External observations at the attempted emission of each physical slot on
the selected one-attempt path. The occupant can withdraw without clearing the
grant field or changing the keeper. A retry needs its own observations. -/
structure Samples where
  grants : Nat → Current
  occupant : Nat → DatabaseId → SessionId → Nat → Schedule.W

structure Live (x : Samples) (db : DatabaseId) (n : Nat) : Prop where
  eligible : Eligible (x.grants (9 + n)) db ⟨0, 2⟩ 2
  serving : (x.occupant (9 + n) db ⟨0, 2⟩ 2).phase = .serving
  tip : (x.occupant (9 + n) db ⟨0, 2⟩ 2).rs.lsn = 8 + n

def Through (x : Samples) (db : DatabaseId) : Prop := ∀ n, n < 7 → Live x db n

variable {x : Samples} {db : DatabaseId} {n : Nat}

def Live.reserve (h : Live x db n) : RootPublication.Reservation 2 (8 + n) :=
  FlushSettlement.reserve _ n h.serving h.tip

theorem Live.position (h : Live x db n) : h.reserve.window.position = 9 + n := by
  rw [h.reserve.next]
  omega

/-- The selected sequence cannot borrow the initial opening after a local
withdrawal, even if the earlier grant remains cached in the writer. -/
theorem interrupted (inside : n < 7)
    (gone : (x.occupant (9 + n) db ⟨0, 2⟩ 2).phase = .withdrawn) :
    ¬ Through x db := by
  intro path
  have serving := (path n inside).serving
  rw [gone] at serving
  contradiction

theorem restricted (inside : n < 7) {r : Nat}
    (limited : x.grants (9 + n) db ⟨0, 2⟩ 2 = some (.erasureOnly r)) :
    ¬ Through x db :=
  fun path => narrowed limited (path n inside).eligible

variable {V : Type} {backend : Compose.Backend V} {s : Compose.State backend}
  {apps : DatabaseId → Compose.Database.Replica} {cover proposal : Nat}

/-- The settled window determines the exact command basis. This is a local
send only. The frame producer and the keeper step have separate obligations. -/
theorem Live.emit (h : Live x db n)
    (ready : Compose.ControlEmission.Ready s db ⟨0, 2⟩ apps 2 cover 1)
    (head : (backend.journal s.log db).view.head = 8 + n)
    (f : Core.Framed V) (position : f.pos = h.reserve.window.position)
    (room : (backend.journal s.log db).view.head < 2 ^ 64 - 1) :
    let cmd := Compose.Database.Command.submit (8 + n) f.stored.digest
    f.pos = 9 + n ∧
    (∃ g, x.grants f.pos db ⟨0, 2⟩ 2 = some g ∧ g.retired < 2 ∧
      admits g.admission .publication = true) ∧
    Compose.Next s (.replica db 0 cmd) (s.applyCommand db ⟨0, 2⟩ apps cmd) ∧
    Compose.emitted s (.replica db 0 cmd) =
      [Compose.SuccessorAppend.request db ⟨0, 2⟩ 2 (8 + n) 1 f] := by
  intro cmd
  have slot := position.trans h.position
  refine ⟨slot, ?_, ?_⟩
  · rw [slot]
    exact h.eligible.publication
  · simpa only [head] using ready.emit f room

/-- Applicable also to a replacement boot. The installed ledger of this
session and its current seat are observed independently at this command. -/
theorem admitted {id : SessionId} {epoch : Nat} {current : Current}
    (ready : Compose.ControlEmission.Ready s db id apps epoch cover proposal)
    (w : Schedule.W) (held : w.seatPhase epoch = .serving epoch)
    (eligible : Eligible current db id epoch) :
    (∃ ledger, s.store.ledgers db = some ledger ∧ Reclaim.Installed ledger.image epoch) ∧
    ∃ g, current db id epoch = some g ∧
      WriterOpening.ordinary (w.seatPhase epoch) g.admission g.retired epoch = true := by
  rw [held]
  exact ⟨ready.active, eligible.ordinary⟩

end

end RTDB.System.Multi.ServingAuthority
