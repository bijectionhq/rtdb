import RTDB.System.Multi.SeatedOpening
import RTDB.System.Multi.RootPublication

set_option autoImplicit false

namespace RTDB.System.Multi.FlushSettlement

open RTDB.Writer
open Core.Resolve
open RecoveredImage
open Multi.Record.ExampleA

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

/- The single-principal, single-byte tickets of ExampleA.
Only the pending domain, receipt time and physical cursor are observed here.
The full request and retry comparison remain in Retained. -/
abbrev DecisionWindow := Window.State Nat Nat

def ticket (tx : Retained.Tx Nat) : Nat :=
  (tx.request.slot.ticket.headD 0).toNat

def stage (s : DecisionWindow) (tx : Retained.Tx Nat) : DecisionWindow :=
  Window.stageDecided s (ticket tx) ⟨tx.pos, tx.time, match tx.decision with
    | .applied _ => true
    | .refused _ | .sourcesRetired => false⟩

def applied (s : DecisionWindow) : Multi.Record.Item Nat Nat Command → DecisionWindow
  | .control _ _ => { s with position := s.position + 1 }
  | .tx tx _ => Window.acknowledge (stage s tx) (ticket tx)

private theorem applied_clear (s : DecisionWindow) (item : Multi.Record.Item Nat Nat Command)
    (clear : ∀ k, s.staged k = none) : ∀ k, (applied s item).staged k = none := by
  cases item with
  | control => exact clear
  | tx tx ops =>
    intro k
    by_cases same : k = ticket tx <;>
      simp [applied, stage, Window.acknowledge, Window.stageDecided, Window.update, same, clear]

private theorem replay_clear (items : Chunk Nat Nat) (s : DecisionWindow)
    (clear : ∀ k, s.staged k = none) : ∀ k, (items.foldl applied s).staged k = none := by
  induction items generalizing s with
  | nil => exact clear
  | cons item rest ih => exact ih _ (applied_clear s item clear)

def selected : Chunk Nat Nat := front Command ++ back Command

def birth : DecisionWindow := ⟨fun _ => none, fun _ => none, 1, none⟩

def opened : DecisionWindow :=
  let six := selected.foldl applied birth
  { six with position := six.position + 1 }

/-- The actual selected read and its projected writer window.
The boundary consumes a physical position without deciding a ticket. -/
theorem retained :
    let src := sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer
    WriterOpening.loadBirth src (HistoryA.packets row) (RecoveredA.retained row).records =
      some (emptyMaterial, (events [selected]).foldl Directory.step (directory (Retained.project []))) ∧
    opened.position = 8 ∧ opened.predecessor = some 220 ∧
    opened.durable 3 = some ⟨43, 120, true⟩ ∧
    ∀ k, opened.staged k = none := by
  exact ⟨WriterOpening.loadedExample, rfl, rfl, rfl, replay_clear selected birth (fun _ => rfl)⟩

def request : Window.Request Nat Nat := ⟨9, 48, ⟨none, none⟩⟩

def staged : DecisionWindow := (Window.step opened request ⟨221, 222⟩).2

def drained : DecisionWindow := Window.acknowledge staged request.key

/-- Only the ticket, granted version, assigned time and applied verdict
are needed from the downstream issued transaction. -/
theorem issued_projection (tx : Retained.Tx Nat)
    (key : tx.request.slot.ticket = [9]) (version : tx.pos = 48)
    (time : tx.time = 222) (answer : ∃ a, tx.decision = .applied a) :
    stage opened tx = staged ∧
    Window.acknowledge (stage opened tx) (ticket tx) = drained := by
  obtain ⟨a, h⟩ := answer
  unfold stage ticket
  rw [key, version, time, h]
  exact ⟨rfl, rfl⟩

theorem drained_clear : ∀ k, drained.staged k = none := by
  have clear : ∀ k, opened.staged k = none := retained.2.2.2.2
  exact applied_clear opened (.tx (issued 9 48 222 221) []) clear

/-- Each applied control consumes exactly one position on this schedule.
This is the window projection after n controls, never an observation of
the current log lease or evidence that those controls were issued. -/
def afterControls (n : Nat) : DecisionWindow := { drained with position := drained.position + n }

def reserve (w : Schedule.W) (n : Nat) (serving : w.phase = .serving)
    (tip : w.rs.lsn = 8 + n) : RootPublication.Reservation 2 (8 + n) where
  writer := w
  window := afterControls n
  appliedEpoch := 2
  held := by
    refine ⟨by simp [Schedule.W.seatPhase, serving], rfl, Nat.le_refl _, tip.symm, ?_, drained_clear⟩
    change 9 + n = w.rs.lsn + 1
    omega

/-- At the same applied end the undrained decision fails even with the
right cursor. A reserved control fails with no pending transaction. -/
theorem blocked (w : Schedule.W) (serving : w.phase = .serving) (tip : w.rs.lsn = 8) :
    staged.position = 9 ∧ staged.staged 9 = some ⟨48, 222, true⟩ ∧
    ¬ Schedule.HeldPrefix w staged 2 2 2 8 (some 2) ∧
    Schedule.HeldPrefix w drained 2 2 2 8 (some 2) ∧
    ¬ Schedule.HeldPrefix w drained 2 2 2 7 (some 2) ∧
    ¬ Schedule.HeldPrefix w (afterControls 1) 2 2 2 8 (some 2) := by
  refine ⟨rfl, rfl, ?_, (reserve w 0 serving tip).held, ?_, ?_⟩
  · intro held
    have impossible : some (⟨48, 222, true⟩ : Window.Receipt Nat) = none := held.2.2.2.2.2 9
    contradiction
  · intro held
    have stale := held.2.2.2.1
    omega
  · intro held
    have ahead : 10 = w.rs.lsn + 1 := held.2.2.2.2.1
    omega

end

end RTDB.System.Multi.FlushSettlement
