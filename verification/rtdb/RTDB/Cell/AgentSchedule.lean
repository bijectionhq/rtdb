import Std

set_option autoImplicit false

namespace RTDB.Cell.AgentSchedule

/-!
Biased selects in rust/crates/cell/src/agent.rs.
Readiness is observed in poll order, with unrelated pending polls omitted.
The traces describe selected completions, without assuming that dropping a future
undoes effects it already performed or that the executor will poll again.
-/

inductive RunnerEvent where
  | finished
  | askBack
  | armSleep (seconds : Nat)
  | dropPending

/-- The second poll observes the same pinned runner after cancellation won. -/
def runDueRunner (ready cancelled readyDuringGrace sleepReady : Bool) : List RunnerEvent :=
  if ready then [.finished]
  else if cancelled then
    [.askBack, .armSleep 2] ++
      (if readyDuringGrace then [.finished] else if sleepReady then [.dropPending] else [])
  else []

theorem completion_wins (cancelled later expired : Bool) :
    runDueRunner true cancelled later expired = [.finished] ∧
    runDueRunner false true true expired = [.askBack, .armSleep 2, .finished] := by
  constructor <;> rfl

theorem drop_after_recall (ready cancelled later expired : Bool) :
    RunnerEvent.dropPending ∈ runDueRunner ready cancelled later expired ↔
      ready = false ∧ cancelled = true ∧ later = false ∧ expired = true := by
  cases ready <;> cases cancelled <;> cases later <;> cases expired <;> simp [runDueRunner]

structure Stop where
  cancelled : Bool
  exiting : Bool

def stopped (s : Stop) : Bool := s.cancelled || s.exiting

inductive IdleEvent where
  | reported (success : Bool)
  | checkAge
  | incident

/-- A completed report, even an error, precedes the age check.
Age is measured in nanoseconds to preserve the strict Duration comparison. -/
def runIdleReclamation (draining : Bool) (s : Stop) (report : Option Bool)
    (ageNs : Nat) : List IdleEvent :=
  if draining || stopped s then []
  else match report with
    | none => []
    | some ok => [.reported ok, .checkAge] ++
        (if ageNs > 3600 * 1000000000 then [.incident] else [])

theorem idle_suppressed (draining : Bool) (s : Stop) (report : Option Bool) (ageNs : Nat)
    (h : draining = true ∨ s.cancelled = true ∨ s.exiting = true) :
    runIdleReclamation draining s report ageNs = [] := by
  rcases h with h | h | h <;> simp [runIdleReclamation, stopped, h]

theorem incident_after_report (draining : Bool) (s : Stop) (report : Option Bool) (ageNs : Nat) :
    IdleEvent.incident ∈ runIdleReclamation draining s report ageNs ↔
      draining = false ∧ stopped s = false ∧ report.isSome = true ∧ ageNs > 3600 * 1000000000 := by
  cases draining <;> cases hs : stopped s <;> cases report <;>
    by_cases late : ageNs > 3600 * 1000000000 <;> simp [runIdleReclamation, hs, late]

structure Visit where
  db : Nat
  before : Stop
  atSelect : Stop
  ready : Bool

/-- Each observation belongs to one entry of the snapshot returned by take_due. -/
def visitDue : List Visit → List Nat
  | [] => []
  | v :: vs =>
    if stopped v.before || stopped v.atSelect then []
    else if v.ready then v.db :: visitDue vs else []

theorem stop_ends_visits (v : Visit) (vs : List Visit)
    (h : stopped v.before = true ∨ stopped v.atSelect = true) :
    visitDue (v :: vs) = [] := by
  rcases h with h | h <;> simp [visitDue, h]

theorem visits_in_order (vs : List Visit) :
    ∃ rest, visitDue vs ++ rest = vs.map Visit.db := by
  induction vs with
  | nil => exact ⟨[], rfl⟩
  | cons v vs ih =>
    obtain ⟨rest, hr⟩ := ih
    rw [visitDue]
    split
    · exact ⟨(v :: vs).map Visit.db, rfl⟩
    · split
      · exact ⟨rest, by simp only [List.cons_append, List.map_cons, hr]⟩
      · exact ⟨(v :: vs).map Visit.db, rfl⟩

end RTDB.Cell.AgentSchedule
