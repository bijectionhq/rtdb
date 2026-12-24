import RTDB.Writer.Session

namespace RTDB.Liveness.Default

open RTDB.Writer RTDB.Writer.Session

structure ElectionWindow where
  state : State
  following : state.phase = .follower
  cover : Nat
  epoch : Nat
  fresh : nextEpoch state.seen = some epoch
  coversApplied : state.applied ≤ cover

def ElectionWindow.events (window : ElectionWindow) : List Event :=
  [.claim (.quiet 0) none, .claimed window.epoch window.cover,
   .ledgerInstalled window.epoch, .applied window.cover]

def advance (state : State) (events : List Event) : State × List Effect :=
  match events with
  | [] => (state, [])
  | event :: later =>
    let (next, emitted) := step state event
    let (final, remaining) := advance next later
    (final, emitted ++ remaining)

theorem unobstructed_claim_serves (window : ElectionWindow) :
    let result := advance window.state window.events
    result.1.phase = .writable window.epoch window.cover [] ∧ .serve window.cover ∈ result.2 := by
  obtain ⟨state, following, cover, epoch, fresh, coversApplied⟩ := window
  have covers : ¬ cover < state.applied := Nat.not_lt_of_ge coversApplied
  by_cases same : state.applied = cover
  · simp [ElectionWindow.events, advance, step, following, fresh, claimAdmission, handoffOk, ready_eq, same]
  · simp [ElectionWindow.events, advance, step, following, fresh, claimAdmission, handoffOk, ready_eq, covers, same,
      Nat.max_eq_right coversApplied]

private theorem followsTrace {Trace : Nat → State} {delivered : Nat → Event}
    (transition : ∀ t, Trace (t + 1) = (step (Trace t) (delivered t)).1)
    (events : List Event) (start : Nat)
    (delivery : ∀ i (inWindow : i < events.length), delivered (start + i) = events[i]) :
    Trace (start + events.length) = (advance (Trace start) events).1 := by
  induction events generalizing start with
  | nil => simp [advance]
  | cons event rest ih =>
    have first : delivered start = event := by
      have head := delivery 0 (by simp)
      change delivered start = event at head
      exact head
    have reached : Trace (start + 1) = (step (Trace start) event).1 := by
      rw [transition, first]
    have later (i : Nat) (inside : i < rest.length) : delivered (start + 1 + i) = rest[i] := by
      have next := delivery (i + 1) (by simp; omega)
      rw [show start + 1 + i = start + (i + 1) by omega]
      simpa only [List.getElem_cons_succ] using next
    have done := ih (start + 1) later
    rw [reached] at done
    simpa [advance, Nat.add_assoc, Nat.add_comm 1 rest.length] using done

def Writable (state : State) : Prop := ∃ epoch cover flight, state.phase = .writable epoch cover flight

structure FairContention (Trace : Nat → State) (delivered : Nat → Event) where
  stableFrom : Nat
  transition : ∀ t, Trace (t + 1) = (step (Trace t) (delivered t)).1
  offersWhenStalled : ∀ t, stableFrom ≤ t → (∀ future ≥ t, ¬ Writable (Trace future)) →
    ∃ start, t ≤ start ∧ ∃ window : ElectionWindow, Trace start = window.state ∧
      ∀ i (inWindow : i < window.events.length), delivered (start + i) = window.events[i]

theorem default_converges {Trace : Nat → State} {delivered : Nat → Event}
    (fair : FairContention Trace delivered) :
    ∀ after, ∃ serving ≥ after, Writable (Trace serving) := by
  intro after
  apply Classical.byContradiction
  intro stalled
  have none : ∀ future ≥ max fair.stableFrom after, ¬ Writable (Trace future) := by
    intro t ht writer
    exact stalled ⟨t, Nat.le_trans (Nat.le_max_right ..) ht, writer⟩
  obtain ⟨start, begins, window, initial, delivery⟩ :=
    fair.offersWhenStalled (max fair.stableFrom after) (Nat.le_max_left ..) none
  have actual := followsTrace fair.transition window.events start delivery
  rw [initial] at actual
  exact none (start + window.events.length) (by omega)
    ⟨window.epoch, window.cover, [], actual ▸ (unobstructed_claim_serves window).1⟩

theorem unfenced_replay_cannot_replace_install :
    let follower : State := ⟨.follower, 0, 0⟩
    let events : List Event := [.claim (.quiet 0) none, .claimed 1 4, .applied 4]
    (advance follower events).1.phase = .install 1 4 := by decide

end RTDB.Liveness.Default
