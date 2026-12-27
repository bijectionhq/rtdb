import RTDB.Link.Generated
import Logkeeper.WitnessedTime
import RTDB.Trust.CertificateEnd

namespace RTDB.Link.peer_expiry

open RTDB.Trust.CertificateEnd

theorem link_earlier_spec (expiry lag floor : Int) :
    earlier_spec expiry lag floor = adjusted expiry lag floor := by
  unfold earlier_spec adjusted
  split <;> split <;> first | rfl | omega

#print axioms link_earlier_spec

theorem link_wall_usable (micros : Int) (representable : Bool) :
    wall_usable micros representable ↔ usableWall micros representable := by
  simp [wall_usable, usableWall, and_assoc]

theorem link_live_peer (sampled : Option Bool) :
    live_peer sampled ↔ positiveSample sampled := by
  simp [live_peer, positiveSample]

theorem link_io_after_poll (timerReady : Option Bool) :
    io_after_poll timerReady ↔ permitsIo timerReady := by
  simp [io_after_poll, permitsIo]

theorem link_can_bind (tls bound backwards : Bool) :
    can_bind tls bound backwards ↔ initialBinding tls bound backwards := by
  cases tls <;> cases bound <;> cases backwards <;> simp [can_bind, initialBinding]

/-- A fresh handshake sample cannot replace a lifetime already bound to this stream. -/
theorem binding_is_final (tls backwards : Bool) : ¬ can_bind tls true backwards := by
  rw [link_can_bind]
  simp [initialBinding]

theorem link_tick_window (regressed reversed due : Bool) :
    tick_window regressed reversed due ↔ orderedSample regressed reversed due := by
  cases regressed <;> cases reversed <;> cases due <;> simp [tick_window, orderedSample]

theorem link_stands_at (usable : Bool) (reading endpoint : Int) :
    stands_at usable reading endpoint ↔ admissibleEnd usable reading endpoint := by
  simp [stands_at, admissibleEnd]

/-- Admission itself precedes the true end even before the stream has a monotonic timer. -/
theorem admission_precedes_end {reading time notAfter behind : Nat} {usable : Bool}
    (skew : time ≤ reading + behind)
    (accepted : stands_at usable (Int.ofNat reading) (Int.ofNat (notAfter - behind))) :
    usable = true ∧ time < notAfter := by
  obtain ⟨wall, valid⟩ := (link_stands_at _ _ _).mp accepted
  refine ⟨valid, no_use_follows_the_end skew ?_⟩
  unfold Live
  exact Int.ofNat_lt.mp wall

theorem link_peer_window (elapsed lifetime : Nat) (usable : Bool) (wall endpoint : Int) :
    peer_window elapsed lifetime usable wall endpoint ↔ beforeExpiry elapsed lifetime usable wall endpoint := by
  simp [peer_window, stands, beforeExpiry]

/-- At the adjusted endpoint a successful poll leaves time on both clocks. -/
theorem poll_precedes_end {elapsed lifetime reading time notAfter behind : Nat} {usable : Bool}
    (skew : time ≤ reading + behind)
    (live : peer_window elapsed lifetime usable (Int.ofNat reading) (Int.ofNat (notAfter - behind))) :
    elapsed < lifetime ∧ time < notAfter := by
  obtain ⟨remaining, wall, _⟩ := (link_peer_window _ _ _ _ _).mp live
  refine ⟨remaining, no_use_follows_the_end skew ?_⟩
  unfold Live
  exact Int.ofNat_lt.mp wall

/-- A poll accepted by both production gates keeps tick order, cannot cross the
monotonic deadline and still leaves time after suspension and wall clock skew. -/
theorem poll_has_time_at_every_clock
    {previous first last deadline elapsed lifetime reading time notAfter behind : Nat}
    {usable : Bool}
    (skew : time ≤ reading + behind)
    (ordered : tick_window (decide (first < previous)) (decide (last < first)) (decide (last ≥ deadline)))
    (live : peer_window elapsed lifetime usable (Int.ofNat reading) (Int.ofNat (notAfter - behind))) :
    previous ≤ first ∧ first ≤ last ∧ last < deadline ∧ elapsed < lifetime ∧ time < notAfter := by
  rw [link_tick_window] at ordered
  simp [orderedSample] at ordered
  obtain ⟨remaining, unexpired⟩ := poll_precedes_end skew live
  omega

open scoped Classical in
/-- Checking the optional stream lifetime succeeds only on a bound, uncancelled peer,
with a representable wall sample, ordered ticks and remaining time on both clocks. -/
theorem checked_peer_precedes_end
    {previous first last deadline reading time notAfter behind : Nat}
    {window : Option (Nat × Nat)} {closed representable : Bool}
    (skew : time ≤ reading + behind)
    (checked : live_peer (window.map fun span =>
      decide (closed = false ∧
        tick_window (decide (first < previous)) (decide (last < first)) (decide (last ≥ deadline)) ∧
        peer_window span.1 span.2 (decide (wall_usable (Int.ofNat reading) representable))
          (Int.ofNat reading) (Int.ofNat (notAfter - behind))))) :
    (∃ elapsed lifetime, window = some (elapsed, lifetime) ∧ elapsed < lifetime) ∧
      closed = false ∧ representable = true ∧ Int.ofNat reading < 9223372036854775807 ∧
      previous ≤ first ∧ first ≤ last ∧ last < deadline ∧ time < notAfter := by
  rw [link_live_peer] at checked
  cases window with
  | none => simp [positiveSample] at checked
  | some span =>
    simp only [positiveSample, Option.map, Option.some.injEq, decide_eq_true_eq] at checked
    obtain ⟨active, ordered, live⟩ := checked
    obtain ⟨start, finish, early, remaining, beforeEnd⟩ := poll_has_time_at_every_clock skew ordered live
    obtain ⟨_, _, valid⟩ := (link_peer_window _ _ _ _ _).mp live
    obtain ⟨converted, _, finite⟩ := (link_wall_usable _ _).mp (of_decide_eq_true valid)
    exact ⟨⟨span.1, span.2, rfl, remaining⟩, active, converted, finite, start, finish, early, beforeEnd⟩

open scoped Classical in
/-- The actual I/O gate still requires an unexpired sample even when the timer is pending. -/
theorem permitted_io_precedes_end
    {previous first last deadline elapsed lifetime reading time notAfter behind : Nat}
    {closed ready usable : Bool}
    (skew : time ≤ reading + behind)
    (permit : io_after_poll (if closed = false ∧
      tick_window (decide (first < previous)) (decide (last < first)) (decide (last ≥ deadline)) ∧
      peer_window elapsed lifetime usable (Int.ofNat reading) (Int.ofNat (notAfter - behind))
      then some ready else none)) :
    closed = false ∧ ready = false ∧ previous ≤ first ∧ first ≤ last ∧ last < deadline ∧
      elapsed < lifetime ∧ time < notAfter := by
  rw [link_io_after_poll] at permit
  unfold permitsIo at permit
  split at permit
  · rename_i live
    exact ⟨live.1, Option.some.inj permit, poll_has_time_at_every_clock skew live.2.1 live.2.2⟩
  · contradiction

#print axioms link_io_after_poll
#print axioms permitted_io_precedes_end
#print axioms link_wall_usable
#print axioms link_live_peer
#print axioms checked_peer_precedes_end
#print axioms poll_has_time_at_every_clock
#print axioms link_can_bind
#print axioms binding_is_final
#print axioms link_tick_window
#print axioms link_stands_at
#print axioms admission_precedes_end
#print axioms link_peer_window
#print axioms poll_precedes_end

open Logkeeper.WitnessedTime

theorem link_carry_spec (floor : Option Int) (ceiling : Int) (elapsed : Nat) :
    carry_spec ceiling elapsed = (Relay.carry ⟨floor, some ceiling⟩ elapsed).ceiling := by
  change (if ceiling + elapsed > Logkeeper.i64Max then none else some (ceiling + elapsed)) = _
  by_cases fits : ceiling + elapsed ≤ Logkeeper.i64Max
  · rw [Relay.carry_some fits]
    exact if_neg (not_lt.mpr fits)
  · rw [Relay.carry_past_carrier fits]
    exact if_pos (lt_of_not_ge fits)

#print axioms link_carry_spec

end RTDB.Link.peer_expiry
