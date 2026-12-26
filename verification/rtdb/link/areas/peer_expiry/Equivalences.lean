import RTDB.Link.Generated
import RTDB.Trust.CertificateEnd

namespace RTDB.Link.peer_expiry

open RTDB.Trust.CertificateEnd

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
  omega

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
  omega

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

#print axioms poll_has_time_at_every_clock
#print axioms link_can_bind
#print axioms binding_is_final
#print axioms link_tick_window
#print axioms link_stands_at
#print axioms admission_precedes_end
#print axioms link_peer_window
#print axioms poll_precedes_end

end RTDB.Link.peer_expiry
