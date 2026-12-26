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

#print axioms link_can_bind
#print axioms binding_is_final
#print axioms link_tick_window
#print axioms link_peer_window
#print axioms poll_precedes_end

end RTDB.Link.peer_expiry
