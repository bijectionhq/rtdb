/-!
# A certificate that is judged on a host's wall clock

No keeper's time is in reach where a peer channel, an operator's permit or an ingress client's request is judged, so the host
reads its own wall clock. That clock may be behind the time. The premise (X-19) bounds how far, `behind`, and the host counts
the certificate as expired that long before its end (`rtdb_effects::certificate::certificate_cutoff`, `HOST_WALL_BEHIND`, 500 ms).

A host whose clock is further behind breaks the premise, and then uses a certificate past its end by the rest. A clock that is
ahead only ends the use earlier.
-/

namespace RTDB.Trust.CertificateEnd

/-- Rust `now < certificate_cutoff(not_after)`, for the host's reading. A cutoff before the first instant refuses all. -/
def Live (reading notAfter behind : Nat) : Prop := reading < notAfter - behind

/-- `HOST_WALL_BEHIND`, in microseconds. -/
def hostWallBehind : Nat := 500000

/-- A signed clock can represent the exact lower endpoint, including its first reading. -/
def adjusted (expiry lag floor : Int) : Option Int :=
  if floor ≤ expiry - lag then some (expiry - lag) else none

/-- Substituting the earliest reading on underflow refuses every representable reading.
The same strict comparison applies on either side of the Unix epoch. -/
theorem before_adjusted_iff (expiry lag floor reading : Int) (representable : floor ≤ reading) :
    reading < (adjusted expiry lag floor).getD floor ↔ reading + lag < expiry := by
  unfold adjusted
  split <;> simp only [Option.getD] <;> omega

theorem signed_use_precedes_end {expiry lag floor reading time : Int}
    (representable : floor ≤ reading) (skew : time ≤ reading + lag)
    (live : reading < (adjusted expiry lag floor).getD floor) : time < expiry := by
  have room := (before_adjusted_iff expiry lag floor reading representable).mp live
  omega

theorem no_use_follows_the_end {reading time notAfter behind : Nat} (skew : time ≤ reading + behind)
    (live : Live reading notAfter behind) : time < notAfter := by
  unfold Live at live
  omega

/-- **Control.** Without the margin a host within the premise uses the certificate after its end. -/
theorem without_the_margin_a_late_use_passes :
    ∃ reading time notAfter, time ≤ reading + hostWallBehind ∧ Live reading notAfter 0 ∧ notAfter < time :=
  ⟨0, 2, 1, by decide, by unfold Live; decide, by decide⟩

/-- Only an unbound TLS stream with an ordered handshake sample can acquire a lifetime. -/
def initialBinding (tls bound backwards : Bool) : Prop :=
  tls = true ∧ bound = false ∧ backwards = false

/-- The wall reading converts to system time and neither sentinel stands for a reading. -/
def usableWall (micros : Int) (representable : Bool) : Prop :=
  representable = true ∧ -9223372036854775808 < micros ∧ micros < 9223372036854775807

/-- The stream has a bound lifetime and its current sample succeeds. -/
def positiveSample (sampled : Option Bool) : Prop := sampled = some true

/-- No timer is polled after a failed sample. A ready timer ends the lifetime before I/O. -/
def permitsIo (timerReady : Option Bool) : Prop := timerReady = some false

/-- A monotonic sample brackets the wall read without going backwards or reaching the deadline. -/
def orderedSample (regressed reversed due : Bool) : Prop :=
  regressed = false ∧ reversed = false ∧ due = false

/-- At the handshake the adjusted end must be usable and strictly after the signed wall reading. -/
def admissibleEnd (usable : Bool) (reading endpoint : Int) : Prop :=
  reading < endpoint ∧ usable = true

/-- Elapsed time includes suspension. The signed wall reading must independently precede the cutoff. -/
def beforeExpiry (elapsed lifetime : Nat) (usable : Bool) (wall endpoint : Int) : Prop :=
  elapsed < lifetime ∧ wall < endpoint ∧ usable = true

end RTDB.Trust.CertificateEnd

#print axioms RTDB.Trust.CertificateEnd.no_use_follows_the_end
#print axioms RTDB.Trust.CertificateEnd.signed_use_precedes_end
#print axioms RTDB.Trust.CertificateEnd.without_the_margin_a_late_use_passes
