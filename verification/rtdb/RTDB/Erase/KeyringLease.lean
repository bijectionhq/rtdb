import Std

namespace RTDB.Erase.KeyringLease

structure Lease where
  started : Nat
  observed : Nat
  deriving DecidableEq

def Lease.holds (lease : Lease) (lKey now : Nat) : Prop := now < lease.started + lKey

instance (lease : Lease) (lKey now : Nat) : Decidable (lease.holds lKey now) := by
  unfold Lease.holds
  infer_instance

/-- A successful home read observes a live key between the start of the read and revocation. -/
def readHome (revoked started observed : Nat) : Option Lease :=
  if started ≤ observed ∧ observed < revoked then some ⟨started, observed⟩ else none

def renew (lKey revoked now observed : Nat) (lease : Lease) : Option Lease :=
  if lease.holds lKey now then some lease else readHome revoked now observed

theorem live_renewal_keeps_its_original_deadline (lKey revoked now observed : Nat) (lease : Lease)
    (live : lease.holds lKey now) : renew lKey revoked now observed lease = some lease := by
  simp [renew, live]

theorem expired_renewal_reads_afresh (lKey revoked now observed : Nat) (lease : Lease)
    (ended : ¬lease.holds lKey now) : renew lKey revoked now observed lease = readHome revoked now observed := by
  simp [renew, ended]

theorem home_read_after_revocation_refuses {revoked started observed : Nat} (late : revoked ≤ started) :
    readHome revoked started observed = none := by
  unfold readHome
  split
  · rename_i present
    have before := present.2
    have after := present.1
    omega
  · rfl

theorem read_before_revocation_bounds_each_chunk {lKey revoked started observed now : Nat} {lease : Lease}
    (opened : readHome revoked started observed = some lease) (allowed : lease.holds lKey now) :
    now < revoked + lKey := by
  unfold readHome at opened
  split at opened
  · rename_i present
    have issued : (⟨started, observed⟩ : Lease) = lease := Option.some.inj opened
    subst lease
    have before := present.2
    have after := present.1
    change now < started + lKey at allowed
    omega
  · contradiction

/-- Chunk times are sampled after the plaintext copy or read and immediately before the AEAD call. -/
def sealChunks (lKey : Nat) (lease : Lease) : List Nat → Option (List Nat)
  | [] => some []
  | now :: rest =>
      if lease.holds lKey now then (sealChunks lKey lease rest).map (now :: ·) else none

theorem expired_chunk_stops_its_attempt (lKey : Nat) (lease : Lease) (now : Nat) (rest : List Nat)
    (expired : ¬lease.holds lKey now) : sealChunks lKey lease (now :: rest) = none := by
  simp [sealChunks, expired]

theorem complete_attempt_checks_every_chunk {lKey : Nat} {lease : Lease} {times sealed : List Nat}
    (accepted : sealChunks lKey lease times = some sealed) :
    sealed = times ∧ ∀ now ∈ sealed, lease.holds lKey now := by
  induction times generalizing sealed with
  | nil =>
      have empty : sealed = [] := (Option.some.inj accepted).symm
      simp [empty]
  | cons now tail ih =>
      by_cases live : lease.holds lKey now
      · cases rest : sealChunks lKey lease tail with
        | none => simp [sealChunks, live, rest] at accepted
        | some suffix =>
            have output : now :: suffix = sealed := by simpa [sealChunks, live, rest] using accepted
            obtain ⟨same, checked⟩ := ih rest
            subst sealed
            subst suffix
            refine ⟨rfl, ?_⟩
            intro t member
            rcases List.mem_cons.mp member with rfl | inTail
            · exact live
            · exact checked t inTail
      · simp [sealChunks, live] at accepted

/-- A completed attempt supplies its entire output; an ended lease supplies no part of the next attempt's output. -/
def sealWith (lKey : Nat) : Nat → List (Lease × List Nat) → Option (Lease × List Nat)
  | 0, _ | _, [] => none
  | budget + 1, (lease, times) :: rest =>
      match sealChunks lKey lease times with
      | some chunks => some (lease, chunks)
      | none => sealWith lKey budget rest

theorem retry_after_expiry_discards_the_attempt (lKey budget : Nat) (lease : Lease) (times : List Nat)
    (later : List (Lease × List Nat)) (stopped : sealChunks lKey lease times = none) :
    sealWith lKey (budget + 1) ((lease, times) :: later) = sealWith lKey budget later := by
  simp [sealWith, stopped]

theorem a_seal_uses_one_attempt_within_its_retry_budget {lKey budget : Nat} {tries : List (Lease × List Nat)}
    {lease : Lease} {sealed : List Nat} (accepted : sealWith lKey budget tries = some (lease, sealed)) :
    (lease, sealed) ∈ tries.take budget ∧ ∀ now ∈ sealed, lease.holds lKey now := by
  induction budget generalizing tries with
  | zero => simp [sealWith] at accepted
  | succ budget ih =>
      cases tries with
      | nil => simp [sealWith] at accepted
      | cons attempt later =>
          obtain ⟨issued, times⟩ := attempt
          cases checked : sealChunks lKey issued times with
          | none =>
              obtain ⟨member, live⟩ := ih (by simpa [sealWith, checked] using accepted)
              exact ⟨by simpa only [List.take_succ_cons] using List.mem_cons_of_mem _ member, live⟩
          | some chunks =>
              have output : (issued, chunks) = (lease, sealed) := by simpa [sealWith, checked] using accepted
              obtain ⟨same, live⟩ := complete_attempt_checks_every_chunk checked
              have sameLease : lease = issued := (congrArg Prod.fst output).symm
              have sameTimes : sealed = chunks := (congrArg Prod.snd output).symm
              subst lease
              subst sealed
              exact ⟨by simp [same], live⟩

theorem a_sealed_object_has_no_chunk_at_or_after_the_revocation_bound
    {lKey revoked budget : Nat} {tries : List (Lease × List Nat)}
    {lease : Lease} {sealed : List Nat} (accepted : sealWith lKey budget tries = some (lease, sealed))
    (leases : ∀ attempt ∈ tries.take budget,
      readHome revoked attempt.1.started attempt.1.observed = some attempt.1) :
    ∀ now ∈ sealed, now < revoked + lKey := by
  obtain ⟨used, live⟩ := a_seal_uses_one_attempt_within_its_retry_budget accepted
  intro now member
  exact read_before_revocation_bounds_each_chunk (leases _ used) (live now member)

/-- The encrypted window has arrived before the lease lookup. Use the same
per-chunk clock check as sealing, with a final check before returning bytes.
Local cache eviction can additionally refuse any of these samples. -/
def openWindow (lKey revoked arrived observed released : Nat)
    (held : Lease) (chunks : List Nat) : Option (List Nat) := do
  let lease ← renew lKey revoked arrived observed held
  sealChunks lKey lease (chunks ++ [released])

theorem stalled_window_refuses {lKey revoked arrived observed released : Nat}
    {held : Lease} {chunks : List Nat}
    (issued : readHome revoked held.started held.observed = some held)
    (stalled : revoked + lKey ≤ arrived) :
    openWindow lKey revoked arrived observed released held chunks = none := by
  have expired : ¬ held.holds lKey arrived :=
    fun live => Nat.not_lt_of_ge stalled (read_before_revocation_bounds_each_chunk issued live)
  unfold openWindow
  rw [expired_renewal_reads_afresh _ _ _ _ _ expired,
    home_read_after_revocation_refuses (show revoked ≤ arrived by omega)]
  rfl

theorem window_checks_through_return {lKey revoked arrived observed released : Nat}
    {held : Lease} {chunks checked : List Nat}
    (issued : readHome revoked held.started held.observed = some held)
    (accepted : openWindow lKey revoked arrived observed released held chunks = some checked) :
    ∀ sample ∈ chunks ++ [released], sample < revoked + lKey := by
  unfold openWindow renew at accepted
  split at accepted
  · change sealChunks lKey held (chunks ++ [released]) = some checked at accepted
    obtain ⟨rfl, live⟩ := complete_attempt_checks_every_chunk accepted
    exact fun sample member => read_before_revocation_bounds_each_chunk issued (live sample member)
  · cases fresh : readHome revoked arrived observed with
    | none => simp [fresh] at accepted
    | some lease =>
      rw [fresh] at accepted
      change sealChunks lKey lease (chunks ++ [released]) = some checked at accepted
      obtain ⟨rfl, live⟩ := complete_attempt_checks_every_chunk accepted
      exact fun sample member => read_before_revocation_bounds_each_chunk fresh (live sample member)

example : openWindow 30 5 4 4 29 ⟨0, 1⟩ [6] = some [6, 29] := by decide
example : openWindow 30 5 4 4 30 ⟨0, 1⟩ [6] = none := by decide
example : openWindow 30 5 35 36 37 ⟨0, 1⟩ [36] = none := by decide

end RTDB.Erase.KeyringLease
