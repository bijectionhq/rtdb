import Std

namespace RTDB.Erase.KeyringLease

structure Lease where
  started : Nat
  observed : Nat
  deriving DecidableEq

def Lease.holds (lease : Lease) (lKey now : Nat) : Prop := now < lease.started + lKey

def openerLimits (own opener : Nat) : Prop := opener < own

/-- All arrivals through the tick of a failed renewal share the failure. -/
def coversArrival (asked finished : Nat) : Prop := ¬ finished < asked

/-- Enough time remains to open another leased key. -/
def hasMargin (now until half : Nat) : Prop := now < until ∧ half < until - now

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

namespace RTDB.Erase.KeyringLease.Retirement

/- One projection of the durable ledger onto a scope. A successful write is a
   witnessed arm and a successful CAS. A failed round, overflow or failed CAS
   supplies no evidence. Times below are logical ticks in a common unit.
   The physical premises are that a post-settlement ceiling bounds the last
   revocation and its rate-adjusted wait covers the reader's lease. -/
def write (old : Nat) (sample : Option Nat) (wait : Nat) : Option Nat :=
  sample.map fun t => max old (t + wait)

-- The in-pass set contains this scope exactly when prepare succeeded.
def prepare (old : Nat) (prepared sample : Option Nat) (wait : Nat) : Option Nat :=
  match prepared with
  | none => write old sample wait
  | some d => some d

def finish (old : Nat) (first last : Option Nat) (wait : Nat) : Option Nat := do
  let before ← prepare old none first wait
  write before last wait

inductive Claim where
  | deleted
  | missing (rings : List Nat)
  deriving DecidableEq

def releasable (claim : Claim) (retired : List Nat) : Bool :=
  match claim with
  | .deleted => true
  | .missing rings => !rings.isEmpty && rings.all (fun r => retired.contains r)

-- A work-free pass can release an ordinary unsealed deletion without a
-- sample. This transition concerns a scope under which a key was retired.
def release (old : Nat) (first last : Option Nat) (wait : Nat)
    (claim : Claim) (retired : List Nat) : Option Nat := do
  let d ← finish old first last wait
  if releasable claim retired then some d else none

theorem duplicate_prepare (old d wait : Nat) (sample : Option Nat) :
    prepare old (some d) sample wait = some d := rfl

theorem replay_same_evidence (old a b wait : Nat) :
    finish (max (max old (a + wait)) (b + wait)) (some a) (some b) wait =
      finish old (some a) (some b) wait := by
  change some (max (max (max (max old (a + wait)) (b + wait)) (a + wait)) (b + wait)) =
    some (max (max old (a + wait)) (b + wait))
  congr 1
  omega

theorem release_evidence {old wait deadline : Nat} {first last : Option Nat}
    {claim : Claim} {retired : List Nat}
    (ok : release old first last wait claim retired = some deadline) :
    ∃ a b, first = some a ∧ last = some b ∧ old ≤ deadline ∧
      a + wait ≤ deadline ∧ b + wait ≤ deadline ∧ releasable claim retired = true := by
  cases first with
  | none => simp [release, finish, prepare, write] at ok
  | some a =>
    cases last with
    | none => simp [release, finish, prepare, write] at ok
    | some b =>
      cases ready : releasable claim retired with
      | false => simp [release, finish, prepare, write, ready] at ok
      | true =>
        have eq : max (max old (a + wait)) (b + wait) = deadline := by
          simpa [release, finish, prepare, write, ready] using ok
        exact ⟨a, b, rfl, rfl, by omega, by omega, by omega, rfl⟩

theorem missing_needs_every_ring {rings retired : List Nat}
    (ok : releasable (.missing rings) retired = true) :
    rings ≠ [] ∧ ∀ r ∈ rings, r ∈ retired := by
  cases rings with
  | nil => simp [releasable] at ok
  | cons r rs => simpa [releasable, List.all_eq_true] using ok

theorem released_deadline_covers_chunk
    {old wait deadline revoked started observed now lKey ceiling : Nat}
    {first : Option Nat} {claim : Claim} {retired : List Nat} {lease : Lease}
    (ok : release old first (some ceiling) wait claim retired = some deadline)
    (settled : revoked ≤ ceiling) (rate : lKey ≤ wait)
    (opened : readHome revoked started observed = some lease) (allowed : lease.holds lKey now) :
    now < deadline := by
  obtain ⟨_, b, _, eq, _, _, bound, _⟩ := release_evidence ok
  have same := Option.some.inj eq
  have live := read_before_revocation_bounds_each_chunk opened allowed
  omega

-- Projecting two overlapping retirement records onto the same scope
-- leaves the same maximum in either successful CAS order.
theorem overlapping_writes_commute (old a b wait : Nat) :
    (write old (some a) wait).bind (fun d => write d (some b) wait) =
    (write old (some b) wait).bind (fun d => write d (some a) wait) := by
  change some (max (max old (a + wait)) (b + wait)) =
    some (max (max old (b + wait)) (a + wait))
  congr 1
  omega

def held (deadline : Nat) (floor : Option Nat) : Bool :=
  match floor with
  | none => true
  | some t => decide (t < deadline)

theorem expiry_after_quiescence (old a b wait floor : Nat)
    (pastOld : old ≤ floor) (pastFirst : a + wait ≤ floor) (pastLast : b + wait ≤ floor) :
    (finish old (some a) (some b) wait).map (fun d => held d (some floor)) = some false := by
  change some (decide (floor < max (max old (a + wait)) (b + wait))) = some false
  have past : ¬ floor < max (max old (a + wait)) (b + wait) := by omega
  rw [decide_eq_false past]

theorem silence_keeps_the_lease (deadline : Nat) : held deadline none = true := rfl

-- A staged entry or a seal without a sidecar is itself recovery evidence.
-- At the crash cut immediately after regional settlement only the first
-- deadline is durable. Restart can retry exactly while custody remains.
inductive Custody where
  | retry (deadline : Nat)
  | removed (deadline : Nat)
  deriving DecidableEq

def afterSettlement (prepared wait : Nat) (post : Option Nat) : Custody :=
  match write prepared post wait with
  | none => .retry prepared
  | some d => .removed d

def restart (wait first last : Nat) : Custody → Custody
  | .removed d => .removed d
  | .retry d => afterSettlement (max d (first + wait)) wait (some last)

theorem failed_refresh_keeps_custody (d wait : Nat) :
    afterSettlement d wait none = .retry d := rfl

theorem restart_covers_last_settlement (d wait first last : Nat) :
    restart wait first last (afterSettlement d wait none) =
      .removed (max (max d (first + wait)) (last + wait)) := rfl

-- Deleting the marker before the refresh turns a crash into permanent
-- loss of the retry even though the reader can still open at tick 35.
example : restart 10 31 32 (.removed 11) = .removed 11 ∧
    restart 10 31 32 (afterSettlement 11 10 none) = .removed 42 ∧
    Lease.holds ⟨29, 29⟩ 10 35 ∧ 11 ≤ 35 := by decide

-- Lost receipt after the first write. The retry retains the old maximum.
example : finish 110 (some 20) (some 30) 10 = some 110 := by decide
example : release 0 none (some 30) 10 .deleted [] = none := by decide
example : release 0 (some 1) none 10 .deleted [] = none := by decide
example : release 0 (some 1) (some 30) 10 (.missing []) [] = none := by decide
example : release 0 (some 1) (some 30) 10 (.missing [1, 2]) [1] = none := by decide
example : release 0 (some 1) (some 30) 10 (.missing [1, 2]) [2, 1] = some 40 := by decide
-- Releasing on prepare alone loses a reader that opened during the pass.
example : prepare 0 none (some 1) 10 = some 11 ∧
    readHome 30 28 29 = some ⟨28, 29⟩ ∧ Lease.holds ⟨28, 29⟩ 10 35 ∧
    11 ≤ 35 ∧ release 0 (some 1) (some 30) 10 .deleted [] = some 40 := by decide
-- Replacing the CAS maximum by the last arriving deadline shortens a
-- concurrent retirement at 100 to the replay's 40.
example : write 110 (some 30) 10 = some 110 ∧ 30 + 10 < 100 := by decide

end RTDB.Erase.KeyringLease.Retirement
