import RTDB.System.Multi.ServingAuthority
import RTDB.Writer.Tenure

/-! One database, one appending owner.

`cell/src/lifecycle/tenure.rs` decides which writer a residency may install and keep. The register decides which tenure
exists. This module joins the two: an installed seat was named by the head at its confirming observation, so two installed
seats that can both still append are the same seat, and a seat whose segment another writer's head replaced appends nothing
new, is never named again and never confirms again.

`Installed.observed` is the call-site premise. `Seats::reobserve` reads the register, and `matches_segment_tenure` or
`matches_owned_tenure` compares its pool, segment, owner and epoch with the seat. Nothing here proves those reads. -/

set_option autoImplicit false

namespace RTDB.System.Multi.SeatOwnership

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open Writer.Tenure (Grant Matches FreshQuorum exclusive displaced displaced_never_reopens unique_append)

/-! ## The production decisions (link area `seat_ownership`) -/

def admits (sealedAt lowest : Nat) (pinned : Bool) : Bool :=
  decide (lowest ≤ sealedAt) && (!pinned || decide (sealedAt = lowest))

def serves (occupied names : Bool) : Bool := occupied && names

def continues (held opened : Nat) (recorded : Bool) : Bool := !recorded || decide (opened = held)

def authorizes (decided current : Nat) (same : Bool) : Bool := decide (current = decided) && same

def succeeds (predecessor current : Nat) (names : Bool) : Bool := decide (predecessor < current) && names

def covers (subject version : Nat) (sameWriter : Bool) : Bool := decide (subject = version) && sameWriter

/-- `SealedTenure::select` then `SealedTenure::confirm`. -/
def install (sealedAt lowest opened observed : Nat) (pinned serving : Bool) : Option Nat :=
  if admits sealedAt lowest pinned = true ∧ opened = sealedAt ∧ observed = sealedAt ∧ serving = true then
    some sealedAt else none

/-- `Tenure::reseated`. -/
def reseat (held opened : Nat) (recorded serving : Bool) : Option Nat :=
  if continues held opened recorded = true ∧ serving = true then some opened else none

theorem install_spec {sealedAt lowest opened observed epoch : Nat} {pinned serving : Bool}
    (installed : install sealedAt lowest opened observed pinned serving = some epoch) :
    epoch = sealedAt ∧ opened = epoch ∧ lowest ≤ epoch ∧ (pinned = true → epoch = lowest) ∧
      observed = epoch ∧ serving = true := by
  unfold install at installed
  split at installed
  next ok =>
    obtain rfl := Option.some.inj installed
    obtain ⟨selected, opens, current, serving⟩ := ok
    have above : lowest ≤ sealedAt ∧ (pinned = true → sealedAt = lowest) := by
      cases pinned <;> simp [admits] at selected ⊢ <;> omega
    exact ⟨rfl, opens, above.1, above.2, current, serving⟩
  · cases installed

theorem reseat_spec {held opened epoch : Nat} {serving : Bool}
    (reseated : reseat held opened true serving = some epoch) : epoch = held ∧ serving = true := by
  unfold reseat at reseated
  split at reseated
  next ok =>
    obtain rfl := Option.some.inj reseated
    exact ⟨by simpa [continues] using ok.1, ok.2⟩
  · cases reseated

/-- A seat installed above the floor of its standing serves under the grant that standing gave. -/
theorem installed_is_eligible {current : ServingAuthority.Current} {db : Compose.DatabaseId} {id : Compose.SessionId}
    {retired sealedAt opened observed epoch : Nat} {pinned serving : Bool}
    (installed : install sealedAt (retired + 1) opened observed pinned serving = some epoch)
    (delivered : current db id epoch = some (.serving retired)) :
    ServingAuthority.Eligible current db id epoch :=
  ⟨retired, delivered, (install_spec installed).2.2.1⟩

/-! ## Two owners -/

variable {W R X D : Type} {H : ChainHash D R} {d0 : D}

/-- A seat a residency installed or reseated at the observation `s`. -/
structure Installed {s : Sys Nat W R X} (wf : WriterFaithfulTenure s) (grant : Grant) where
  occupied : Bool
  names : Bool
  admitted : serves occupied names = true
  observed : names = true → Matches wf grant

theorem Installed.matches {s : Sys Nat W R X} {wf : WriterFaithfulTenure s} {grant : Grant}
    (seat : Installed wf grant) : Matches wf grant := by
  have both := seat.admitted
  simp only [serves, Bool.and_eq_true] at both
  exact seat.observed both.2

private theorem installed_segment {s : Sys Nat W R X} {S : Nat} (inv : Inv s) (hot : s.head = .hot S) :
    ∃ i, s.installed S = some i := by
  have ok := inv.head_ok
  unfold HeadOk at ok
  rw [hot] at ok
  exact ok.1

variable {s r t : Sys Nat W R X} {ws : WriterFaithfulTenure s} {wr : WriterFaithfulTenure r}
  {wt : WriterFaithfulTenure t} {old next : Grant}

/-- Two seats confirmed at any two observations, both still able to gather a fresh quorum, are one seat. -/
theorem one_owner_can_append (inj : ChainInjective H) (left : Reachable H d0 s) (right : Reachable H d0 r)
    (first : TenureHistorySteps H d0 s ws t wt) (second : TenureHistorySteps H d0 r wr t wt)
    (a : Installed ws old) (b : Installed wr next)
    (poolA : t.pool = old.pool) (poolB : t.pool = next.pool)
    (votesA : FreshQuorum t old.segment) (votesB : FreshQuorum t next.segment) : old = next :=
  exclusive inj left right first second a.matches b.matches poolA poolB votesA votesB

/-- Two seats never both get an acknowledged write at one position: it is one segment, one writer and one record.
The earlier seat's write is committed where it was acknowledged, at `s`, and `t` is any later observation. -/
theorem one_owner_per_acknowledged_position (inj : ChainInjective H) (reach : Reachable H d0 s)
    (run : TenureHistorySteps H d0 s ws t wt) (a : Installed ws old) (b : Installed wt next)
    {g h : Genesis Nat W} {p : Nat}
    (gen : s.gen old.segment = some g) (other : t.gen next.segment = some h)
    (lo : g.base ≤ p) (hi : h.base ≤ p)
    (mine : _root_.Logkeeper.Ideal.Committed s old.segment p)
    (theirs : _root_.Logkeeper.Ideal.Committed t next.segment p) :
    old.segment = next.segment ∧ g.writer = h.writer ∧ s.log old.segment p = t.log next.segment p := by
  obtain ⟨_, first⟩ := installed_segment (reachable_inv inj reach) a.matches.1
  obtain ⟨_, second⟩ := installed_segment (reachable_inv inj (run.steps.reachable reach)) b.matches.1
  exact unique_append inj reach run.steps first second gen other lo hi mine theirs

/-- A replaced owner's late write is refused: once another segment is hot, the old one has a fixed end, commits nothing
above it, gathers no fresh quorum, and no later observation installs or keeps its seat. -/
theorem replaced_owner_is_refused (inj : ChainInjective H) (reach : Reachable H d0 s)
    (run : TenureHistorySteps H d0 s ws t wt) (a : Installed ws old) (b : Installed wt next)
    (changed : old.segment ≠ next.segment) :
    ∃ sr, t.sealed old.segment = some sr ∧
      ∀ {v : Sys Nat W R X}, Steps H d0 t v →
        (∀ q, _root_.Logkeeper.Ideal.Committed v old.segment q → q ≤ sr.E) ∧ ¬ FreshQuorum v old.segment ∧
        ∀ wv : WriterFaithfulTenure v, Installed wv old → False := by
  obtain ⟨sr, fenced, _, future⟩ := displaced inj reach run.steps a.matches.1 b.matches.1 changed
  refine ⟨sr, fenced, fun later => ?_⟩
  obtain ⟨bounded, silent⟩ := future later
  exact ⟨bounded, silent, fun wv seat =>
    displaced_never_reopens inj reach run.steps a.matches b.matches.1 changed later wv seat.matches⟩

#print axioms install_spec
#print axioms reseat_spec
#print axioms one_owner_can_append
#print axioms one_owner_per_acknowledged_position
#print axioms replaced_owner_is_refused

end RTDB.System.Multi.SeatOwnership
