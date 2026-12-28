import RTDB.System.Multi.ServingAuthority
import RTDB.Writer.Tenure

/-! One database, one appending owner.

`cell/src/lifecycle/tenure.rs` decides which writer a residency may install and keep. The register decides which tenure
exists. This module joins the two: an installed seat was named by the head at its confirming observation, so two installed
seats that can both still append are the same seat, and a seat whose segment another writer's head replaced appends nothing
new, is never named again and never confirms again.

`names` is the comparison of an observed head with a seat (`HeadObservation::names_segment` and `names_tenure`).
`installed_of_read` turns it into an installed seat. `Reads` says that the observation shows the head, the pool, the owner
and the epoch that the register held at one instant. The code gives it by type: `HeadObservation::recorded_tenure` decodes
all four from the one stored object of the read, never from the fields a caller can edit, and only a `RecordedTenure`
reaches `Named::read` and `Named::learn`. What stays a premise is that the store returned an object it held during the read,
and that the object decodes to the head and epoch the register's swap wrote (`WriterReplacement.Shown`). `Shown.reads` gives
`Reads` from that over the history whose epochs are the recorded ones (`Log.RecordedEpochs`). -/

set_option autoImplicit false

namespace RTDB.System.Multi.SeatOwnership

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open Writer.Tenure (Grant Matches FreshQuorum exclusive displaced displaced_never_reopens unique_append)

/-! ## The production decisions (link area `seat_ownership`) -/

def admits (sealedAt lowest : Nat) (pinned : Bool) : Bool :=
  decide (lowest ≤ sealedAt) && (!pinned || decide (sealedAt = lowest))

/-- The epoch of the writer in the seat, and the epoch the head names that seat at. -/
def serves (occupied named : Option Nat) : Bool :=
  match occupied with
  | some held => match named with
    | some epoch => decide (held = epoch)
    | none => false
  | none => false

def continues (held opened : Nat) (recorded : Bool) : Bool := !recorded || decide (opened = held)

/-- What a controlled act was decided on: the digest of a Standing, or a segment. -/
inductive Basis (S : Type) where
  | standing (digest : S) | segment (id : Nat)
  deriving DecidableEq

structure Decision (S : Type) where
  epoch : Nat
  basis : Basis S
  deriving DecidableEq

def authorizes {S : Type} [DecidableEq S] (decided current : Decision S) : Bool := decide (current = decided)

def succeeds (predecessor : Nat) (named : Option Nat) : Bool :=
  match named with
  | some epoch => decide (predecessor < epoch)
  | none => false

/-- A `Hot` head: the segment and writer it names, and the ones its recorded genesis binds. -/
structure HotHead (S : Type) where
  segment : Nat
  writer : S
  openedSegment : Nat
  openedWriter : S
  openedNode : Nat

inductive SeatName (S : Type) where
  | segment (id : Nat) (genesis : Bool)
  | tenure (writer : S) (node : Nat) (database opened : Bool)

def binds {S : Type} [DecidableEq S] (hot : HotHead S) (seat : SeatName S) : Bool :=
  decide (hot.segment = hot.openedSegment) && decide (hot.writer = hot.openedWriter) &&
    match seat with
    | .segment id genesis => decide (hot.segment = id) && genesis
    | .tenure writer node database opened =>
      decide (hot.writer = writer) && decide (hot.openedNode = node) && database && opened

def names {S : Type} [DecidableEq S] (inPool scoped_ : Bool) (recorded epoch : Nat) (hot : Option (HotHead S))
    (seat : SeatName S) : Bool :=
  inPool && (!scoped_ || decide (recorded = epoch)) &&
    match hot with
    | some head => binds head seat
    | none => false

def covers (subject version : Nat) (sameWriter : Bool) : Bool := decide (subject = version) && sameWriter

def fenceMatches (installation fenced : Nat) : Bool := decide (installation = fenced)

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

/-- A seat a residency installed or reseated at the observation `s`. `named` is the epoch that head named it at. -/
structure Installed {s : Sys Nat W R X} (wf : WriterFaithfulTenure s) (grant : Grant) where
  occupied : Option Nat
  named : Option Nat
  admitted : serves occupied named = true
  observed : named.isSome = true → Matches wf grant

theorem Installed.matches {s : Sys Nat W R X} {wf : WriterFaithfulTenure s} {grant : Grant}
    (seat : Installed wf grant) : Matches wf grant := by
  refine seat.observed ?_
  have admitted := seat.admitted
  cases found : seat.named with
  | some epoch => rfl
  | none => cases held : seat.occupied <;> simp [serves, found, held] at admitted

/-- An authentic read of the register at `s`: its pool, and for a `Hot` head the segment, the owner and the writer epoch.
`key` maps a writer's public key to its owner identity. -/
structure Reads {S : Type} {s : Sys Nat W R X} (wf : WriterFaithfulTenure s) (key : S → Nat) (pool : Nat) (inPool : Bool)
    (recorded : Nat) (hot : Option (HotHead S)) : Prop where
  pool : inPool = true → s.group = pool
  head : ∀ h, hot = some h → s.head = .hot h.segment ∧ wf.ownerOf h.segment = key h.writer ∧ wf.epochOf h.segment = recorded

/-- Given a certified fence, the membership check accepts exactly the segment of the observed hot head. -/
theorem fence_matches_observed_head {S : Type} {s : Sys Nat W R X} {wf : WriterFaithfulTenure s} {key : S → Nat}
    {pool recorded : Nat} {inPool : Bool} {h : HotHead S}
    (read : Reads wf key pool inPool recorded (some h)) (fenced : Nat) :
    fenceMatches h.segment fenced = true ↔ s.head = .hot fenced := by
  rw [(read.head h rfl).1]
  simp [fenceMatches]

/-- A head that names a seat gives that seat's grant: its pool, its segment or its writer, and the recorded epoch, which
is the seat's own where the register records epochs. -/
theorem named_seat_matches {S : Type} [DecidableEq S] {s : Sys Nat W R X} {wf : WriterFaithfulTenure s} {key : S → Nat}
    {pool recorded epoch : Nat} {inPool scoped_ : Bool} {hot : Option (HotHead S)} {seat : SeatName S}
    (read : Reads wf key pool inPool recorded hot) (named : names inPool scoped_ recorded epoch hot seat = true) :
    ∃ grant, Matches wf grant ∧ grant.pool = pool ∧ (scoped_ = true → grant.epoch = epoch) ∧
      match seat with
      | .segment id _ => grant.segment = id
      | .tenure writer _ _ _ => grant.owner = key writer := by
  cases hot with
  | none => simp [names] at named
  | some h =>
    simp only [names, Bool.and_eq_true] at named
    obtain ⟨⟨here, epochs⟩, bound⟩ := named
    obtain ⟨head, owner, tenure⟩ := read.head h rfl
    refine ⟨⟨pool, h.segment, key h.writer, recorded⟩, ⟨head, read.pool here, owner, tenure⟩, rfl, ?_, ?_⟩
    · intro on
      subst on
      simpa using epochs
    · cases seat with
      | segment id genesis =>
        simp only [binds, Bool.and_eq_true, decide_eq_true_eq] at bound
        exact bound.2.1
      | tenure writer node database opened =>
        simp only [binds, Bool.and_eq_true, decide_eq_true_eq] at bound
        exact congrArg key bound.2.1.1.1

/-- The seat a residency installs from that read. It holds where the writer occupies the seat at the epoch named. -/
theorem installed_of_read {S : Type} [DecidableEq S] {s : Sys Nat W R X} {wf : WriterFaithfulTenure s} {key : S → Nat}
    {pool recorded epoch : Nat} {inPool scoped_ : Bool} {hot : Option (HotHead S)} {seat : SeatName S} {occupied : Option Nat}
    (read : Reads wf key pool inPool recorded hot) (named : names inPool scoped_ recorded epoch hot seat = true)
    (admitted : serves occupied (some epoch) = true) :
    ∃ grant, Nonempty (Installed wf grant) ∧ grant.pool = pool ∧ (scoped_ = true → occupied = some grant.epoch) := by
  obtain ⟨grant, found, pooled, epochs, _⟩ := named_seat_matches read named
  refine ⟨grant, ⟨⟨occupied, some epoch, admitted, fun _ => found⟩⟩, pooled, fun on => ?_⟩
  rw [epochs on]
  cases occupied with
  | none => simp [serves] at admitted
  | some held => simpa [serves] using admitted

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
    (poolA : t.group = old.pool) (poolB : t.group = next.pool)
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
#print axioms fence_matches_observed_head
#print axioms named_seat_matches
#print axioms installed_of_read
#print axioms one_owner_can_append
#print axioms one_owner_per_acknowledged_position
#print axioms replaced_owner_is_refused

end RTDB.System.Multi.SeatOwnership
