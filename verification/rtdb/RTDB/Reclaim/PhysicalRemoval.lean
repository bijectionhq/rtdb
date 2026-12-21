import RTDB.Reclaim.Provider
import RTDB.Reclaim.RetirementCertificate
import RTDB.Reclaim.PhysicalRetirement
import RTDB.Reclaim.RootRetention

/-!
Interrupted exact removal of one certified object version.

The grant is the identity a `RetirementCertificate` history certified.
A durable record names that identity, the generation allowed to act on it
and the holders whose absence is still owed.
Requests travel independently of the record, so a holder can land a
request whose reply never arrives, or never receive it at all.
Neither event changes the record. Only a complete fresh listing of one
holder settles it, and only the current generation sends or settles.

Every copy of any other identity, on every holder, survives every step.
Shared pages that certificate holds still read are such copies.
A settled holder never holds the target again, under the premise that no
step re-creates an object (the closed admission gate of `Kernel.Reservation`).
-/

set_option autoImplicit false
set_option maxRecDepth 4096

namespace RTDB.Reclaim.PhysicalRemoval

open RTDB.Reclaim.RetirementIdentity
  (ObjectVersion Publication deleteExact retired replacement anotherResidence)
open RTDB.Reclaim.RetirementCertificate (Ledger Hold Reached)
open RTDB.Reclaim.PhysicalRetirement (providerKey)

/-- A place that can physically hold a copy: the provider bucket or one member's local store. -/
inductive Holder
  | provider
  | member (k : Nat)
  deriving DecidableEq, Repr

abbrev Placement := Holder → List Publication

/-- Exact removal of one identity at one holder. -/
def removeAt (target : ObjectVersion) (site : Holder) (copies : Placement) (h : Holder) :
    List Publication :=
  if h = site then deleteExact target (copies h) else copies h

/-- The durable removal record of one grant. -/
structure Record where
  target : ObjectVersion
  generation : Nat
  owed : List Holder
  deriving DecidableEq, Repr

/-- The record, the physical copies and the requests still in the network,
each stamped with the generation that sent it. -/
structure World where
  record : Record
  copies : Placement
  inflight : List (Nat × Holder)

def initial (target : ObjectVersion) (generation : Nat) (owed : List Holder)
    (copies : Placement) : World :=
  ⟨⟨target, generation, owed⟩, copies, []⟩

namespace World

def send (w : World) (generation : Nat) (h : Holder) : World :=
  { w with inflight := (generation, h) :: w.inflight }

/-- The holder applies the exact request. Its reply may still be lost. -/
def land (w : World) (request : Nat × Holder) : World :=
  { w with copies := removeAt w.record.target request.2 w.copies,
           inflight := w.inflight.erase request }

/-- The request is lost before it reaches the holder. -/
def drop (w : World) (request : Nat × Holder) : World :=
  { w with inflight := w.inflight.erase request }

/-- Restart or writer rotation: a newer generation takes over the record. -/
def rotate (w : World) (next : Nat) : World :=
  { w with record := { w.record with generation := next } }

def settle (w : World) (h : Holder) : World :=
  { w with record := { w.record with owed := w.record.owed.erase h } }

end World

inductive Step : World → World → Prop
  | send (w : World) (generation : Nat) (h : Holder)
      (current : generation = w.record.generation) (owed : h ∈ w.record.owed) :
      Step w (w.send generation h)
  | land (w : World) (request : Nat × Holder) (sent : request ∈ w.inflight) :
      Step w (w.land request)
  | drop (w : World) (request : Nat × Holder) (sent : request ∈ w.inflight) :
      Step w (w.drop request)
  | rotate (w : World) (next : Nat) (newer : w.record.generation < next) :
      Step w (w.rotate next)
  | settle (w : World) (h : Holder) (generation : Nat) (listed : List Publication)
      (current : generation = w.record.generation)
      (complete : ∀ p ∈ w.copies h, p ∈ listed)
      (absent : ∀ p ∈ listed, p.identity ≠ w.record.target) :
      Step w (w.settle h)

inductive Steps (start : World) : World → Prop
  | refl : Steps start start
  | tail {b c : World} : Steps start b → Step b c → Steps start c

def Absent (target : ObjectVersion) (copies : List Publication) : Prop :=
  ∀ p ∈ copies, p.identity ≠ target

/-- Every holder no longer owed lacks the target. At the start this is the
census premise: the owed list names every holder of the target. -/
def Settled (w : World) : Prop :=
  ∀ h, h ∉ w.record.owed → Absent w.record.target (w.copies h)

theorem removeAt_retains (target : ObjectVersion) (site h : Holder) (copies : Placement)
    (p : Publication) (other : p.identity ≠ target) :
    p ∈ removeAt target site copies h ↔ p ∈ copies h := by
  unfold removeAt
  split
  · simp [deleteExact, List.mem_filter, other]
  · exact Iff.rfl

theorem removeAt_subset (target : ObjectVersion) (site h : Holder) (copies : Placement)
    (p : Publication) (kept : p ∈ removeAt target site copies h) : p ∈ copies h := by
  unfold removeAt at kept
  split at kept
  · simp only [deleteExact, List.mem_filter] at kept
    exact kept.1
  · exact kept

/-- Landing removes the target from the holder that received the request. -/
theorem land_removes (w : World) (request : Nat × Holder) :
    Absent w.record.target ((w.land request).copies request.2) := by
  intro p kept
  simp [World.land, removeAt, deleteExact] at kept
  exact kept.2

/-- At the provider, landing is the provider's exact inventory removal. -/
theorem land_provider (w : World) (generation : Nat) (key : Nat × Nat) (version : Nat) :
    PhysicalRetirement.inventory ((w.land (generation, .provider)).copies .provider) key version ↔
      Provider.erase (PhysicalRetirement.inventory (w.copies .provider))
        (providerKey w.record.target) w.record.target.version key version := by
  have same : (w.land (generation, .provider)).copies .provider =
      deleteExact w.record.target (w.copies .provider) := by
    simp [World.land, removeAt]
  rw [same]
  exact PhysicalRetirement.exact_retirement_matches_provider _ _ _ _

theorem Step.target {a b : World} (s : Step a b) : b.record.target = a.record.target := by
  cases s <;> rfl

theorem Step.generation {a b : World} (s : Step a b) :
    a.record.generation ≤ b.record.generation := by
  cases s with
  | rotate next newer => exact Nat.le_of_lt newer
  | send => exact Nat.le_refl _
  | land => exact Nat.le_refl _
  | drop => exact Nat.le_refl _
  | settle => exact Nat.le_refl _

theorem Step.retains {a b : World} (s : Step a b) (h : Holder) (p : Publication)
    (other : p.identity ≠ a.record.target) : p ∈ b.copies h ↔ p ∈ a.copies h := by
  cases s with
  | land request _ => exact removeAt_retains a.record.target request.2 h a.copies p other
  | send => exact Iff.rfl
  | drop => exact Iff.rfl
  | rotate => exact Iff.rfl
  | settle => exact Iff.rfl

theorem Step.shrinks {a b : World} (s : Step a b) (h : Holder) (p : Publication)
    (kept : p ∈ b.copies h) : p ∈ a.copies h := by
  cases s with
  | land request _ => exact removeAt_subset a.record.target request.2 h a.copies p kept
  | send => exact kept
  | drop => exact kept
  | rotate => exact kept
  | settle => exact kept

theorem Step.settled {a b : World} (s : Step a b) (ok : Settled a) : Settled b := by
  cases s with
  | land request _ =>
    intro j free p kept
    exact ok j free p (removeAt_subset a.record.target request.2 j a.copies p kept)
  | settle h _ listed _ complete absent =>
    intro j free p kept
    by_cases same : j = h
    · subst same
      exact absent p (complete p kept)
    · exact ok j (fun was => free ((List.mem_erase_of_ne same).mpr was)) p kept
  | send => exact ok
  | drop => exact ok
  | rotate => exact ok

/-- A request that appears in the network carries the record's current generation.
A writer holding an older generation adds nothing, even for the same holder. -/
theorem Step.fresh_current {a b : World} (s : Step a b) (request : Nat × Holder)
    (now : request ∈ b.inflight) (new : request ∉ a.inflight) :
    request.1 = a.record.generation := by
  cases s with
  | send generation h current _ =>
    change request ∈ (generation, h) :: a.inflight at now
    rcases List.mem_cons.mp now with same | old
    · subst same
      exact current
    · exact absurd old new
  | land r _ =>
    change request ∈ a.inflight.erase r at now
    exact absurd (List.mem_of_mem_erase now) new
  | drop r _ =>
    change request ∈ a.inflight.erase r at now
    exact absurd (List.mem_of_mem_erase now) new
  | rotate => exact absurd now new
  | settle => exact absurd now new

theorem Steps.target {start w : World} (run : Steps start w) :
    w.record.target = start.record.target := by
  induction run with
  | refl => rfl
  | tail _ s ih => exact (Step.target s).trans ih

/-- Only the granted identity can disappear, on any holder, along any interrupted run. -/
theorem Steps.retains {start w : World} (run : Steps start w) (h : Holder) (p : Publication)
    (other : p.identity ≠ start.record.target) : p ∈ w.copies h ↔ p ∈ start.copies h := by
  induction run with
  | refl => exact Iff.rfl
  | tail prior s ih =>
    exact (Step.retains s h p (by rw [Steps.target prior]; exact other)).trans ih

theorem Steps.shrinks {start w : World} (run : Steps start w) (h : Holder) (p : Publication)
    (kept : p ∈ w.copies h) : p ∈ start.copies h := by
  induction run with
  | refl => exact kept
  | tail _ s ih => exact ih (Step.shrinks s h p kept)

theorem Steps.settled {start w : World} (run : Steps start w) (census : Settled start) :
    Settled w := by
  induction run with
  | refl => exact census
  | tail _ s ih => exact Step.settled s ih

/-- Once nothing is owed, the target is absent on every holder. -/
theorem Steps.removed {start w : World} (run : Steps start w) (census : Settled start)
    (done : w.record.owed = []) (h : Holder) :
    Absent start.record.target (w.copies h) := by
  have ok := Steps.settled run census
  rw [← Steps.target run]
  exact ok h (by simp [done])

/-- Every request in the network was already there at the start or carries a
generation no newer than the record's. A stale request may still land, and
by `Steps.retains` it still removes only the granted identity. -/
theorem Steps.stamped {start w : World} (run : Steps start w) (request : Nat × Holder)
    (now : request ∈ w.inflight) :
    request ∈ start.inflight ∨ request.1 ≤ w.record.generation := by
  induction run with
  | refl => exact Or.inl now
  | @tail b c _ s ih =>
    by_cases was : request ∈ b.inflight
    · rcases ih was with old | stamped
      · exact Or.inl old
      · exact Or.inr (Nat.le_trans stamped (Step.generation s))
    · exact Or.inr (Nat.le_trans (Nat.le_of_eq (Step.fresh_current s request now was))
        (Step.generation s))

/-- The grant deletion consumes: the certified identity is the selected one,
the installed floor covers the retirement and refuses every older hold. -/
theorem certified_grant {retirement : Nat} {selected target : ObjectVersion} {startHead : Nat}
    {state : Ledger} (history : Reached retirement selected startHead state)
    (certified : state.certified = some target) :
    target = selected ∧ retirement ≤ state.floor ∧
      ∀ hold : Hold, hold.generation < retirement → ¬ state.floor ≤ hold.generation := by
  obtain ⟨same, floor, _⟩ :=
    (RetirementCertificate.every_issued_certificate_is_sound history).2 target certified
  exact ⟨same, floor, fun hold old => by omega⟩

/-- Every page a certificate hold reads survives on every holder throughout an
interrupted removal of the certified identity, whatever lands or is lost. -/
theorem held_pages_survive {retirement : Nat} {selected : ObjectVersion} {startHead : Nat}
    {state : Ledger} (history : Reached retirement selected startHead state)
    (certified : state.certified = some selected)
    (depends : Hold → Publication → Prop)
    (retiredOnly : ∀ hold publication, retirement ≤ hold.generation →
      publication.identity = selected → ¬ depends hold publication)
    {start w : World} (granted : start.record.target = selected) (run : Steps start w)
    (hold : Hold) (held : hold ∈ state.holds) (p : Publication) (uses : depends hold p)
    (h : Holder) : p ∈ w.copies h ↔ p ∈ start.copies h := by
  obtain ⟨_, _, covered⟩ :=
    (RetirementCertificate.every_issued_certificate_is_sound history).2 selected certified
  have other : p.identity ≠ start.record.target := by
    rw [granted]
    exact fun same => retiredOnly hold p (covered hold held) same uses
  exact Steps.retains run h p other

/-! ## Provider erasure by key

`BlobRetirement::erase` deletes every listed version at one physical key.
It coincides with exact removal of the granted version exactly when no other
version shares that key. Qualified names (`RetirementIdentity.reset_disjoins_qualified_names`)
are what keep a different publication off the key. -/

def eraseKey (key : Nat × Nat) (store : List Publication) : List Publication :=
  store.filter fun p => decide (providerKey p.identity ≠ key)

theorem eraseKey_eq_deleteExact (target : ObjectVersion) (store : List Publication)
    (sole : ∀ p ∈ store, providerKey p.identity = providerKey target → p.identity = target) :
    eraseKey (providerKey target) store = deleteExact target store := by
  unfold eraseKey deleteExact
  apply List.filter_congr
  intro p member
  by_cases same : p.identity = target
  · simp [same]
  · have key : providerKey p.identity ≠ providerKey target := fun k => same (sole p member k)
    simp [same, key]

/-- A newer version at the same key is erased by key but kept by the exact grant. -/
theorem key_reuse_separates :
    eraseKey (providerKey retired.identity) [retired, replacement, anotherResidence] =
      [anotherResidence] ∧
    deleteExact retired.identity [retired, replacement, anotherResidence] =
      [replacement, anotherResidence] := by
  decide

/-! ## One interrupted removal and its repair

The certified image version is `retired` (namespace 1, key 7, version 2).
The provider also holds the newer version at the same key, the same bytes in
another namespace, and a page another reader still reads. Member one holds
the image and the page, member two the image, member three the page. -/

def page : Publication := ⟨8, 40, ⟨1, 8, 1⟩⟩

def placed (h : Holder) : List Publication :=
  if h = .provider then [retired, replacement, anotherResidence, page]
  else if h = .member 1 then [retired, page]
  else if h = .member 2 then [retired]
  else if h = .member 3 then [page]
  else []

def everyHolder : List Holder := [.provider, .member 1, .member 2, .member 3]

def w0 : World := initial retired.identity 1 everyHolder placed

/-- The removal starts from the identity a certificate history issued. -/
theorem certified_start :
    ∃ state, Reached 11 retired.identity 11 state ∧ state.certified = some w0.record.target :=
  RetirementCertificate.current_unheld_retirement_can_be_certified 11 retired.identity

theorem census : Settled w0 := by
  intro h free p kept
  have empty : placed h = [] := by
    simp [w0, initial, everyHolder] at free
    obtain ⟨a, b, c, d⟩ := free
    simp [placed, a, b, c, d]
  change p ∈ placed h at kept
  rw [empty] at kept
  simp at kept

/-- Generation one sends to the provider and members one and two. -/
def w1 := w0.send 1 .provider
def w2 := w1.send 1 (.member 1)
def w3 := w2.send 1 (.member 2)
/-- The provider deletes, and its reply is lost. -/
def w4 := w3.land (1, .provider)
def w5 := w4.land (1, .member 1)
/-- The request to member two is lost before it arrives. -/
def w6 := w5.drop (1, .member 2)
/-- The writer restarts as generation two before recording any confirmation. -/
def w7 := w6.rotate 2
def w8 := w7.settle (.member 3)
/-- Repair re-sends the exact provider request. -/
def w9 := w8.send 2 .provider
def w10 := w9.land (2, .provider)
def w11 := w10.settle .provider
def w12 := w11.settle (.member 1)
/-- The delayed member is still owed and gets its own request. -/
def w13 := w12.send 2 (.member 2)
def w14 := w13.land (2, .member 2)
def w15 := w14.settle (.member 2)

theorem repaired : Steps w0 w15 := by
  refine .tail (b := w14) ?_ (.settle w14 (.member 2) 2 [] rfl (by decide) (by decide))
  refine .tail (b := w13) ?_ (.land w13 (2, .member 2) (by decide))
  refine .tail (b := w12) ?_ (.send w12 2 (.member 2) rfl (by decide))
  refine .tail (b := w11) ?_ (.settle w11 (.member 1) 2 [page] rfl (by decide) (by decide))
  refine .tail (b := w10) ?_
    (.settle w10 .provider 2 [replacement, anotherResidence, page] rfl (by decide) (by decide))
  refine .tail (b := w9) ?_ (.land w9 (2, .provider) (by decide))
  refine .tail (b := w8) ?_ (.send w8 2 .provider rfl (by decide))
  refine .tail (b := w7) ?_ (.settle w7 (.member 3) 2 [page] rfl (by decide) (by decide))
  refine .tail (b := w6) ?_ (.rotate w6 2 (by decide))
  refine .tail (b := w5) ?_ (.drop w5 (1, .member 2) (by decide))
  refine .tail (b := w4) ?_ (.land w4 (1, .member 1) (by decide))
  refine .tail (b := w3) ?_ (.land w3 (1, .provider) (by decide))
  refine .tail (b := w2) ?_ (.send w2 1 (.member 2) rfl (by decide))
  refine .tail (b := w1) ?_ (.send w1 1 (.member 1) rfl (by decide))
  exact .tail .refl (.send w0 1 .provider rfl (by decide))

/-- Lost confirmation: the provider no longer holds the image, the network is
empty, and the record still owes the provider. Repair must re-send. -/
theorem lost_confirmation :
    Holder.provider ∈ w7.record.owed ∧ retired ∉ w7.copies .provider ∧
      w7.inflight = [] ∧ w7.record.generation = 2 := by
  decide

/-- The delayed member keeps its copy and the removal stays open for it alone. -/
theorem delayed_member :
    w12.record.owed = [.member 2] ∧ retired ∈ w12.copies (.member 2) ∧
      retired ∉ w12.copies .provider ∧ retired ∉ w12.copies (.member 1) := by
  decide

/-- What disappears on each holder: the image version, and nothing else. -/
theorem removed_everywhere :
    w15.record.owed = [] ∧
    w15.copies .provider = [replacement, anotherResidence, page] ∧
    w15.copies (.member 1) = [page] ∧ w15.copies (.member 2) = [] ∧
    w15.copies (.member 3) = [page] := by
  decide

theorem repaired_absent (h : Holder) : Absent retired.identity (w15.copies h) :=
  Steps.removed repaired census (by decide) h

theorem repaired_retains (h : Holder) (p : Publication) (other : p.identity ≠ retired.identity) :
    p ∈ w15.copies h ↔ p ∈ placed h :=
  Steps.retains repaired h p other

/-- After the rotation a generation-one writer can put nothing in the network. -/
theorem stale_send_refused {b : World} (s : Step w7 b) (h : Holder) : (1, h) ∉ b.inflight := by
  intro now
  have empty : w7.inflight = [] := by decide
  have two : w7.record.generation = 2 := by decide
  have fresh := Step.fresh_current s (1, h) now (by rw [empty]; simp)
  exact absurd (fresh.trans two) (by decide : (1 : Nat) ≠ 2)

/-- Unknown closure: landing and losing one request leave the same record and
network but different copies. Settling without a listing is unsafe in the second. -/
theorem unknown_closure :
    (w3.land (1, .provider)).record = (w3.drop (1, .provider)).record ∧
    (w3.land (1, .provider)).inflight = (w3.drop (1, .provider)).inflight ∧
    retired ∉ (w3.land (1, .provider)).copies .provider ∧
    retired ∈ (w3.drop (1, .provider)).copies .provider ∧
    ¬ Settled ((w3.drop (1, .provider)).settle .provider) := by
  refine ⟨rfl, rfl, by decide, by decide, ?_⟩
  intro ok
  exact ok .provider (by decide) retired (by decide) rfl

/-- Missing completeness: an empty truncated listing satisfies absence, yet member
two still holds the image after its request was lost. -/
theorem missing_completeness :
    (∀ p ∈ ([] : List Publication), p.identity ≠ w6.record.target) ∧
    ¬ (∀ p ∈ w6.copies (.member 2), p ∈ ([] : List Publication)) ∧
    ¬ Settled (w6.settle (.member 2)) := by
  refine ⟨by decide, by decide, ?_⟩
  intro ok
  exact ok (.member 2) (by decide) retired (by decide) rfl

/-- Missing census: leaving member two out of the owed list is unsafe at the start. -/
def partialCensus : World := initial retired.identity 1 [.provider, .member 1, .member 3] placed

theorem missing_census : ¬ Settled partialCensus := by
  intro ok
  exact ok (.member 2) (by decide) retired (by decide) rfl

/-! ## From the root ranking to removal

The ranking grants keys, not versions (`rank_root_objects`, `root_deletion_key`).
`retire_root_objects` (erasure `passes/collection/root_objects.rs`) begins and closes a
`RetirementProbe` on the key and then retires the key, which `BlobRetirement::erase` does
for every version at it. The key-level erase is the exact removal of the certified version
precisely when the probe's complete listing shows no other version at that key. -/

open RTDB.Reclaim.RootRetention (rank)

/-- The keys whose ranked decision is `Delete`, in listing order. -/
def retiredKeys (keys : List (Nat × Nat)) (decisions : List RootRetention.Decision) :
    List (Nat × Nat) :=
  ((keys.zip decisions).filter fun kd => decide (kd.2 = .delete)).map Prod.fst

/-- The probe's complete listing at one key shows only the selected version. -/
def SoleAt (key : Nat × Nat) (selected : ObjectVersion) (listing : List Publication) : Prop :=
  providerKey selected = key ∧ ∀ p ∈ listing, providerKey p.identity = key → p.identity = selected

/-- Under a sole probe, erasing the key at the provider is the exact landing of the grant. -/
theorem keyed_land (w : World) (generation : Nat) (key : Nat × Nat)
    (sole : SoleAt key w.record.target (w.copies .provider)) :
    eraseKey key (w.copies .provider) = (w.land (generation, .provider)).copies .provider := by
  obtain ⟨atKey, only⟩ := sole
  rw [← atKey, eraseKey_eq_deleteExact _ _ (fun p member same => only p member (same.trans atKey))]
  simp [World.land, removeAt]

/-- The campaign's root objects: the first image at key 7, then the boundary and the second image. -/
def rootKeys : List (Nat × Nat) := [providerKey retired.identity, (1, 9), (1, 12)]

/-- 16's released ranking grants exactly the first image's key. -/
theorem ranked :
    retiredKeys rootKeys
        (rank [RootRetention.Campaign.image1, RootRetention.Campaign.boundary,
            RootRetention.Campaign.image2]
          (RootRetention.Campaign.floor RootRetention.Campaign.releasedLease none) false false) =
      [providerKey retired.identity] := by
  rw [RootRetention.Campaign.released_first]
  decide

/-- With 12's pin still live the ranking grants no key and nothing is removed. -/
theorem pinned_grants_nothing :
    retiredKeys rootKeys
        (rank [RootRetention.Campaign.image1, RootRetention.Campaign.boundary,
            RootRetention.Campaign.image2]
          (RootRetention.Campaign.floor RootRetention.Campaign.releasedLease (some 30)) false false) =
      [] := by
  rw [RootRetention.Campaign.pin_keeps_first]
  decide

/-- The provider at the probe: the first image, its bytes in another namespace and a shared page. -/
def probed : List Publication := [retired, anotherResidence, page]

def keyed : World := initial retired.identity 1 [.provider] fun h => if h = .provider then probed else []
def keyedSent := keyed.send 1 .provider
def keyedLanded := keyedSent.land (1, .provider)
def keyedDone := keyedLanded.settle .provider

/-- Ranking, probe, certificate and removal in one chain: the granted key selects the
certified version, the production key erase equals its exact landing, and settlement
leaves the other namespace and the shared page. -/
theorem ranked_removal :
    retiredKeys rootKeys
        (rank [RootRetention.Campaign.image1, RootRetention.Campaign.boundary,
            RootRetention.Campaign.image2]
          (RootRetention.Campaign.floor RootRetention.Campaign.releasedLease none) false false) =
      [providerKey keyed.record.target] ∧
    SoleAt (providerKey keyed.record.target) keyed.record.target (keyed.copies .provider) ∧
    (∃ state, Reached 11 retired.identity 11 state ∧ state.certified = some keyed.record.target) ∧
    eraseKey (providerKey keyed.record.target) (keyed.copies .provider) =
      keyedLanded.copies .provider ∧
    Steps keyed keyedDone ∧ Settled keyedDone ∧ keyedDone.record.owed = [] ∧
    keyedDone.copies .provider = [anotherResidence, page] := by
  have sole : SoleAt (providerKey keyed.record.target) keyed.record.target (keyed.copies .provider) := by
    unfold SoleAt
    decide
  have census : Settled keyed := by
    intro h free p kept
    have other : h ≠ .provider := fun same => free (by rw [same]; decide)
    simp [keyed, initial, other] at kept
  have run : Steps keyed keyedDone := by
    refine .tail (b := keyedLanded) ?_
      (.settle keyedLanded .provider 1 [anotherResidence, page] rfl (by decide) (by decide))
    refine .tail (b := keyedSent) ?_ (.land keyedSent (1, .provider) (by decide))
    exact .tail .refl (.send keyed 1 .provider rfl (by decide))
  exact ⟨ranked, sole,
    RetirementCertificate.current_unheld_retirement_can_be_certified 11 retired.identity,
    keyed_land keyed 1 _ sole, run, Steps.settled run census, by decide, by decide⟩

/-- Separator for a model without the admission register: a re-uploaded newer version at the
same key breaks the sole probe, and the key erase would then remove a version the grant does
not name. Production root keys (`KeyFamily::RootOfPositions`, which `requires_close`) are
fenced by the register: `RetirementProbe::close` replaces only `Open { sends: 0 }` with
`Closed`, an upload racing before close keeps `sends ≠ 0` so the probe refuses and the key is
skipped, and none is admitted after close, which covers the window from probe to erase.
Root monotonicity is the matching writer-side premise: a writer publishes only newer roots,
so a root key ranked `Delete`, such as the first image's, is never published again. That register is the production premise behind
`SoleAt`, so this is not a production hazard. -/
theorem reupload_breaks_probe :
    ¬ SoleAt (providerKey retired.identity) retired.identity (replacement :: probed) ∧
    eraseKey (providerKey retired.identity) (replacement :: probed) ≠
      deleteExact retired.identity (replacement :: probed) := by
  unfold SoleAt
  decide

#print axioms keyed_land
#print axioms ranked
#print axioms pinned_grants_nothing
#print axioms ranked_removal
#print axioms reupload_breaks_probe
#print axioms removeAt_retains
#print axioms land_provider
#print axioms Steps.retains
#print axioms Steps.settled
#print axioms Steps.removed
#print axioms Steps.stamped
#print axioms certified_grant
#print axioms held_pages_survive
#print axioms eraseKey_eq_deleteExact
#print axioms key_reuse_separates
#print axioms repaired
#print axioms lost_confirmation
#print axioms delayed_member
#print axioms removed_everywhere
#print axioms repaired_absent
#print axioms stale_send_refused
#print axioms unknown_closure
#print axioms missing_completeness
#print axioms missing_census

end RTDB.Reclaim.PhysicalRemoval
