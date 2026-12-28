import RTDB.Log.Contract
import Logkeeper.HistoryReclamation
import RTDB.Recovery.CheckpointReadback
import RTDB.System.Multi.ReaderRelease

set_option autoImplicit false

namespace RTDB.System.Multi.HistoryReclamation

open _root_.Logkeeper.Ideal _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootRef)
open _root_.Logkeeper.HistoryReclamation
open RecoveredImage Reclaim.Replacement

noncomputable section

variable {W B D X V A : Type} {H : ChainHash D B} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X} {line : Log.Logkeeper.Timeline H d0 key states}
  {src : Source B V A} {store : Store A D} {ref : RootRef Nat D} {s : Image A}
  {i prior cut head db : Nat} {name : Nat → Nat → D → Core.ObjectName}

/-- The restart namespace is scoped to one database. Hiding an old
reference here grants no authority to unlink a shared backing object. -/
def surviving (store : Store A D) (db cut : Nat) (r : RootRef Nat D) :=
  if r.db = db ∧ r.through < cut then none else store.lookup r

/-- Conservative one-hop closure for Store's leaf Pages. Include every
register, even without a returned header, and every surviving lookup,
even an unverified one. No enumeration or negative cache is assumed. -/
def needed (store : Store A D) (db cut : Nat) (d : D) : Prop :=
  (∃ owner n, (store.register owner n).protects d) ∨
  ∃ r reply, surviving store db cut r = some reply ∧ reply.fetched.bytes.catalog = d

def during (store : Store A D) (db cut : Nat) (visited : D → Prop) : Store A D :=
  { store with lookup := surviving store db cut
               pages := sweep store.pages (needed store db cut) visited }

def trimmed (store : Store A D) (db cut : Nat) := during store db cut (fun _ => True)

theorem unreachable_page {d : D} {page : Pages A} (before : store.pages d = some page)
    (dead : ¬ needed store db cut d) :
    store.pages d ≠ (trimmed store db cut).pages d ∧ (trimmed store db cut).pages d = none := by
  have gone : (trimmed store db cut).pages d = none :=
    collected (pages := store.pages) (visited := fun _ => True) trivial dead
  exact ⟨by rw [before, gone]; simp, gone⟩

/-- All references to the page were in the obsolete part of this database.
A pending registration in any database independently defeats collection. -/
theorem old_only {d : D} {page : Pages A} (before : store.pages d = some page)
    (old : ∀ r reply, store.lookup r = some reply → reply.fetched.bytes.catalog = d →
      r.db = db ∧ r.through < cut)
    (free : ∀ owner n, ¬ (store.register owner n).protects d) :
    store.pages d ≠ (trimmed store db cut).pages d ∧ (trimmed store db cut).pages d = none := by
  apply unreachable_page before
  rintro (⟨owner, n, held⟩ | ⟨r, reply, found, equal⟩)
  · exact free owner n held
  · unfold surviving at found
    split at found
    · contradiction
    · rename_i keep
      exact keep (old r reply found equal)

theorem shared {d : D} {owner n : Nat} (held : (store.register owner n).protects d)
    (visited : D → Prop) :
    (during store db cut visited).pages d = store.pages d :=
  retained (pages := store.pages) (visited := visited)
    (show needed store db cut d from .inl ⟨owner, n, held⟩)

/-- A partially completed sweep preserves every surviving authenticated
read, with the original evidence, loss marker, bytes and decoded pages. -/
def reopen (read : Opened store ref) (visited : D → Prop)
    (keep : ¬ (ref.db = db ∧ ref.through < cut)) :
    Opened (during store db cut visited) ref :=
  let found : surviving store db cut ref = some ⟨read.fetched, read.stored, read.loss⟩ :=
    by simpa [surviving, keep] using read.found
  let live : needed store db cut read.fetched.bytes.catalog :=
    .inr ⟨ref, _, found, rfl⟩
  ⟨read.fetched, read.stored, read.loss, found,
    read.matched, read.raised, read.pages,
    (retained (pages := store.pages) (visited := visited) live).trans read.available,
    read.checked, read.canonical, read.decoded⟩

/-- A sweep restricts lookups and pages, leaving the elected register and
its complete publication evidence unchanged. No new election occurs. -/
def republish (pub : Published line src store i cut s ref) (visited : D → Prop) :
    Published line src (during store src.db cut visited) i cut s ref :=
  ⟨⟨pub.cp, pub.verified, pub.through, pub.frontier, pub.mapped, pub.mask, pub.raised,
    pub.bounded, pub.emitted, pub.canonical, pub.encoded, pub.registered⟩, pub.won⟩

theorem bindingDuring (binding : Binding store) (db cut : Nat) (visited : D → Prop) :
    Binding (during store db cut visited) :=
  ⟨binding.header, binding.catalog⟩

/-- Every successful read from the partially swept store yields the
elected material and receipts, including reads obtained independently
of the original opening. -/
theorem viewDuring (pub : Published line src store i cut s ref) (binding : Binding store)
    (visited : D → Prop) (read : Opened (during store src.db cut visited) ref) :
    read.view = (s.material, directory s.receipts) :=
  (republish pub visited).opened (bindingDuring binding src.db cut visited) read

structure Post (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A)
    (store : Store A D) (i cut : Nat) (s : Image A) (ref : RootRef Nat D) : Prop where
  release : ∃ (pub : Published line src store i cut s ref) (read : Opened store ref)
      (placement : Nat → Nat → D → Core.ObjectName) (prior head : Nat),
    ReaderRelease.Released pub read placement prior head ∧
    ¬ cut ≤ Reclaim.trimBound (pinned (placement src.db cut read.fetched.bytes.catalog) prior cut head) ∧
    Reclaim.TrimSafe (drained (placement src.db cut read.fetched.bytes.catalog) prior cut head) cut ∧
    (finished prior cut).floor = cut
  published : Nonempty (Published line src (trimmed store src.db cut) i cut s ref)
  binding : Binding (trimmed store src.db cut)
  opened : Nonempty (Opened (trimmed store src.db cut) ref)
  excluded : ∀ old : RootRef Nat D, old.db = src.db → old.through < cut →
    (trimmed store src.db cut).lookup old = none
  view : ∀ r : Opened (trimmed store src.db cut) ref,
    r.view = (s.material, directory s.receipts)
  interruptedRead : ∀ visited : D → Prop,
    ∃ r : Opened (during store src.db cut visited) ref,
      r.view = (s.material, directory s.receipts)

theorem Post.removed (post : Post line src store i cut s ref) (old : RootRef Nat D)
    (same : old.db = src.db) (earlier : old.through < cut) {result : Returned D}
    (found : store.lookup old = some result) :
    store.lookup old ≠ (trimmed store src.db cut).lookup old ∧
    ¬ Nonempty (Opened (trimmed store src.db cut) old) := by
  have absent := post.excluded old same earlier
  constructor
  · rw [found, absent]; simp
  · rintro ⟨r⟩
    have lookup := r.found
    rw [absent] at lookup
    contradiction

/-- The selected release trace is the single-reader graph. The placement
map is supplied externally. For a larger census use the actual trimBound
at delivery, never the isolated trace as proof of that bound. -/
theorem reclaim (pub : Published line src store i cut s ref) (binding : Binding store)
    (read : Opened store ref) (permission : ReaderRelease.Released pub read name prior head) :
    Post line src store i cut s ref := by
  have atCut : ref.through = cut := (congrArg RootRef.through pub.emitted).trans pub.through
  have keep : ¬ (ref.db = src.db ∧ ref.through < cut) :=
    fun h => (Nat.ne_of_lt h.2) atCut
  let allPages : D → Prop := fun _ => True
  refine ⟨⟨pub, read, name, prior, head, permission, ?_, ?_, permission.handoff.floor⟩,
    ⟨republish pub allPages⟩, bindingDuring binding src.db cut allPages, ⟨reopen read allPages keep⟩, ?_,
    viewDuring pub binding allPages, ?_⟩
  · rw [permission.handoff.heldBound]
    exact Nat.not_le_of_lt permission.advance
  · intro p positive below
    exact Reclaim.trim_bound_safe _ p positive
      (Nat.le_trans below (Nat.le_of_eq permission.handoff.releasedBound.symm))
  · intro old same earlier
    simp [trimmed, during, surviving, same, earlier]
  · intro visited
    exact ⟨reopen read visited keep, viewDuring pub binding visited _⟩

theorem fromWinner (pub : Published line src store i cut s ref) (binding : Binding store)
    (read : Opened store ref) (placement : Nat → Nat → D → Core.ObjectName)
    (advance : prior < cut) (applied : cut ≤ head) :
    Post line src store i cut s ref :=
  reclaim pub binding read (ReaderRelease.winner pub binding read placement advance applied)

/-- The placement production names: `page_names::root_name(database_id(db), through)` is the
database's catalog space and the top-page sequence `TOP_PAGE_SEQ | through`. The catalog
digest is not part of the name (`durable_roots::object_keys_at` lists every root object at
one `through`). `space` is `page_names::database_id`. -/
def rootPlacement (space : Nat → Core.Incarnation) : Nat → Nat → D → Core.ObjectName :=
  fun db cut _ => ⟨space db, _root_.RTDB.Recovery.CheckpointReadback.topPage + cut⟩

/-- Two roots share a placement only at one database and one cut. -/
theorem rootPlacement_injective {space : Nat → Core.Incarnation} (inj : Function.Injective space)
    {db' cut' : Nat} {d d' : D}
    (same : rootPlacement space db cut d = rootPlacement space db' cut' d') : db = db' ∧ cut = cut' := by
  simp only [rootPlacement, Core.ObjectName.mk.injEq] at same
  exact ⟨inj same.1, Nat.add_left_cancel same.2⟩

/-- `fromWinner` at production's placement: the release names the root object reclamation
keeps, so no caller supplies the naming map. -/
theorem fromRoots (pub : Published line src store i cut s ref) (binding : Binding store)
    (read : Opened store ref) (space : Nat → Core.Incarnation)
    (advance : prior < cut) (applied : cut ≤ head) :
    Post line src store i cut s ref :=
  fromWinner pub binding read (rootPlacement space) advance applied

/-- A real census may have siblings absent from the single-reader trace.
Even one remaining reachable record blocks delivery through that record. -/
theorem veto {census : Reclaim.State} {p : Nat} (positive : 0 < p) (below : p ≤ cut)
    (live : census.reach (.pos p)) : ¬ cut ≤ Reclaim.trimBound census :=
  fun allowed => Reclaim.trim_bound_safe census p positive (Nat.le_trans below allowed) live

/-- Deliver on the same timeline state that verified the publication.
The environmental inputs are local keeper readiness and the actual
census at delivery. No all-members or persistent-readability premise. -/
theorem interruptMember (pub : Published line src store i cut s ref)
    (binding : Binding store) (read : Opened store ref)
    (permission : ReaderRelease.Released pub read name prior head)
    {census : Reclaim.State} (observed : census =
      drained (name src.db cut read.fetched.bytes.catalog) prior cut head)
    {k segment note : Nat} {g : Genesis Nat W}
    (gen : (states i).gen segment = some g) (member : k ∈ g.members)
    (present : (states i).Present k segment) (accepted : cut ≤ (states i).acc k segment)
    (mono : (states i).trimBase k segment ≤ cut + 1) (visible : note ≤ (states i).cseen k segment) :
    let one := _root_.Logkeeper.Composition.Published.trimMember (states i) k segment cut
    let boot := WalRestart.reopened one k segment note
    Step H d0 (states i) one ∧ Step H d0 one boot ∧ history boot = history (states i) ∧
    pub.cp.Verified H d0 boot ∧ (∀ p, p ≤ cut → ¬ MemberHolds boot k segment p) ∧
    (∀ p, 0 < p → census.reach (.pos p) →
      (SegmentOpenable boot segment p ↔ SegmentOpenable (states i) segment p)) ∧
    Post line src store i cut s ref := by
  intro one boot
  have bound : Reclaim.trimBound census = cut := by
    rw [observed, permission.handoff.releasedBound]
  obtain ⟨first, restart, same, verified, gone, _, suffix, _⟩ :=
    _root_.Logkeeper.HistoryReclamation.interrupted pub.verified (Nat.le_of_eq pub.through.symm) (Nat.le_of_eq bound.symm)
      gen member present accepted mono visible
  refine ⟨first, restart, same, verified, gone, ?_, reclaim pub binding read permission⟩
  intro p positive live
  exact suffix p (Nat.lt_of_not_ge fun early =>
    veto positive early live (Nat.le_refl _))

end
end RTDB.System.Multi.HistoryReclamation
