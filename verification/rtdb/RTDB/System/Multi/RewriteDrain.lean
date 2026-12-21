import RTDB.Reclaim.ReaderDuty
import RTDB.System.Multi.GuardedClock
import RTDB.System.Multi.MultiRoot
import RTDB.Reclaim.Native
import RTDB.Reclaim.ReplicaHoldClose

set_option autoImplicit false

namespace RTDB.System.Multi.RewriteDrain

open RTDB.Reclaim RTDB.Reclaim.Replacement
open RTDB.Reclaim.ReaderRetention
open RTDB.Repr.Catalog (File)
open RTDB.Repr.Catalog.Pages (Codec)
open CheckpointMaterial (required)
open ExplicitCompaction (after)
open GuardedClock (payload output root)
open RewriteRetention (uses)
open ReplicaHoldClose (Registry close admitsRevision)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 500000

/-- Replay projection only. Its local writer label is not the serving epoch. -/
theorem handoff (db : Core.Incarnation) : Handoff ⟨db, 18⟩ 11 18 22 :=
  Replacement.handoff _ _ _ _ (by decide) (by decide)

variable {R : Type} (r : ProducedSuffix.L0 R) (codec : Codec FrozenClock.Clock)

def replacement := root r.material.db r.material.hash codec

def catalog := after r.material.oldDigest r.material.fileDigest
  (r.material.hash (codec.encode payload))

/-- The catalog registry records versions, not physical replay offsets. -/
def census (registry : Registry Nat) : Sweep :=
  ⟨58, fun cut => ∃ id, registry.holds id = some cut⟩

def enrolled : Registry Nat := ⟨1, fun id => if id = 1 then some 53 else none⟩

theorem cancelled :
    enrolled.holds 1 = some 53 ∧ ¬ admitsRevision (close enrolled 1) enrolled.revision ∧
    ∀ cut, ¬ (census (close enrolled 1)).held cut := by
  refine ⟨rfl, ReplicaHoldClose.close_fences_prior_admissions enrolled _ 1
    (Nat.le_refl _) _ (Nat.le_refl _), ?_⟩
  rintro cut ⟨id, h⟩
  by_cases same : id = 1 <;> simp [close, enrolled, same] at h

/-- The old register and any independent restore, archive or provider
dependencies must be counted even when the reader registry is empty. -/
theorem release_iff (registry : Registry Nat) (extra : File → Prop)
    (f : File) (input : f ∈ required (MultiRoot.catalog r)) :
    let s := census registry
    (¬ (extra f ∨ f ∈ required (replacement r codec) ∨
      ∃ cut, Covered s cut ∧ uses (catalog r codec) f cut)) ↔
      ¬ extra f ∧ ∀ id cut, registry.holds id = some cut →
        cut < (if f.name = 1 then 49 else 53) ∨ 58 ≤ cut := by
  intro s
  have absent : f ∉ required (replacement r codec) :=
    ((RewriteRefinement.held r.material.oldDigest r.material.fileDigest
      (r.material.hash (codec.encode payload))).2.2.2.2 f input).2
  obtain ⟨cert, criterion⟩ := RewriteRetention.input_retention r.material.oldDigest
    r.material.fileDigest (r.material.hash (codec.encode payload)) s f input
  constructor
  · intro free
    have ok : ExactAllows (uses (catalog r codec) f) 58 s :=
      ⟨Nat.le_refl _, fun cut h used => free (.inr (.inr ⟨cut, .inl h, used⟩))⟩
    exact ⟨fun h => free (.inl h), fun id cut h => (criterion.mp ok).2 cut ⟨id, h⟩⟩
  · rintro ⟨independent, away⟩ (other | current | ⟨cut, covered, used⟩)
    · exact independent other
    · exact absent current
    · have ok := criterion.mpr ⟨Nat.le_refl _, by
        rintro k ⟨id, active⟩
        exact away id k active⟩
      exact exact_preserves_dependencies _ _ _ cert ok cut covered used

/-- The only retained hot file after the old register ceases to be a
basis. The new checkpoint still requires its top and both index pages. -/
theorem survivors :
    let image := Core.ObjectName.mk r.gates.db 18
    let s := census (close enrolled 1)
    Handoff image 11 18 22 ∧
    required (replacement r codec) = (catalog r codec).live ∧
    required (replacement r codec) = [output r.material.hash codec] ∧
    (∀ f ∈ required (MultiRoot.catalog r),
      f ∉ required (replacement r codec) ∧
      ∀ cut, Covered s cut → ¬ uses (catalog r codec) f cut) ∧
    ∃ next, Reclaim.apply (installed image 11 18 22) none
      (.retain (.session r.gates.db) 2 (replayTarget 18)) = .ok next ∧
      next.live 2 ⟨.session r.gates.db, replayTarget 18⟩ ∧ next.reach (.obj image) ∧
      ∀ p, 18 < p → p ≤ 22 → next.reach (.pos p) := by
  intro image s
  have path := handoff r.gates.db
  refine ⟨path, rfl, GuardedClock.required_eq _ _ _, ?_, path.acquire⟩
  intro f input
  have free := (release_iff r codec (close enrolled 1) (fun _ => False) f input).mpr
    ⟨id, fun i k h => (cancelled.2.2 k ⟨i, h⟩).elim⟩
  exact ⟨fun h => free (.inr (.inl h)),
    fun cut covered used => free (.inr (.inr ⟨cut, covered, used⟩))⟩

def overlap : Registry Nat :=
  ⟨2, fun id => if id = 3 then some 53 else enrolled.holds id⟩

/-- Same publication and same release. A separate hold at replay cut
eleven reads the two descriptors admitted by catalog version 53. -/
theorem concurrent :
    let image := Core.ObjectName.mk r.gates.db 18
    let s := pinned image 11 18 22
    let reg := close overlap 1
    reg.holds 1 = none ∧ reg.holds 3 = some 53 ∧
    (∀ f ∈ required (MultiRoot.catalog r),
      ¬ ExactAllows (uses (catalog r codec) f) 58 (census reg)) ∧
    ∃ both rest, Reclaim.apply s (some 1) (.retain (.hold 3) 3 (replayTarget 11)) = .ok both ∧
      Reclaim.apply both none (.release 1 .released) = .ok rest ∧
      rest.released 1 = some .released ∧ rest.live 3 ⟨.hold 3, replayTarget 11⟩ ∧
      trimBound rest = 11 := by
  intro image s reg
  refine ⟨rfl, rfl, ?_, overlapping_hold (handoff r.gates.db) (by decide) (by decide)⟩
  intro f input ok
  exact ok.2 53 ⟨3, rfl⟩ (((RewriteRefinement.held r.material.oldDigest
    r.material.fileDigest (r.material.hash (codec.encode payload))).2.2.2.2 f input).1)

open Reclaim.Kernel.Reservation

/-- On the exact old input, discharge the sweep premise of physical
retirement. Correspondence must count every acquisition and every other
root, including the predecessor register until it is no longer usable. -/
theorem settled_input {I : Type} (f : File) (input : f ∈ required (MultiRoot.catalog r))
    (extra : File → Prop) (free : ¬ extra f)
    (state : Nat → Gate) (steps : ∀ t, Change (state t) (state (t + 1)))
    (admit : I → Nat) (acquired settled : I → Prop)
    (sample fence revision sends : Nat)
    (sampled : state sample = .available revision sends)
    (beforeClose : state (fence - 1) = .available revision 0)
    (sealedAt : state fence = .closed) (ordered : sample ≤ fence - 1)
    (accepted : ∀ i, acquired i → ∃ rev n m,
      state (admit i - 1) = .available rev n ∧ state (admit i) = .available (rev + 1) m)
    (seen : ∀ i, acquired i → admit i ≤ sample → ¬ settled i →
      ((extra f ∨ f ∈ required (replacement r codec)) ∨
        ∃ cut, Covered (census (close enrolled 1)) cut ∧ uses (catalog r codec) f cut) ∨
        0 < sends) :
    ∀ i, acquired i → admit i < fence ∧ settled i := by
  obtain ⟨absent, safe⟩ := (survivors r codec).2.2.2.1 f input
  exact RewriteRetention.drain_input r.material.oldDigest r.material.fileDigest
    (r.material.hash (codec.encode payload)) (census (close enrolled 1)) f input
    ⟨Nat.le_refl _, fun k h => safe k (.inl h)⟩
    (fun g => extra g ∨ g ∈ required (replacement r codec))
    (fun h => h.elim free absent) state steps admit acquired settled sample fence revision sends
    sampled beforeClose sealedAt ordered accepted seen

open Reclaim.Native (Observation LocalEdit)

/-- A single local identity throughout, with admission at the exact
revision of the suffix registration. These are observation sequences,
not journal positions. No grant or provider deletion is reported. -/
def session : Core.Incarnation := ⟨Vector.replicate 32 1⟩

private def cas (seq expected head : Nat) (edit : Native.Edit) : Observation :=
  .committed "ordinary" ⟨seq, expected, expected + 1, some 2, head, edit⟩

private def slot (seq : Nat) (edit : LocalEdit) (coverage : Option Native.LocalCoverage := none) :
    Observation :=
  .localSlot "ordinary" ⟨seq, ⟨session, 1⟩, edit, coverage⟩

def closing : List Observation :=
  [cas 1 0 0 .install, cas 2 1 15 .advanceHead, cas 3 2 15 (.trimReplica 11),
   cas 4 3 15 (.session session (.register ⟨4, [⟨11, none⟩]⟩)),
   slot 5 .admitSlot (some ⟨4, 11⟩), slot 6 .beginIO, slot 7 .beginIO,
   cas 8 4 22 .advanceHead, cas 9 5 22 .retain, slot 10 .close, slot 11 .drain]

def ceased := closing ++ [slot 12 .drain, slot 13 .drop,
  cas 14 6 22 (.session session (.expire 4))]

/-- Expiry compares the registration renewal, not the current ledger
revision. Expiry itself neither drains a slot nor authenticates time. -/
theorem cessation :
    (Native.verifyLedger (closing ++ [slot 12 .drop])).toOption = none ∧
    (Native.verifyLedger (closing ++ [slot 12 .beginIO])).toOption = none ∧
    (Native.verifyLedger (closing ++ [cas 12 6 22 (.session session (.expire 4)),
      slot 13 .drop])).toOption = none ∧
    Native.verifyLedger ceased = .ok () ∧
    (Native.verifyLedger (ceased ++ [Observation.localSlot "ordinary"
      ⟨15, ⟨session, 2⟩, .admitSlot, some ⟨7, 18⟩⟩])).toOption = none ∧
    Native.verifyLedger (ceased ++ [cas 15 7 22 (.trimReplica 18)]) = .ok () := by
  -- Both admissions and committed revisions already arrive in order.
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩ <;> unfold Native.verifyLedger <;> simp only <;>
    rw [List.mergeSort_of_pairwise _, List.mergeSort_of_pairwise _] <;> first | rfl | decide

/-- For the concrete session observation, use the matching reservation
identity. A fresh reader must have a different live registration. -/
theorem scoped_close (same : r.gates.db = session) (fresh : Core.Incarnation)
    (current : ServingAuthority.Current)
    (grant : ServingAuthority.Eligible current r.gates.db ⟨0, 2⟩ 2) :
    let image := Core.ObjectName.mk session 18
    (∃ g, current r.gates.db ⟨0, 2⟩ 2 = some g ∧ g.retired < 2 ∧
      Writer.SuspensionKind.admits g.admission .publication = true) ∧
    Native.verifyLedger ceased = .ok () ∧
    Reclaim.apply (pinned image 11 18 22) none (.release 1 .released) =
      .ok (drained image 11 18 22) ∧
    trimBound (drained image 11 18 22) = 18 ∧
    (∀ f ∈ required (MultiRoot.catalog r), f ∉ required (replacement r codec)) ∧
    Reclaim.apply (installed image 11 18 22) none (.retain (.session fresh) 2 (replayTarget 11)) =
      .error .belowFloor := by
  intro image
  obtain ⟨path, _, _, files, _⟩ := survivors r codec
  rw [same] at path
  exact ⟨grant.publication, cessation.2.2.2.1, path.release, path.releasedBound,
    fun f input => (files f input).1, (path.successor (by decide) fresh).2.2.2.2.1⟩

def successorSession : Core.Incarnation := ⟨Vector.replicate 32 8⟩

def resumed := ceased ++ [cas 15 7 22 (.trimReplica 18),
  cas 16 8 22 (.session successorSession (.register ⟨9, [⟨18, none⟩]⟩)),
  Observation.localSlot "ordinary" ⟨17, ⟨successorSession, 2⟩, .admitSlot, some ⟨9, 18⟩⟩]

/-- The same samples as the two table commits, extended through the
rewrite attempt. No inference from eligibility to a delivered edit.
The acquisition in survivors alone is a replay projection only. -/
theorem fresh_reader (same : r.gates.db = session)
    (continued : ∀ i, 7 ≤ i → i ≤ 9 → ServingAuthority.Live r.gates.samples r.gates.db i) :
    let image := Core.ObjectName.mk session 18
    (∀ i, i ≤ 9 → ServingAuthority.Live r.gates.samples r.gates.db i) ∧
    successorSession ≠ session ∧ Native.verifyLedger resumed = .ok () ∧
    (∀ f ∈ required (MultiRoot.catalog r), f ∉ required (replacement r codec)) ∧
    Reclaim.apply (installed image 11 18 22) none
      (.retain (.session successorSession) 2 (replayTarget 11)) = .error .belowFloor ∧
    ∃ next, Reclaim.apply (installed image 11 18 22) none
      (.retain (.session successorSession) 2 (replayTarget 18)) = .ok next ∧
      next.live 2 ⟨.session successorSession, replayTarget 18⟩ ∧
      next.reach (.obj image) ∧ ∀ p, 18 < p → p ≤ 22 → next.reach (.pos p) := by
  intro image
  have live := continued 9 (by decide) (Nat.le_refl _)
  obtain ⟨_, _, _, _, files, refused⟩ :=
    scoped_close r codec same successorSession (r.gates.samples.grants 18) live.eligible
  obtain ⟨_, _, _, _, _, next, take, _, _, _, held, reached, _, tail⟩ :=
    (handoff session).successor (by decide) successorSession
  have accepted : Native.verifyLedger resumed = .ok () := by
    unfold Native.verifyLedger
    simp only
    rw [List.mergeSort_of_pairwise _, List.mergeSort_of_pairwise _] <;> first | rfl | decide
  refine ⟨?_, by decide, accepted, files, refused, next, take, held, reached, tail⟩
  intro i hi
  by_cases early : i < 7
  · exact r.gates.through i early
  · exact continued i (Nat.le_of_not_gt early) hi

end
end RTDB.System.Multi.RewriteDrain

namespace RTDB.System.Multi.RewriteDrain

open RTDB.Reclaim RTDB.Reclaim.Replacement
open RTDB.Reclaim.Native (Observation LocalEdit)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 500000

private def secondSlot (seq : Nat) (edit : LocalEdit) : Observation :=
  .localSlot "ordinary" ⟨seq, ⟨successorSession, 2⟩, edit, none⟩

def closingTwo := resumed ++ [secondSlot 18 .beginIO, cas 19 9 24 .advanceHead,
  cas 20 10 24 .retain, cas 21 11 24 .retain, secondSlot 22 .close]

def ceasedTwo := closingTwo ++ [secondSlot 23 .drain, secondSlot 24 .drop,
  cas 25 12 24 (.session successorSession (.expire 9))]

/-- The outstanding operation belongs to the second slot.
Expiry leaves the operation outstanding and close prevents a new start. -/
theorem secondDrain :
    Native.verifyLedger closingTwo = .ok () ∧
    (Native.verifyLedger (closingTwo ++ [cas 23 12 24 (.session successorSession (.expire 9)),
      secondSlot 24 .drop])).toOption = none ∧
    (Native.verifyLedger (closingTwo ++ [secondSlot 23 .beginIO])).toOption = none ∧
    Native.verifyLedger ceasedTwo = .ok () := by
  refine ⟨?_, ?_, ?_, ?_⟩ <;> unfold Native.verifyLedger <;> simp only <;>
    rw [List.mergeSort_of_pairwise _, List.mergeSort_of_pairwise _] <;> first | rfl | decide

variable (db : Core.Incarnation)

def readerTwo : Root := ⟨.session successorSession, replayTarget 18⟩

def reading18 : State :=
  let s := installed ⟨db,18⟩ 11 18 22
  { s with roots := put 2 (some readerTwo) s.roots }

/-- Head observations are inputs to reclamation. The graph operation
alphabet has no head edit. All other fields survive the observation. -/
def at24 : State := { reading18 db with head := 24 }

private def allocateImage (s : State) (image : Core.ObjectName) : State :=
  let x := Core.Name.obj image
  { s with graph := { s.graph with decode := put x (some []) s.graph.decode }
           born := fun y => s.born y ∨ y = x
           allocations := put x (some image.incarnation) s.allocations }

private def keepImage (s : State) (i : Nat) (image : Core.ObjectName) (cut publication : Nat) : State :=
  { s with roots := put i (some ⟨.recovery publication, (recoveryRoot image cut).target⟩) s.roots }

private def leave (s : State) (i : Nat) : State :=
  { s with released := put i (some .released) s.released }

def made20 := allocateImage (at24 db) ⟨db,20⟩
def both20 := keepImage (made20 db) 3 ⟨db,20⟩ 20 20
def held20 := leave (both20 db) 0
def free20 := leave (held20 db) 2
def at28 : State := { free20 db with head := 28 }
def made24 := allocateImage (at28 db) ⟨db,24⟩
def publishedRoot : Root := ⟨.recovery 27, (recoveryRoot ⟨db,24⟩ 24).target⟩
def both24 := keepImage (made24 db) 4 ⟨db,24⟩ 24 27
def free24 := leave (both24 db) 3

/-- Only decoded leaves are allocated in this replay projection.
No claim about transitive dependencies of an arbitrary catalog. -/
private def Flat (s : State) : Prop :=
  ∀ x y, s.edges x y → chain s.head x y

private theorem leafEdges {s : State}
    (empty : ∀ x, s.graph.decode x = none ∨ s.graph.decode x = some [])
    (scope : ∀ x y, ¬ s.graph.scope x y) (external : ∀ x y, ¬ s.supplied x y) : Flat s := by
  intro x y edge
  have ways : s.graph.edges x y ∨ s.supplied x y ∨ chain s.head x y := by
    cases y <;> first | exact edge | exact edge.2
  have absent : ¬ s.graph.edges x y := by
    rcases empty x with h | h <;> simp [Graph.edges, h, scope x y]
  exact (ways.resolve_left absent).resolve_left (external x y)

private theorem flat18 : Flat (reading18 db) := by
  refine leafEdges ?_ (fun _ _ h => h) (fun _ _ h => h)
  intro x
  change (if x = .obj ⟨db,18⟩ then some ([] : List Edge) else none) = none ∨ _
  by_cases same : x = .obj ⟨db,18⟩
  · right
    change (if x = .obj ⟨db,18⟩ then some ([] : List Edge) else none) = some []
    rw [ite_eq_left same]
  · exact .inl (ite_eq_right same)

private theorem leaves20 (x : Name) :
    (made20 db).graph.decode x = none ∨ (made20 db).graph.decode x = some [] := by
  by_cases a : x = .obj ⟨db,20⟩
  · subst x
    right; simp [made20, allocateImage, put, at24, reading18, installed, drained, dropReader, pinned, reading, staged, atHead]
  by_cases b : x = .obj ⟨db,18⟩
  · subst x
    right; simp [made20, allocateImage, put, at24, reading18, installed, drained, dropReader, pinned, reading, staged, atHead]
  · left
    simp [made20, allocateImage, put, a, at24, reading18, installed, drained,
      dropReader, pinned, reading, staged, atHead, b]

private theorem flat20 : Flat (made20 db) :=
  leafEdges (leaves20 db) (fun _ _ h => h) (fun _ _ h => h)

private theorem flat24 : Flat (made24 db) := by
  refine leafEdges ?_ (fun _ _ h => h) (fun _ _ h => h)
  intro x
  by_cases same : x = .obj ⟨db,24⟩
  · subst x
    right; simp [made24, allocateImage]
  · change put (.obj ⟨db,24⟩) (some []) (made20 db).graph.decode x = none ∨
      put (.obj ⟨db,24⟩) (some []) (made20 db).graph.decode x = some []
    simpa only [put, ite_eq_right same] using leaves20 db x

private theorem leafKnown {s : State} (flat : Flat s) (image : Core.ObjectName) (cut : Nat)
    (decoded : s.graph.decode (.obj image) = some []) :
    s.known (recoveryRoot image cut).target := by
  intro x reached
  cases reached with
  | seed h =>
    rcases h with direct | ⟨_, n, _, rfl, _⟩ | ⟨_, n, _, rfl, _⟩
    · cases x <;> simp [State.explicitName, recoveryRoot] at direct
      subst direct
      exact .inr (.inr (.inr (by rw [decoded]; simp)))
    · exact .inr (.inl ⟨n, rfl⟩)
    · exact .inl ⟨n, rfl⟩
  | edge _ h =>
    obtain ⟨n, _, same, _⟩ := flat _ _ h
    exact .inl ⟨n + 1, same⟩

private def Above (k : Nat) (r : Root) : Prop :=
  (∀ p, Core.Name.pos p ∉ r.target.names) ∧ ∀ n, r.target.suffix = some n → k < n

private theorem safePrefix {s : State} {k : Nat} (flat : Flat s)
    (noneBorn : ∀ p, ¬ s.born (.pos p))
    (roots : ∀ i r, s.live i r → Above k r) : TrimSafe s k := by
  let allowed : Names := fun x => ∀ p, x = .pos p → k < p
  have seeds : Subset s.seeds allowed := by
    rintro _ h p rfl
    rcases h with bad | flight | ⟨i, r, live, expanded⟩
    · cases bad
    · exact (noneBorn p flight.1).elim
    · rcases expanded with direct | ⟨_, _, _, bad, _⟩ | ⟨n, q, first, eq, lo, _⟩
      · exact ((roots i r live).1 p direct).elim
      · cases bad
      · cases eq
        exact Nat.lt_of_lt_of_le ((roots i r live).2 n first) lo
  have step : ∀ x y, allowed x → s.edges x y → allowed y := by
    intro x y hx edge p eq
    obtain ⟨n, source, dest, _⟩ := flat x y edge
    rw [dest] at eq
    cases eq
    exact Nat.lt_succ_of_lt (hx n source)
  intro p _ hi reached
  exact Nat.not_lt_of_ge hi (closure_least seeds step _ reached p rfl)

private theorem beforeRelease : TrimSafe (both20 db) 18 := by
  refine safePrefix (s := both20 db) (flat20 db) (fun _ h => by
    rcases h with bad | bad <;> cases bad) ?_
  intro i r h
  rcases i with _ | (_ | (_ | (_ | i)))
  · have eq : recoveryRoot ⟨db,18⟩ 18 = r := Option.some.inj h.1
    rw [← eq]
    simp [Above, recoveryRoot]
  · cases h.2.2
  · have eq : readerTwo = r := Option.some.inj h.1
    rw [← eq]
    simp [Above, readerTwo, replayTarget]
  · have eq : recoveryRoot ⟨db,20⟩ 20 = r := Option.some.inj h.1
    rw [← eq]
    simp [Above, recoveryRoot]
  · have bad : none = some r := h.1
    cases bad

private theorem afterRelease : TrimSafe (free20 db) 20 := by
  refine safePrefix (s := free20 db) (flat20 db) (fun _ h => by
    rcases h with bad | bad <;> cases bad) ?_
  intro i r h
  rcases i with _ | (_ | (_ | (_ | i)))
  · cases h.2.2
  · cases h.2.2
  · cases h.2.2
  · have eq : recoveryRoot ⟨db,20⟩ 20 = r := Option.some.inj h.1
    rw [← eq]
    simp [Above, recoveryRoot]
  · have bad : none = some r := h.1
    cases bad

private theorem finalSafe : TrimSafe (free24 db) 24 := by
  refine safePrefix (s := free24 db) (flat24 db) (fun _ h => by
    rcases h with (bad | bad) | bad <;> cases bad) ?_
  intro i r h
  rcases i with _ | (_ | (_ | (_ | (_ | i))))
  · cases h.2.2
  · cases h.2.2
  · cases h.2.2
  · cases h.2.2
  · have eq : publishedRoot db = r := Option.some.inj h.1
    rw [← eq]
    simp [Above, publishedRoot, recoveryRoot]
  · have bad : none = some r := h.1
    cases bad

private theorem beforeFinal : TrimSafe (both24 db) 20 := by
  refine safePrefix (s := both24 db) (flat24 db) (fun _ h => by
    rcases h with (bad | bad) | bad <;> cases bad) ?_
  intro i r h
  rcases i with _ | (_ | (_ | (_ | (_ | i))))
  · cases h.2.2
  · cases h.2.2
  · cases h.2.2
  · have eq : recoveryRoot ⟨db,20⟩ 20 = r := Option.some.inj h.1
    rw [← eq]
    simp [Above, recoveryRoot]
  · have eq : publishedRoot db = r := Option.some.inj h.1
    rw [← eq]
    simp [Above, publishedRoot, recoveryRoot]
  · have bad : none = some r := h.1
    cases bad

private theorem fewerRoots {s t : State} {k : Nat}
    (safe : TrimSafe t k) (edges : s.edges = t.edges)
    (head : s.cutName s.head = t.cutName t.head)
    (flight : s.inflight = t.inflight) (expand : s.expand = t.expand)
    (subset : ∀ i r, s.live i r → t.live i r) : TrimSafe s k := by
  intro p pos hi reached
  apply safe p pos hi
  refine closure_mono (edges := by rw [edges]; exact fun _ _ h => h) ?_ _ reached
  rintro x (h | h | ⟨i, r, live, h⟩)
  · exact .inl (h.trans head)
  · exact .inr (.inl (flight ▸ h))
  · rw [expand] at h
    exact .inr (.inr ⟨i, r, subset i r live, h⟩)

private theorem beforeKeep {s : State} {i cut k publication : Nat} {image : Core.ObjectName}
    (safe : TrimSafe (keepImage s i image cut publication) k) (empty : s.roots i = none) :
    TrimSafe s k := by
  refine fewerRoots safe rfl rfl rfl rfl ?_
  intro j r live
  by_cases same : j = i
  · subst j
    have bad := live.1
    rw [empty] at bad
    cases bad
  · exact ⟨by simp [keepImage, put, same, live.1], live.2⟩

private theorem afterLeave {s : State} {k : Nat} (safe : TrimSafe s k) (i : Nat) :
    TrimSafe (leave s i) k := by
  refine fewerRoots safe rfl rfl rfl rfl ?_
  intro j r live
  have free := live.2.2
  by_cases same : j = i
  · subst j
    simp [leave, put] at free
  · exact ⟨live.1, live.2.1, by simpa [leave, put, same] using free⟩

private theorem createLeaf {s : State} {image : Core.ObjectName}
    (active : s.ended (.session image.incarnation) = none)
    (fresh : ¬ s.born (.obj image)) (empty : s.graph.decode (.obj image) = none)
    (inv : (allocateImage s image).inv) (kept : (allocateImage s image).recovery) :
    Reclaim.apply s none (.create image.incarnation (.obj image) []) =
      .ok (allocateImage s image) := by
  refine apply_of_draft rfl ?_ inv (fun _ => kept)
  simp [draft, active, fresh, empty, producer, allocateImage]

private theorem retainLeaf {s : State} {image : Core.ObjectName} {i cut publication : Nat}
    (epoch : s.epoch = some 1) (active : s.ended (.recovery publication) = none)
    (fresh : s.roots i = none) (free : s.released i = none)
    (valid : (recoveryRoot image cut).target.valid s)
    (known : s.known (recoveryRoot image cut).target)
    (inv : (keepImage s i image cut publication).inv) :
    Reclaim.apply s (some 1) (.retain (.recovery publication) i (recoveryRoot image cut).target) =
      .ok (keepImage s i image cut publication) := by
  have complete : completeRecovery s (recoveryRoot image cut).target :=
    ⟨known, by simp [recoveryRoot], cut, rfl, rfl⟩
  refine apply_of_draft (by simp [Op.fenced, Op.writerOnly, epoch]) ?_ inv
    (fun _ => ⟨i, ⟨.recovery publication, (recoveryRoot image cut).target⟩, publication, ⟨put_here _ _ _, active, free⟩, rfl, known⟩)
  simp [draft, active, fresh, free, valid, recoveryOwner, complete, keepImage] <;> rfl

private theorem releaseLive {s : State} {i : Nat} {r : Root}
    (live : s.live i r) (inv : (leave s i).inv) (kept : (leave s i).recovery) :
    Reclaim.apply s none (.release i .released) = .ok (leave s i) := by
  refine apply_of_draft rfl ?_ inv (fun _ => kept)
  simp [draft, live.1, live.2.2, leave]

namespace Admission
open ReplicaTrimAdmission

def acquired := setHold (finished 11 18) 2 (some 18)
def blocked : ReplicaTrimAdmission.State Nat := { acquired with checkpoint := 20 }
def releasedTwo := setHold blocked 2 none
def permitted : ReplicaTrimAdmission.State Nat := { releasedTwo with authorized := 20 }
def published24 : ReplicaTrimAdmission.State Nat := { permitted with checkpoint := 24 }
def permitted24 : ReplicaTrimAdmission.State Nat := { published24 with authorized := 24 }

theorem gates :
    Reachable acquired ∧ ReplicaTrimAdmission.Step acquired blocked ∧
    ¬ mayAuthorize blocked 20 ∧ ¬ mayAuthorize (setHold blocked 1 none) 20 ∧
    ReplicaTrimAdmission.Step blocked releasedTwo ∧
    ReplicaTrimAdmission.Step releasedTwo permitted ∧
    ReplicaTrimAdmission.Step permitted published24 ∧
    ReplicaTrimAdmission.Step published24 permitted24 ∧
    permitted24.floor = 18 ∧ ¬ mayAcquire permitted24 20 := by
  have empty : ∀ i, releasedTwo.held i = none := by
    intro i
    by_cases two : i = 2 <;> by_cases one : i = 1 <;>
      simp [releasedTwo, blocked, acquired, setHold, finished, authorized, unpinned,
        waiting, predecessor, two, one]
  have noHold : ∀ i n, releasedTwo.held i = some n → False := by
    intro i n h
    rw [empty] at h
    cases h
  exact ⟨((handoff session).successor (by decide) successorSession).2.2.2.1,
    .publish _ 20 (by decide), fun h => (by decide : ¬ 20 ≤ 18) (h 2 18 rfl),
    fun h => (by decide : ¬ 20 ≤ 18) (h 2 18 rfl), .release _ 2,
    .authorize _ 20 (by decide) (by decide) (fun i n h => (noHold i n h).elim),
    .publish _ 24 (by decide),
    .authorize _ 24 (by decide) (by decide) (fun i n h => (noHold i n h).elim),
    rfl, by change ¬ 24 ≤ 20; decide⟩
end Admission

structure ReaderPath (db : Core.Incarnation) : Prop where
  prior : Handoff ⟨db,18⟩ 11 18 22
  enroll : Reclaim.apply (installed ⟨db,18⟩ 11 18 22) none
    (.retain (.session successorSession) 2 (replayTarget 18)) = .ok (reading18 db)
  create : Reclaim.apply (at24 db) none (.create db (.obj ⟨db,20⟩) []) = .ok (made20 db)
  retain : Reclaim.apply (made20 db) (some 1)
    (.retain (.recovery 20) 3 (recoveryRoot ⟨db,20⟩ 20).target) = .ok (both20 db)
  retire : Reclaim.apply (both20 db) none (.release 0 .released) = .ok (held20 db)
  reader : (held20 db).live 2 readerTwo
  wrong : Reclaim.apply (held20 db) none (.release 1 .released) = .ok (held20 db)
  blocked : (held20 db).reach (.pos 20) ∧ trimBound (held20 db) = 18
  release : Reclaim.apply (held20 db) none (.release 2 .released) = .ok (free20 db)
  head : (free20 db).head = 24
  live : (free20 db).live 3 (recoveryRoot ⟨db,20⟩ 20)
  known : (free20 db).known (recoveryRoot ⟨db,20⟩ 20).target
  clear : ¬ (free20 db).reach (.pos 20)
  bound : trimBound (free20 db) = 20
  floor : (free20 db).floor = 18

theorem readerPath : ReaderPath db := by
  have path := handoff db
  have inv : (installed ⟨db,18⟩ 11 18 22).inv := by
    refine ⟨fun _ _ h => h.elim id id, ?_, fun _ h => h⟩
    intro p pos hi
    change p ≤ 18 at hi
    rw [← path.releasedBound] at hi
    exact trim_bound_safe (drained ⟨db,18⟩ 11 18 22) p pos hi
  have old := leafKnown (flat18 db) ⟨db,18⟩ 18 (by
    simp [reading18, installed, drained, dropReader, pinned, reading, staged, atHead])
  have basis : ClosureComplete (installed ⟨db,18⟩ 11 18 22) 0 18 :=
    ⟨⟨recoveryRoot ⟨db,18⟩ 18, 18, ⟨rfl, rfl, rfl⟩, rfl, rfl, old⟩⟩
  have enter := (reacquire basis inv (Nat.le_refl _) successorSession 2 rfl rfl rfl).1
  have prior := leafKnown (flat20 db) ⟨db,18⟩ 18 (by
    simp [made20, allocateImage, put, at24, reading18, installed, drained, dropReader,
      pinned, reading, staged, atHead])
  have known := leafKnown (flat20 db) ⟨db,20⟩ 20 (by simp [made20, allocateImage])
  have live : (free20 db).live 3 (recoveryRoot ⟨db,20⟩ 20) := ⟨rfl, rfl, rfl⟩
  have kept : (free20 db).recovery := ⟨3, _, 20, live, rfl, known⟩
  have held := afterLeave (beforeRelease db) 0
  have heldInv : (held20 db).inv :=
    ⟨fun _ _ h => h.elim id id, held, fun _ h => h⟩
  have heldRecovery : (held20 db).recovery :=
    ⟨3, recoveryRoot ⟨db,20⟩ 20, 20, ⟨rfl, rfl, rfl⟩, rfl, known⟩
  have reader : (held20 db).live 2 readerTwo := ⟨rfl, rfl, rfl⟩
  have safe := afterRelease db
  have full : ClosureComplete (free20 db) 3 20 := ⟨⟨_, 20, live, rfl, rfl, known⟩⟩
  refine ⟨path, enter, createLeaf (image := ⟨db,20⟩) rfl ?_ ?_ ?_ ?_,
    retainLeaf (image := ⟨db,20⟩) rfl rfl rfl rfl ?_ known ?_,
    releaseLive (r := recoveryRoot ⟨db,18⟩ 18) ⟨rfl, rfl, rfl⟩ heldInv heldRecovery,
    reader, apply_of_draft rfl ?_ heldInv id, ⟨?_, ?_⟩,
    releaseLive reader ?_ kept, rfl, live, known, safe 20 (by decide) (Nat.le_refl _),
    (replacement_bound full (by decide : 20 ≤ 24)).mpr safe, rfl⟩
  · intro bad
    cases bad
  · simp [at24, reading18, installed, drained, dropReader, pinned, reading, staged, atHead]
  · exact ⟨fun _ _ h => h.elim id id, beforeKeep (beforeRelease db) rfl, fun _ h => h⟩
  · exact ⟨0, recoveryRoot ⟨db,18⟩ 18, 18, ⟨rfl, rfl, rfl⟩, rfl, prior⟩
  · simp [Target.valid, recoveryRoot, made20, allocateImage, at24, reading18,
      installed, drained, dropReader, pinned, reading, staged, atHead, finished, authorized, unpinned, waiting, predecessor, ReplicaTrimAdmission.setHold, State.closed]
  · exact ⟨fun _ _ h => h.elim id id, beforeRelease db, fun _ h => h⟩
  · have done : (held20 db).released 1 = some .released := rfl
    simp [draft, done]
  · exact .seed (.inr (.inr ⟨2, _, reader,
      .inr (.inr ⟨19, 20, rfl, rfl, by decide, (by decide : 20 ≤ 24)⟩)⟩))
  · exact Nat.le_antisymm (Nat.le_of_lt_succ
      (remaining_pin (first := 19) reader rfl (by decide) (by decide : 19 ≤ 24)))
      (trim_bound_max (by decide : 18 ≤ 24) held)
  · exact ⟨fun _ _ h => h.elim id id,
      fun p pos hi => safe p pos (Nat.le_trans hi (by decide : 18 ≤ 20)), fun _ h => h⟩

structure SecondPath (db : Core.Incarnation) : Prop where
  first : ReaderPath db
  create : Reclaim.apply (at28 db) none (.create db (.obj ⟨db,24⟩) []) = .ok (made24 db)
  retain : Reclaim.apply (made24 db) (some 1)
    (.retain (.recovery 27) 4 (recoveryRoot ⟨db,24⟩ 24).target) = .ok (both24 db)
  blocked : (both24 db).reach (.pos 24)
  retire : Reclaim.apply (both24 db) none (.release 3 .released) = .ok (free24 db)
  head : (free24 db).head = 28
  live : (free24 db).live 4 (publishedRoot db)
  known : (free24 db).known (recoveryRoot ⟨db,24⟩ 24).target
  clear : ¬ (free24 db).reach (.pos 24)
  bound : trimBound (free24 db) = 24
  retained : ∀ p, 24 < p → p ≤ 28 → (free24 db).reach (.pos p)
  floor : (free24 db).floor = 18
  undeleted : ∀ x, ¬ (free24 db).granted x ∧ ¬ (free24 db).dead x

theorem secondPath : SecondPath db := by
  have prior := leafKnown (flat24 db) ⟨db,20⟩ 20 (by
    simp [made24, allocateImage, put, at28, free20, leave, held20, both20, keepImage, made20])
  have known := leafKnown (flat24 db) ⟨db,24⟩ 24 (by simp [made24, allocateImage])
  have live : (free24 db).live 4 (publishedRoot db) := ⟨rfl, rfl, rfl⟩
  have old : (both24 db).live 3 (recoveryRoot ⟨db,20⟩ 20) := ⟨rfl, rfl, rfl⟩
  have safe := finalSafe db
  have full : ClosureComplete (free24 db) 4 24 := ⟨⟨_, 27, live, rfl, rfl, known⟩⟩
  refine ⟨readerPath db, createLeaf (image := ⟨db,24⟩) rfl ?_ ?_ ?_ ?_,
    retainLeaf (image := ⟨db,24⟩) rfl rfl rfl rfl ?_ known ?_,
    .seed (.inr (.inr ⟨3, _, old, .inr (.inr ⟨21, 24, rfl, rfl, by decide, (by decide : 24 ≤ 28)⟩)⟩)),
    releaseLive old ?_ ⟨4, _, 27, live, rfl, known⟩, rfl, live, known,
    safe 24 (by decide) (Nat.le_refl _), (replacement_bound full (by decide : 24 ≤ 28)).mpr safe,
    fun _ lo hi => recovery_suffix_reached full lo hi, rfl, fun _ => ⟨id, id⟩⟩
  · rintro (bad | bad) <;> cases bad
  · simp [at28, free20, leave, held20, both20, keepImage, made20, allocateImage, put,
      at24, reading18, installed, drained, dropReader, pinned, reading, staged, atHead]
  · have priorSafe := beforeKeep (beforeFinal db) rfl
    exact ⟨fun _ _ h => h.elim id id,
      fun p pos hi => priorSafe p pos (Nat.le_trans hi (by decide : 18 ≤ 20)), fun _ h => h⟩
  · exact ⟨3, recoveryRoot ⟨db,20⟩ 20, 20, ⟨rfl, rfl, rfl⟩, rfl, prior⟩
  · simp [Target.valid, recoveryRoot, made24, allocateImage, at28, free20, leave,
      held20, both20, keepImage, made20, at24, reading18, installed, drained,
      dropReader, pinned, reading, staged, atHead, finished, authorized, unpinned, waiting, predecessor, ReplicaTrimAdmission.setHold, State.closed]
  · exact ⟨fun _ _ h => h.elim id id,
      fun p pos hi => beforeFinal db p pos (Nat.le_trans hi (by decide : 18 ≤ 20)), fun _ h => h⟩
  · exact ⟨fun _ _ h => h.elim id id,
      fun p pos hi => safe p pos (Nat.le_trans hi (by decide : 18 ≤ 24)), fun _ h => h⟩

end
end RTDB.System.Multi.RewriteDrain

namespace RTDB.System.Multi.RewriteDrain
open RTDB.Reclaim RTDB.Reclaim.ReplicaTrimAdmission

/-- Attribution and clearance on the same pair of graphs. The observation
witness records one drain, independently of the replay cancellation. -/
theorem attributed :
    let a := held20 session
    let b := free20 session
    ReaderDuty.Due a 2 successorSession 18 ∧
    (∀ owner cut, ReaderDuty.Due a 2 owner cut → owner = successorSession ∧ cut = 18) ∧
    ¬ ReaderDuty.Due b 2 successorSession 18 ∧
    a.roots = b.roots ∧ a.graph = b.graph ∧
    (mayAuthorize Admission.blocked 20 ↔ 20 ≤ trimBound a) ∧
    (mayAuthorize Admission.releasedTwo 20 ↔ 20 ≤ trimBound b) ∧
    (∀ p, 0 < p → p ≤ 20 → ¬ Reach a.edges (ReaderDuty.remaining a 2) (.pos p)) ∧
    Native.verifyLedger ceasedTwo = .ok () := by
  intro a b
  have path := readerPath session
  have due : ReaderDuty.Due a 2 successorSession 18 := path.reader
  have gone := ReaderDuty.cancel due path.release
  have admitted : mayAuthorize Admission.releasedTwo 20 := by
    intro i n held
    by_cases two : i = 2 <;> by_cases one : i = 1 <;>
      simp [Admission.releasedTwo, Admission.blocked, Admission.acquired, setHold,
        Replacement.finished, Replacement.authorized, Replacement.unpinned,
        Replacement.waiting, Replacement.predecessor, two, one] at held
  have denied : ¬ 20 ≤ trimBound a := by
    change ¬ 20 ≤ trimBound (held20 session)
    rw [path.blocked.2]
    decide
  exact ⟨due, fun _ _ h => ReaderDuty.identity h due, gone.1, rfl, rfl,
    iff_of_false Admission.gates.2.2.1 denied, iff_of_true admitted (Nat.le_of_eq path.bound.symm),
    (ReaderDuty.residual due path.release (by decide : 20 ≤ 24)).mp (Nat.le_of_eq path.bound.symm),
    secondDrain.2.2.2⟩

end RTDB.System.Multi.RewriteDrain

namespace RTDB.System.Multi.RewriteDrain
open RTDB.Reclaim
set_option maxRecDepth 16384
set_option maxHeartbeats 500000

/-- Two prefixes with identical committed edits, including expiry at
the same revision. A later drop separates the local histories.
A trim observation alone checks head and monotonicity. -/
theorem outstanding :
    let expire := cas 25 12 24 (.session successorSession (.expire 9))
    let pending := closingTwo ++ [expire]
    let settled := closingTwo ++ [secondSlot 23 .drain, expire]
    let drop := secondSlot 26 .drop
    Native.verifyLedger pending = .ok () ∧
    Native.verifyLedger settled = .ok () ∧
    (Native.verifyLedger (pending ++ [drop])).toOption = none ∧
    Native.verifyLedger (settled ++ [drop]) = .ok () ∧
    Native.verifyLedger (closingTwo ++ [cas 23 12 24 (.trimReplica 20)]) = .ok () ∧
    ¬ Reclaim.ReplicaTrimAdmission.mayAuthorize Admission.blocked 20 ∧
    (held20 session).reach (.pos 20) := by
  dsimp only
  refine ⟨?_, ?_, ?_, ?_, ?_, Admission.gates.2.2.1, (readerPath session).blocked.1⟩ <;>
    unfold Native.verifyLedger <;> simp only <;>
    rw [List.mergeSort_of_pairwise _, List.mergeSort_of_pairwise _] <;> first | rfl | decide

end RTDB.System.Multi.RewriteDrain

namespace RTDB.System.Multi.RewriteDrain.OrdinarySlot

open RTDB.Reclaim RTDB.Reclaim.Native

set_option maxRecDepth 16384
set_option maxHeartbeats 500000

/-- Suffix of the applied ledger. No native writes before revision five
are reconstructed from the two allocation records. -/
def start : Ledger := { revision := 5, epoch := some 3, head := 28 }
def held : Ledger := { start with revision := 6 }
def coverage : SessionCoverage := ⟨7, [⟨24, none⟩]⟩
def registered : Ledger :=
  { held with revision := 7, sessions := [(successorSession, .active coverage)] }
def moved : Ledger :=
  { registered with revision := 8, sessions := [(successorSession, .active ⟨8, [⟨28, none⟩]⟩)] }

def retainCAS : CAS := ⟨6, 5, 6, some 3, 28, .retain⟩
def registerCAS : CAS := ⟨7, 6, 7, some 3, 28, .session successorSession (.register coverage)⟩
def moveCAS : CAS :=
  ⟨15, 7, 8, some 3, 28, .session successorSession (.replace ⟨8, [⟨28, none⟩]⟩)⟩

def row (seq : Nat) (edit : LocalEdit) (atCut : Option LocalCoverage := none) :
    LocalObservation := ⟨seq, ⟨successorSession, 2⟩, edit, atCut⟩

def admission := row 8 .admitSlot (some ⟨7, 24⟩)
def pending := [admission, row 9 .beginIO, row 10 .beginIO, row 11 .close, row 12 .drain]
def finished := pending ++ [row 13 .drain, row 14 .drop]

/-- Admission consumes the registration revision. The local verifier alone
does not check the session coverage or the revision cited by the slot. -/
theorem enrollment :
    start.commit retainCAS = .ok held ∧ held.commit registerCAS = .ok registered ∧
    admission.coverage = some ⟨registered.revision, 24⟩ ∧
    registered.checkLocalCoverage admission ⟨7, 24⟩ = .ok () ∧
    (held.checkLocalCoverage admission ⟨6, 24⟩).toOption = none ∧
    Native.verifyLocal pending = .ok () ∧
    (Native.verifyLocal (pending ++ [row 13 .beginIO])).toOption = none ∧
    (Native.verifyLocal (pending ++ [row 13 .drop])).toOption = none :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- The suffix can move without expiring the session. Even at an admitted
new cut, the exact dropped local identity cannot be assigned again. -/
theorem drain :
    Native.verifyLocal finished = .ok () ∧ registered.commit moveCAS = .ok moved ∧
    (moved.checkLocalCoverage admission ⟨8, 24⟩).toOption = none ∧
    moved.checkLocalCoverage (row 16 .admitSlot (some ⟨8, 28⟩)) ⟨8, 28⟩ = .ok () ∧
    (Native.verifyLocal (finished ++ [row 16 .admitSlot (some ⟨8, 28⟩)])).toOption = none ∧
    Native.verifyLocal (finished ++ [⟨16, ⟨successorSession, 3⟩, .admitSlot,
      some ⟨8, 28⟩⟩]) = .ok () :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- Alternative continuation at the same registration. An epoch-four
expiry compares renewal seven, independently of local completions. -/
theorem expiry :
    let successor := { registered with revision := 8, epoch := some 4 }
    let expired := { successor with revision := 9, sessions := [(successorSession, .expired)] }
    registered.commit ⟨15, 7, 8, some 4, 28, .install⟩ = .ok successor ∧
    successor.commit ⟨16, 8, 9, some 4, 28, .session successorSession (.expire 7)⟩ = .ok expired ∧
    (expired.checkLocalCoverage (row 17 .admitSlot (some ⟨9, 28⟩)) ⟨9, 28⟩).toOption = none ∧
    (Native.verifyLocal (pending ++ [row 17 .drop])).toOption = none ∧
    Native.verifyLocal (pending ++ [row 13 .drain, row 17 .drop]) = .ok () :=
  ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- A reader can be the last dependency on the replay interval without
being the last dependency on either object. -/
theorem clear {s : State} (leaves : ∀ x, s.graph.decode x = none ∨ s.graph.decode x = some [])
    (scope : ∀ x y, ¬ s.graph.scope x y) (external : ∀ x y, ¬ s.supplied x y)
    (positions : ∀ p, ¬ s.born (.pos p))
    (remaining : ∀ i r, s.live i r → (∀ p, Core.Name.pos p ∉ r.target.names) ∧
      r.target.suffix = none) : TrimSafe s s.head := by
  refine safePrefix (leafEdges leaves scope external) positions ?_
  intro i r live
  obtain ⟨names, suffix⟩ := remaining i r live
  exact ⟨names, fun _ h => by rw [suffix] at h; cases h⟩

end RTDB.System.Multi.RewriteDrain.OrdinarySlot
