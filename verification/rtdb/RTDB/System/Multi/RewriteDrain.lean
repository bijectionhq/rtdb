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
set_option maxHeartbeats 8000000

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
    Native.verifyLedger (ceased ++ [cas 15 7 22 (.trimReplica 18)]) = .ok () :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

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
  refine ⟨?_, by decide, rfl, files, refused, next, take, held, reached, tail⟩
  intro i hi
  by_cases early : i < 7
  · exact r.gates.through i early
  · exact continued i (Nat.le_of_not_gt early) hi

end
end RTDB.System.Multi.RewriteDrain
