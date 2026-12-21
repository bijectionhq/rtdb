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

end
end RTDB.System.Multi.RewriteDrain
