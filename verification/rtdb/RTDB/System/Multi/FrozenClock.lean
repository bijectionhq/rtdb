import RTDB.System.Multi.FrozenGroup
import RTDB.System.Multi.ProducedSuffix
import RTDB.System.Multi.TwoFile

set_option autoImplicit false

namespace RTDB.System.Multi.FrozenClock

open CheckpointMaterial
open _root_.Logkeeper.Composition
open RecoveredImage (Header)
open RootOpening
open FrozenPredecessor (afterB six)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

/-- Only the stream's batch positions and times survive this observation.
No application effects or compact retry rows can be inferred from them. -/
abbrev Clock := Payload Unit (Nat × Core.Time)

def first : Clock := ⟨none, [], FrozenPredecessor.frozen afterB FrozenPredecessor.selected⟩
def second : Clock := ⟨none, [], Repr.Flush.tailAfter six.head afterB.live⟩

theorem ranges :
    first.effects.map Prod.fst = [42, 43, 44, 45, 46] ∧
    second.effects = [(48, 222)] ∧
    TwoFile.valid Prod.fst first second = true :=
  ⟨FrozenPredecessor.positions_eq, rfl, rfl⟩

variable {R : Type} (r : ProducedSuffix.L0 R)

def image := MultiCatalog.tree r.material.db r.material.oldDigest r.material.fileDigest

/-- Match the whole group to the retained control before taking its singleton projection. -/
theorem submitted :
    let f := FrozenGroup.tail r.material.oldDigest r.material.fileDigest
    FrozenGroup.entries 48 f = (r.readTable r.thirteen).map (fun e => [e]) ∧
    r.gates.b.work.commit r.gates.b.reserve (before r.material.oldDigest)
      ((FrozenGroup.entries 48 f).bind List.head?) = r.readTable r.thirteen ∧
    (r.readTable r.thirteen).map (fun e =>
      (Repr.Catalog.publish (before r.material.oldDigest) 53 e.2).1.live) =
        some (required (image r)) := by
  intro f
  rw [r.admitted.1]
  exact ⟨FrozenGroup.tail_group _ _,
    FrozenGroup.tail_commit _ _ r.gates.b.work r.gates.b.reserve, rfl⟩

variable {D : Type} [DecidableEq D]
  {disk : Published.RootDisk Nat D (Header D)} {policy : RootPolicy Nat D}
  {digest : Header D → D} {noRoot : D} {candidate : RootWitness Nat D}
  {reader : Header D → Option (Tree × List Clock)}

/-- The media premise belongs to the authenticated opener.
Range validity and equality with the live batch clock are derived here. -/
theorem replay
    (opened : Published.Opens disk policy digest noRoot candidate reader (image r, [first, second])) :
    (r.readTable r.thirteen).map (fun e =>
      (Repr.Catalog.publish (before r.material.oldDigest) 53 e.2).1.live) =
        (selected disk candidate.ref reader).map (fun pair => required pair.1) ∧
    TwoFile.openFiles Prod.fst (selected disk candidate.ref reader) =
      some (⟨none, [], afterB.live⟩ : Clock) := by
  rw [MultiCatalog.selected_pair opened]
  refine ⟨(submitted r).2.2, ?_⟩
  unfold image
  rw [TwoFile.opened _ _ _ _ _ _ ranges.2.2]
  have split : afterB.live = first.effects ++ second.effects := FrozenPredecessor.partition.2.1
  change some (⟨none, [], first.effects ++ second.effects⟩ : Clock) = _
  rw [← split]

end

end RTDB.System.Multi.FrozenClock
