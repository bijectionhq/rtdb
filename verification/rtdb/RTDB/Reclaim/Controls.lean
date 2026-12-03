import RTDB.Reclaim.Classify
import RTDB.Reclaim.Concurrency
import RTDB.Reclaim.Interval
import RTDB.Reclaim.Process
import RTDB.Reclaim.Trace

namespace RTDB.Reclaim.Controls

private def database : Incarnation := ⟨Vector.replicate 32 1⟩
private def parent : Name := .obj ⟨database, 0⟩
private def child : Name := .obj ⟨database, 1⟩
private def sharedEdges : EdgeRel := fun x y => x = parent ∧ y = child

example : Reach sharedEdges (fun x => x = parent) child :=
  .edge (.seed rfl) ⟨rfl, rfl⟩

example : ¬ intervalLive ⟨1, some 3⟩ 3 3 := by
  intro h
  exact Nat.lt_irrefl 3 (h.2.2 3 rfl)

example : ¬ ({ first := 5, exact := [2] } : Cover).includes 4 := by
  simp [Cover.includes]

example : dropLocal ⟨3, 5, false, 1⟩ = some ⟨3, 5, true, 1⟩ := rfl

example {s after : State} {sourceName : Name} {epoch : Option Epoch} {rotation erased cut : Position}
    (accepted : apply s epoch (.clip rotation erased) = .ok after)
    (_stale : after.supplied sourceName (after.cutName cut)) (older : cut < rotation) :
    ¬ after.reach (after.cutName cut) :=
  clip_unreach accepted older

example {s : State} {sourceName : Name} (retained : s.supplied sourceName (s.cutName s.cutFloor)) :
    s.edges sourceName (s.cutName s.cutFloor) :=
  ⟨Nat.le_refl _, Or.inr (Or.inl retained)⟩

example : (Exec.trace 0).length = 23 := by decide

open Exec.Observations

private instance : Lean.ToJson RTDB.Core.Digest := ⟨fun digest =>
  Lean.toJson (digest.toArray.map UInt8.toNat)⟩

deriving instance Lean.ToJson for RTDB.Core.Incarnation, RTDB.Core.Coord, RTDB.Core.Src,
  RTDB.Core.Intake, RTDB.Core.Cut, RTDB.Core.ObjectName, RTDB.Core.KeyName,
  RTDB.Core.Name, GrantReceipt, Event

private def checkEvents (events : List Event) : Bool :=
  (check (String.intercalate "\n" (events.map (Lean.toJson · |>.compress)))).isOk

private def grant : GrantReceipt := ⟨.obj ⟨database, 4⟩, some (Vector.replicate 32 7), 2⟩

#guard checkEvents [.install 0 2, .appendDurable 2 1, .grant 1 2 1 grant,
  .delete grant, .settle 2 grant, .admitLocal 0, .beginIO 0, .closeLocal 0, .drainIO 0, .dropLocal 0]
#guard !checkEvents [.appendDurable 2 1]
#guard !checkEvents [.install 0 2, .grant 1 2 0 grant, .delete { grant with digest := some (Vector.replicate 32 8) }]
#guard !checkEvents [.admitLocal 0, .beginIO 0, .closeLocal 0, .dropLocal 0]
#guard !checkEvents [.admitLocal 0, .closeLocal 0, .dropLocal 0, .admitLocal 0]
#guard !(check "{bad json}").isOk

end RTDB.Reclaim.Controls
