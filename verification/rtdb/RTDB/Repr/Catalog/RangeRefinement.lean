import RTDB.Repr.Catalog.Representation
import RTDB.Repr.Range

namespace RTDB.Repr.Catalog

open PointTrace Refinement
open RTDB.Core.Temporal (Refusal Window)

theorem range_refines_history_at_admitted_point [DecidableEq Image]
    (contents : File → List (Piece Image)) (catalog : TableCat)
    (tail history : List (Piece Image)) (floor : Floor) (head cut seen : Pos)
    (time : Nat → Int) (cap : Int) (meets : Nat → Bool) (window : Window)
    (probe : Range.Probe Image) (meetsProbe : meets probe.iid = true)
    (trace : AppliedTrace contents catalog tail floor head (den history))
    (physicalAligned : Aligned (catalog.live.flatMap contents ++ tail) time)
    (logicalAligned : Aligned history time)
    (physicalProper : ∀ piece ∈ catalog.live.flatMap contents ++ tail, piece.span.lower ≤ piece.span.upper)
    (logicalProper : ∀ piece ∈ history, piece.span.lower ≤ piece.span.upper)
    (admitted : floor.admits head ⟨cut, seen, probe.iid, cap, probe.system, probe.valid⟩)
    (addressable : probe.system < RTDB.Core.tMax)
    (validWindow : window.valid.mem probe.valid) (systemWindow : window.system.mem probe.system) :
    let physical := Range.answerPieces (catalog.live.flatMap contents ++ tail) ⟨time cut, time seen, cap⟩ meets window
    let logical := Range.answerPieces history ⟨time cut, time seen, cap⟩ meets window
    (physical = .error .erasedUnderView ↔ logical = .error .erasedUnderView) ∧
      ((∃ output, physical = .ok output ∧ probe.observed output) ↔
        (∃ output, logical = .ok output ∧ probe.observed output)) := by
  let physical := catalog.live.flatMap contents ++ tail
  let point : Point := ⟨cut, seen, probe.iid, cap, probe.system, probe.valid⟩
  have observe (iid : Nat) : SamePoint { point with iid } (den physical) (den history) :=
    applied_trace_observation trace (by simpa only [Floor.admits, point] using admitted)
  have refusal : (∃ iid, meets iid = true ∧ ErasedUnderView (den physical) cut seen iid) ↔
      (∃ iid, meets iid = true ∧ ErasedUnderView (den history) cut seen iid) := by
    constructor
    · rintro ⟨iid, selected, erased⟩
      exact ⟨iid, selected, (observe iid).1.mp erased⟩
    · rintro ⟨iid, selected, erased⟩
      exact ⟨iid, selected, (observe iid).1.mpr erased⟩
  have winners (clear : ¬ (∃ iid, meets iid = true ∧ ErasedUnderView (den physical) cut seen iid)) :
      probe.winningPut (den physical) cut cap ↔ probe.winningPut (den history) cut cap := by
    have clean : ¬ ({ point with iid := probe.iid } : Point).refuses (den physical) :=
      fun erased => clear ⟨probe.iid, meetsProbe, erased⟩
    constructor
    · rintro ⟨event, coordinate, put, wins⟩
      exact ⟨event, coordinate, put, ((observe probe.iid).2 clean event).mp wins⟩
    · rintro ⟨event, coordinate, put, wins⟩
      exact ⟨event, coordinate, put, ((observe probe.iid).2 clean event).mpr wins⟩
  have actual := Range.range_answer_factors physical time cut seen cap meets window probe
    physicalAligned physicalProper addressable validWindow systemWindow
  have reference := Range.range_answer_factors history time cut seen cap meets window probe
    logicalAligned logicalProper addressable validWindow systemWindow
  refine ⟨actual.1.trans (refusal.trans reference.1.symm), actual.2.trans ?_⟩
  apply Iff.trans _ reference.2.symm
  constructor
  · intro ⟨clear, observed⟩
    exact ⟨fun erased => clear (refusal.mpr erased), (winners clear).mp observed⟩
  · intro ⟨clear, observed⟩
    have allowed := fun erased => clear (refusal.mp erased)
    exact ⟨allowed, (winners allowed).mpr observed⟩

#print axioms range_refines_history_at_admitted_point

end RTDB.Repr.Catalog
