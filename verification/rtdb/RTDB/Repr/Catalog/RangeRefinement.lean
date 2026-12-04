import RTDB.Repr.Catalog.Representation
import RTDB.Repr.Range

namespace RTDB.Repr.Catalog

open PointTrace Refinement
open RTDB.Core.Temporal (Refusal Row Window)

theorem the_legacy_point_relation_does_not_determine_masked_winners :
    ∃ (point : Point) (left right : Den Nat) (write : Event Nat),
      SamePoint point left right ∧
        Winner (withinSystem left point.cap point.system) point.cut point.seen point.iid point.valid write ∧
        ¬ Winner (withinSystem right point.cap point.system) point.cut point.seen point.iid point.valid write := by
  let write : Event Nat := ⟨7, 2, ⟨20, 0⟩, ⟨0, 10⟩, .put 42⟩
  let erase : Event Nat := ⟨7, 3, ⟨30, 0⟩, Span.all, .eraseBefore 10⟩
  let point : Point := ⟨2, 3, 7, 30, 25, 0⟩
  let left : Den Nat := ⟨fun event => event = erase, fun _ event => event = write⟩
  let right : Den Nat := ⟨fun event => event = erase, fun _ _ => False⟩
  have crossed : point.refuses left := ⟨erase, rfl, rfl, by decide, by decide⟩
  refine ⟨point, left, right, write, ⟨Iff.rfl, fun clear => False.elim (clear crossed)⟩, ?_, ?_⟩
  · refine ⟨⟨rfl, by decide, ⟨rfl, by decide, by decide⟩, ?_⟩, ?_⟩
    · rintro ⟨marker, recorded, _, _, _, covers⟩
      change marker = erase at recorded
      subst marker
      exact (by decide : ¬ erase.op.erasesAt write.prec.system = true) covers
    · intro other candidate
      have same : other = write := candidate.2.2.1.1
      subst other
      decide
  · intro winning
    exact winning.1.2.2.1.1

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

theorem admitted_catalog_version_has_the_same_canonical_segments [DecidableEq Image]
    (contents : File → List (Piece Image)) (catalog : TableCat)
    (tail history : List (Piece Image)) (floor : Floor) (head cut seen : Pos)
    (time : Nat → Int) (cap : Int) (meets : Nat → Bool) (window : Window)
    (version : Range.Version Image) (meetsVersion : meets version.iid = true)
    (trace : AppliedTrace contents catalog tail floor head (den history))
    (physicalAligned : Aligned (catalog.live.flatMap contents ++ tail) time)
    (logicalAligned : Aligned history time)
    (physicalProper : ∀ piece ∈ catalog.live.flatMap contents ++ tail, piece.span.lower ≤ piece.span.upper)
    (logicalProper : ∀ piece ∈ history, piece.span.lower ≤ piece.span.upper)
    (physical logical : List (Row Nat Image))
    (physicalAnswer : Range.answerPieces (catalog.live.flatMap contents ++ tail)
      ⟨time cut, time seen, cap⟩ meets window = .ok physical)
    (logicalAnswer : Range.answerPieces history ⟨time cut, time seen, cap⟩ meets window = .ok logical)
    (admitted : floor.admits head ⟨cut, seen, version.iid, cap, version.coord.t, 0⟩)
    (bounded : cap ≤ RTDB.Core.tMax)
    (physicalNormal : Range.Canonical (version.segments physical))
    (logicalNormal : Range.Canonical (version.segments logical))
    (windowCovers : ∀ valid system, version.coord.t ≤ system → system < cap →
      ((version.probe valid system).observed physical ∨ (version.probe valid system).observed logical) →
        window.valid.mem valid ∧ window.system.mem system) :
    version.segments physical = version.segments logical := by
  obtain ⟨atCut, atStart, headSeen, cutSeen, startBeforeCap⟩ := admitted
  have physicalTime := Range.answered_version_uses_system_time (catalog.live.flatMap contents ++ tail)
    ⟨time cut, time seen, cap⟩ meets window physical version physicalProper physicalAnswer
  have logicalTime := Range.answered_version_uses_system_time history
    ⟨time cut, time seen, cap⟩ meets window logical version logicalProper logicalAnswer
  apply Range.canonical_answer_versions_are_determined_by_points
    version physical logical version.coord.t cap RTDB.Core.tMax startBeforeCap
    physicalTime.1 logicalTime.1 physicalNormal logicalNormal physicalTime.2 logicalTime.2
  intro valid system afterStart beforeCap
  let probe := version.probe valid system
  have agrees (visible : probe.observed physical ∨ probe.observed logical) :
      probe.observed physical ↔ probe.observed logical := by
    have probeAdmitted : floor.admits head ⟨cut, seen, probe.iid, cap, probe.system, probe.valid⟩ :=
      ⟨atCut, Int.le_trans atStart afterStart, headSeen, cutSeen, beforeCap⟩
    obtain ⟨validWindow, systemWindow⟩ := windowCovers valid system afterStart beforeCap visible
    have observations := (range_refines_history_at_admitted_point contents catalog tail history floor
      head cut seen time cap meets window probe meetsVersion trace physicalAligned logicalAligned
      physicalProper logicalProper probeAdmitted (Int.lt_of_lt_of_le beforeCap bounded)
      validWindow systemWindow).2
    rw [physicalAnswer, logicalAnswer] at observations
    constructor
    · intro present
      obtain ⟨rows, equal, found⟩ := observations.mp ⟨physical, rfl, present⟩
      exact (Except.ok.inj equal).symm ▸ found
    · intro present
      obtain ⟨rows, equal, found⟩ := observations.mpr ⟨logical, rfl, present⟩
      exact (Except.ok.inj equal).symm ▸ found
  exact ⟨fun present => (agrees (Or.inl present)).mp present,
    fun present => (agrees (Or.inr present)).mpr present⟩

#print axioms admitted_catalog_version_has_the_same_canonical_segments

end RTDB.Repr.Catalog
