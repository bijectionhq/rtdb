import RTDB.Repr.Catalog.Representation
import RTDB.Repr.Range

namespace RTDB.Repr.Catalog

open PointTrace Refinement
open RTDB.Core.Temporal (Row Window)

private def legacyRefuses (point : Point) (rows : Den Image) : Prop :=
  ∃ erase, rows.erases erase ∧ erase.iid = point.iid ∧ point.cut < erase.pos ∧ erase.pos ≤ point.seen

private def LegacyPoint (point : Point) (left right : Den Image) : Prop :=
  (legacyRefuses point left ↔ legacyRefuses point right) ∧
    (¬ legacyRefuses point left → ∀ event,
      Winner (withinSystem left point.cap point.system) point.cut point.cut point.iid point.valid event ↔
        Winner (withinSystem right point.cap point.system) point.cut point.cut point.iid point.valid event)

theorem the_legacy_point_relation_does_not_determine_masked_winners :
    ∃ (point : Point) (left right : Den Nat) (write : Event Nat),
      LegacyPoint point left right ∧
        Winner (withinSystem left point.cap point.system) point.cut point.seen point.iid point.valid write ∧
        ¬ Winner (withinSystem right point.cap point.system) point.cut point.seen point.iid point.valid write := by
  let write : Event Nat := ⟨7, 2, ⟨20, 0⟩, ⟨0, 10⟩, .put 42⟩
  let erase : Event Nat := ⟨7, 3, ⟨30, 0⟩, Span.all, .eraseBefore 10⟩
  let point : Point := ⟨2, 3, 7, 30, 25, 0⟩
  let left : Den Nat := ⟨fun event => event = erase, fun _ event => event = write⟩
  let right : Den Nat := ⟨fun event => event = erase, fun _ _ => False⟩
  have crossed : legacyRefuses point left := ⟨erase, rfl, rfl, by decide, by decide⟩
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

def AdmittedWinnerAgreement (floor : Floor) (head : Pos) (left right : Den Image) : Prop :=
  ∀ point : Point, floor.admits head point → SamePoint point left right

theorem applied_trace_has_admitted_winner_agreement
    (trace : AppliedTrace contents catalog tail floor head history) :
    AdmittedWinnerAgreement floor head (represented contents catalog tail) history :=
  fun _ admitted => applied_trace_observation trace admitted

theorem clipping_an_erase_known_at_the_floor_preserves_admitted_winners (pieces : List (Piece Image))
    (erase : Event Image) (floor : Floor) (head : Pos) (recorded : (den pieces).erases erase)
    (known : erase.pos ≤ floor.position) :
    AdmittedWinnerAgreement floor head (den (maskBefore erase pieces)) (den pieces) := by
  intro point admitted event
  obtain ⟨floorCut, _, _, cutSeen, _⟩ := admitted
  have seen := Nat.le_trans (Nat.le_trans known floorCut) cutSeen
  exact masked_removal_preserves_admitted_point pieces erase point.cut point.seen point.iid
    point.cap point.system point.valid recorded seen event

theorem range_observations_agree_when_masked_winners_agree [DecidableEq Image]
    (physical logical : List (Piece Image)) (floor : Floor) (head cut seen : Pos)
    (time : Nat → Int) (cap : Int) (meets : Nat → Bool) (window : Window)
    (probe : Range.Probe Image) (matchesEntity : meets probe.iid = true)
    (agreement : AdmittedWinnerAgreement floor head (den physical) (den logical))
    (physicalAligned : Aligned physical time) (logicalAligned : Aligned logical time)
    (physicalProper : ∀ piece ∈ physical, piece.span.lower ≤ piece.span.upper)
    (logicalProper : ∀ piece ∈ logical, piece.span.lower ≤ piece.span.upper)
    (admitted : floor.admits head ⟨cut, seen, probe.iid, cap, probe.system, probe.valid⟩)
    (addressable : probe.system < RTDB.Core.tMax)
    (validWindow : window.valid.mem probe.valid) (systemWindow : window.system.mem probe.system) :
    probe.observed (Range.answerPieces physical ⟨time cut, time seen, cap⟩ meets window) ↔
      probe.observed (Range.answerPieces logical ⟨time cut, time seen, cap⟩ meets window) := by
  have cutSeen := admitted.2.2.2.1
  have actual := Range.range_answer_factors physical time cut seen cutSeen cap meets window probe
    matchesEntity physicalAligned physicalProper addressable validWindow systemWindow
  have reference := Range.range_answer_factors logical time cut seen cutSeen cap meets window probe
    matchesEntity logicalAligned logicalProper addressable validWindow systemWindow
  have winners := agreement _ admitted
  apply actual.trans
  apply Iff.trans _ reference.symm
  constructor
  · rintro ⟨event, coord, put, wins⟩
    exact ⟨event, coord, put, (winners event).mp wins⟩
  · rintro ⟨event, coord, put, wins⟩
    exact ⟨event, coord, put, (winners event).mpr wins⟩

#print axioms range_observations_agree_when_masked_winners_agree

theorem range_refines_history_at_admitted_point [DecidableEq Image]
    (contents : File → List (Piece Image)) (catalog : TableCat)
    (tail history : List (Piece Image)) (floor : Floor) (head cut seen : Pos)
    (time : Nat → Int) (cap : Int) (meets : Nat → Bool) (window : Window)
    (probe : Range.Probe Image) (matchesEntity : meets probe.iid = true)
    (trace : AppliedTrace contents catalog tail floor head (den history))
    (physicalAligned : Aligned (catalog.live.flatMap contents ++ tail) time)
    (logicalAligned : Aligned history time)
    (physicalProper : ∀ piece ∈ catalog.live.flatMap contents ++ tail, piece.span.lower ≤ piece.span.upper)
    (logicalProper : ∀ piece ∈ history, piece.span.lower ≤ piece.span.upper)
    (admitted : floor.admits head ⟨cut, seen, probe.iid, cap, probe.system, probe.valid⟩)
    (addressable : probe.system < RTDB.Core.tMax)
    (validWindow : window.valid.mem probe.valid) (systemWindow : window.system.mem probe.system) :
    probe.observed (Range.answerPieces (catalog.live.flatMap contents ++ tail) ⟨time cut, time seen, cap⟩ meets window) ↔
      probe.observed (Range.answerPieces history ⟨time cut, time seen, cap⟩ meets window) :=
  range_observations_agree_when_masked_winners_agree (catalog.live.flatMap contents ++ tail) history floor head
    cut seen time cap meets window probe matchesEntity (applied_trace_has_admitted_winner_agreement trace)
    physicalAligned logicalAligned physicalProper logicalProper admitted addressable validWindow systemWindow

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
      ⟨time cut, time seen, cap⟩ meets window = physical)
    (logicalAnswer : Range.answerPieces history ⟨time cut, time seen, cap⟩ meets window = logical)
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
    have observations := range_refines_history_at_admitted_point contents catalog tail history floor head cut seen
      time cap meets window probe meetsVersion trace physicalAligned logicalAligned physicalProper logicalProper probeAdmitted
      (Int.lt_of_lt_of_le beforeCap bounded) validWindow systemWindow
    simpa only [physicalAnswer, logicalAnswer] using observations
  exact ⟨fun present => (agrees (Or.inl present)).mp present,
    fun present => (agrees (Or.inr present)).mpr present⟩

#print axioms range_refines_history_at_admitted_point
#print axioms admitted_catalog_version_has_the_same_canonical_segments

end RTDB.Repr.Catalog
