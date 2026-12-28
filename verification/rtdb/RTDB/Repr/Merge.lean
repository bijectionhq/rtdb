import RTDB.Repr.Den
import RTDB.Repr.Layout.Intervals

namespace RTDB.Repr.Merge

open Layout.Intervals

def clippedPiece (piece : Piece Image) (write : piece.event.op.isErase = false)
    (blockers : List Span) (fragment : { span // span ∈ clip piece.span blockers }) : Piece Image where
  event := piece.event
  span := fragment.val
  withinEvent := fun _ =>
    let bounds := clipping_keeps_endpoints_within_input _ _ blockers fragment.property
    let original := piece.withinEvent write
    ⟨Int.le_trans original.1 bounds.1, Int.le_trans bounds.2 original.2⟩
  eraseAll := fun marker => False.elim (Bool.noConfusion (write.symm.trans marker))

def clipWrite (piece : Piece Image) (write : piece.event.op.isErase = false)
    (blockers : List Span) : List (Piece Image) :=
  (clip piece.span blockers).attach.map (clippedPiece piece write blockers)

theorem clipped_writes_cover_exactly_unblocked_points (piece : Piece Image)
    (write : piece.event.op.isErase = false) (blockers : List Span) (valid : Int) (event : Event Image) :
    (den (clipWrite piece write blockers)).writes valid event ↔
      event = piece.event ∧ piece.span.contains valid ∧ ∀ blocker ∈ blockers, ¬ blocker.contains valid := by
  constructor
  · rintro ⟨_, candidate, present, rfl, covers⟩
    obtain ⟨fragment, _, rfl⟩ := List.mem_map.mp present
    exact ⟨rfl, (clipping_preserves_exactly_uncovered_points piece.span blockers valid).mp
      ⟨fragment.val, fragment.property, covers⟩⟩
  · rintro ⟨rfl, inside, unblocked⟩
    obtain ⟨span, member, covers⟩ :=
      (clipping_preserves_exactly_uncovered_points piece.span blockers valid).mpr ⟨inside, unblocked⟩
    refine ⟨write, clippedPiece piece write blockers ⟨span, member⟩, ?_, rfl, covers⟩
    exact List.mem_map.mpr ⟨⟨span, member⟩, by simp, rfl⟩

theorem clipped_write_is_disjoint (piece : Piece Image) (write : piece.event.op.isErase = false)
    (blockers : List Span) (nonempty : piece.span.lower < piece.span.upper)
    (wellFormed : ∀ blocker ∈ blockers, blocker.lower ≤ blocker.upper) :
    Disjoint (clipWrite piece write blockers) := by
  have ordered := clipping_produces_ordered_disjoint_fragments piece.span blockers wellFormed
  have attached :
      ((clip piece.span blockers).attach).Pairwise (fun left right => left.val.upper ≤ right.val.lower) := by
    have mapped : ((clip piece.span blockers).attach.map Subtype.val).Pairwise
        (fun left right : Span => left.upper ≤ right.lower) := by
      simpa only [List.attach_map_subtype_val] using ordered
    exact List.pairwise_map.mp mapped
  unfold Disjoint clipWrite
  apply attached.map
  intro left right separated
  have startsBefore : left.val.lower < right.val.lower :=
    Int.lt_of_lt_of_le (clipping_keeps_nonempty_fragments piece.span blockers nonempty left.property) separated
  refine ⟨?_, fun _ => Or.inl separated⟩
  intro equal
  have sameStart := congrArg (fun key : Nat × Prec × Int => key.2.2) equal
  exact Int.ne_of_lt startsBefore sameStart

theorem clipping_shadowed_write_preserves_context (piece : Piece Image)
    (write : piece.event.op.isErase = false) (blockers : List (Piece Image))
    (context : Den Image) (cut seen iid : Nat) (valid : Int)
    (newer : ∀ blocker ∈ blockers, blocker.event.op.isErase = false ∧
      blocker.event.iid = piece.event.iid ∧ blocker.event.pos ≤ cut ∧
      piece.event.prec.before blocker.event.prec) :
    ∀ event, Winner (context.join (den (piece :: blockers))) cut seen iid valid event ↔
      Winner (context.join (den (clipWrite piece write (blockers.map Piece.span) ++ blockers)))
        cut seen iid valid event := by
  let spans := blockers.map Piece.span
  change ∀ event, Winner (context.join (den ([piece] ++ blockers))) cut seen iid valid event ↔
    Winner (context.join (den (clipWrite piece write spans ++ blockers))) cut seen iid valid event
  rw [den_add [piece], den_add (clipWrite piece write spans)]
  apply drop_invisible_in_context
  · have noMarker : (den (clipWrite piece write spans)).erases = fun _ => False := by
      funext event
      apply propext
      refine ⟨?_, False.elim⟩
      rintro ⟨marker, fragment, member, rfl⟩
      obtain ⟨_, _, rfl⟩ := List.mem_map.mp member
      simp [clippedPiece, write] at marker
    have originalHasNoMarker : (den [piece]).erases = fun _ => False := by
      funext event
      apply propext
      refine ⟨?_, False.elim⟩
      rintro ⟨marker, original, member, rfl⟩
      have same : original = piece := by simpa using member
      subst original
      simp [write] at marker
    simp only [Den.join, originalHasNoMarker, noMarker]
  · rintro event (kept | other)
    · obtain ⟨rfl, covers, _⟩ :=
        (clipped_writes_cover_exactly_unblocked_points piece write spans valid event).mp kept
      exact Or.inl ⟨write, piece, by simp, rfl, covers⟩
    · exact Or.inr other
  · rintro event key _ (⟨_, original, member, rfl, covers⟩ | present) removed
    · have eq : original = piece := by simpa using member
      subst original
      apply Classical.byContradiction
      intro noSuccessor
      apply removed
      apply Or.inl
      apply (clipped_writes_cover_exactly_unblocked_points piece write spans valid piece.event).mpr
      refine ⟨rfl, covers, ?_⟩
      intro span selected covered
      obtain ⟨blocker, present, rfl⟩ := List.mem_map.mp selected
      obtain ⟨writes, sameIid, admitted, later⟩ := newer blocker present
      exact noSuccessor ⟨blocker.event, sameIid.trans key, admitted,
        Or.inr ⟨writes, blocker, present, rfl, covered⟩, later⟩
    · exact False.elim (removed (Or.inr present))

inductive Class
  | current
  | historical (ceiling : Int)
  deriving DecidableEq, Repr

inductive Route
  | partition (bucket : Int → Int)
  | preserve (input : Class)

def classify (route : Route) (op : Op Image) (recency : Option Int) : Class :=
  match op with
  | .erase | .eraseBefore _ => .current
  | .put _ | .delete =>
    match route with
    | .preserve original => original
    | .partition bucket => recency.elim .current (Class.historical ∘ bucket)

theorem erase_routes_current (route : Route) (recency : Option Int)
    (op : Op Image) (marker : op.isErase = true) : classify route op recency = .current := by
  cases op <;> simp [Op.isErase, classify] at *

theorem partition_preserves_occurrences (pieces : List (Piece Image))
    (route : Piece Image → Class) :
    (pieces.map fun piece => (route piece, piece)).map Prod.snd = pieces := by
  simp [List.map_map, Function.comp_def]

structure VisibilityCell where
  valid : Span
  systemTo : Int
  deriving DecidableEq, Repr

def lastPrunable (first : Option Int) : Option Int :=
  match first with
  | none => none
  | some time => if Span.all.lower < time then some (time - 1) else none

theorem lastPrunable_before_read {first : Option Int} {limit last : Int}
    (readable : ∀ time, first = some time → time ≤ limit)
    (pruned : lastPrunable first = some last) : last < limit := by
  cases first with
  | none => simp [lastPrunable] at pruned
  | some time =>
    have bound := readable time rfl
    by_cases above : Span.all.lower < time
    · simp [lastPrunable, above] at pruned
      omega
    · simp [lastPrunable, above] at pruned

def closedByHorizon (horizon : Int) (cell : VisibilityCell) : Prop :=
  cell.valid.upper ≤ cell.valid.lower ∨
    (cell.systemTo < Span.all.upper ∧ cell.systemTo ≤ horizon)

theorem closed_cell_cannot_win_at_horizon (cell : VisibilityCell) {horizon system valid : Int}
    (closed : closedByHorizon horizon cell) (atHorizon : horizon ≤ system)
    (validPoint : cell.valid.contains valid) : cell.systemTo ≤ system := by
  rcases closed with empty | ⟨_, superseded⟩
  · unfold Span.contains at validPoint
    omega
  · exact Int.le_trans superseded atHorizon

def canReadCell (floor : Option Int) (cell : VisibilityCell) : Prop :=
  cell.valid.lower < cell.valid.upper ∧
    match floor with
    | none => True
    | some bound => bound < cell.systemTo

instance (floor : Option Int) (cell : VisibilityCell) : Decidable (canReadCell floor cell) := by
  cases floor <;> unfold canReadCell <;> infer_instance

def visibleCells (floor : Option Int) (cells : List VisibilityCell) : List VisibilityCell :=
  cells.filter fun cell => decide (canReadCell floor cell)

theorem cut_floor_keeps_readable_cell (cells : List VisibilityCell) (floor system : Int)
    (admitted : floor ≤ system) (cell : VisibilityCell) (present : cell ∈ cells)
    (valid : cell.valid.lower < cell.valid.upper) (live : system < cell.systemTo) :
    cell ∈ visibleCells (some floor) cells := by
  have above : floor < cell.systemTo := Int.lt_of_le_of_lt admitted live
  simp [visibleCells, canReadCell, present, valid, above]

inductive Reason
  | masked
  | invisible
  | markerBelowFloor
  deriving DecidableEq, Repr

inductive Emission (Image : Type)
  | skip (reason : Reason)
  | output (event : Event Image) (valid : Span) (file : Class)

structure PruneBound where
  position : Nat
  systemTime : Int

abbrev markerWithinFloor (position bound : Nat) : Prop := position ≤ bound

def routeCells (route : Route) (event : Event Image) (recency : Option Int)
    (cells : List VisibilityCell) : List (Emission Image) :=
  cells.map fun cell => .output event cell.valid (classify route event.op recency)

def emitVisible (route : Route) (floor : Option PruneBound) (event : Event Image)
    (recency : Option Int) (cells : List VisibilityCell) : List (Emission Image) :=
  if event.op.isErase then
      if floor.any (fun bound => decide (markerWithinFloor event.pos bound.position)) then [.skip .markerBelowFloor]
      else [.output event Span.all .current]
  else
    match visibleCells (floor.map PruneBound.systemTime) cells with
    | [] => [.skip .invisible]
    | visible => routeCells route event recency visible

theorem admitted_marker_routes_current (route : Route) (floor : Option PruneBound)
    (event : Event Image) (marker : event.op.isErase = true)
    (retained : floor.any (fun bound => event.pos ≤ bound.position) = false)
    (recency : Option Int) (cells : List VisibilityCell) :
    emitVisible route floor event recency cells = [.output event Span.all .current] := by
  simp [emitVisible, marker, retained]

theorem below_floor_marker_elides (route : Route) (floor : PruneBound)
    (event : Event Image) (marker : event.op.isErase = true) (below : event.pos ≤ floor.position)
    (recency : Option Int) (cells : List VisibilityCell) :
    emitVisible route (some floor) event recency cells = [.skip .markerBelowFloor] := by
  simp [emitVisible, marker, below]

#print axioms erase_routes_current
#print axioms clipped_writes_cover_exactly_unblocked_points
#print axioms clipped_write_is_disjoint
#print axioms clipping_shadowed_write_preserves_context
#print axioms partition_preserves_occurrences
#print axioms cut_floor_keeps_readable_cell
#print axioms closed_cell_cannot_win_at_horizon
#print axioms admitted_marker_routes_current
#print axioms below_floor_marker_elides

end RTDB.Repr.Merge
