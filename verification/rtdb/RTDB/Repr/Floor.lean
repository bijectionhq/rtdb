import RTDB.Repr.Den

namespace RTDB.Repr

def dropMarkers (bound : Nat) (pieces : List (Piece Image)) : List (Piece Image) :=
  pieces.filter fun piece => decide (piece.event.op.isErase = false ∨ bound < piece.event.pos)

def ErasedUnderView (denotation : Den Image) (cut seen iid : Nat) : Prop :=
  ∃ erase, denotation.erases erase ∧ erase.iid = iid ∧ cut < erase.pos ∧ erase.pos ≤ seen

theorem kept_erases (pieces : List (Piece Image)) (bound : Nat) (erase : Event Image) :
    (den (dropMarkers bound pieces)).erases erase ↔ (den pieces).erases erase ∧ bound < erase.pos := by
  simp only [den, dropMarkers, List.mem_filter, decide_eq_true_eq]
  constructor
  · rintro ⟨marker, piece, ⟨held, keep⟩, rfl⟩
    exact ⟨⟨marker, piece, held, rfl⟩, keep.resolve_left (by simp [marker])⟩
  · rintro ⟨⟨marker, piece, held, rfl⟩, higher⟩
    exact ⟨marker, piece, ⟨held, Or.inr higher⟩, rfl⟩

theorem drop_markers_keeps_writes (pieces : List (Piece Image)) (bound : Nat) :
    (den (dropMarkers bound pieces)).writes = (den pieces).writes := by
  funext valid write
  apply propext
  simp only [den, dropMarkers, List.mem_filter, decide_eq_true_eq]
  constructor
  · rintro ⟨isWrite, piece, ⟨held, _⟩, same, covers⟩
    exact ⟨isWrite, piece, held, same, covers⟩
  · rintro ⟨isWrite, piece, held, rfl, covers⟩
    exact ⟨isWrite, piece, ⟨held, Or.inl isWrite⟩, rfl, covers⟩

theorem marker_drop_preserves_refusal (pieces : List (Piece Image)) (bound floor cut seen iid : Nat)
    (belowFloor : bound ≤ floor) (admitted : floor ≤ cut) :
    ErasedUnderView (den (dropMarkers bound pieces)) cut seen iid ↔
      ErasedUnderView (den pieces) cut seen iid := by
  simp only [ErasedUnderView, kept_erases]
  constructor
  · rintro ⟨erase, ⟨present, _⟩, key, past, observed⟩
    exact ⟨erase, present, key, past, observed⟩
  · rintro ⟨erase, present, key, past, observed⟩
    exact ⟨erase, ⟨present, by omega⟩, key, past, observed⟩

def MasksAlreadyAbsorbed (denotation : Den Image) (bound : Nat) : Prop :=
  ∀ erase, denotation.erases erase → erase.pos ≤ bound →
    ∀ valid event, denotation.writes valid event → event.iid = erase.iid →
      ¬ (event.prec.before erase.prec ∧ erase.op.erasesAt event.prec.system = true)

theorem full_mask_absorbs_lower_markers (pieces : List (Piece Image)) (markers : List (Event Image))
    (bound : Nat) (complete : ∀ marker, (den pieces).erases marker → marker.pos ≤ bound → marker ∈ markers) :
    MasksAlreadyAbsorbed (den (maskBeforeAll markers pieces)) bound := by
  intro marker present below valid event written iid ⟨precedence, applies⟩
  obtain ⟨ordinary, piece, kept, rfl, _⟩ := written
  have markerIn := complete marker ((full_mask_keeps_markers markers pieces marker).mp present) below
  have admitted := ((mask_membership markers pieces piece).mp kept).2.resolve_left (by simp [ordinary])
  exact admitted marker markerIn ⟨iid.symm, precedence, applies⟩

theorem marker_drop_preserves_candidates (pieces : List (Piece Image)) (bound : Nat)
    (absorbed : MasksAlreadyAbsorbed (den pieces) bound) :
    Candidate (den (dropMarkers bound pieces)) cut seen iid valid event ↔
      Candidate (den pieces) cut seen iid valid event := by
  simp only [Candidate, drop_markers_keeps_writes, Masked, kept_erases]
  constructor
  · rintro ⟨key, before, write, unmasked⟩
    refine ⟨key, before, write, ?_⟩
    rintro ⟨erase, present, same, observed, older, applies⟩
    by_cases keep : bound < erase.pos
    · exact unmasked ⟨erase, ⟨present, keep⟩, same, observed, older, applies⟩
    · exact absorbed erase present (by omega) valid event write same.symm ⟨older, applies⟩
  · rintro ⟨key, before, write, unmasked⟩
    refine ⟨key, before, write, ?_⟩
    rintro ⟨erase, ⟨present, _⟩, same, observed, older, applies⟩
    exact unmasked ⟨erase, present, same, observed, older, applies⟩

theorem marker_drop_above_floor (pieces : List (Piece Image)) (bound floor cut seen iid : Nat)
    (belowFloor : bound ≤ floor) (admitted : floor ≤ cut)
    (absorbed : MasksAlreadyAbsorbed (den pieces) bound) :
    (ErasedUnderView (den (dropMarkers bound pieces)) cut seen iid ↔
      ErasedUnderView (den pieces) cut seen iid) ∧
    (∀ valid event, Winner (den (dropMarkers bound pieces)) cut seen iid valid event ↔
      Winner (den pieces) cut seen iid valid event) := by
  refine ⟨marker_drop_preserves_refusal pieces bound floor cut seen iid belowFloor admitted, ?_⟩
  simp only [Winner, marker_drop_preserves_candidates pieces bound absorbed, implies_true]

def pruneSystemCells (floor : Int) (cells : List Span) : List Span :=
  cells.filter fun cell => decide (floor < cell.upper)

theorem prune_system_cells (cells : List Span) (floor system : Int) (admitted : floor ≤ system) :
    ∀ cell, cell ∈ pruneSystemCells floor cells ∧ cell.contains system ↔
      cell ∈ cells ∧ cell.contains system := by
  intro cell
  simp only [pruneSystemCells, List.mem_filter, decide_eq_true_eq]
  constructor
  · rintro ⟨⟨held, _⟩, covers⟩
    exact ⟨held, covers⟩
  · rintro ⟨held, covers⟩
    exact ⟨⟨held, Int.lt_of_le_of_lt admitted covers.2⟩, covers⟩

#print axioms prune_system_cells
#print axioms kept_erases
#print axioms drop_markers_keeps_writes
#print axioms full_mask_absorbs_lower_markers
#print axioms marker_drop_preserves_refusal
#print axioms marker_drop_preserves_candidates
#print axioms marker_drop_above_floor

end RTDB.Repr
