import RTDB.Repr.Den

namespace RTDB.Repr.Layout.IidProjection

def forIid (pieces : List (Piece Image)) (iid : Nat) : List (Piece Image) :=
  pieces.filter fun piece => decide (piece.event.iid = iid)

def forBucket (pieces : List (Piece Image)) (bucketOf : Nat → Nat) (bucket : Nat) : List (Piece Image) :=
  pieces.filter fun piece => decide (bucketOf piece.event.iid = bucket)

theorem key_projection_through_its_bucket (pieces : List (Piece Image))
    (bucketOf : Nat → Nat) (iid : Nat) :
    forIid (forBucket pieces bucketOf (bucketOf iid)) iid = forIid pieces iid := by
  simp only [forIid, forBucket, List.filter_filter]
  apply congrArg (fun predicate => pieces.filter predicate)
  funext piece
  by_cases same : piece.event.iid = iid <;> simp [same]

theorem partitioned_point_refines_the_reference (pieces : List (Piece Image))
    (bucketOf : Nat → Nat) (cut seen iid : Nat) (valid : Int) (event : Event Image) :
    let bucket := den (forBucket pieces bucketOf (bucketOf iid))
    (∀ marker, marker.iid = iid → (bucket.erases marker ↔ (den pieces).erases marker)) ∧
      (Winner bucket cut seen iid valid event ↔ Winner (den pieces) cut seen iid valid event) := by
  let selected := forBucket pieces bucketOf (bucketOf iid)
  have member (piece : Piece Image) (same : piece.event.iid = iid) :
      piece ∈ selected ↔ piece ∈ pieces := by
    have projected : piece ∈ forIid selected iid ↔ piece ∈ forIid pieces iid := by
      dsimp only [selected]
      rw [key_projection_through_its_bucket pieces bucketOf iid]
    simpa [forIid, same] using projected
  have markers (marker : Event Image) (same : marker.iid = iid) :
      (den selected).erases marker ↔ (den pieces).erases marker := by
    constructor <;> rintro ⟨erases, piece, held, rfl⟩
    · exact ⟨erases, piece, (member piece same).mp held, rfl⟩
    · exact ⟨erases, piece, (member piece same).mpr held, rfl⟩
  have writes (candidate : Event Image) (same : candidate.iid = iid) :
      (den selected).writes valid candidate ↔ (den pieces).writes valid candidate := by
    constructor <;> rintro ⟨writes, piece, held, rfl, covers⟩
    · exact ⟨writes, piece, (member piece same).mp held, rfl, covers⟩
    · exact ⟨writes, piece, (member piece same).mpr held, rfl, covers⟩
  have masks (candidate : Event Image) (same : candidate.iid = iid) :
      Masked (den selected) seen candidate ↔ Masked (den pieces) seen candidate := by
    constructor <;> rintro ⟨marker, held, markerKey, admitted, later, applies⟩
    · exact ⟨marker, (markers marker (markerKey.trans same)).mp held, markerKey, admitted, later, applies⟩
    · exact ⟨marker, (markers marker (markerKey.trans same)).mpr held, markerKey, admitted, later, applies⟩
  have candidates (candidate : Event Image) :
      Candidate (den selected) cut seen iid valid candidate ↔
        Candidate (den pieces) cut seen iid valid candidate := by
    unfold Candidate
    by_cases same : candidate.iid = iid
    · rw [writes candidate same, masks candidate same]
    · simp [same]
  refine ⟨markers, ?_⟩
  change Winner (den selected) cut seen iid valid event ↔ Winner (den pieces) cut seen iid valid event
  simp only [Winner, candidates]

#print axioms key_projection_through_its_bucket
#print axioms partitioned_point_refines_the_reference

end RTDB.Repr.Layout.IidProjection
