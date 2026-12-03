import RTDB.Repr.Den

namespace RTDB.Repr.Lookup

abbrev Probe := Nat → List Nat

structure Page (Image : Type) where
  pieces : List (Piece Image)
  filter : Option (List Nat)

def Page.build (probe : Probe) (pieces : List (Piece Image)) : Page Image :=
  ⟨pieces, some (pieces.flatMap (fun piece => probe piece.event.iid))⟩

def Page.mayContain (page : Page Image) (probe : Probe) (iid : Nat) : Bool :=
  page.filter.all (fun bits => (probe iid).all bits.contains)

theorem filter_no_false_negative (probe : Probe) (pieces : List (Piece Image))
    {piece : Piece Image} (present : piece ∈ pieces) :
    (Page.build probe pieces).mayContain probe piece.event.iid = true := by
  change (probe piece.event.iid).all ((pieces.flatMap (fun row => probe row.event.iid)).contains) = true
  exact List.all_eq_true.mpr (fun bit marked => List.contains_iff_mem.mpr
    (List.mem_flatMap.mpr ⟨piece, present, marked⟩))

inductive FileClass where
  | l0 | current | historical
  deriving DecidableEq, Repr

structure File (Image : Type) where
  kind : FileClass
  partitionHas : Nat → Bool
  pages : List (Page Image)

def File.selected (file : File Image) (iid : Nat) (classes : FileClass → Bool) : Bool :=
  classes file.kind && file.partitionHas iid

def File.pointPieces (file : File Image) (probe : Probe) (iid : Nat) : List (Piece Image) :=
  (file.pages.filter (fun page => page.mayContain probe iid)).flatMap Page.pieces

theorem select_point_complete {file : File Image} {page : Page Image} {piece : Piece Image}
    (probe : Probe) (classes : FileClass → Bool) (inFile : page ∈ file.pages) (held : piece ∈ page.pieces)
    (kindFits : classes file.kind = true) (covers : file.partitionHas piece.event.iid = true)
    (filterSound : page.mayContain probe piece.event.iid = true) :
    file.selected piece.event.iid classes = true ∧ piece ∈ file.pointPieces probe piece.event.iid := by
  exact ⟨by simp [File.selected, kindFits, covers],
    List.mem_flatMap.mpr ⟨page, List.mem_filter.mpr ⟨inFile, filterSound⟩, held⟩⟩

def pointPieces (files : List (File Image)) (live : List (Piece Image))
    (probe : Probe) (classes : FileClass → Bool) (iid : Nat) : List (Piece Image) :=
  (files.filter (fun file => file.selected iid classes)).flatMap (fun file => file.pointPieces probe iid) ++ live

def allPieces (files : List (File Image)) (live : List (Piece Image)) : List (Piece Image) :=
  files.flatMap (fun file => file.pages.flatMap Page.pieces) ++ live

def CoversKey (files : List (File Image)) (probe : Probe) (classes : FileClass → Bool) (iid : Nat) : Prop :=
  ∀ file ∈ files, ∀ page ∈ file.pages, ∀ piece ∈ page.pieces, piece.event.iid = iid →
    classes file.kind = true ∧ file.partitionHas iid = true ∧ page.mayContain probe iid = true

private theorem lookup_mem_iff {files : List (File Image)} {live : List (Piece Image)}
    {probe : Probe} {classes : FileClass → Bool} {iid : Nat} {piece : Piece Image}
    (sound : CoversKey files probe classes iid) (key : piece.event.iid = iid) :
    piece ∈ pointPieces files live probe classes iid ↔ piece ∈ allPieces files live := by
  unfold pointPieces allPieces
  simp only [List.mem_append]
  constructor
  · rintro (disk | staged)
    · obtain ⟨file, member, fromFile⟩ := List.mem_flatMap.mp disk
      obtain ⟨page, contained, fromPage⟩ := List.mem_flatMap.mp fromFile
      exact Or.inl (List.mem_flatMap.mpr ⟨file, (List.mem_filter.mp member).1,
        List.mem_flatMap.mpr ⟨page, (List.mem_filter.mp contained).1, fromPage⟩⟩)
    · exact Or.inr staged
  · rintro (disk | staged)
    · obtain ⟨file, member, fromFile⟩ := List.mem_flatMap.mp disk
      obtain ⟨page, contained, fromPage⟩ := List.mem_flatMap.mp fromFile
      obtain ⟨kind, partition, filter⟩ := sound file member page contained piece fromPage key
      have available := select_point_complete probe classes contained fromPage kind
        (key.symm ▸ partition) (key.symm ▸ filter)
      rw [key] at available
      exact Or.inl (List.mem_flatMap.mpr ⟨file, List.mem_filter.mpr ⟨member, available.1⟩, available.2⟩)
    · exact Or.inr staged

theorem lookup_exact (files : List (File Image)) (live : List (Piece Image))
    (probe : Probe) (classes : FileClass → Bool) (iid : Nat) (sound : CoversKey files probe classes iid) :
    den ((pointPieces files live probe classes iid).filter (·.event.iid == iid)) =
      den ((allPieces files live).filter (·.event.iid == iid)) := by
  have same (piece : Piece Image) :
      piece ∈ (pointPieces files live probe classes iid).filter (·.event.iid == iid) ↔
        piece ∈ (allPieces files live).filter (·.event.iid == iid) := by
    simp only [List.mem_filter, beq_iff_eq]
    exact ⟨fun ⟨held, key⟩ => ⟨(lookup_mem_iff sound key).mp held, key⟩,
      fun ⟨held, key⟩ => ⟨(lookup_mem_iff sound key).mpr held, key⟩⟩
  unfold den
  congr
  · funext event
    exact propext (by simp only [same])
  · funext valid event
    exact propext (by simp only [same])

private def child : Piece Unit :=
  ⟨⟨7, 1, ⟨1, 0⟩, Span.all, .put ()⟩, Span.all, fun _ => ⟨Int.le_refl _, Int.le_refl _⟩, fun _ => rfl⟩

private def singleProbe : Probe := fun iid => [iid]

theorem probe_positions_differ_from_build :
    (Page.build singleProbe [child]).mayContain (fun iid => [iid + 1]) 7 = false := by decide

theorem class_mask_drops_l0 :
    let file : File Unit := ⟨.l0, fun _ => true, [Page.build singleProbe [child]]⟩
    pointPieces [file] [] singleProbe (fun kind => kind != .l0) 7 = [] ∧ allPieces [file] [] = [child] := by
  exact ⟨rfl, rfl⟩

theorem part_claim_violated :
    let file : File Unit := ⟨.current, fun _ => false, [Page.build singleProbe [child]]⟩
    pointPieces [file] [] singleProbe (fun _ => true) 7 = [] ∧ allPieces [file] [] = [child] := by
  exact ⟨rfl, rfl⟩

#print axioms filter_no_false_negative
#print axioms select_point_complete
#print axioms lookup_exact
#print axioms probe_positions_differ_from_build
#print axioms class_mask_drops_l0
#print axioms part_claim_violated

end RTDB.Repr.Lookup
