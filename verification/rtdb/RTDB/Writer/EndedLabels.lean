import Std

/-! Which removed versions must contribute a label before the record can be replayed.
A cover masks older images for a slice even though its own content is gone.
-/

namespace RTDB.Writer.EndedLabels

inductive Taking where
  | slice | row | named

inductive Content where
  | whole | cover | gone

inductive Part where
  | out | covers | labels

def part (taking : Taking) (put : Bool) (content : Content) (earlier named : Bool) : Part :=
  match taking, content with
  | _, .gone => .out
  | .slice, .whole => if put then (if earlier then .out else .labels) else .covers
  | .slice, .cover => if put && earlier then .out else .covers
  | .row, .whole => if put then .labels else .out
  | .named, .whole => if put && named then .labels else .out
  | _, .cover => .out

def asksHistory (present : Bool) (namedUnknown : Option Bool) : Prop :=
  present = true ∧ namedUnknown ≠ some true

def takesUnnamed (sameLabel sameGeneration : Bool) : Prop :=
  sameLabel = false ∨ sameGeneration = false

theorem named_erase_reports_or_reads (unknown : Bool) :
    unknown = true ∨ asksHistory true (some unknown) := by
  cases unknown <;> simp [asksHistory]

theorem reported_or_unknown (sameLabel sameGeneration : Bool) :
    part .slice true .whole (!sameGeneration) false = .labels ∨
      takesUnnamed sameLabel sameGeneration := by
  cases sameGeneration <;> simp [part, takesUnnamed]

theorem whole_row_includes_every_label (taking : Taking) (put : Bool)
    (content : Content) (earlier named : Bool)
    (reported : part taking put content earlier named = .labels) :
    part .row put content earlier named = .labels := by
  cases taking <;> cases content <;> cases put <;> cases earlier <;> cases named <;>
    simp [part] at *

theorem cover_masks_the_slice (named : Bool) :
    part .slice true .cover false named = .covers ∧
      part .named true .cover false named = .out := by
  exact ⟨rfl, rfl⟩

end RTDB.Writer.EndedLabels
