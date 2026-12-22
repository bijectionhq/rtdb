set_option autoImplicit false

/-!
# RTDB.Transaction.UnchangedAnswer

An admitted `unchanged` guard: its predicate selects at the commit what it selected at the read.

`Core.Resolve.Guard.admitWithEraseRanges` refuses a guard when an operation touched its range. Production judges
images against the whole predicate, so the two verdicts differ both ways. It admits a write inside the range whose old
and new images the filter does not select, and it refuses when a selected row expired or moved in valid time without a
write. What a caller relies on is this law about the answer.

`R` is a row over its exact valid slice. `before` holds the slices shown at the guard's basis and `after` those at the
predecessor of the commit. `holds t` says that the predicate selects the slice at `t`, and `dead t` that it expired.

`Unchanged` is what the judge finds:

* `leaves` and `enters`: a slice shown at only one of the two cuts is among the changed images. Verus `change_images`
  proves this of `rtdb_index::derive::moves::moved`, with the image before an edit as well as the one after it.
* `quiet`: no changed image is selected at the read's present or at the commit (`first_change` with
  `ValidSelect::through_commit`).
* `lasting`: no selected slice of the basis expired since (`expired_since`).
* `still`: no live stored slice is selected at only one of the two instants (`moved_since`).

Verus `an_unchanged_guard_without_conflict_saw_no_change` gives these for a guard without a conflict. By reading: the
change index names every key written after the basis (`Core.ChangePosting`), a change of the whole table conflicts by
itself, and the read's present is not before the time of its cut.
-/

namespace RTDB.Transaction.UnchangedAnswer

variable {R : Type}

def answer (shown : R → Prop) (holds dead : Int → R → Prop) (t : Int) (row : R) : Prop :=
  shown row ∧ holds t row ∧ ¬ dead t row

/-- A slice shown at only one of two cuts is among the images. Verus `every_moved_slice_is_an_image` concludes it
(link `link_only_images_moved`). -/
def OnlyImagesMoved (before after image : R → Prop) : Prop :=
  (∀ row, before row → ¬ after row → image row) ∧ (∀ row, after row → ¬ before row → image row)

def NoneAfter (at_ : Option Nat) (since : Nat) : Prop := ∀ change, at_ = some change → change ≤ since

/-- The judge reports no conflict (`Observed::first_conflict`, link `link_saw_nothing`). -/
def SawNothing (registry wholesale redacted image : Option Nat) (expired moved : Bool) (since : Nat) : Prop :=
  registry = none ∧ image = none ∧ NoneAfter wholesale since ∧ NoneAfter redacted since ∧ expired = false ∧ moved = false

structure Unchanged (before after changed : R → Prop) (holds dead : Int → R → Prop) (read commit : Int) : Prop where
  leaves : ∀ row, before row → ¬ after row → changed row
  enters : ∀ row, after row → ¬ before row → changed row
  quiet : ∀ row, changed row → ¬ holds read row ∧ ¬ holds commit row
  lasting : ∀ row, before row → holds read row → ¬ dead read row → ¬ dead commit row
  still : ∀ row, after row → ¬ dead commit row → (holds read row ↔ holds commit row)

theorem an_unchanged_guard_keeps_its_answer {before after changed : R → Prop} {holds dead : Int → R → Prop}
    {read commit : Int} (found : Unchanged before after changed holds dead read commit)
    (expiry : ∀ row, dead read row → dead commit row) (row : R) :
    answer before holds dead read row ↔ answer after holds dead commit row := by
  constructor
  · intro ⟨shown, selected, live⟩
    have lasts := found.lasting row shown selected live
    have stays : after row := Classical.byContradiction fun gone =>
      (found.quiet row (found.leaves row shown gone)).1 selected
    exact ⟨stays, (found.still row stays lasts).mp selected, lasts⟩
  · intro ⟨shown, selected, live⟩
    have was : before row := Classical.byContradiction fun fresh =>
      (found.quiet row (found.enters row shown fresh)).2 selected
    exact ⟨was, (found.still row shown live).mpr selected, fun gone => live (expiry row gone)⟩

/-- Control: a judge that asks only the images after an edit misses a row that an update took out of the answer. Row 1 is
selected and is rewritten as row 2, which is not. -/
theorem without_the_image_before_an_edit_a_change_is_missed :
    let before := fun row : Nat => row = 1
    let after := fun row : Nat => row = 2
    let holds := fun (_ : Int) (row : Nat) => row = 1
    let dead := fun (_ : Int) (_ : Nat) => False
    (∀ row, after row → ¬ holds 0 row) ∧ answer before holds dead 0 1 ∧ ¬ answer after holds dead 0 1 := by
  refine ⟨?_, ⟨rfl, rfl, id⟩, ?_⟩
  · intro row put selected
    exact absurd (put.symm.trans selected) (by decide)
  · intro same
    exact absurd same.1 (by decide)

#print axioms an_unchanged_guard_keeps_its_answer

end RTDB.Transaction.UnchangedAnswer
