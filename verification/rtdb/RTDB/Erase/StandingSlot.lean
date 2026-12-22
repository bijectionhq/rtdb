import Std

/-!
# A slot at the head stands under no erase of its own database

`HeadAccess::clear_deadlines` lists a deadline of a database that inherits no erase because the row's slot at its current
head still holds the event. No mask is read for it. The slot decides because one append moves the rows and the slots
together: `row_removals` reads from the record every row whose visible version it ends, and the writer ends those rows'
slots before it settles the record's own deadline edits.

Two facts of the code are premises of a step. `row_removals` reports each row the record ends, whatever ended it. An edit
arms only a row that stands after the record (`arms_deadline_on_absent_row` is refused).

A member that inherits erases has no such step for an ancestor's erase until it commits the mask, so its rows are read
under the family mask instead.
-/

namespace RTDB.Erase.StandingSlot

/-- The rows visible at a head and the event each row's slot holds. -/
structure Head (Row Event : Type) where
  stands : Row → Prop
  slot : Row → Option Event

/-- One record: the rows whose visible version it ends by a delete, an erase or a drop, the rows it writes, the rows its
removals report, and the events its own edits arm. -/
structure Record (Row Event : Type) where
  ends : Row → Prop
  writes : Row → Prop
  reports : Row → Prop
  arms : Row → Option Event

/-- One append of the writer. -/
structure Step {Row Event : Type} (before after : Head Row Event) (record : Record Row Event) : Prop where
  rows : ∀ row, after.stands row ↔ (before.stands row ∧ ¬ record.ends row) ∨ record.writes row
  reported : ∀ row, record.ends row → record.reports row
  armed : ∀ row event, record.arms row = some event → after.stands row
  cancelled : ∀ row, record.reports row → record.arms row = none → after.slot row = none
  held : ∀ row event, record.arms row = none → after.slot row = some event → before.slot row = some event

inductive Run {Row Event : Type} (first : Head Row Event) : Head Row Event → Prop where
  | here : Run first first
  | next {before after : Head Row Event} {record : Record Row Event} (rest : Run first before)
      (step : Step before after record) : Run first after

/-- The slot of a row an append ends without writing it again is gone in that append. -/
theorem an_erase_cancels_the_slot {Row Event : Type} {before after : Head Row Event} {record : Record Row Event}
    (step : Step before after record) {row : Row} (ends : record.ends row) (gone : ¬ record.writes row) :
    after.slot row = none := by
  apply step.cancelled row (step.reported row ends)
  cases arms : record.arms row with
  | none => rfl
  | some event =>
      rcases (step.rows row).mp (step.armed row event arms) with kept | written
      · exact absurd ends kept.2
      · exact absurd written gone

/-- A slot at the head names a row that stands there, so one that stands under no erase the database committed. -/
theorem a_held_slot_stands {Row Event : Type} {first last : Head Row Event} (run : Run first last)
    (founded : ∀ row event, first.slot row = some event → first.stands row) :
    ∀ row event, last.slot row = some event → last.stands row := by
  induction run with
  | here => exact founded
  | next _ step ih =>
      rename_i before after record _
      intro row event held
      cases arms : record.arms row with
      | some other => exact step.armed row other arms
      | none =>
          have kept : ¬ record.ends row := by
            intro ends
            have cancelled := step.cancelled row (step.reported row ends) arms
            rw [cancelled] at held
            cases held
          exact (step.rows row).mpr (Or.inl ⟨ih row event (step.held row event arms held), kept⟩)

/-- Without the report, the slot outlives the row, and a page that trusted it would list an erased row. -/
theorem an_unreported_erase_leaves_its_slot :
    ∃ (before after : Head Unit Unit) (record : Record Unit Unit),
      (∀ row event, before.slot row = some event → before.stands row) ∧
      (∀ row, after.stands row ↔ (before.stands row ∧ ¬ record.ends row) ∨ record.writes row) ∧
      record.ends () ∧ ¬ record.reports () ∧ after.slot () = some () ∧ ¬ after.stands () := by
  refine ⟨⟨fun _ => True, fun _ => some ()⟩, ⟨fun _ => False, fun _ => some ()⟩,
    ⟨fun _ => True, fun _ => False, fun _ => False, fun _ => none⟩, ?_, ?_, trivial, id, rfl, id⟩
  · intro _ _ _
    trivial
  · intro _
    constructor
    · intro absurdity
      exact absurdity.elim
    · intro either
      rcases either with kept | written
      · exact kept.2 trivial
      · exact written

end RTDB.Erase.StandingSlot
