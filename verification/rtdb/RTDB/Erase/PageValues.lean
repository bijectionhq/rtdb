import RTDB.Core.Temporal.Ref

namespace RTDB.Erase.PageValues

open RTDB.Core (Coord)
open RTDB.Core.Temporal (Event Operation)

def redact (hides : Key → Coord → Bool) (event : Event Key Value) : Event Key Value :=
  if !event.op.isErase && hides event.iid event.coord then { event with op := .erase } else event

def putValue (event : Event Key Value) : Option Value :=
  match event.op with
  | .put value _ => some value
  | .delete _ | .erase | .eraseBefore _ => none

theorem a_slot_keeps_its_ordering_coordinates (hides : Key → Coord → Bool) (event : Event Key Value) :
    (redact hides event).iid = event.iid ∧ (redact hides event).coord = event.coord := by
  unfold redact
  split <;> exact ⟨rfl, rfl⟩

theorem slotting_keeps_the_number_of_page_rows (hides : Key → Coord → Bool) (page : List (Event Key Value)) :
    (page.map (redact hides)).length = page.length := by
  simp

theorem the_rebuilt_put_leg_is_exactly_the_uncovered_payloads (hides : Key → Coord → Bool)
    (page : List (Event Key Value)) :
    (page.map (redact hides)).filterMap putValue =
      (page.filter (fun row => !hides row.iid row.coord)).filterMap putValue := by
  induction page with
  | nil => rfl
  | cons row rest before =>
    cases operation : row.op <;> cases hidden : hides row.iid row.coord <;>
      simp [redact, putValue, Operation.isErase, operation, hidden, before]

theorem the_slotted_payload_cannot_change_the_rebuilt_page (hides : Key → Coord → Bool)
    (iid : Key) (coord : Coord) (left right : Value) (leftValid rightValid : RTDB.Core.Span)
    (tail : List (Event Key Value)) (matched : hides iid coord = true) :
    ((⟨iid, coord, .put left leftValid⟩ : Event Key Value) :: tail).map (redact hides) =
      ((⟨iid, coord, .put right rightValid⟩ : Event Key Value) :: tail).map (redact hides) := by
  simp [redact, Operation.isErase, matched]

theorem document_summaries_receive_only_the_uncovered_payloads (hides : Key → Coord → Bool)
    (page : List (Event Key Value)) (measure : List Value → Summary) :
    measure ((page.map (redact hides)).filterMap putValue) =
      measure ((page.filter (fun row => !hides row.iid row.coord)).filterMap putValue) :=
  congrArg measure (the_rebuilt_put_leg_is_exactly_the_uncovered_payloads hides page)

end RTDB.Erase.PageValues
