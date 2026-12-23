import RTDB.Read.VisibleWindow

set_option autoImplicit false

/-!
# RTDB.Read.FeedSum

See spec/read.allium.

What the events of one commit say together of one row. A commit can write a row more than once, and each put or delete is one
event. The event names the image that it replaced at each instant of its valid time, also where an earlier write of the same
commit made it.

* `the_events_of_a_commit_sum_to_its_change`: at each instant, the rows that the events give less the rows that they name as
  replaced are the row after the commit less the row before it. It holds for each weight of a row: its count, the value of a
  column, or a condition on it.
* `the_last_event_shows_the_row`: where the commit changed what an instant shows, an event covers it, and the last event that
  covers it gives the row as the commit left it, or a delete.

Both count a row only while it has not expired at the time of the commit, as the page does: it says of an expired image only
that there was one.

## The range

A table with rows, whoever defined it and whatever its schema. A reader of every row, a selection of all rows with whole
images, and a commit that is given whole, whose events no page divides.

* No event of the row is an erase, no image of it is hidden by one, and no put is marked as put again. An erase that hides the
  replaced image leaves `Names` false there. The page says so by its own mark, and the reader takes the row anew.
* The commit neither drops nor defines the table.
* A sample of an instant series has no replaced image on its event, so this file says nothing of it.

## What stays an assumption

| Premise | Where it comes from |
| --- | --- |
| `names` | Verus `a_write_names_the_images_it_replaced` over `PriorSlices`, the walk of `prior_images`: each instant gets the newest older version that holds it. Read: `project_row_touches` and the embedded `feed_before` walk every version older than the event, those of its own commit too, and `select_valid` leaves out an image that had expired at the commit. |
| `events` holds every write of the row in the commit | `FeedLog.a_page_is_the_writes`, and by reading `project_row_touches`. |
| `before` is the row's history up to the commit | The read that gathers it (`BelievedRead`, `FeedWindow`): it goes on until the versions settle the valid time of the oldest event. |
-/

namespace RTDB.Read.FeedSum

open RTDB.Read.VisibleWindow

variable {V : Type}

/-- The image that a history shows at an instant. A delete is a version without one. -/
def imageAt (history : List (Version (Option V))) (t : Int) : Option V := (show_ history t).bind (·.value)

/-- One put or delete as a page gives it, with the image that it replaced at each instant it covers. -/
structure Event (V : Type) where
  write : Version (Option V)
  before : Int → Option V

def worth (weight : V → Int) : Option V → Int
  | none => 0
  | some v => weight v

/-- What one event adds and takes at an instant. -/
def Event.moves (live : V → Bool) (weight : V → Int) (e : Event V) (t : Int) : Int :=
  if e.write.defines t then worth weight (e.write.value.filter live) - worth weight ((e.before t).filter live) else 0

/-- The sum over the events of a row, newest first. -/
def moved (live : V → Bool) (weight : V → Int) : List (Event V) → Int → Int
  | [], _ => 0
  | e :: older, t => e.moves live weight t + moved live weight older t

def writes (events : List (Event V)) : List (Version (Option V)) := events.map (·.write)

/-- Each event names the image that stood when it came. `before` is the history up to the commit. -/
def Names (live : V → Bool) (before : List (Version (Option V))) : List (Event V) → Prop
  | [] => True
  | e :: older =>
    (∀ t, e.write.defines t = true → (e.before t).filter live = (imageAt (writes older ++ before) t).filter live) ∧
      Names live before older

theorem a_write_shows_its_image {e : Event V} {older : List (Event V)} {before : List (Version (Option V))} {t : Int}
    (covers : e.write.defines t = true) : imageAt (writes (e :: older) ++ before) t = e.write.value := by
  simp [imageAt, writes, show_, covers]

theorem a_write_leaves_the_rest {e : Event V} {older : List (Event V)} {before : List (Version (Option V))} {t : Int}
    (beside : ¬ e.write.defines t = true) : imageAt (writes (e :: older) ++ before) t = imageAt (writes older ++ before) t := by
  simp [imageAt, writes, show_, beside]

/-- **The events of a commit sum to its change**, instant by instant and for each weight. -/
theorem the_events_of_a_commit_sum_to_its_change (live : V → Bool) (weight : V → Int) (before : List (Version (Option V)))
    (t : Int) : ∀ events : List (Event V), Names live before events →
      moved live weight events t =
        worth weight ((imageAt (writes events ++ before) t).filter live) - worth weight ((imageAt before t).filter live)
  | [], _ => by simp [moved, writes]
  | e :: older, names => by
    obtain ⟨own, rest⟩ := names
    have below := the_events_of_a_commit_sum_to_its_change live weight before t older rest
    by_cases covers : e.write.defines t = true
    · rw [a_write_shows_its_image covers]
      simp only [moved, Event.moves, ite_eq_left covers]
      rw [own t covers, below]
      omega
    · rw [a_write_leaves_the_rest covers]
      simp only [moved, Event.moves, ite_eq_right covers]
      rw [below]
      omega

/-- **The last event shows the row**: an instant shows after the commit what it showed before, or an event covers it, and the
last one that does gives what the commit left there. -/
theorem the_last_event_shows_the_row (before : List (Version (Option V))) (t : Int) : ∀ events : List (Event V),
    imageAt (writes events ++ before) t = imageAt before t ∨
      ∃ newer e older, events = newer ++ e :: older ∧ (∀ n, n ∈ newer → ¬ n.write.defines t = true) ∧
        e.write.defines t = true ∧ e.write.value = imageAt (writes events ++ before) t
  | [] => Or.inl (by simp [writes])
  | e :: older => by
    by_cases covers : e.write.defines t = true
    · exact Or.inr ⟨[], e, older, rfl, fun _ among => absurd among List.not_mem_nil, covers,
        (a_write_shows_its_image covers).symm⟩
    · rw [a_write_leaves_the_rest covers]
      rcases the_last_event_shows_the_row before t older with same | ⟨newer, last, rest, cuts, beside, reaches, shows⟩
      · exact Or.inl same
      · refine Or.inr ⟨e :: newer, last, rest, by simp [cuts], fun n among => ?_, reaches, shows⟩
        rcases List.mem_cons.mp among with first | later
        · rw [first]
          exact covers
        · exact beside n later

/-- So a commit that changed the row at an instant has an event there. -/
theorem a_changed_instant_has_an_event {before : List (Version (Option V))} {t : Int} {events : List (Event V)}
    (changed : imageAt (writes events ++ before) t ≠ imageAt before t) : ∃ e, e ∈ events ∧ e.write.defines t = true := by
  rcases the_last_event_shows_the_row before t events with same | ⟨newer, e, older, cuts, _, covers, _⟩
  · exact absurd same changed
  · exact ⟨e, by rw [cuts]; exact List.mem_append_right _ List.mem_cons_self, covers⟩

/-- A put of `value` over `[lo, hi)`. -/
def over (lo hi : Int) (value : Option Nat) : Version (Option Nat) := ⟨lo, hi, false, 0, value⟩

/-- Control: a commit replaces the row 7 by 8 and then by 9. The second event names 8 and not 7. If it named the row that
stood before the commit, the sum would take 7 twice. -/
theorem a_later_write_names_the_earlier_one :
    let first : Event Nat := ⟨over 0 10 (some 8), fun _ => some 7⟩
    let second (named : Nat) : Event Nat := ⟨over 0 10 (some 9), fun _ => some named⟩
    let all : Nat → Bool := fun _ => true
    moved all (fun v => v) [second 8, first] 5 = 9 - 7 ∧ moved all (fun v => v) [second 7, first] 5 ≠ 9 - 7 := by
  decide

/-- Control: an erase hid the replaced row, so the event names none. The sum counts a row too many, and only the mark on the
event says so. -/
theorem a_hidden_image_breaks_the_sum :
    let put : Event Nat := ⟨over 0 10 (some 8), fun _ => none⟩
    let all : Nat → Bool := fun _ => true
    moved all (fun _ => 1) [put] 5 = 1 ∧ imageAt [over 0 10 (some 7)] 5 = some 7 ∧
      imageAt (writes [put] ++ [over 0 10 (some 7)]) 5 = some 8 := by
  decide

#print axioms the_events_of_a_commit_sum_to_its_change
#print axioms the_last_event_shows_the_row
#print axioms a_changed_instant_has_an_event

end RTDB.Read.FeedSum
