import RTDB.System.Compose.FeedLog
import RTDB.Read.FeedTold

set_option autoImplicit false

/-!
# RTDB.Read.FeedCopy

See spec/read.allium.

What a reader holds who applies every page of a change feed from the start: at each key, the selected row of the table.

Such a reader does at a key what the page says there. A put sets the row, a delete takes it away, and the marker of an erase
sets it to what the row still shows, since the page puts the surviving row again after the marker. An event that ends the
selected row over an erased image names the row, and so he takes the row away. Of an event whose own image is erased he is
told no key, or nothing, and so he does nothing.

* `a_copy_is_exact_or_a_marker_is_due` is the theorem. After the pages through `through`, the last of them served by head
  `n`, the copy at a key is the selected row there as head `n` reads it. The one exception is a key with an image that was
  written at or before `through` and that an erase in `(through, n]` hides. Its marker is still to come.
* `a_copy_is_exact_or_no_marker_came` is the same without a premise about the store: the copy is exact, or an image of the
  key is hidden and no marker of the key came since.
* `a_reader_at_the_head_holds_the_table`: so the copy is exact at every key once the pages reach the head that served them.
* `a_marker_follows`: each erased image that a page hides has a marker with its key after the image, on the same feed.
* `whoever_applies_every_page_holds_the_rows` puts `FeedLog` before it, for a table without an erase: the pages of the log,
  each served by its own head, give the newest write of each row. `Read.ErasedCopy` does the same for a table with erases.

## Where a copy is not exact

Before the marker, as long as no event ends the hidden image. A reader who is served past the erase before he reads that far
can hold the erased row until then.
`a_copy_is_stale_before_the_marker` is an example.

The marker is after the image and not always after the event that replaced it (`a_marker_can_come_before_the_event`): an
erase can hide an old image first, and the put that replaces the row comes later.

## The range

* One key of a row table without valid time, one selection, and one definition with its visibility. A new definition starts
  the reader over, and so does a drop.
* The feed did not end. Where it cannot show a marker to a reader who may hold the row it ends as an expired cursor
  (`Read.EraseNotice`), and the reader starts again from a read of the table.
* No restore undid a version that a page gave.
* No put is born expired (`alive`), which the judge refuses. A row that expires later stays in the copy until its delete.
* `whoever_applies_every_page_holds_the_rows` has the range of `FeedLog` too, and so no erase of the table.

## What stays an assumption

| Premise | Where it comes from |
| --- | --- |
| `sorted` | `FeedLog.written_rises`, newest first. Read: the marker of an erase sorts before the writes of its commit. |
| `recorded` | `Read.ErasedCopy` derives it for an entry that names its rows. Where an entry closes a unit and leaves the rows to later ones, it does not hold, and `a_copy_is_exact_or_no_marker_came` is what holds. Read: the version of an erase is that of its record on the line of the serving head (`RangeErasures::boundaries_of`), it is later than each image that the erase names, and `project_row_touches` makes one marker for each such version in the window. Where no history names the row, the marker is that of the range. |
| `ahead`, `rising` | Read: a page ends at or below the head that serves it, and a later page is served by the same head or a later one. |
| the marker's row | `Read.EraseRepair`: the slices put again after a marker are those that the key still holds. |
| a lane of a declared column | Read: `check_erases_of_other_lanes` ends the lane where the marker is on another one. |
-/

namespace RTDB.Read.FeedCopy

open RTDB.Read.FeedTold (Told told leaving readable kept not_kept)

variable {V : Type}

/-- What one event leaves of a row, the version of the erase that hides this image, and which rows are alive at its time. -/
structure Write (V : Type) where
  image : Option V
  gone : Option Nat
  live : V → Bool

/-- One event of one key: a write of the row, or the marker of an erase. -/
inductive Line (V : Type) where
  | write (w : Write V)
  | erase

/-- Head `n` holds the erase of this image. -/
def Write.hidden (w : Write V) (n : Nat) : Bool :=
  match w.gone with
  | some g => decide (g ≤ n)
  | none => false

/-- The row that the write leaves, as head `n` reads it. An erased version covers its slice, so no older image shows. -/
def Write.shown (w : Write V) (n : Nat) : Option V := if w.hidden n then none else w.image

def never : Write V := ⟨none, none, fun _ => true⟩

/-- The newest write, over events newest first. -/
def newest : List (Nat × Line V) → Write V
  | [] => never
  | (_, .write w) :: _ => w
  | (_, .erase) :: older => newest older

/-- What a reader does with one delivery. The one without an image names the row that ended. -/
def heed (held : Option V) : Told V → Option V
  | .put v _ => some v
  | .gone _ => none
  | .hidden => none
  | .nothing => held

/-- What the reader holds at the key after these events, newest first, each with the head that served it. -/
def copy (S : V → Bool) (whole : Bool) : List (Nat × Line V) → Option V
  | [] => none
  | (n, .erase) :: older => kept S ((newest older).shown n)
  | (n, .write w) :: older =>
    if w.hidden n then copy S whole older
    else heed (copy S whole older)
      (told S whole ⟨(), w.image, (newest older).hidden n, w.live⟩ (newest older).image)

/-- An image that an erase at or below `n` hides, and no marker since from a head that holds the erase. -/
abbrev Awaits (n : Nat) (events : List (Nat × Line V)) : Prop :=
  ∃ newer h w older g, events = newer ++ (h, Line.write w) :: older ∧ w.gone = some g ∧ g ≤ n ∧
    ∀ m, (m, Line.erase) ∈ newer → m < g

theorem hidden_by {w : Write V} {n : Nat} (hides : w.hidden n = true) : ∃ g, w.gone = some g ∧ g ≤ n := by
  cases gone : w.gone with
  | none => simp [Write.hidden, gone] at hides
  | some g => exact ⟨g, rfl, by simpa [Write.hidden, gone] using hides⟩

/-! ## One delivery -/

theorem leaving_clears {S : V → Bool} {whole : Bool} {e : FeedTold.Event Unit V} {held c : Option V}
    (exact_ : c = kept S (readable e held)) : heed c (leaving S whole e held) = none := by
  by_cases was : (readable e held).any S = true
  · rw [leaving, ite_eq_left_of_eq_true _ _ (eq_true was)]
    rfl
  · have empty : c = none := exact_.trans (not_kept was)
    rw [leaving, ite_eq_right_of_eq_false _ _ (eq_false was), empty]
    split
    · rfl
    · split <;> rfl

/-- **A reader who holds the selected row before an event holds it after**, also where the replaced image is hidden: he then
held nothing. -/
theorem told_row {S : V → Bool} {whole : Bool} {w p : Write V} {n : Nat} {c : Option V}
    (alive : ∀ v, w.image = some v → S v = true → w.live v = true) (exact_ : c = kept S (p.shown n)) :
    heed c (told S whole ⟨(), w.image, p.hidden n, w.live⟩ p.image) = kept S w.image := by
  have left : ∀ after : Option V, heed c (leaving S whole ⟨(), after, p.hidden n, w.live⟩ p.image) = none :=
    fun _ => leaving_clears exact_
  cases after : w.image with
  | none => exact left none
  | some v =>
    by_cases selected : S v = true
    · have living := alive v after selected
      simp [told, heed, kept, selected, living]
    · have stays : told S whole ⟨(), some v, p.hidden n, w.live⟩ p.image =
          leaving S whole ⟨(), some v, p.hidden n, w.live⟩ p.image := by simp [told, selected]
      have none_ : kept S (some v) = none := by simp [kept, selected]
      rw [stays, none_]
      exact left (some v)

/-! ## Later heads and later events -/

theorem awaits_later {n m : Nat} (le : n ≤ m) {events : List (Nat × Line V)} : Awaits n events → Awaits m events
  | ⟨newer, h, w, older, g, split, gone, within, none_⟩ => ⟨newer, h, w, older, g, split, gone, Nat.le_trans within le, none_⟩

theorem awaits_write {n h : Nat} {w : Write V} {events : List (Nat × Line V)} :
    Awaits n events → Awaits n ((h, .write w) :: events)
  | ⟨newer, h', w', older, g, split, gone, within, none_⟩ =>
    ⟨(h, .write w) :: newer, h', w', older, g, by rw [split, List.cons_append], gone, within, fun m mem => by
      rcases List.mem_cons.1 mem with same | there
      · cases same
      · exact none_ m there⟩

theorem newest_written {g : Nat} : ∀ {events : List (Nat × Line V)}, (newest events).gone = some g →
    ∃ newer k w rest, events = newer ++ (k, Line.write w) :: rest ∧ w.gone = some g
  | [], gone => by simp [newest, never] at gone
  | (k, .write w) :: rest, gone => ⟨[], k, w, rest, rfl, gone⟩
  | (k, .erase) :: rest, gone => by
    obtain ⟨newer, k', w, rest', split, own⟩ := newest_written (events := rest) gone
    exact ⟨(k, .erase) :: newer, k', w, rest', by rw [split, List.cons_append], own⟩

/-- The newest write is hidden by an erase that no head held yet. -/
theorem newest_awaits {n h g : Nat} (above : h < g) (within : g ≤ n) {events : List (Nat × Line V)}
    (bound : ∀ x, x ∈ events → x.1 ≤ h) (gone : (newest events).gone = some g) : Awaits n events := by
  obtain ⟨newer, k, w, rest, split, own⟩ := newest_written gone
  refine ⟨newer, k, w, rest, g, split, own, within, fun m mem => ?_⟩
  have low : m ≤ h := bound (m, .erase) (by rw [split]; exact List.mem_append_left _ mem)
  omega

theorem exact_later {S : V → Bool} {n h : Nat} (le : h ≤ n) {events : List (Nat × Line V)} {c : Option V}
    (bound : ∀ x, x ∈ events → x.1 ≤ h) (exact_ : c = kept S ((newest events).shown h)) :
    c = kept S ((newest events).shown n) ∨ Awaits n events := by
  cases gone : (newest events).gone with
  | none =>
    have same : (newest events).shown h = (newest events).shown n := by simp [Write.shown, Write.hidden, gone]
    exact Or.inl (by rw [← same]; exact exact_)
  | some g =>
    by_cases held : g ≤ h
    · have same : (newest events).shown h = (newest events).shown n := by
        simp [Write.shown, Write.hidden, gone, held, Nat.le_trans held le]
      exact Or.inl (by rw [← same]; exact exact_)
    · by_cases reached : g ≤ n
      · exact Or.inr (newest_awaits (Nat.lt_of_not_le held) reached bound gone)
      · have same : (newest events).shown h = (newest events).shown n := by
          simp [Write.shown, Write.hidden, gone, held, reached]
        exact Or.inl (by rw [← same]; exact exact_)

/-- Over the events that a reader was given, each by a head no older than the one before. -/
theorem exact_or_awaits (S : V → Bool) (whole : Bool) : ∀ (events : List (Nat × Line V)) (n : Nat),
    (events.Pairwise fun a b => b.1 ≤ a.1) → (∀ x, x ∈ events → x.1 ≤ n) →
    (∀ h w, (h, Line.write w) ∈ events → ∀ v, w.image = some v → S v = true → w.live v = true) →
    copy S whole events = kept S ((newest events).shown n) ∨ Awaits n events
  | [], _, _, _, _ => Or.inl rfl
  | (h, line) :: older, n, rising, bound, alive => by
    obtain ⟨first, rest⟩ := List.pairwise_cons.1 rising
    have before := exact_or_awaits S whole older h rest first fun k w mem => alive k w (List.mem_cons_of_mem _ mem)
    have le : h ≤ n := bound (h, line) List.mem_cons_self
    have here : copy S whole ((h, line) :: older) = kept S ((newest ((h, line) :: older)).shown h) ∨
        Awaits h ((h, line) :: older) := by
      cases line with
      | erase => exact Or.inl rfl
      | write w =>
        by_cases hides : w.hidden h = true
        · obtain ⟨g, gone, within⟩ := hidden_by hides
          exact Or.inr ⟨[], h, w, older, g, rfl, gone, within, fun _ mem => by cases mem⟩
        · rcases before with exact_ | due
          · refine Or.inl ?_
            show (if w.hidden h = true then copy S whole older
              else heed (copy S whole older) (told S whole ⟨(), w.image, (newest older).hidden h, w.live⟩ (newest older).image)) =
                kept S (if w.hidden h = true then none else w.image)
            rw [ite_eq_right_of_eq_false _ _ (eq_false hides), ite_eq_right_of_eq_false _ _ (eq_false hides)]
            exact told_row (alive h w List.mem_cons_self) exact_
          · exact Or.inr (awaits_write due)
    rcases here with exact_ | due
    · refine exact_later le (fun x mem => ?_) exact_
      rcases List.mem_cons.1 mem with same | there
      · rw [same]
        exact Nat.le_refl _
      · exact first x there
    · exact Or.inr (awaits_later le due)

/-! ## The events of a key and the pages that give them -/

/-- The events of a key through `through`, newest first, each with the head that serves its version. -/
def served (head : Nat → Nat) (history : List (Nat × Line V)) (through : Nat) : List (Nat × Line V) :=
  (history.filter fun x => decide (x.1 ≤ through)).map fun x => (head x.1, x.2)

/-- The row of the key at version `through`, as head `n` reads it. -/
def rowAt (history : List (Nat × Line V)) (through n : Nat) : Option V :=
  (newest (history.filter fun x => decide (x.1 ≤ through))).shown n

theorem newest_served (head : Nat → Nat) : ∀ events : List (Nat × Line V),
    newest (events.map fun x => (head x.1, x.2)) = newest events
  | [] => rfl
  | (_, .write _) :: _ => rfl
  | (_, .erase) :: older => newest_served head older

/-- The store records each erase of an image as a marker of the key, later than the image. -/
abbrev Recorded (history : List (Nat × Line V)) : Prop :=
  ∀ q w g, (q, Line.write w) ∈ history → w.gone = some g → q < g ∧ (g, Line.erase) ∈ history

section Pages
variable {head : Nat → Nat} {history : List (Nat × Line V)} {through : Nat}

/-- A marker in the history after an image is given to the reader after the image, by a head at or above the marker. -/
theorem a_later_marker_is_given_later (sorted : history.Pairwise fun a b => b.1 ≤ a.1) (ahead : ∀ p, p ≤ head p)
    {newer older : List (Nat × Line V)} {h : Nat} {w : Write V}
    (split : served head history through = newer ++ (h, .write w) :: older) :
    ∃ q, (q, Line.write w) ∈ history ∧ q ≤ through ∧
      ∀ m, (m, Line.erase) ∈ history → q < m → m ≤ through → ∃ k, (k, Line.erase) ∈ newer ∧ m ≤ k := by
  obtain ⟨late, rest, parts, lateMap, restMap⟩ := List.map_eq_append_iff.1 split
  obtain ⟨x, early, own, made, _⟩ := List.map_eq_cons_iff.1 restMap
  obtain ⟨q, line⟩ := x
  have same : head q = h ∧ line = Line.write w := by simpa using made
  obtain ⟨_, rfl⟩ := same
  rw [own] at parts
  have inside : (q, Line.write w) ∈ history.filter fun x => decide (x.1 ≤ through) := by
    rw [parts]
    exact List.mem_append_right _ List.mem_cons_self
  refine ⟨q, (List.mem_filter.1 inside).1, of_decide_eq_true (List.mem_filter.1 inside).2, fun m marker later reached => ?_⟩
  have there : (m, Line.erase) ∈ late ++ (q, Line.write w) :: early := by
    rw [← parts]
    exact List.mem_filter.2 ⟨marker, decide_eq_true reached⟩
  rcases List.mem_append.1 there with found | found
  · refine ⟨head m, ?_, ahead m⟩
    rw [← lateMap]
    exact List.mem_map.2 ⟨(m, .erase), found, rfl⟩
  · rcases List.mem_cons.1 found with same | below
    · cases same
    · have order : (late ++ (q, Line.write w) :: early).Pairwise fun a b => b.1 ≤ a.1 := by
        rw [← parts]
        exact sorted.filter _
      have least := (List.pairwise_cons.1 (List.pairwise_append.1 order).2.1).1 (m, .erase) below
      exact absurd later (Nat.not_lt.2 least)

/-- **Each erased image has a marker with its key**, after the image, once the pages reach the version of the erase. -/
theorem a_marker_follows (sorted : history.Pairwise fun a b => b.1 ≤ a.1) (recorded : Recorded history)
    (ahead : ∀ p, p ≤ head p) {newer older : List (Nat × Line V)} {h g : Nat} {w : Write V}
    (split : served head history through = newer ++ (h, .write w) :: older) (gone : w.gone = some g) (reached : g ≤ through) :
    ∃ m, (m, Line.erase) ∈ newer ∧ g ≤ m := by
  obtain ⟨q, inside, _, given⟩ := a_later_marker_is_given_later sorted ahead split
  obtain ⟨later, marker⟩ := recorded q w g inside gone
  exact given g marker later reached

/-- **A copy is the selected row of the table, or an image of the key is hidden and no marker of the key came since.** `n` is
the head that served the last page. It assumes nothing of the store about markers. -/
theorem a_copy_is_exact_or_no_marker_came (S : V → Bool) (whole : Bool) {n : Nat}
    (sorted : history.Pairwise fun a b => b.1 ≤ a.1)
    (alive : ∀ q w, (q, Line.write w) ∈ history → ∀ v, w.image = some v → S v = true → w.live v = true)
    (ahead : ∀ p, p ≤ head p) (rising : ∀ p q, p ≤ q → head p ≤ head q) (last : ∀ p, p ≤ through → head p ≤ n) :
    copy S whole (served head history through) = kept S (rowAt history through n) ∨
      ∃ q w g, (q, Line.write w) ∈ history ∧ w.gone = some g ∧ q ≤ through ∧ g ≤ n ∧
        ∀ m, (m, Line.erase) ∈ history → q < m → g ≤ m → through < m := by
  have given : ∀ h line, (h, line) ∈ served head history through → ∃ q, (q, line) ∈ history ∧ q ≤ through ∧ head q = h := by
    intro h line mem
    obtain ⟨⟨q, line'⟩, inside, made⟩ := List.mem_map.1 mem
    have same : head q = h ∧ line' = line := by simpa using made
    obtain ⟨own, rfl⟩ := same
    exact ⟨q, (List.mem_filter.1 inside).1, of_decide_eq_true (List.mem_filter.1 inside).2, own⟩
  have order : (served head history through).Pairwise fun a b => b.1 ≤ a.1 :=
    List.pairwise_map.2 ((sorted.filter _).imp fun le => rising _ _ le)
  rcases exact_or_awaits S whole (served head history through) n order
    (fun x mem => by
      obtain ⟨q, _, low, own⟩ := given x.1 x.2 mem
      rw [← own]
      exact last q low)
    (fun h w mem => by
      obtain ⟨q, inside, _, _⟩ := given h (.write w) mem
      exact alive q w inside) with exact_ | ⟨newer, h, w, older, g, split, gone, within, none_⟩
  · refine Or.inl ?_
    show copy S whole (served head history through) =
      kept S ((newest (history.filter fun x => decide (x.1 ≤ through))).shown n)
    rw [exact_, served, newest_served]
  · obtain ⟨q, inside, low, follows⟩ := a_later_marker_is_given_later sorted ahead split
    refine Or.inr ⟨q, w, g, inside, gone, low, within, fun m marker later above => Nat.lt_of_not_le fun reached => ?_⟩
    obtain ⟨k, mem, held⟩ := follows m marker later reached
    exact absurd (none_ k mem) (Nat.not_lt.2 (Nat.le_trans above held))

/-- **A copy is the selected row of the table, or a marker is due**, where the store records each erase as a marker. -/
theorem a_copy_is_exact_or_a_marker_is_due (S : V → Bool) (whole : Bool) {n : Nat}
    (sorted : history.Pairwise fun a b => b.1 ≤ a.1) (recorded : Recorded history)
    (alive : ∀ q w, (q, Line.write w) ∈ history → ∀ v, w.image = some v → S v = true → w.live v = true)
    (ahead : ∀ p, p ≤ head p) (rising : ∀ p q, p ≤ q → head p ≤ head q) (last : ∀ p, p ≤ through → head p ≤ n) :
    copy S whole (served head history through) = kept S (rowAt history through n) ∨
      ∃ q w g, (q, Line.write w) ∈ history ∧ w.gone = some g ∧ q ≤ through ∧ through < g ∧ g ≤ n ∧
        (g, Line.erase) ∈ history := by
  rcases a_copy_is_exact_or_no_marker_came S whole sorted alive ahead rising last with exact_ | ⟨q, w, g, inside, gone, low, within, none_⟩
  · exact Or.inl exact_
  · obtain ⟨later, marker⟩ := recorded q w g inside gone
    exact Or.inr ⟨q, w, g, inside, gone, low, none_ g marker later (Nat.le_refl g), within, marker⟩

/-- **Once the pages reach the head that served them, the copy is exact.** -/
theorem a_reader_at_the_head_holds_the_table (S : V → Bool) (whole : Bool)
    (sorted : history.Pairwise fun a b => b.1 ≤ a.1) (recorded : Recorded history)
    (alive : ∀ q w, (q, Line.write w) ∈ history → ∀ v, w.image = some v → S v = true → w.live v = true)
    (ahead : ∀ p, p ≤ head p) (rising : ∀ p q, p ≤ q → head p ≤ head q) (last : ∀ p, p ≤ through → head p ≤ through) :
    copy S whole (served head history through) = kept S (rowAt history through through) := by
  rcases a_copy_is_exact_or_a_marker_is_due S whole sorted recorded alive ahead rising last with exact_ | ⟨_, _, _, _, _, _, above, within, _⟩
  · exact exact_
  · omega

end Pages

/-! ## From the log to the copy -/

section Log
open RTDB.System.Compose
open RTDB.System.Compose.StampedHistory (batchFrames Positioned positioned_head positioned_tail)
open RTDB.Read.CatalogHistory (batchFrames_append)
open RTDB.Read.FeedLog (written writesOf)

variable {table : RTDB.Core.TableRef} {h : List (Database.Slot V)}

theorem placed_within : ∀ (h : List (Database.Slot V)) (n : Nat), Positioned n h →
    ∀ f, f ∈ batchFrames h → n < f.pos ∧ f.pos ≤ n + h.length
  | [], _, _, f, mem => by simp [batchFrames] at mem
  | none :: rest, n, placed, f, mem => by
    obtain ⟨hlo, hhi⟩ := placed_within rest (n + 1) (positioned_tail placed) f mem
    simp only [List.length_cons]
    exact ⟨Nat.lt_of_succ_lt hlo, by rw [Nat.add_comm rest.length 1, ← Nat.add_assoc]; exact hhi⟩
  | some g :: rest, n, placed, f, mem => by
    have own := positioned_head placed
    have tail := placed_within rest (n + 1) (positioned_tail placed) f
    simp only [List.length_cons]
    unfold batchFrames at mem
    split at mem
    · rcases List.mem_cons.1 mem with same | there
      · rw [same, own]
        exact ⟨Nat.lt_succ_self n, Nat.add_le_add_left (Nat.succ_le_succ (Nat.zero_le _)) n⟩
      · obtain ⟨hlo, hhi⟩ := tail there
        exact ⟨Nat.lt_of_succ_lt hlo, by rw [Nat.add_comm rest.length 1, ← Nat.add_assoc]; exact hhi⟩
    · obtain ⟨hlo, hhi⟩ := tail mem
      exact ⟨Nat.lt_of_succ_lt hlo, by rw [Nat.add_comm rest.length 1, ← Nat.add_assoc]; exact hhi⟩

theorem write_position {f : RTDB.Core.Framed V} {c : Nat × RTDB.Core.Op V} (mem : c ∈ writesOf table f) : c.1 = f.pos := by
  unfold writesOf at mem
  split at mem
  · obtain ⟨_, _, rfl⟩ := List.mem_map.1 mem
    rfl
  · cases mem

/-- **The log of a head is that of an earlier head and then later writes.** -/
theorem a_later_head_adds_later_writes (placed : Positioned 0 h) {m n : Nat} (le : m ≤ n) :
    ∃ more, written table h n = written table h m ++ more ∧ (∀ c, c ∈ written table h m → c.1 ≤ m) ∧
      ∀ c, c ∈ more → m < c.1 := by
  obtain ⟨d, rfl⟩ := Nat.exists_eq_add_of_le le
  refine ⟨(batchFrames ((h.drop m).take d)).flatMap (writesOf table), ?_, fun c mem => ?_, fun c mem => ?_⟩
  · unfold written
    rw [List.take_add, batchFrames_append, List.flatMap_append]
  · obtain ⟨f, fm, made⟩ := List.mem_flatMap.1 mem
    have first : Positioned 0 (h.take m) := fun i f found => by
      rw [List.getElem?_take] at found
      split at found
      · exact placed i f found
      · cases found
    have hpos : f.pos ≤ (h.take m).length := by
      have := (placed_within (h.take m) 0 first f fm).2
      simpa using this
    have hlen : (h.take m).length ≤ m := List.length_take_le m h
    rw [write_position made]
    exact Nat.le_trans hpos hlen
  · obtain ⟨f, fm, made⟩ := List.mem_flatMap.1 mem
    have second : Positioned m ((h.drop m).take d) := fun i f found => by
      rw [List.getElem?_take] at found
      split at found
      · rw [List.getElem?_drop] at found
        have := placed (m + i) f found
        omega
      · cases found
    rw [write_position made]
    exact (placed_within _ m second f fm).1

/-- What a reader was given by every page from the start through a version, each page by its own head `n`. The page is that
of `FeedLog.a_page_is_the_writes`. -/
inductive Applied (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) : Nat → List (Nat × RTDB.Core.Op V) → Prop where
  | start : Applied table h 0 []
  | page {after through n : Nat} {acc pg : List (Nat × RTDB.Core.Op V)} (before : Applied table h after acc)
      (forward : after ≤ through) (reaches : through ≤ n)
      (serves : pg = (written table h n).filter fun c => !decide (c.1 ≤ after) && decide (c.1 ≤ through)) :
      Applied table h through (acc ++ pg)

/-- **The pages from the start are the log.** -/
theorem every_page_is_the_log (placed : Positioned 0 h) {through : Nat} {given : List (Nat × RTDB.Core.Op V)}
    (applied : Applied table h through given) : given = written table h through := by
  induction applied with
  | start => simp [written, batchFrames]
  | @page after through n given page before forward reaches serves same =>
    obtain ⟨between, whole, low, mid⟩ := a_later_head_adds_later_writes (table := table) placed forward
    obtain ⟨more, all, within, late⟩ := a_later_head_adds_later_writes (table := table) placed reaches
    rw [serves, same, all, List.filter_append, whole, List.filter_append]
    have old : (written table h after).filter (fun c => !decide (c.1 ≤ after) && decide (c.1 ≤ through)) = [] :=
      List.filter_eq_nil_iff.2 fun c mem => by simp [low c mem]
    have own : between.filter (fun c => !decide (c.1 ≤ after) && decide (c.1 ≤ through)) = between :=
      List.filter_eq_self.2 fun c mem => by
        have above := mid c mem
        have below := within c (by rw [whole]; exact List.mem_append_right _ mem)
        simp [Nat.not_le.2 above, below]
    have new : more.filter (fun c => !decide (c.1 ≤ after) && decide (c.1 ≤ through)) = [] :=
      List.filter_eq_nil_iff.2 fun c mem => by simp [Nat.not_le.2 (late c mem)]
    rw [old, own, new, List.nil_append, List.append_nil]

/-- The event of one row that a put or a delete is. -/
def lineOf (iid : RTDB.Core.Iid) : Nat × RTDB.Core.Op V → Option (Nat × Line V)
  | (p, .put _ row _ value) => if row = iid then some (p, .write ⟨some value, none, fun _ => true⟩) else none
  | (p, .delete _ row _) => if row = iid then some (p, .write ⟨none, none, fun _ => true⟩) else none
  | _ => none

/-- The events of one row, newest first. -/
def lines (iid : RTDB.Core.Iid) (writes : List (Nat × RTDB.Core.Op V)) : List (Nat × Line V) :=
  (writes.filterMap (lineOf iid)).reverse

/-- An event that no erase hides, of a row that does not expire. -/
abbrev Plain (x : Nat × Line V) : Prop := ∃ image, x.2 = .write ⟨image, none, fun _ => true⟩

theorem lines_plain {iid : RTDB.Core.Iid} {writes : List (Nat × RTDB.Core.Op V)} : ∀ x, x ∈ lines iid writes → Plain x := by
  intro x mem
  obtain ⟨⟨p, op⟩, _, made⟩ := List.mem_filterMap.1 (List.mem_reverse.1 mem)
  unfold lineOf at made
  split at made
  · split at made
    · cases made
      exact ⟨_, rfl⟩
    · cases made
  · split at made
    · cases made
      exact ⟨_, rfl⟩
    · cases made
  · cases made

theorem plain_copy (S : V → Bool) (whole : Bool) : ∀ events : List (Nat × Line V), (∀ x, x ∈ events → Plain x) →
    (newest events).gone = none ∧ copy S whole events = kept S (newest events).image
  | [], _ => ⟨rfl, rfl⟩
  | (n, line) :: older, plain => by
    obtain ⟨image, own⟩ := plain (n, line) List.mem_cons_self
    obtain ⟨clear, before⟩ := plain_copy S whole older fun x mem => plain x (List.mem_cons_of_mem _ mem)
    have line_ : line = .write ⟨image, none, fun _ => true⟩ := own
    subst line_
    refine ⟨rfl, ?_⟩
    have shows : (newest older).shown n = (newest older).image := by simp [Write.shown, Write.hidden, clear]
    show heed (copy S whole older)
      (told S whole ⟨(), image, (newest older).hidden n, fun _ => true⟩ (newest older).image) = kept S image
    exact told_row (w := ⟨image, none, fun _ => true⟩) (p := newest older) (n := n) (fun _ _ _ => rfl)
      (by rw [shows]; exact before)

/-- **Whoever applies every page from the start holds exactly the selected rows of the table.** For each row that is its
newest put through the last version read, or nothing where a delete is newer. -/
theorem whoever_applies_every_page_holds_the_rows (S : V → Bool) (whole : Bool) (placed : Positioned 0 h) {through : Nat}
    {given : List (Nat × RTDB.Core.Op V)} (applied : Applied table h through given) (iid : RTDB.Core.Iid) :
    copy S whole (lines iid given) = kept S (newest (lines iid (written table h through))).image := by
  rw [every_page_is_the_log placed applied]
  exact (plain_copy S whole _ lines_plain).2

end Log

/-! ## Controls -/

/-- Row `0` is written at 1 and `1` replaces it at 3. The erase of `0` is at 2. -/
def erasedFirst : List (Nat × Line Nat) :=
  [(3, .write ⟨some 1, none, fun _ => true⟩), (2, .erase), (1, .write ⟨some 0, some 2, fun _ => true⟩)]

/-- The marker is before the event whose replaced image it hides, and the copy is right all the same. -/
theorem a_marker_can_come_before_the_event :
    copy (fun v => v == 0) true (served (fun _ => 3) erasedFirst 3) = none ∧
      copy (fun v => v == 0) true (served (fun p => p) erasedFirst 1) = some 0 ∧
      told (fun v => v == 0) true ⟨(), some 1, true, fun _ => true⟩ (some 0) = .hidden := ⟨rfl, rfl, rfl⟩

/-- Row `0` is written at 1. The erase of it is at 8. -/
def erasedLater : List (Nat × Line Nat) := [(8, .erase), (1, .write ⟨some 0, some 8, fun _ => true⟩)]

/-- A reader took the page through 1 before the erase and the next one from head 8. Through 3 he still holds the erased row,
and the marker at 8 takes it away. -/
theorem a_copy_is_stale_before_the_marker :
    copy (fun v => v == 0) true (served (fun p => if p ≤ 1 then 1 else 8) erasedLater 3) = some 0 ∧
      kept (fun v => v == 0) (rowAt erasedLater 3 8) = none ∧
      copy (fun v => v == 0) true (served (fun p => if p ≤ 1 then 1 else 8) erasedLater 8) = none := ⟨rfl, rfl, rfl⟩

/-- Row `1` replaces the erased row `0` at 3, before the marker. The event names the row, and the reader drops it there. -/
theorem an_event_over_a_hidden_image_ends_the_copy :
    copy (fun v : Nat => v == 0) true [(8, .write ⟨some 1, none, fun _ => true⟩), (1, .write ⟨some 0, some 8, fun _ => true⟩)] =
      none := rfl

/-- Without its marker the reader would hold the erased row for ever, so `Recorded` cannot go. -/
theorem without_a_marker_the_copy_stays :
    copy (fun v : Nat => v == 0) true [(1, .write ⟨some 0, some 8, fun _ => true⟩)] = some 0 ∧
      kept (fun v : Nat => v == 0) (rowAt [(1, .write ⟨some 0, some 8, fun _ => true⟩)] 8 8) = none := ⟨rfl, rfl⟩

#print axioms a_marker_follows
#print axioms a_copy_is_exact_or_no_marker_came
#print axioms a_copy_is_exact_or_a_marker_is_due
#print axioms a_reader_at_the_head_holds_the_table
#print axioms every_page_is_the_log
#print axioms whoever_applies_every_page_holds_the_rows

end RTDB.Read.FeedCopy
