import RTDB.Read.FeedTold

set_option autoImplicit false

/-!
# RTDB.Read.FeedAdmits

See spec/read.allium.

A maintained view reads a feed and has to hear of each change that can move it. This file is the one law that it needs.

* `a_feed_gives_each_admitted_change`: take each put and delete between the cursor and `through` that writes an image which the
  selection admits, or replaces one. The pages give its event. Two cases are left, and the theorem names them. An erase took an
  image of the event before the page was served: then the pages tell of that erase, or it lies past `through`. They tell of it by
  its marker, which names the row, or by the closing of an erase by unit, which names the table alone. Or the feed ends, for one
  of the causes of `Ends`.
* `no_erase_ends_the_feed_of_a_whole_reader`: a reader of every row, on a feed that names the rows of its table, is shown each
  erase. His feed ends only for an old cursor, a drop or a restore.
* An erase can end another feed although its reader never held the row (`an_erase_of_a_strange_row_can_end_a_feed`). The
  erase leaves no label of the row. A reader of labels ends where the batch of the erase names a label that he reads, be it for
  another row of the batch, and where the store does not hold those labels: an erase by unit before it names its rows, an erase
  of another database, a batch that the head let go. A keyed lane ends at an erase in its place that signed no address, and a
  lane of a declared column at the erase of a row that was put again under another value. A feed of samples ends at each erase
  in its table that names no sample. No filter is asked. What such an end tells a reader is not modelled here: a reader of every
  row learns whether an erase or a lost history was the cause, and a reader of labels does not (Verus `feed_end`).
* `a_feed_gives_the_sweep_of_an_admitted_row`: an expiry. No event stands at the instant at which a row expires. The writer's
  sweep deletes the row at a later version, and the pages give that delete to a selection that admitted the stored image, also
  to a reader who was away. Between the two a read hides the row and the feed is silent, so a follower who needs the instant
  keeps the expiry that each full image carries and drops the row himself. An event of keys alone carries none.
* `a_feed_gives_each_schema_change`: the same for a definition and a drop. A drop takes each row of its table, and no event of
  a row says so.
* `a_chain_leaves_no_gap`: a page starts where the one before it stopped. A stop can lie within a commit.

`Read.FeedTold.fed` says it of one page of whole commits, for a commit that moves an answer, where no erase hides an image.
Here a commit counts also where its events cancel out, pages divide a commit, and each page has its own head.
`Read.FeedCopy` says what a reader then holds.

## What stays an assumption

| Premise | Where it comes from |
| --- | --- |
| `holds` of a page | It is what the search for the touches owes (`collect_touches`), and it is an inclusion: a page can give more. `Read.FeedSources` has it that the live batches, files, cold runs and pages together bring each event of a row that has a readable put in the range, where each stored bound holds its rows. A write that no erase hides has such a put: the image that it wrote, or one that it replaced. Read: `feed_signed_histories` leaves out only rows for which no signed address of the window stands. `project_row_touches` gives each event of a history that lies in the window, with every image that it replaced. Verus `window_events` (`oldest_first`) has it of one history, and `FeedPage.a_page_gives_each_stored_version` joins the histories. |
| the stop of a page | Read: the next cursor is the last event that the page gives, or its last version, and `request.retains_event` starts the next page after it. |
| `recorded` | Read: an entry that hides a row names it at its own version, or it closes the units and leaves the names to later entries. Such a closing is told to each table that it can have taken a row of (`add_closing_touches`): to every table until the last entry has named the rows, and then to those with a named row (`EraseNotice.a_passed_table_lost_no_row`). An erase of an ancestor has a version here only from the record that reflects it. |
| `stops` | A reader who asks on gets to `through` or an answer that ends the feed. That an answer has no other cause than one of `Ends` is read. An erase ends a feed only by `EraseNotice::End`: `erase_ends_feed`, `add_closing_touches`, `check_unsigned_erases`, `check_erases_of_other_lanes` and `interval_erases`, and in the embedded engine `read_change_page`. A refused request, such as a projection that the definition does not allow, is no answer of a feed. Nor is the end of a live stream on a fork whose ancestor erased, or a page that an erase outran: the reader asks again from the same cursor. |
| `maybe` | The store cannot rule out that the erase at this version took a row under a label that the reader reads (`read_erased`). It holds also for an erase of rows that he never held. |
| `before` | The images that stood when the event came. One that an erase took earlier is not replaced by the event: its own marker ended it. |
-/

namespace RTDB.Read.FeedAdmits

open RTDB.Read.FeedTold (Told Event toldOver leavingOver seen leaving_over_speaks)

variable {K V : Type}

/-- A put or a delete: the images that it replaced, one for each slice of valid time, the image that it wrote, which rows have
not expired at its time, and the versions of the erases that take one of these images. -/
structure Write (K V : Type) where
  key : K
  before : List V
  after : Option V
  live : V → Bool
  taken : List Nat

inductive Line (K V : Type) where
  | write (w : Write K V)
  /-- The marker of an erase, which names the row. -/
  | marker (key : K)
  /-- The closing of an erase by unit that took these rows and leaves their names to later entries. A page tells the table alone. -/
  | closing (rows : List K)
  /-- A definition, or a drop. -/
  | schema (drops : Bool)

/-- One stored event at its version. -/
abbrev Entry (K V : Type) := Nat × Line K V

/-- What the selection admits under the definition of a version, with the labels of the reader, and whether he reads every row. -/
structure Reader (V : Type) where
  admits : Nat → V → Bool
  whole : Nat → Bool

def touches (S : V → Bool) (w : Write K V) : Bool := w.before.any S || w.after.any S

/-- Head `n` holds an erase of an image of this event. -/
def Write.hidden (w : Write K V) (n : Nat) : Bool := w.taken.any fun g => decide (g ≤ n)

def Write.event (w : Write K V) : Event K V := { key := w.key, after := w.after, masked := false, live := w.live }

/-- **An event that writes or replaces an admitted image tells the reader something.** -/
theorem an_admitted_change_is_told {S : V → Bool} {whole : Bool} {w : Write K V}
    (alive : ∀ v, w.after = some v → S v = true → w.live v = true) (touched : touches S w = true) :
    (toldOver S whole w.event w.before).speaks = true := by
  obtain ⟨key, before, after, live, taken⟩ := w
  have left : before.any S = true →
      (leavingOver S whole (Write.event ⟨key, before, after, live, taken⟩) before).speaks = true := by
    intro was
    have all : seen (Write.event ⟨key, before, after, live, taken⟩) before = before := by simp [seen, Write.event]
    rw [leaving_over_speaks, all, was]
    rfl
  cases after with
  | none => exact left (by simpa [touches] using touched)
  | some v =>
    show (toldOver S whole (Write.event ⟨key, before, some v, live, taken⟩) before).speaks = true
    by_cases enters : S v = true
    · have lives : live v = true := alive v rfl enters
      simp [toldOver, Write.event, enters, lives, Told.speaks]
    · have was : before.any S = true := by simpa [touches, enters] using touched
      have same : toldOver S whole (Write.event ⟨key, before, some v, live, taken⟩) before =
          leavingOver S whole (Write.event ⟨key, before, some v, live, taken⟩) before := by
        simp [toldOver, Write.event, enters]
      rw [same]
      exact left was

/-- The event tells that an erase at version `g` took the row. -/
def ErasesAt (key : K) (g : Nat) (x : Entry K V) : Prop :=
  x = (g, .marker key) ∨ ∃ rows, key ∈ rows ∧ x = (g, .closing rows)

theorem erases_at_its_version {key : K} {g : Nat} {x : Entry K V} (erases : ErasesAt key g x) : x.1 = g := by
  rcases erases with same | ⟨_, _, same⟩ <;> rw [same]

variable [DecidableEq K]

/-- An earlier event of the row that the reader may hold an image of. -/
def touchedBefore (r : Reader V) (g : Nat) (key : K) : Entry K V → Bool
  | (c, .write w) => decide (c < g) && decide (w.key = key) && touches (r.admits c) w
  | _ => false

/-- What a page of head `n` has to give. Of an event over an erased image it owes nothing, and the marker takes its place. -/
def tells (r : Reader V) (log : List (Entry K V)) (n : Nat) : Entry K V → Bool
  | (c, .write w) => !w.hidden n && (toldOver (r.admits c) (r.whole c) w.event w.before).speaks
  | (g, .marker key) => log.any (touchedBefore r g key)
  | (g, .closing rows) => rows.any fun key => log.any (touchedBefore r g key)
  | (_, .schema _) => true

/-- A page of any head tells of an erase that took a row which the reader may hold. -/
theorem an_erase_of_a_held_row_is_told {r : Reader V} {log : List (Entry K V)} {n c g : Nat} {w : Write K V} {x : Entry K V}
    (mem : (c, Line.write w) ∈ log) (above : c < g) (touched : touches (r.admits c) w = true) (erases : ErasesAt w.key g x) :
    tells r log n x = true := by
  have held : log.any (touchedBefore r g w.key) = true :=
    List.any_eq_true.2 ⟨_, mem, by simp [touchedBefore, above, touched]⟩
  rcases erases with same | ⟨rows, among, same⟩
  · rw [same]
    exact held
  · rw [same]
    show rows.any (fun key => log.any (touchedBefore r g key)) = true
    exact List.any_eq_true.2 ⟨_, among, held⟩

/-- One page: the head that served it, and its events. -/
structure Page (K V : Type) where
  head : Nat
  rows : List (Entry K V)

/-- Pages in a row, from one stop to another. A stop says which events lie at or before it, so it can divide a commit. -/
inductive Pages (r : Reader V) (log : List (Entry K V)) :
    (Entry K V → Bool) → List (Page K V) → (Entry K V → Bool) → Prop where
  | none (start : Entry K V → Bool) : Pages r log start [] start
  | page {start stop last : Entry K V → Bool} {p : Page K V} {rest : List (Page K V)}
      (holds : ∀ x, x ∈ log → start x = false → stop x = true → tells r log p.head x = true → x ∈ p.rows)
      (later : Pages r log stop rest last) : Pages r log start (p :: rest) last

variable {r : Reader V} {log : List (Entry K V)} {start last : Entry K V → Bool} {pages : List (Page K V)}

/-- **Pages in a row leave no gap**: each event between the first stop and the last lies in one page. -/
theorem a_chain_leaves_no_gap (chain : Pages r log start pages last) :
    ∀ x, x ∈ log → start x = false → last x = true →
      ∃ p, p ∈ pages ∧ (tells r log p.head x = true → x ∈ p.rows) := by
  induction chain with
  | none start =>
    intro x _ out reached
    rw [out] at reached
    cases reached
  | @page start stop last p rest holds later ih =>
    intro x mem out reached
    cases here : stop x with
    | true => exact ⟨p, List.mem_cons_self, holds x mem out here⟩
    | false =>
      obtain ⟨q, inside, gives⟩ := ih x mem here reached
      exact ⟨q, List.mem_cons_of_mem _ inside, gives⟩

/-- Why a feed from the version `after` can end before `through`. `names` says that the feed can name each erased row to a
reader who reads it, which a keyed lane and a feed of samples cannot. `maybe g`: nothing that the store holds rules out that the
erase at `g` took a row under a label of the reader. `floor` is the first version that a cursor can still stand at
(`FeedPage.expired`), and `undone` names the restores by their cap and marker. -/
inductive Ends (r : Reader V) (log : List (Entry K V)) (names : Bool) (maybe : Nat → Prop) (floor after through : Nat)
    (undone : Nat → Nat → Prop) : Prop where
  | expired (old : after < floor)
  | erase {g : Nat} {key : K} {x : Entry K V} (there : x ∈ log) (erases : ErasesAt key g x) (later : after ≤ g) (within : g ≤ through)
      (untold : names = false ∨ (r.whole g = false ∧ 0 < after ∧ maybe g))
  | drop {d : Nat} (there : (d, Line.schema true) ∈ log) (later : after ≤ d) (within : d ≤ through)
  | restore {cap marker : Nat} (there : undone cap marker) (crossed : ¬ FeedPage.clear after through cap marker)

variable {names : Bool} {maybe : Nat → Prop} {floor after through : Nat} {undone : Nat → Nat → Prop}

omit [DecidableEq K] in
/-- **No erase ends the feed of a reader of every row**, where the feed names the rows of its table. -/
theorem no_erase_ends_the_feed_of_a_whole_reader (whole : ∀ g, r.whole g = true)
    (ended : Ends r log true maybe floor after through undone) :
    after < floor ∨ (∃ d, (d, Line.schema true) ∈ log ∧ after ≤ d ∧ d ≤ through) ∨
      ∃ cap marker, undone cap marker ∧ ¬ FeedPage.clear after through cap marker := by
  cases ended with
  | expired old => exact Or.inl old
  | @erase g key x there erases later within untold =>
    rcases untold with lane | ⟨labels, _, _⟩
    · cases lane
    · rw [whole g] at labels
      cases labels
  | @drop d there later within => exact Or.inr (Or.inl ⟨d, there, later, within⟩)
  | @restore cap marker there crossed => exact Or.inr (Or.inr ⟨cap, marker, there, crossed⟩)

/-- **A feed gives each change that the selection admits before it or after it**, or it tells of the erase that took an
image of the change, or it ends. -/
theorem a_feed_gives_each_admitted_change (chain : Pages r log start pages last)
    (recorded : ∀ c w g, (c, Line.write w) ∈ log → g ∈ w.taken → c < g ∧ ∃ x, x ∈ log ∧ ErasesAt w.key g x)
    (alive : ∀ c w, (c, Line.write w) ∈ log → ∀ v, w.after = some v → r.admits c v = true → w.live v = true)
    (forward : ∀ x y, x ∈ log → y ∈ log → x.1 < y.1 → start y = true → start x = true)
    (stops : ∀ x, x ∈ log → x.1 ≤ through → last x = false → Ends r log names maybe floor after through undone)
    {c : Nat} {w : Write K V} (mem : (c, Line.write w) ∈ log) (later : start (c, Line.write w) = false) (within : c ≤ through)
    (touched : touches (r.admits c) w = true) :
    (∃ p, p ∈ pages ∧ (c, Line.write w) ∈ p.rows) ∨
      (∃ g, g ∈ w.taken ∧ c < g ∧
        ((∃ p, p ∈ pages ∧ ∃ x, x ∈ p.rows ∧ ErasesAt w.key g x) ∨ (through < g ∧ ∃ p, p ∈ pages ∧ g ≤ p.head))) ∨
      Ends r log names maybe floor after through undone := by
  cases reached : last (c, Line.write w) with
  | false => exact Or.inr (Or.inr (stops _ mem within reached))
  | true =>
    obtain ⟨p, inside, gives⟩ := a_chain_leaves_no_gap chain _ mem later reached
    cases hides : w.hidden p.head with
    | false =>
      refine Or.inl ⟨p, inside, gives ?_⟩
      show (!w.hidden p.head && (toldOver (r.admits c) (r.whole c) w.event w.before).speaks) = true
      rw [hides, an_admitted_change_is_told (alive c w mem) touched]
      rfl
    | true =>
      unfold Write.hidden at hides
      obtain ⟨g, took, held⟩ := List.any_eq_true.1 hides
      obtain ⟨above, x, marker, erases⟩ := recorded c w g mem took
      have same := erases_at_its_version erases
      by_cases beyond : through < g
      · exact Or.inr (Or.inl ⟨g, took, above, Or.inr ⟨beyond, p, inside, of_decide_eq_true held⟩⟩)
      · have out : start x = false := by
          cases passed : start x with
          | false => rfl
          | true =>
            have before := forward _ _ mem marker (by rw [same]; exact above) passed
            rw [later] at before
            cases before
        cases there : last x with
        | false => exact Or.inr (Or.inr (stops _ marker (by rw [same]; exact Nat.le_of_not_lt beyond) there))
        | true =>
          obtain ⟨q, inside', gives'⟩ := a_chain_leaves_no_gap chain _ marker out there
          exact Or.inr (Or.inl ⟨g, took, above,
            Or.inl ⟨q, inside', x, gives' (an_erase_of_a_held_row_is_told mem above touched erases), erases⟩⟩)

/-- **A feed gives the sweep that ends an expired row**, to each selection that admitted the stored image. The sweep is a delete
at its own version, later than the expiry. -/
theorem a_feed_gives_the_sweep_of_an_admitted_row (chain : Pages r log start pages last)
    (recorded : ∀ c w g, (c, Line.write w) ∈ log → g ∈ w.taken → c < g ∧ ∃ x, x ∈ log ∧ ErasesAt w.key g x)
    (alive : ∀ c w, (c, Line.write w) ∈ log → ∀ v, w.after = some v → r.admits c v = true → w.live v = true)
    (forward : ∀ x y, x ∈ log → y ∈ log → x.1 < y.1 → start y = true → start x = true)
    (stops : ∀ x, x ∈ log → x.1 ≤ through → last x = false → Ends r log names maybe floor after through undone)
    {s : Nat} {key : K} {before : List V} {live : V → Bool} {taken : List Nat}
    (mem : (s, Line.write ⟨key, before, none, live, taken⟩) ∈ log)
    (later : start (s, Line.write ⟨key, before, none, live, taken⟩) = false) (within : s ≤ through)
    {v : V} (held : v ∈ before) (admitted : r.admits s v = true) :
    (∃ p, p ∈ pages ∧ (s, Line.write ⟨key, before, none, live, taken⟩) ∈ p.rows) ∨
      (∃ g, g ∈ taken ∧ s < g ∧
        ((∃ p, p ∈ pages ∧ ∃ x, x ∈ p.rows ∧ ErasesAt key g x) ∨ (through < g ∧ ∃ p, p ∈ pages ∧ g ≤ p.head))) ∨
      Ends r log names maybe floor after through undone := by
  have one : before.any (r.admits s) = true := List.any_eq_true.2 ⟨v, held, admitted⟩
  exact a_feed_gives_each_admitted_change chain recorded alive forward stops mem later within (by simp [touches, one])

/-- **A feed gives each definition and each drop**, or it ends. -/
theorem a_feed_gives_each_schema_change (chain : Pages r log start pages last)
    (stops : ∀ x, x ∈ log → x.1 ≤ through → last x = false → Ends r log names maybe floor after through undone)
    {c : Nat} {drops : Bool} (mem : (c, Line.schema drops) ∈ log) (later : start (c, Line.schema drops) = false)
    (within : c ≤ through) :
    (∃ p, p ∈ pages ∧ (c, Line.schema drops) ∈ p.rows) ∨ Ends r log names maybe floor after through undone := by
  cases reached : last (c, Line.schema drops) with
  | false => exact Or.inr (stops _ mem within reached)
  | true =>
    obtain ⟨p, inside, gives⟩ := a_chain_leaves_no_gap chain _ mem later reached
    exact Or.inl ⟨p, inside, gives rfl⟩

/-- Control: an erase of row 7 ends the feed of a reader of labels who never held it, and also a lane. The case cannot ask
that the reader held the row. -/
theorem an_erase_of_a_strange_row_can_end_a_feed :
    let log : List (Entry Nat Nat) := [(3, .marker 7)]
    let labels : Reader Nat := ⟨fun _ _ => false, fun _ => false⟩
    let every : Reader Nat := ⟨fun _ _ => true, fun _ => true⟩
    log.any (touchedBefore labels 3 7) = false ∧ log.any (touchedBefore every 3 7) = false ∧
      Ends labels log true (fun g => g = 3) 0 1 5 (fun _ _ => False) ∧
      Ends every log false (fun _ => False) 0 1 5 (fun _ _ => False) := by
  intro log labels every
  have there : ((3, Line.marker 7) : Entry Nat Nat) ∈ log := List.mem_cons_self
  exact ⟨rfl, rfl,
    .erase (g := 3) (key := 7) there (Or.inl rfl) (by decide) (by decide) (Or.inr ⟨rfl, by decide, rfl⟩),
    .erase (g := 3) (key := 7) there (Or.inl rfl) (by decide) (by decide) (Or.inl rfl)⟩

/-- A put of row 0 at version 1 that an erase at version 3 takes. -/
def erasedPut : Write Nat Nat := { key := 0, before := [], after := some 1, live := fun _ => true, taken := [3] }

/-- Control: a page of head 3 owes no event of the erased put, so the case of the marker cannot go. A page of head 2 gives it. -/
theorem an_erased_change_is_told_by_its_marker_alone :
    let log : List (Entry Nat Nat) := [(1, .write erasedPut), (3, .marker 0)]
    let every : Reader Nat := ⟨fun _ _ => true, fun _ => true⟩
    tells every log 2 (1, .write erasedPut) = true ∧ tells every log 3 (1, .write erasedPut) = false ∧
      tells every log 3 (3, .marker 0) = true := by
  decide

/-- Control: the closing alone tells of an erase that has named no row yet, and only where it took a row that the reader may
hold. Without it no page of head 3 says anything of the put. -/
theorem a_closing_tells_before_a_row_is_named :
    let every : Reader Nat := ⟨fun _ _ => true, fun _ => true⟩
    let log (rows : List Nat) : List (Entry Nat Nat) := [(1, .write erasedPut), (3, .closing rows)]
    tells every (log [0]) 3 (1, .write erasedPut) = false ∧ tells every (log [0]) 3 (3, .closing [0]) = true ∧
      tells every (log [1]) 3 (3, .closing [1]) = false := by
  decide

#print axioms a_chain_leaves_no_gap
#print axioms a_feed_gives_each_admitted_change
#print axioms no_erase_ends_the_feed_of_a_whole_reader
#print axioms a_feed_gives_the_sweep_of_an_admitted_row
#print axioms a_feed_gives_each_schema_change

end RTDB.Read.FeedAdmits
