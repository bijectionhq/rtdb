import RTDB.Read.FeedTold

set_option autoImplicit false

/-!
# RTDB.Read.FeedAdmits

See spec/read.allium.

A maintained view reads a feed and has to hear of each change that can move it. This file is the one law that it needs.

* `a_feed_gives_each_admitted_change`: take each put and delete between the cursor and `through` that writes an image which the
  selection admits, or replaces one. The pages give its event. Two cases are left, and the theorem names them. An erase took an
  image of the event before the page was served: then the pages give the marker of that erase, which names the row, or the
  marker lies past `through`. Or the feed ends, for one of the causes of `Ends`.
* `a_feed_gives_each_schema_change`: the same for a definition and a drop. A drop takes each row of its table, and no event of
  a row says so.
* `a_chain_leaves_no_gap`: a page starts where the one before it stopped. A stop can lie within a commit.

`Read.FeedTold.fed` says it of one page of whole commits, for a commit that moves an answer, where no erase hides an image.
Here a commit counts also where its events cancel out, pages divide a commit, and each page has its own head.
`Read.FeedCopy` says what a reader then holds.

## What stays an assumption

| Premise | Where it comes from |
| --- | --- |
| `holds` of a page | It is what the search for the touches owes (`collect_touches`), and it is an inclusion: a page can give more. Read: `feed_range_histories` reads each file, live batch and cold run that can hold a version of the window, and `feed_signed_histories` leaves out only rows for which no signed address of the window stands. `project_row_touches` gives each event of a history that lies in the window, with every image that it replaced. Verus `window_events` (`oldest_first`) has it of one history, and `FeedPage.a_page_gives_each_stored_version` joins the histories. |
| the stop of a page | Read: the next cursor is the last event that the page gives, or its last version, and `request.retains_event` starts the next page after it. |
| `recorded` | As in `Read.FeedCopy`. An erase that closes a unit and leaves its rows to later entries hides them before a marker exists, and there the law is silent until those entries come. |
| `stops` | A reader who asks on gets to `through` or an answer that ends the feed. That an answer has no other cause than one of `Ends` is read. A refused request, such as a projection that the definition does not admit, is no answer of a feed. |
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

variable [DecidableEq K]

/-- An earlier event of the row that the reader may hold an image of. -/
def touchedBefore (r : Reader V) (g : Nat) (key : K) : Entry K V → Bool
  | (c, .write w) => decide (c < g) && decide (w.key = key) && touches (r.admits c) w
  | _ => false

/-- What a page of head `n` has to give. Of an event over an erased image it owes nothing, and the marker takes its place. -/
def tells (r : Reader V) (log : List (Entry K V)) (n : Nat) : Entry K V → Bool
  | (c, .write w) => !w.hidden n && (toldOver (r.admits c) (r.whole c) w.event w.before).speaks
  | (g, .marker key) => log.any (touchedBefore r g key)
  | (_, .schema _) => true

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

/-- Why a feed from the version `after` can end before `through`. `floor` is the first version that a cursor can still stand
at (`FeedPage.expired`), and `undone` names the restores by their cap and marker. -/
inductive Ends (log : List (Entry K V)) (floor after through : Nat) (undone : Nat → Nat → Prop) : Prop where
  | expired (old : after < floor)
  | erase {g : Nat} {key : K} (there : (g, Line.marker key) ∈ log) (later : after ≤ g) (within : g ≤ through)
  | drop {d : Nat} (there : (d, Line.schema true) ∈ log) (later : after ≤ d) (within : d ≤ through)
  | restore {cap marker : Nat} (there : undone cap marker) (crossed : ¬ FeedPage.clear after through cap marker)

variable {floor after through : Nat} {undone : Nat → Nat → Prop}

/-- **A feed gives each change that the selection admits before it or after it**, or the marker of the erase that took an
image of the change, or it ends. -/
theorem a_feed_gives_each_admitted_change (chain : Pages r log start pages last)
    (recorded : ∀ c w g, (c, Line.write w) ∈ log → g ∈ w.taken → c < g ∧ (g, Line.marker w.key) ∈ log)
    (alive : ∀ c w, (c, Line.write w) ∈ log → ∀ v, w.after = some v → r.admits c v = true → w.live v = true)
    (forward : ∀ x y, x ∈ log → y ∈ log → x.1 < y.1 → start y = true → start x = true)
    (stops : ∀ x, x ∈ log → x.1 ≤ through → last x = false → Ends log floor after through undone)
    {c : Nat} {w : Write K V} (mem : (c, Line.write w) ∈ log) (later : start (c, Line.write w) = false) (within : c ≤ through)
    (touched : touches (r.admits c) w = true) :
    (∃ p, p ∈ pages ∧ (c, Line.write w) ∈ p.rows) ∨
      (∃ g, g ∈ w.taken ∧ c < g ∧
        ((∃ p, p ∈ pages ∧ (g, Line.marker w.key) ∈ p.rows) ∨ (through < g ∧ ∃ p, p ∈ pages ∧ g ≤ p.head))) ∨
      Ends log floor after through undone := by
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
      obtain ⟨above, marker⟩ := recorded c w g mem took
      by_cases beyond : through < g
      · exact Or.inr (Or.inl ⟨g, took, above, Or.inr ⟨beyond, p, inside, of_decide_eq_true held⟩⟩)
      · have out : start (g, Line.marker w.key) = false := by
          cases passed : start (g, Line.marker w.key) with
          | false => rfl
          | true =>
            have before := forward _ _ mem marker above passed
            rw [later] at before
            cases before
        cases there : last (g, Line.marker w.key) with
        | false => exact Or.inr (Or.inr (stops _ marker (Nat.le_of_not_lt beyond) there))
        | true =>
          obtain ⟨q, inside', gives'⟩ := a_chain_leaves_no_gap chain _ marker out there
          refine Or.inr (Or.inl ⟨g, took, above, Or.inl ⟨q, inside', gives' ?_⟩⟩)
          show log.any (touchedBefore r g w.key) = true
          exact List.any_eq_true.2 ⟨_, mem, by simp [touchedBefore, above, touched]⟩

/-- **A feed gives each definition and each drop**, or it ends. -/
theorem a_feed_gives_each_schema_change (chain : Pages r log start pages last)
    (stops : ∀ x, x ∈ log → x.1 ≤ through → last x = false → Ends log floor after through undone)
    {c : Nat} {drops : Bool} (mem : (c, Line.schema drops) ∈ log) (later : start (c, Line.schema drops) = false)
    (within : c ≤ through) :
    (∃ p, p ∈ pages ∧ (c, Line.schema drops) ∈ p.rows) ∨ Ends log floor after through undone := by
  cases reached : last (c, Line.schema drops) with
  | false => exact Or.inr (stops _ mem within reached)
  | true =>
    obtain ⟨p, inside, gives⟩ := a_chain_leaves_no_gap chain _ mem later reached
    exact Or.inl ⟨p, inside, gives rfl⟩

/-- A put of row 0 at version 1 that an erase at version 3 takes. -/
def erasedPut : Write Nat Nat := { key := 0, before := [], after := some 1, live := fun _ => true, taken := [3] }

/-- Control: a page of head 3 owes no event of the erased put, so the case of the marker cannot go. A page of head 2 gives it. -/
theorem an_erased_change_is_told_by_its_marker_alone :
    let log : List (Entry Nat Nat) := [(1, .write erasedPut), (3, .marker 0)]
    let every : Reader Nat := ⟨fun _ _ => true, fun _ => true⟩
    tells every log 2 (1, .write erasedPut) = true ∧ tells every log 3 (1, .write erasedPut) = false ∧
      tells every log 3 (3, .marker 0) = true := by
  decide

#print axioms a_chain_leaves_no_gap
#print axioms a_feed_gives_each_admitted_change
#print axioms a_feed_gives_each_schema_change

end RTDB.Read.FeedAdmits
