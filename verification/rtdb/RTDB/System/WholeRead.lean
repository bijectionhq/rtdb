import RTDB.Read.WholeAnswer
import RTDB.System.CommittedRead

set_option autoImplicit false

/-!
# A whole read shows the committed rows of one cut, each once

`CommittedRead.a_read_of_acknowledged_records` speaks of one page. `WholeAnswer` speaks of the pages of one cursor over a
list that it takes as given. This file joins them. The list is what the history says at the cut (`IsCommitted`), and the
pages may come from different servers, at different instants of one execution, across crashes, writer replacements and
merges between them.

* `a_committed_page`: a page of such a read holds the committed rows between its two stops.
* `a_whole_read_of_acknowledged_records`: the pages of a finished cursor hold each committed row of the cut once, in
  order, and nothing else.
* `an_unfinished_read_is_a_prefix`: a cursor that stopped part of the way gave the first of those rows.

With `OneRun.one_run`, which gives each acknowledged record one position in the history, this is the promise of the
database: an accepted write is in the log once, and an answer is the fold of the log at one cut.

## The premises

| Premise | What supplies it |
| --- | --- |
| `ServedAt.cut` | All pages are read at one cut. A section cursor and a ranked cursor carry it and are refused at another. A row cursor carries none, because a sweep may read each page at a fresh cut. Its client names the cut of the first page. `WholeAnswer.a_resume_at_another_cut_is_not_whole` is what happens otherwise. |
| `ServedAt.shows` | The conclusion of `a_read_of_acknowledged_records`, with the erases that the read hides (`hide`). |
| `ServedAt.rows` | A page puts down the rows it resolved between its stops, and no other. |
| `ServedAt.reach`, `sorted` | The stops lie within what the page was asked for. Its rows are in the order of the answer. |
| `hide` is one function | Every page hides the same erases: no erase was marked between the first page and the last. An erase that was marked in between can take rows off the later pages, as `WholeAnswer.each_row_exactly_once` says with `gone`. |
-/

namespace RTDB.System.WholeRead

open RTDB.Read.VisibleWindow (Version show_)
open RTDB.Read.WholeAnswer (Divides Reads Row given)
open CommittedRead (committed judge told)

variable {Rec K V : Type} [DecidableEq K]

/-- What the history says that a row shows at a cut. -/
def says (undo : Rec → Option Nat) (writes : Rec → List (RTDB.Read.KeyLog.Write K V)) (f : Nat → Rec)
    (hide : K → Version V → Bool) (cut : Nat) (k : K) (t : Int) : Option (Version V) :=
  judge (hide k) (show_ (committed undo writes f k cut) t)

/-- `whole` lists the rows that the history shows at the cut. `matching` says which keys the read asks for and at which
instants their slices start. A row carries the version it shows. -/
def IsCommitted (undo : Rec → Option Nat) (writes : Rec → List (RTDB.Read.KeyLog.Write K V)) (f : Nat → Rec)
    (hide : K → Version V → Bool) (cut : Nat) (matching : K → Int → Prop) (whole : List (K × Int × Version V)) : Prop :=
  ∀ r, r ∈ whole ↔ matching r.1 r.2.1 ∧ says undo writes f hide cut r.1 r.2.1 = some r.2.2

/-- One page of the read, served by any node at any instant. -/
structure ServedAt (undo : Rec → Option Nat) (writes : Rec → List (RTDB.Read.KeyLog.Write K V)) (f : Nat → Rec)
    (hide : K → Version V → Bool) (cut : Nat) (matching : K → Int → Prop)
    (before : K × Int × Version V → K × Int × Version V → Prop) (start stop : K × Int × Version V → Bool)
    (rows : List (K × Int × Version V)) : Prop where
  made : ∃ (page : RTDB.Read.ServedPage.Page K V) (selected : K → Prop) (asked : Int → Prop),
    page.cut = cut ∧
    (∀ k t, selected k → asked t → told page hide k t = says undo writes f hide page.cut k t) ∧
    (∀ r, matching r.1 r.2.1 → (!start r && stop r) = true → selected r.1 ∧ asked r.2.1) ∧
    ∀ r, r ∈ rows ↔ matching r.1 r.2.1 ∧ (!start r && stop r) = true ∧ told page hide r.1 r.2.1 = some r.2.2
  sorted : rows.Pairwise before

/-- A page holds the committed rows between its two stops. -/
theorem a_committed_page {undo : Rec → Option Nat} {writes : Rec → List (RTDB.Read.KeyLog.Write K V)} {f : Nat → Rec}
    {hide : K → Version V → Bool} {cut : Nat} {matching : K → Int → Prop}
    {before : K × Int × Version V → K × Int × Version V → Prop} {start stop : K × Int × Version V → Bool}
    {whole rows : List (K × Int × Version V)}
    (page : ServedAt undo writes f hide cut matching before start stop rows)
    (fold : IsCommitted undo writes f hide cut matching whole)
    (asymmetric : ∀ a b, before a b → ¬ before b a) (ordered : whole.Pairwise before) :
    rows = whole.filter fun r => !start r && stop r := by
  obtain ⟨served, selected, asked, same, shows, reach, holds⟩ := page.made
  refine Logkeeper.PageCursor.same_rows asymmetric _ _ page.sorted (List.Pairwise.filter _ ordered) fun r => ?_
  have agree : matching r.1 r.2.1 → (!start r && stop r) = true →
      told served hide r.1 r.2.1 = says undo writes f hide cut r.1 r.2.1 := by
    intro matched between
    have inside := reach r matched between
    rw [shows r.1 r.2.1 inside.1 inside.2, same]
  constructor
  · intro member
    obtain ⟨matched, between, shown⟩ := (holds r).mp member
    exact List.mem_filter.mpr ⟨(fold r).mpr ⟨matched, (agree matched between).symm.trans shown⟩, between⟩
  · intro member
    obtain ⟨listed, between⟩ := List.mem_filter.mp member
    obtain ⟨matched, shown⟩ := (fold r).mp listed
    exact (holds r).mpr ⟨matched, between, (agree matched between).trans shown⟩

/-- The pages of one cursor: each starts where the one before it stopped. -/
inductive Walk (undo : Rec → Option Nat) (writes : Rec → List (RTDB.Read.KeyLog.Write K V)) (f : Nat → Rec)
    (hide : K → Version V → Bool) (cut : Nat) (matching : K → Int → Prop)
    (before : K × Int × Version V → K × Int × Version V → Prop) (whole : List (K × Int × Version V)) :
    (K × Int × Version V → Bool) → List (List (K × Int × Version V)) → (K × Int × Version V → Bool) → Prop
  | none (start : K × Int × Version V → Bool) : Walk undo writes f hide cut matching before whole start [] start
  | page {start stop last : K × Int × Version V → Bool} {rows : List (K × Int × Version V)}
      {rest : List (List (K × Int × Version V))}
      (served : ServedAt undo writes f hide cut matching before start stop rows)
      (divides : Divides whole stop) (onward : ∀ r, r ∈ whole → start r = true → stop r = true)
      (later : Walk undo writes f hide cut matching before whole stop rest last) :
      Walk undo writes f hide cut matching before whole start (rows :: rest) last

section
variable {undo : Rec → Option Nat} {writes : Rec → List (RTDB.Read.KeyLog.Write K V)} {f : Nat → Rec}
  {hide : K → Version V → Bool} {cut : Nat} {matching : K → Int → Prop}
  {before : K × Int × Version V → K × Int × Version V → Prop} {whole : List (K × Int × Version V)}
  {start last : K × Int × Version V → Bool} {pages : List (List (K × Int × Version V))}

/-- Such pages are the pages of `WholeAnswer`, with nothing erased between them. -/
theorem Walk.reads (walk : Walk undo writes f hide cut matching before whole start pages last)
    (fold : IsCommitted undo writes f hide cut matching whole)
    (asymmetric : ∀ a b, before a b → ¬ before b a) (ordered : whole.Pairwise before) :
    ∃ read, Reads whole start read last ∧ given read = pages.flatten ∧ ∀ p, p ∈ read → ∀ r, p.gone r = false := by
  induction walk with
  | none start => exact ⟨[], Reads.none start, rfl, fun _ member => absurd member List.not_mem_nil⟩
  | @page start stop last rows rest served divides onward _ found =>
    obtain ⟨read, reads, joined, kept⟩ := found
    have shown : rows = whole.filter fun r => (!start r && stop r) && !false :=
      (a_committed_page served fold asymmetric ordered).trans (List.filter_congr fun r _ => by simp)
    refine ⟨⟨stop, fun _ => false, rows⟩ :: read, Reads.page shown divides onward reads, ?_, fun p member r => ?_⟩
    · rw [RTDB.Read.WholeAnswer.given_cons, joined, List.flatten_cons]
    · rcases List.mem_cons.mp member with same | later
      · rw [same]
      · exact kept p later r

/-- **A whole read is the fold of the log at one cut.** The pages of a finished cursor hold the rows that the history
shows at the cut, in order. Each occurs once: a row is there exactly when the read asked for it and the history shows it. -/
theorem a_whole_read_of_acknowledged_records
    (walk : Walk undo writes f hide cut matching before whole (fun _ => false) pages (fun _ => true))
    (fold : IsCommitted undo writes f hide cut matching whole)
    (asymmetric : ∀ a b, before a b → ¬ before b a) (ordered : whole.Pairwise before) :
    pages.flatten = whole ∧ pages.flatten.Nodup ∧
      ∀ r, r ∈ pages.flatten ↔ matching r.1 r.2.1 ∧ says undo writes f hide cut r.1 r.2.1 = some r.2.2 := by
  obtain ⟨read, reads, joined, kept⟩ := walk.reads fold asymmetric ordered
  have same : pages.flatten = whole :=
    joined.symm.trans (RTDB.Read.WholeAnswer.a_finished_cursor_is_the_whole_answer reads kept)
  refine ⟨same, ?_, fun r => ?_⟩
  · rw [same]
    refine List.Pairwise.imp ?_ ordered
    intro a b apart equal
    subst equal
    exact asymmetric _ _ apart apart
  · rw [same]
    exact fold r

/-- A cursor that stopped part of the way gave the first rows of the cut. -/
theorem an_unfinished_read_is_a_prefix
    (walk : Walk undo writes f hide cut matching before whole (fun _ => false) pages last)
    (fold : IsCommitted undo writes f hide cut matching whole)
    (asymmetric : ∀ a b, before a b → ¬ before b a) (ordered : whole.Pairwise before) :
    ∃ rest, pages.flatten ++ rest = whole := by
  obtain ⟨read, reads, joined, kept⟩ := walk.reads fold asymmetric ordered
  rw [← joined]
  exact RTDB.Read.WholeAnswer.an_unfinished_cursor_is_a_prefix reads kept

end

#print axioms a_whole_read_of_acknowledged_records
#print axioms an_unfinished_read_is_a_prefix

end RTDB.System.WholeRead
