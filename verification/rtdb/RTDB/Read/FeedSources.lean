import Std

set_option autoImplicit false

/-!
# RTDB.Read.FeedSources

See spec/read.allium.

What the search for the touches of a feed page reads (`collect_touches`). `Read.FeedAdmits` needs that each stored event which a
page owes is among them. The events of a table lie in several sources, and a read leaves most of them out.

* `a_source_gives_each_wanted_event`: a source that is read or left out gives exactly its wanted events, because it is left out
  only where its bound holds no wanted event.
* `the_sources_give_each_wanted_event`: so do all sources together.
* `a_row_with_a_readable_put_brings_its_history`: a range is read twice. The first pass finds the rows with a readable put in the
  range, and the second reads each event of these rows. So a delete, which has no key, comes with its row.
* `a_row_that_is_left_out_has_no_readable_put`: what the two passes miss. An erase took every put of such a row, and a page tells of
  the erase and not of the event.

## The sources and their bounds

| Source | Left out by | The bound |
| --- | --- | --- |
| a live batch, an overlay | never. A lookup by key or by row replaces the walk | the key directory of the batch, for at most 8 rows of a range |
| a closed file | `leaves_out`, which has a Verus contract | its partition of the row ids, its least and greatest row id, and what earlier reads found |
| a cold run | its manifest and its entry (`matching_cold_tries`) | the times of the run up to those of the head, its partition, and its least and greatest row id |
| a page of a file | the page directory, and the blocks of its row ids | the row ids below each branch (`page_walk::walk`, Verus) |
| a page, in the first pass alone | `retain_feed_keys` | the least and greatest key of its puts. A page without this statistic is read. |

A history reader has no floor of time (`Reader::history` clears `at_head`), so no file is left out for its date.
A feed refuses a file that has no page directory.

## What stays an assumption

| Premise | Where it comes from |
| --- | --- |
| `Block.within` for row ids | The bound holds each id that the builder is given: Verus `iid_bounds`, `a_file_records_every_row`, `a_branch_hides_no_row`. Read: the builder is given the id of each row of the page. |
| `Block.within` for keys | The bound encloses each key that is added to it, and a range that holds the key meets it: Verus `primary_walk`, `a_page_encloses_its_keys`, `a_key_in_range_keeps_its_page`. Read: the statistics add the key of each put. |
| `Block.within` for the times of a cold run | Read: the manifest of a run covers the times of its events. |
| the stored bytes | A file is checked against its digest and not against its rows, so a file that a faulty writer made is taken as it is. |
| the sources are all | Read: `iter_segments`, the live files of the catalog and the cold archive hold each event of the table that the head holds. `FeedReader::open` refuses a head whose listing of the table is not loaded. |
| the signed page | Read: where every signed address of the window is held and no erase lies in it, `Nomination::signed` takes the rows that these addresses name in place of the first pass. |
-/

namespace RTDB.Read.FeedSources

variable {E I : Type}

/-- A source or a page: its events, and a bound that holds for each of them. -/
structure Block (E : Type) where
  rows : List E
  bound : E → Bool
  within : ∀ e, e ∈ rows → bound e = true

/-- One block, as a read that wants some events takes it. -/
inductive Reads (wants : E → Bool) (b : Block E) : List E → Prop where
  | skipped (misses : ∀ e, b.bound e = true → wants e = false) : Reads wants b []
  | read : Reads wants b (b.rows.filter wants)

/-- **A source gives each wanted event that it holds, and nothing else**, also where it is left out. -/
theorem a_source_gives_each_wanted_event {wants : E → Bool} {b : Block E} {out : List E} (reads : Reads wants b out) (e : E) :
    e ∈ out ↔ e ∈ b.rows ∧ wants e = true := by
  cases reads with
  | skipped misses =>
    constructor
    · intro mem
      exact absurd mem List.not_mem_nil
    · intro ⟨held, wanted⟩
      rw [misses e (b.within e held)] at wanted
      cases wanted
  | read => exact List.mem_filter

/-- All sources of a table, each read or left out. -/
inductive Gathers (wants : E → Bool) : List (Block E) → List E → Prop where
  | none : Gathers wants [] []
  | source {b : Block E} {rest : List (Block E)} {out more : List E} (reads : Reads wants b out)
      (later : Gathers wants rest more) : Gathers wants (b :: rest) (out ++ more)

/-- The table holds this event. -/
def Stored (blocks : List (Block E)) (e : E) : Prop := ∃ b, b ∈ blocks ∧ e ∈ b.rows

/-- **The sources together give each wanted event of the table, and nothing else.** -/
theorem the_sources_give_each_wanted_event {wants : E → Bool} {blocks : List (Block E)} {out : List E}
    (gathered : Gathers wants blocks out) (e : E) : e ∈ out ↔ Stored blocks e ∧ wants e = true := by
  induction gathered with
  | none =>
    constructor
    · intro mem
      exact absurd mem List.not_mem_nil
    · intro ⟨⟨_, mem, _⟩, _⟩
      exact absurd mem List.not_mem_nil
  | @source b rest out more reads later ih =>
    rw [List.mem_append, a_source_gives_each_wanted_event reads e, ih]
    constructor
    · intro either
      rcases either with ⟨held, wanted⟩ | ⟨⟨other, among, held⟩, wanted⟩
      · exact ⟨⟨b, List.mem_cons_self, held⟩, wanted⟩
      · exact ⟨⟨other, List.mem_cons_of_mem _ among, held⟩, wanted⟩
    · intro ⟨⟨other, among, held⟩, wanted⟩
      rcases List.mem_cons.1 among with same | after
      · subst same
        exact Or.inl ⟨held, wanted⟩
      · exact Or.inr ⟨⟨other, after, held⟩, wanted⟩

/-! ## A range is read twice -/

variable [DecidableEq I]

/-- The events of the rows that the first pass found. -/
def ofRows (row : E → I) (found : List E) (e : E) : Bool := found.any fun p => decide (row p = row e)

/-- **A row with a readable put in the range brings each of its events**, puts and deletes, inside the window and before it. -/
theorem a_row_with_a_readable_put_brings_its_history {row : E → I} {put : E → Bool} {blocks : List (Block E)}
    {found histories : List E} (first : Gathers put blocks found) (second : Gathers (ofRows row found) blocks histories)
    {p e : E} (stored : Stored blocks p) (readable : put p = true) (held : Stored blocks e) (same : row p = row e) :
    e ∈ histories :=
  (the_sources_give_each_wanted_event second e).2
    ⟨held, List.any_eq_true.2 ⟨p, (the_sources_give_each_wanted_event first p).2 ⟨stored, readable⟩, decide_eq_true same⟩⟩

/-- **A row that both passes leave out has no readable put in the range.** -/
theorem a_row_that_is_left_out_has_no_readable_put {row : E → I} {put : E → Bool} {blocks : List (Block E)}
    {found histories : List E} (first : Gathers put blocks found) (second : Gathers (ofRows row found) blocks histories)
    {e : E} (held : Stored blocks e) (missing : e ∉ histories) :
    ∀ p, Stored blocks p → row p = row e → put p = false := by
  intro p stored same
  cases readable : put p with
  | false => rfl
  | true => exact absurd (a_row_with_a_readable_put_brings_its_history first second stored readable held same) missing

/-- Control: a source whose bound leaves out one of its own events can be skipped with a wanted event in it, so
`Block.within` cannot go. -/
theorem a_bound_that_misses_a_row_loses_it :
    ∃ (rows : List Nat) (bound wants : Nat → Bool), (∀ e, bound e = true → wants e = false) ∧ ∃ e, e ∈ rows ∧ wants e = true :=
  ⟨[7], fun e => decide (e < 7), fun e => decide (e = 7), fun e inside => by
    have small : e < 7 := of_decide_eq_true inside
    exact decide_eq_false (by omega), 7, List.mem_cons_self, rfl⟩

#print axioms a_source_gives_each_wanted_event
#print axioms the_sources_give_each_wanted_event
#print axioms a_row_with_a_readable_put_brings_its_history
#print axioms a_row_that_is_left_out_has_no_readable_put

end RTDB.Read.FeedSources
