import RTDB.Read.FileReach
import RTDB.Query.Relational

set_option autoImplicit false

/-!
# RTDB.Read.Answer

The answer a read owes, and that each physical read gives it.

A read at valid time `valid` and cut `cut` with predicate `p` owes the events the table shows there whose predicate
is true (`Owed`): the three-valued `WHERE` of `Relational.select` over the current events (`owed_is_select`). Each
physical path gives exactly that answer:

* `point_answers`: a point read, a range read or a count at the head (`FileReach.point_reads_the_row`);
* `scan_answers`: a scan whose pages `select_pages` chose (`FileReach.select_pages_reads_the_row`);
* `index_answers`: an index read, whose sections nominate the entities it resolves (`FileReach.index_reads_the_row`);
  an ordered range nominates by `range_admits`, the range filter of `Relational.index_scan_exact`;
* `filtered_scan_answers`, `filtered_index_answers`: the two reads with the filter that runs over what they resolve,
  stage by stage and group by group, hand on exactly the owed events (`filtered_is_where`).

This is the statement the storage layer of Bijection's spine cites for the read verb: a kernel read answered through
RTDB is `Owed` for the table at the read's frame, whichever path RTDB takes.
-/

namespace RTDB.Read.Answer

open RTDB.Read.FileReach
open RTDB.Query.Relational

/-- The answer a read owes: the events the table shows at `valid` and `cut` whose predicate is true. -/
def Owed (files : List File) (p : Event → Truth) (valid cut : Int) (e : Event) : Prop :=
  Current (rowsOf files) e valid cut ∧ admits (p e) = true

theorem mem_select {Row : Type} (p : Row → Truth) (rows : List Row) (r : Row) :
    r ∈ select p rows ↔ r ∈ rows ∧ admits (p r) = true := by
  unfold select
  exact List.mem_filter

/-- Over a list holding exactly the current events, the owed answer is the three-valued `WHERE`. -/
theorem owed_is_select {files : List File} {valid cut : Int} (p : Event → Truth) (current : List Event)
    (exactly : ∀ e, e ∈ current ↔ Current (rowsOf files) e valid cut) (e : Event) :
    Owed files p valid cut e ↔ e ∈ select p current := by
  rw [mem_select, exactly e] <;> exact Iff.rfl

/-- **Point reads, range reads and counts** give the owed answer for the entity they ask. -/
theorem point_answers {files opened : List File} {top floor valid cut : Int} {iid : Nat} (p : Event → Truth)
    (described : ∀ f ∈ files, Described (rowsOf files) top f)
    (sub : ∀ f ∈ opened, f ∈ files)
    (opens : ∀ f ∈ files, (∃ e ∈ f.rows, e.iid = iid) → PointOpens f floor iid → f ∈ opened)
    (before : cut < top) (fromValid : floor ≤ valid) (fromCut : floor ≤ cut)
    (e : Event) (asked : e.iid = iid) :
    Owed opened p valid cut e ↔ Owed files p valid cut e := by
  have same := point_reads_the_row described sub opens before fromValid fromCut asked
  unfold Owed
  exact ⟨fun h => ⟨same.mp h.1, h.2⟩, fun h => ⟨same.mpr h.1, h.2⟩⟩

/-- **Scans** whose pages `select_pages` chose give the owed answer. -/
theorem scan_answers {files opened : List File} {top lo hi since till valid cut oldest : Int}
    {content : File → Prop} {stale : Bool} (p : Event → Truth)
    (described : ∀ f ∈ files, Described (rowsOf files) top f)
    (sub : ∀ f ∈ opened, f ∈ files)
    (sound : ∀ f ∈ files, ∀ e ∈ f.rows, admits (p e) = true → content f)
    (least : ∀ m ∈ files, Shows m lo hi since till → content m → oldest ≤ m.startFrom)
    (decides : ∀ f ∈ files, Shows f lo hi since till → (content f ∨ Supersedes f.startTo oldest stale) → f ∈ opened)
    (fresh : ¬ stale = true → ∀ f ∈ opened, Shows f lo hi since till ∨ till ≤ f.startFrom)
    (ordered : ∀ a ∈ rowsOf files, ∀ b ∈ rowsOf files, a.iid = b.iid → a.start < b.start → a.order < b.order)
    (before : cut < top) (valids : lo ≤ valid ∧ valid < hi) (cuts : since ≤ cut ∧ cut < till) (e : Event) :
    Owed opened p valid cut e ↔ Owed files p valid cut e := by
  unfold Owed
  constructor
  · intro h
    exact ⟨(select_pages_reads_the_row (wanted := fun x => admits (p x) = true) described sub sound least decides
      fresh ordered before valids cuts h.2).mp h.1, h.2⟩
  · intro h
    exact ⟨(select_pages_reads_the_row (wanted := fun x => admits (p x) = true) described sub sound least decides
      fresh ordered before valids cuts h.2).mpr h.1, h.2⟩

/-- **Index reads** give the owed answer: every entity the table shows with a true predicate is nominated and
resolved. -/
theorem index_answers {files : List File} {opened : Nat → List File} {nominated : Nat → Prop}
    {top floor valid cut : Int} (p : Event → Truth)
    (described : ∀ f ∈ files, Described (rowsOf files) top f)
    (sub : ∀ iid, ∀ f ∈ opened iid, f ∈ files)
    (opens : ∀ iid, ∀ f ∈ files, (∃ e ∈ f.rows, e.iid = iid) → PointOpens f floor iid → f ∈ opened iid)
    (nominates : ∀ f ∈ files, ∀ e ∈ f.rows, admits (p e) = true → nominated e.iid)
    (before : cut < top) (fromValid : floor ≤ valid) (fromCut : floor ≤ cut) (e : Event) :
    (nominated e.iid ∧ Owed (opened e.iid) p valid cut e) ↔ Owed files p valid cut e := by
  unfold Owed
  exact index_reads_the_row (wanted := fun x => admits (p x) = true) described sub opens nominates before fromValid
    fromCut e

/-- An ordered range admits a row exactly when the comparison it answers is true (`index_scan_exact`, row by row),
so a section's range nominates every row the predicate admits. -/
theorem range_admits {α Row : Type} (order : α → α → Ordering) (op : Comparison) (bound : α)
    (value : Row → Option α) (inRange : Option α → Bool) (exactly : ∀ v, inRange (some v) = op.holds (order v bound))
    (absent : inRange none = false) (r : Row) :
    inRange (value r) = admits (compared order op (value r) (some bound)) := by
  cases h : value r <;> simp [compared, admits, exactly, absent]

/-! ## A scan and an index read with a filter, from the page to the answer

A physical read resolves the current events in groups, and a filter then runs its stages over each group. A stage keeps
the rows whose truth is true: Verus `truth_rows` gives each row of a page its own truth, and link `three_valued` makes the
bit that it keeps `admits`. A page that the scan passes over is the premise `sound`, by Verus `page_skip`. -/

section Filtered

variable {Row : Type}

/-- What a filter hands on: of each group, in order, the rows that every stage keeps. -/
def filtered (stages : List (Row → Truth)) (groups : List (List Row)) : List Row :=
  groups.flatMap fun group => stages.foldl (fun rows stage => select stage rows) group

/-- The predicate that the stages stand for: their conjunction. -/
def meant (stages : List (Row → Truth)) (r : Row) : Truth := conjAll (stages.map fun stage => stage r)

theorem meant_cons (stage : Row → Truth) (rest : List (Row → Truth)) :
    meant (stage :: rest) = fun r => conj (stage r) (meant rest r) :=
  funext fun r => conjAll_cons (stage r) (rest.map fun stage => stage r)

/-- A row whose predicate is true passes every stage. -/
theorem meant_admits (stages : List (Row → Truth)) (r : Row) (kept : admits (meant stages r) = true) :
    ∀ stage ∈ stages, admits (stage r) = true := by
  induction stages with
  | nil =>
    intro stage found
    cases found
  | cons first rest ih =>
    rw [meant_cons] at kept
    have both : (admits (first r) && admits (meant rest r)) = true := (admits_conj _ _).symm.trans kept
    rw [Bool.and_eq_true] at both
    intro stage found
    cases found with
    | head => exact both.1
    | tail _ later => exact ih both.2 stage later

/-- Stages that run one after another keep the rows of their conjunction. -/
theorem stages_in_turn (stages : List (Row → Truth)) (rows : List Row) :
    stages.foldl (fun rows stage => select stage rows) rows = select (meant stages) rows := by
  induction stages generalizing rows with
  | nil =>
    have whole : select (meant []) rows = rows := List.filter_eq_self.mpr fun _ _ => rfl
    exact whole.symm
  | cons stage rest ih =>
    rw [meant_cons, select_conj]
    exact ih (select stage rows)

/-- **A filter over groups** is the `WHERE` of its stages over all the rows, in their order. -/
theorem filtered_is_where (stages : List (Row → Truth)) (groups : List (List Row)) :
    filtered stages groups = select (meant stages) groups.flatten := by
  induction groups with
  | nil => rfl
  | cons group rest ih =>
    rw [List.flatten_cons, select_append, ← ih, ← stages_in_turn stages group]
    rfl

end Filtered

/-- **A scan with a filter** hands on exactly the owed events. `shown` is the resolution of the opened files
(`FileReach`), and the other premises are those of `scan_answers`. -/
theorem filtered_scan_answers {files opened : List File} {top lo hi since till valid cut oldest : Int}
    {content : File → Prop} {stale : Bool} (stages : List (Event → Truth)) (groups : List (List Event))
    (described : ∀ f ∈ files, Described (rowsOf files) top f)
    (sub : ∀ f ∈ opened, f ∈ files)
    (sound : ∀ f ∈ files, ∀ e ∈ f.rows, admits (meant stages e) = true → content f)
    (least : ∀ m ∈ files, Shows m lo hi since till → content m → oldest ≤ m.startFrom)
    (decides : ∀ f ∈ files, Shows f lo hi since till → (content f ∨ Supersedes f.startTo oldest stale) → f ∈ opened)
    (fresh : ¬ stale = true → ∀ f ∈ opened, Shows f lo hi since till ∨ till ≤ f.startFrom)
    (ordered : ∀ a ∈ rowsOf files, ∀ b ∈ rowsOf files, a.iid = b.iid → a.start < b.start → a.order < b.order)
    (before : cut < top) (valids : lo ≤ valid ∧ valid < hi) (cuts : since ≤ cut ∧ cut < till)
    (shown : ∀ e, e ∈ groups.flatten ↔ Current (rowsOf opened) e valid cut) (e : Event) :
    e ∈ filtered stages groups ↔ Owed files (meant stages) valid cut e := by
  rw [filtered_is_where]
  exact (owed_is_select (meant stages) groups.flatten shown e).symm.trans
    (scan_answers (meant stages) described sub sound least decides fresh ordered before valids cuts e)

/-- **An ordered index read with a filter** hands on exactly the owed events. The index answers one stage, a comparison
of a column with a bound; the filter runs every stage again over the rows that the nominated entities show. So the range
may hold more than the comparison admits, and never less (`reaches`). -/
theorem filtered_index_answers {α : Type} (order : α → α → Ordering) (op : Comparison) (bound : α)
    (value : Event → Option α) {files : List File} {opened : Nat → List File} {nominated : Nat → Prop}
    {top floor valid cut : Int} (stages : List (Event → Truth)) (groups : List (List Event))
    (answered : (fun e => compared order op (value e) (some bound)) ∈ stages)
    (reaches : ∀ f ∈ files, ∀ e ∈ f.rows, admits (compared order op (value e) (some bound)) = true → nominated e.iid)
    (described : ∀ f ∈ files, Described (rowsOf files) top f)
    (sub : ∀ iid, ∀ f ∈ opened iid, f ∈ files)
    (opens : ∀ iid, ∀ f ∈ files, (∃ e ∈ f.rows, e.iid = iid) → PointOpens f floor iid → f ∈ opened iid)
    (before : cut < top) (fromValid : floor ≤ valid) (fromCut : floor ≤ cut)
    (shown : ∀ e, e ∈ groups.flatten ↔ nominated e.iid ∧ Current (rowsOf (opened e.iid)) e valid cut) (e : Event) :
    e ∈ filtered stages groups ↔ Owed files (meant stages) valid cut e := by
  have nominates : ∀ f ∈ files, ∀ e ∈ f.rows, admits (meant stages e) = true → nominated e.iid :=
    fun f found e row kept => reaches f found e row (meant_admits stages e kept _ answered)
  rw [filtered_is_where, mem_select, shown e, and_assoc]
  exact index_answers (meant stages) described sub opens nominates before fromValid fromCut e

end RTDB.Read.Answer
