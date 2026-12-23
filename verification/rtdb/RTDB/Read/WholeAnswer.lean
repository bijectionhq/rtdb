import Logkeeper.PageCursor
import RTDB.Query.LimitOpen
import RTDB.Read.ServedPage

set_option autoImplicit false

/-!
# RTDB.Read.WholeAnswer

A whole answer: over all pages of one cursor at one cut, each matching row appears exactly once and none is missing.

`whole` is the unbounded answer at the cut, in its order. A stop says which rows lie at or before it, and `Divides` says
that it splits the answer in two. Each page starts after one stop and says where the next one starts. The laws of the
pages give the premises:

* A page answers the rows between its two stops (Verus `ordered_selection`, `every_chain_of_pages_is_one_read`;
  `primary_walk`, `some_page_delivers_each_slice` and `no_two_pages_deliver_a_slice`).
* A page that names no stop ends the answer (Verus `primary_walk`, `a_page_without_a_continuation_is_the_last`).
* `a_page_from_any_node`: a page that another node serves, or the same node after a merge, holds the same rows, because
  both are the log's fold at the cut (`ServedPage.served_page_is_the_fold`).

`gone` are the rows that an erase had removed when a page was served. An erase masks its rows at every cut, so a page may
omit a row that an earlier page would have shown. No row is shown twice for it, and no other row is lost.

`pages_join` is `Logkeeper.PageCursor.pages_join` for a cursor that is a stop, whose unbounded read is the rows not yet at
or before it. `reads_are_a_chain` shows that `Reads` with nothing erased is a `PageCursor.Chain`.
-/

namespace RTDB.Read.WholeAnswer

open RTDB.Read.VisibleWindow RTDB.Read.ServedPage

section Pages

variable {R : Type}

/-- The rows at or before a stop come first. -/
def Divides (whole : List R) (stop : R → Bool) : Prop :=
  whole.Pairwise fun a b => stop b = true → stop a = true

/-- One page: where it says the next one starts, the rows an erase had removed by then, and the rows it answers. -/
structure Page (R : Type) where
  stop : R → Bool
  gone : R → Bool
  rows : List R

/-- The rows a client was given, in the order of its pages. -/
def given (pages : List (Page R)) : List R := pages.flatMap Page.rows

theorem given_cons (p : Page R) (rest : List (Page R)) : given (p :: rest) = p.rows ++ given rest := by
  simp [given]

/-- The pages of one cursor over `whole`, from one stop to another. Each page starts where the one before it stopped. -/
inductive Reads (whole : List R) : (R → Bool) → List (Page R) → (R → Bool) → Prop
  | none (start : R → Bool) : Reads whole start [] start
  | page {start last : R → Bool} {p : Page R} {rest : List (Page R)}
      (rows : p.rows = whole.filter fun r => (!start r && p.stop r) && !p.gone r)
      (divides : Divides whole p.stop)
      (onward : ∀ r, r ∈ whole → start r = true → p.stop r = true)
      (later : Reads whole p.stop rest last) : Reads whole start (p :: rest) last

theorem filter_none {l : List R} {p : R → Bool} (none : ∀ r, r ∈ l → p r = false) : l.filter p = [] :=
  List.filter_eq_nil_iff.mpr fun r member taken => by
    rw [none r member] at taken
    exact Bool.noConfusion taken

theorem stricter (p q : R → Bool) (l : List R) : (l.filter fun r => p r && q r).Sublist (l.filter p) := by
  have twice : (l.filter fun r => p r && q r) = (l.filter p).filter q := by
    simp [List.filter_filter, Bool.and_comm]
  rw [twice]
  exact List.filter_sublist

/-- What lies between two stops, followed by what lies between the second and a third, is what lies between the outer
two. -/
theorem between_joins {a b c : R → Bool} : ∀ {l : List R}, Divides l b →
    (∀ r, r ∈ l → a r = true → b r = true) → (∀ r, r ∈ l → b r = true → c r = true) →
    (l.filter fun r => !a r && b r) ++ (l.filter fun r => !b r && c r) = l.filter fun r => !a r && c r
  | [], _, _, _ => rfl
  | x :: rest, divides, first, second => by
    have parts : (∀ r, r ∈ rest → b r = true → b x = true) ∧ Divides rest b := List.pairwise_cons.mp divides
    cases stopped : b x with
    | true =>
      have joined := between_joins (a := a) (c := c) parts.2 (fun r member => first r (List.mem_cons_of_mem _ member))
        (fun r member => second r (List.mem_cons_of_mem _ member))
      have reached : c x = true := second x List.mem_cons_self stopped
      cases already : a x with
      | true => simpa [List.filter_cons, stopped, already] using joined
      | false => simpa [List.filter_cons, stopped, already, reached] using joined
    | false =>
      have beyond : ∀ r, r ∈ x :: rest → b r = false := fun r member => by
        rcases List.mem_cons.mp member with same | later
        · rw [same]
          exact stopped
        · cases held : b r with
          | false => rfl
          | true =>
            have earlier := parts.1 r later held
            rw [stopped] at earlier
            exact Bool.noConfusion earlier
      have unread : ∀ r, r ∈ x :: rest → a r = false := fun r member => by
        cases held : a r with
        | false => rfl
        | true =>
          have passed := first r member held
          rw [beyond r member] at passed
          exact Bool.noConfusion passed
      have nothing : ((x :: rest).filter fun r => !a r && b r) = [] :=
        filter_none fun r member => by simp [beyond r member]
      rw [nothing, List.nil_append]
      exact List.filter_congr fun r member => by simp [beyond r member, unread r member]

/-- The pages never go back: what lies before the first stop lies before the last. -/
theorem reads_go_on {whole : List R} {start last : R → Bool} {pages : List (Page R)}
    (reads : Reads whole start pages last) : ∀ r, r ∈ whole → start r = true → last r = true := by
  induction reads with
  | none => exact fun _ _ held => held
  | page _ _ onward _ later => exact fun r member held => later r member (onward r member held)

/-- While nothing is erased, pages answer the rows between the first stop and the last, each once and in order. -/
theorem pages_are_the_rows_between {whole : List R} {start last : R → Bool} {pages : List (Page R)}
    (reads : Reads whole start pages last) (kept : ∀ p, p ∈ pages → ∀ r, p.gone r = false) :
    given pages = whole.filter fun r => !start r && last r := by
  induction reads with
  | none start =>
    have nothing : (whole.filter fun r => !start r && start r) = [] :=
      filter_none fun r _ => by cases start r <;> rfl
    exact nothing.symm
  | @page start _ p _ rows divides onward later joined =>
    have here := kept p List.mem_cons_self
    have shown : p.rows = whole.filter fun r => !start r && p.stop r :=
      rows.trans (List.filter_congr fun r _ => by simp [here r])
    rw [given_cons, shown, joined fun q member => kept q (List.mem_cons_of_mem _ member)]
    exact between_joins divides onward (reads_go_on later)

/-- A page as `Logkeeper.PageCursor` has it: the next cursor is the stop. -/
def asked (p : Page R) : Logkeeper.PageCursor.Page R (R → Bool) := ⟨p.rows, some p.stop⟩

theorem given_asked : ∀ pages : List (Page R), Logkeeper.PageCursor.given (pages.map asked) = given pages
  | [] => rfl
  | p :: rest => by
    rw [given_cons, ← given_asked rest]
    exact Logkeeper.PageCursor.given_cons (asked p) (rest.map asked)

/-- While nothing is erased, the pages are a chain over the rows not yet at or before a stop. -/
theorem reads_are_a_chain {whole : List R} {start last : R → Bool} {pages : List (Page R)}
    (reads : Reads whole start pages last) (kept : ∀ p, p ∈ pages → ∀ r, p.gone r = false) :
    Logkeeper.PageCursor.Chain (fun stop : R → Bool => whole.filter fun r => !stop r) (some start) (pages.map asked)
      (some last) := by
  induction reads with
  | none => exact Logkeeper.PageCursor.Chain.stay _
  | @page start _ p _ rows divides onward _ joined =>
    have here := kept p List.mem_cons_self
    have shown : p.rows = whole.filter fun r => !start r && p.stop r :=
      rows.trans (List.filter_congr fun r _ => by simp [here r])
    have beyond : whole.Pairwise fun a b => (!p.stop a) = true → (!p.stop b) = true := by
      refine List.Pairwise.imp ?_ divides
      intro a b back ahead
      cases held : p.stop b with
      | false => rfl
      | true => simp [back held] at ahead
    have unread : ∀ r, r ∈ whole → (!p.stop r) = true → (!start r) = true := by
      intro r member ahead
      cases held : start r with
      | false => rfl
      | true => simp [onward r member held] at ahead
    have parted := Logkeeper.PageCursor.filter_splits (p := fun r => !start r) (q := fun r => !p.stop r) beyond unread
    refine Logkeeper.PageCursor.Chain.turn (p := asked p) ?_ (joined fun q member => kept q (List.mem_cons_of_mem _ member))
    show (p.rows ++ whole.filter fun r => !p.stop r) = whole.filter fun r => !start r
    rw [shown]
    simpa only [Bool.not_not] using parted

/-- The rows given, followed by what lies past the last stop, are what lay past the first. Wherever a cursor stops, it
has skipped nothing and repeated nothing. -/
theorem pages_join {whole : List R} {start last : R → Bool} {pages : List (Page R)}
    (reads : Reads whole start pages last) (kept : ∀ p, p ∈ pages → ∀ r, p.gone r = false) :
    (given pages ++ whole.filter fun r => !last r) = whole.filter fun r => !start r := by
  have joined := Logkeeper.PageCursor.pages_join (reads_are_a_chain reads kept)
  rw [given_asked] at joined
  exact joined

/-- A finished cursor answers the whole answer. The first page starts before every row and the last one names no stop. -/
theorem a_finished_cursor_is_the_whole_answer {whole : List R} {pages : List (Page R)}
    (reads : Reads whole (fun _ => false) pages (fun _ => true)) (kept : ∀ p, p ∈ pages → ∀ r, p.gone r = false) :
    given pages = whole :=
  (pages_are_the_rows_between reads kept).trans (List.filter_eq_self.mpr fun _ _ => rfl)

/-- A cursor that is refused, or left, part of the way has answered a prefix. It never skipped a row. -/
theorem an_unfinished_cursor_is_a_prefix {whole : List R} {last : R → Bool} {pages : List (Page R)}
    (reads : Reads whole (fun _ => false) pages last) (kept : ∀ p, p ∈ pages → ∀ r, p.gone r = false) :
    ∃ rest, given pages ++ rest = whole :=
  ⟨_, (pages_join reads kept).trans (List.filter_eq_self.mpr fun _ _ => rfl)⟩

/-- A client that keeps the first `limit` rows has the first `limit` rows of the whole answer, however the pages divided
it. -/
theorem a_limited_answer {whole : List R} {last : R → Bool} {pages : List (Page R)} {limit : Nat}
    (reads : Reads whole (fun _ => false) pages last) (kept : ∀ p, p ∈ pages → ∀ r, p.gone r = false)
    (enough : limit ≤ (given pages).length) : (given pages).take limit = whole.take limit := by
  obtain ⟨rest, joined⟩ := an_unfinished_cursor_is_a_prefix reads kept
  rw [← joined, List.take_append_of_le_length enough]

/-- `OFFSET` and `FETCH` over pages. Once the pages hold the rows skipped and the rows kept, the window over them is the
window over the whole answer, and no later page changes it. -/
theorem a_window_needs_no_later_page {whole : List R} {last : R → Bool} {pages : List (Page R)} {start count : Nat}
    (reads : Reads whole (fun _ => false) pages last) (kept : ∀ p, p ∈ pages → ∀ r, p.gone r = false)
    (enough : start + count ≤ (given pages).length) :
    RTDB.Query.LimitOpen.window (start, some count) (given pages) =
      RTDB.Query.LimitOpen.window (start, some count) whole := by
  obtain ⟨rest, joined⟩ := an_unfinished_cursor_is_a_prefix reads kept
  have skipped : start ≤ (given pages).length := by omega
  have taken : count ≤ ((given pages).drop start).length := by
    rw [List.length_drop]
    omega
  show ((given pages).drop start).take count = (whole.drop start).take count
  rw [← joined, List.drop_append_of_le_length skipped, List.take_append_of_le_length taken]

/-- A finished cursor answers every window, one without `FETCH` included. -/
theorem a_finished_cursor_answers_every_window {whole : List R} {pages : List (Page R)} (bounds : Nat × Option Nat)
    (reads : Reads whole (fun _ => false) pages (fun _ => true)) (kept : ∀ p, p ∈ pages → ∀ r, p.gone r = false) :
    RTDB.Query.LimitOpen.window bounds (given pages) = RTDB.Query.LimitOpen.window bounds whole :=
  congrArg _ (a_finished_cursor_is_the_whole_answer reads kept)

/-- While erases remove rows, the pages still answer a part of the whole answer, in its order. -/
theorem pages_are_in_the_answer {whole : List R} {start last : R → Bool} {pages : List (Page R)}
    (reads : Reads whole start pages last) : (given pages).Sublist (whole.filter fun r => !start r && last r) := by
  induction reads with
  | none => exact List.nil_sublist _
  | @page start _ p _ rows divides onward later inside =>
    have part : p.rows.Sublist (whole.filter fun r => !start r && p.stop r) := by
      rw [rows]
      exact stricter (fun r => !start r && p.stop r) (fun r => !p.gone r) whole
    have joined := between_joins divides onward (reads_go_on later)
    rw [given_cons, ← joined]
    exact List.Sublist.append part inside

/-- And each row that no erase removed is on one of them. -/
theorem a_kept_row_is_given {whole : List R} {start last : R → Bool} {pages : List (Page R)}
    (reads : Reads whole start pages last) {r : R} (member : r ∈ whole) :
    start r = false → last r = true → (∀ p, p ∈ pages → p.gone r = false) → r ∈ given pages := by
  induction reads with
  | none =>
    intro after before _
    rw [after] at before
    exact Bool.noConfusion before
  | @page _ _ p _ rows _ _ _ found =>
    intro after before kept
    rw [given_cons]
    refine List.mem_append.mpr ?_
    cases here : p.stop r with
    | true =>
      refine Or.inl ?_
      rw [rows]
      exact List.mem_filter.mpr ⟨member, by simp [after, here, kept p List.mem_cons_self]⟩
    | false => exact Or.inr (found here before fun q inside => kept q (List.mem_cons_of_mem _ inside))

/-- The statement a client may rely on, erases included: the rows of a finished cursor are in the answer's order, none
occurs twice, each is a row of the answer, and each row of the answer that no erase removed is there. -/
theorem each_row_exactly_once {whole : List R} {before : R → R → Prop} {pages : List (Page R)}
    (reads : Reads whole (fun _ => false) pages (fun _ => true))
    (ordered : whole.Pairwise before) (irreflexive : ∀ r, ¬ before r r) :
    (given pages).Pairwise before ∧ (given pages).Nodup ∧ (∀ r, r ∈ given pages → r ∈ whole) ∧
      ∀ r, r ∈ whole → (∀ p, p ∈ pages → p.gone r = false) → r ∈ given pages := by
  have inside : (given pages).Sublist whole := (pages_are_in_the_answer reads).trans List.filter_sublist
  have sorted : (given pages).Pairwise before := List.Pairwise.sublist inside ordered
  have once : (given pages).Nodup := by
    refine List.Pairwise.imp ?_ sorted
    intro a b apart same
    subst same
    exact irreflexive _ apart
  exact ⟨sorted, once, fun r member => inside.subset member,
    fun r member kept => a_kept_row_is_given reads member rfl rfl kept⟩

/-! ### A feed

The changes a reader is owed are a list too, by version and then by delivery, and it only grows at its end. So the pages
of a feed are pages of one cursor over the log its last page read. A feed ends in a refusal that names where to start
again: the retained floor, or the restore that undid the cursor's version. What it gave until then is a prefix. -/

/-- A page read when the log was shorter is the same page of the longer log, because the changes that came later lie
after its stop. -/
theorem a_page_of_a_shorter_log {log later : List R} {start stop gone : R → Bool}
    (above : ∀ r, r ∈ later → stop r = false) :
    (log.filter fun r => (!start r && stop r) && !gone r) =
      (log ++ later).filter fun r => (!start r && stop r) && !gone r := by
  have nothing : (later.filter fun r => (!start r && stop r) && !gone r) = [] :=
    filter_none fun r member => by simp [above r member]
  rw [List.filter_append, nothing, List.append_nil]

theorem divides_unreached {stop : R → Bool} :
    ∀ {l : List R}, (∀ r, r ∈ l → stop r = false) → Divides l stop
  | [], _ => List.Pairwise.nil
  | _ :: _, unreached => List.pairwise_cons.mpr
      ⟨fun r member held => by
        rw [unreached r (List.mem_cons_of_mem _ member)] at held
        exact Bool.noConfusion held,
       divides_unreached fun r member => unreached r (List.mem_cons_of_mem _ member)⟩

/-- The stop of a page over a shorter log divides the longer one. -/
theorem a_stop_divides_a_longer_log {log later : List R} {stop : R → Bool}
    (divides : Divides log stop) (above : ∀ r, r ∈ later → stop r = false) : Divides (log ++ later) stop :=
  List.pairwise_append.mpr ⟨divides, divides_unreached above, fun _ _ r member held => by
    rw [above r member] at held
    exact Bool.noConfusion held⟩

end Pages

section Nodes

variable {K V : Type}

/-- A row of an answer: its key, where its slice of valid time starts, and the version it shows. -/
structure Row (K V : Type) where
  key : K
  start : Int
  shown : Nat × Option V

/-- `whole` lists the rows of the log's fold at the cut. `matching` says which keys the read asks for and at which
instants their slices start. -/
def IsFold (log : K → List (Version V)) (visible : V → Bool) (cut : Nat) (matching : K → Int → Prop)
    (whole : List (Row K V)) : Prop :=
  ∀ r, r ∈ whole ↔ matching r.key r.start ∧ reference log visible cut r.key r.start = some r.shown

/-- The premise `rows` of `Reads.page`, for a page of any node and before or after any merge. A served page is the fold
at its cut, and that fold does not depend on who serves it or on how its files are laid out. A page at another cut is
excluded by `same`: a section cursor carries its cut and refuses another, and a client that resumes from a row names the
exact cut of the first page. -/
theorem a_page_from_any_node [DecidableEq K] {log : K → List (Version V)} {visible : V → Bool} {cut : Nat}
    {matching : K → Int → Prop} {selected : K → Prop} {asked : Int → Prop} {page : ServedPage.Page K V}
    {whole rows : List (Row K V)} {before : Row K V → Row K V → Prop} {start stop gone : Row K V → Bool}
    (served : Served log selected asked page) (same : page.cut = cut)
    (fold : IsFold log visible cut matching whole)
    (reach : ∀ r, matching r.key r.start → (!start r && stop r) = true → selected r.key ∧ asked r.start)
    (answers : ∀ r, r ∈ rows ↔ matching r.key r.start ∧ ((!start r && stop r) && !gone r) = true ∧
      page.answer visible r.key r.start = some r.shown)
    (asymmetric : ∀ a b, before a b → ¬ before b a) (ordered : whole.Pairwise before) (sorted : rows.Pairwise before) :
    rows = whole.filter fun r => (!start r && stop r) && !gone r := by
  refine Logkeeper.PageCursor.same_rows asymmetric _ _ sorted (List.Pairwise.filter _ ordered) fun r => ?_
  have agree : matching r.key r.start → ((!start r && stop r) && !gone r) = true →
      page.answer visible r.key r.start = reference log visible cut r.key r.start := by
    intro matched between
    have inside := reach r matched ((Bool.and_eq_true _ _).mp between).1
    rw [served_page_is_the_fold served visible r.key r.start inside.1 inside.2, same]
  constructor
  · intro member
    have found := (answers r).mp member
    exact List.mem_filter.mpr
      ⟨(fold r).mpr ⟨found.1, (agree found.1 found.2.1).symm.trans found.2.2⟩, found.2.1⟩
  · intro member
    have found := List.mem_filter.mp member
    have shown := (fold r).mp found.1
    exact (answers r).mpr ⟨shown.1, found.2, (agree shown.1 found.2).trans shown.2⟩

/-- Two nodes answer the same row of the same cut. -/
theorem two_nodes_agree [DecidableEq K] {log : K → List (Version V)} {first second : K → Prop} {asked : Int → Prop}
    {p q : ServedPage.Page K V} (one : Served log first asked p) (other : Served log second asked q) (same : p.cut = q.cut)
    (visible : V → Bool) (k : K) (t : Int) (inFirst : first k) (inSecond : second k) (instant : asked t) :
    p.answer visible k t = q.answer visible k t := by
  rw [served_page_is_the_fold one visible k t inFirst instant, served_page_is_the_fold other visible k t inSecond instant,
    same]

end Nodes

/-- Control: a cursor that resumes at a later cut is not whole at either cut. The answer is `[1, 2, 3]` and the first
page stops at `1`. At the later cut it is `[0, 1, 2]`, so the page after `1` is `[2]`. -/
theorem a_resume_at_another_cut_is_not_whole :
    ([1] ++ ([0, 1, 2] : List Nat).filter (fun r => decide (1 < r))) ≠ [1, 2, 3] ∧
      ([1] ++ ([0, 1, 2] : List Nat).filter (fun r => decide (1 < r))) ≠ [0, 1, 2] := by decide

#print axioms pages_join
#print axioms a_finished_cursor_is_the_whole_answer
#print axioms a_window_needs_no_later_page
#print axioms each_row_exactly_once
#print axioms a_page_from_any_node

end RTDB.Read.WholeAnswer
