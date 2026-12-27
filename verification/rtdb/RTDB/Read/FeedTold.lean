import RTDB.Read.FeedPage

set_option autoImplicit false

/-!
# RTDB.Read.FeedTold

What a page of the change feed tells of one selection.

`Read.FeedPage` says that a page reaches every stored event between its cursor and its end. This file says what an
interest is told of each, and what the groups of a page are then complete for. `told` is the rule of
`RowChange::matching` (`rtdb_typed_model::changes`) for a row without valid time, with the masked deletes that
`project_row_touches` and `StoredChange::masked` settle before it. The selection `S` includes what the reader's label
admits. `Event.masked` says that an erase hides the image which the event replaced.

* `a_moved_answer_is_told`: events that move the answer at a key tell something, whether a row or a definition moves it.
* `fed`: so each commit that moves an answer has a group in the page, and `a_served_page_is_fed` says it of `changes`.
* `sizes`: the images of the groups count the selected rows from one commit to the next.
* `a_selection_narrows_the_whole_page`: where no replaced image is masked or expired, what a selection is told is a
  function of what a reader of every row is told, event by event and in the same order.
* `an_event_is_told_iff_some_instant_is`: over valid time an event is told exactly if it is told at one of the instants
  that it covers.

What does not hold, each with an example.

* `the_whole_page_does_not_give_a_selection`: a page of every row shows no image that expired, and says only that there
  was one. A selection is told of its end if it held that image, so the page of every row does not decide it.
* `a_group_can_change_nothing`: a put that writes the same row again is a group. A group says that its commit wrote
  something here, not that an answer moved.
* `an_expired_row_is_not_counted` and `a_masked_row_is_not_counted`: a put can replace a row whose image the page does
  not show. The count is then wrong, and nothing on the event says so but the absent transition.
* `a_restricted_reader_is_told_later`: a label-restricted reader is not told at the commit that a row left if an erase
  hides its image, since that would disclose the erase. The erase itself comes later, and the feed shows it or ends
  (`Read.EraseNotice`).
-/

namespace RTDB.Read.FeedTold

open RTDB.Read.Changes RTDB.Read.FeedPage

variable {K V : Type}

/-- One stored event of a row: what the row is after it, whether an erase hides the image that it replaced, and which
rows have not expired at its time. -/
structure Event (K V : Type) where
  key : K
  after : Option V
  masked : Bool
  live : V → Bool

/-- What an interest is told of one event. `hidden` is the event with no image. It names its row; the model
does not use the name. -/
inductive Told (V : Type) where
  | nothing
  | put (row : V) (before : List V)
  | gone (before : List V)
  | hidden

/-- The replaced image, where the feed can still read it. -/
def readable (e : Event K V) (held : Option V) : Option V := if e.masked then none else held

/-- The replaced images that the event shows. -/
def shown (S : V → Bool) (e : Event K V) (held : Option V) : List V :=
  (readable e held).toList.filter fun v => S v && e.live v

/-- An event whose new image the interest does not select. `whole` is a reader of every row of the table. -/
def leaving (S : V → Bool) (whole : Bool) (e : Event K V) (held : Option V) : Told V :=
  if (readable e held).any S then .gone (shown S e held)
  else if e.masked && whole then .hidden
  else if e.after.isNone && whole then .gone []
  else .nothing

def told (S : V → Bool) (whole : Bool) (e : Event K V) (held : Option V) : Told V :=
  match e.after with
  | some v => if S v && e.live v then .put v (shown S e held) else leaving S whole e held
  | none => leaving S whole e held

theorem any_held {S : V → Bool} {x : Option V} (some_ : x.any S = true) : ∃ v, x = some v ∧ S v = true := by
  cases x with
  | none => exact absurd some_ (by simp)
  | some v => exact ⟨v, rfl, some_⟩

/-- A selected row that an event replaces is told of, whatever comes after it. -/
theorem a_replaced_row_is_told {S : V → Bool} {whole : Bool} {e : Event K V} {v : V} (selected : S v = true)
    (reads : e.masked = true → whole = true) : told S whole e (some v) ≠ .nothing := by
  have left : leaving S whole e (some v) ≠ .nothing := by
    cases masked : e.masked with
    | false => simp [leaving, readable, masked, selected]
    | true => simp [leaving, readable, masked, reads masked]
  cases after : e.after with
  | none => simpa only [told, after] using left
  | some w =>
    simp only [told, after]
    split
    · exact fun same => by cases same
    · exact left

/-- A row that an event brings into the selection is told of. -/
theorem an_entering_row_is_told {S : V → Bool} {whole : Bool} {e : Event K V} {held : Option V} {v : V}
    (after : e.after = some v) (selected : S v = true) (live : e.live v = true) : told S whole e held ≠ .nothing := by
  simp [told, after, selected, live]

variable [DecidableEq K]

/-- The rows after one event. -/
def set (held : K → Option V) (e : Event K V) : K → Option V := fun k => if k = e.key then e.after else held k

def rows (held : K → Option V) (events : List (Event K V)) : K → Option V := events.foldl set held

/-- What the interest is told of the events of one commit. -/
def tells (S : V → Bool) (whole : Bool) : (K → Option V) → List (Event K V) → List (Told V)
  | _, [] => []
  | held, e :: rest => told S whole e (held e.key) :: tells S whole (set held e) rest

/-! ## The commits of a page -/

/-- The events of the line through `c`. -/
def upTo {α : Type} : List (Nat × α) → Nat → List α
  | [], _ => []
  | x :: rest, c => if x.1 ≤ c then x.2 :: upTo rest c else upTo rest c

/-- The events of commit `c`. -/
def own {α : Type} : List (Nat × α) → Nat → List α
  | [], _ => []
  | x :: rest, c => if x.1 = c then x.2 :: own rest c else own rest c

def rowsAt (log : List (Nat × Event K V)) (c : Nat) : K → Option V := rows (fun _ => none) (upTo log c)

theorem none_yet {α : Type} {c : Nat} : ∀ {log : List (Nat × α)}, (∀ y, y ∈ log → c < y.1) → upTo log c = []
  | [], _ => rfl
  | x :: rest, late => by
    have high : ¬ x.1 ≤ c := Nat.not_le.2 (late x List.mem_cons_self)
    simp [upTo, high, none_yet fun y mem => late y (List.mem_cons_of_mem _ mem)]

theorem none_own {α : Type} {c : Nat} : ∀ {log : List (Nat × α)}, (∀ y, y ∈ log → c < y.1) → own log c = []
  | [], _ => rfl
  | x :: rest, late => by
    have other : ¬ x.1 = c := by have := late x List.mem_cons_self; omega
    simp [own, other, none_own fun y mem => late y (List.mem_cons_of_mem _ mem)]

theorem next_commit {α : Type} (c : Nat) : ∀ {log : List (Nat × α)}, (log.Pairwise fun a b => a.1 ≤ b.1) →
    upTo log (c + 1) = upTo log c ++ own log (c + 1)
  | [], _ => rfl
  | x :: rest, sorted => by
    obtain ⟨least, sorted⟩ := List.pairwise_cons.1 sorted
    have tail := next_commit c sorted
    by_cases low : x.1 ≤ c
    · have reached : x.1 ≤ c + 1 := by omega
      have other : ¬ x.1 = c + 1 := by omega
      rw [upTo, upTo, own, ite_eq_left_of_eq_true _ _ (eq_true reached), ite_eq_left_of_eq_true _ _ (eq_true low),
        ite_eq_right_of_eq_false _ _ (eq_false other), tail, List.cons_append]
    · have none_ : upTo rest c = [] := none_yet fun y mem => by have := least y mem; omega
      by_cases same : x.1 = c + 1
      · have reached : x.1 ≤ c + 1 := by omega
        rw [upTo, upTo, own, ite_eq_left_of_eq_true _ _ (eq_true reached), ite_eq_right_of_eq_false _ _ (eq_false low),
          ite_eq_left_of_eq_true _ _ (eq_true same), tail, none_, List.nil_append, List.nil_append]
      · have beyond : ¬ x.1 ≤ c + 1 := by omega
        rw [upTo, upTo, own, ite_eq_right_of_eq_false _ _ (eq_false beyond), ite_eq_right_of_eq_false _ _ (eq_false low),
          ite_eq_right_of_eq_false _ _ (eq_false same), tail]

theorem rows_step {log : List (Nat × Event K V)} (sorted : log.Pairwise fun a b => a.1 ≤ b.1) {c : Nat} (first : 0 < c) :
    rowsAt log c = rows (rowsAt log (c - 1)) (own log c) := by
  obtain ⟨p, rfl⟩ : ∃ p, c = p + 1 := ⟨c - 1, by omega⟩
  simp only [rowsAt, rows, Nat.add_sub_cancel, next_commit p sorted, List.foldl_append]

/-- What a reader's selection reads at one point of the line: the rows, which of them it admits under the definition and
the visibility in force, and whether the reader reads every row of the table. -/
structure View (K V : Type) where
  held : K → Option V
  admits : V → Bool
  whole : Bool

/-- One stored event: a change of a row, or a definition with the view that it leaves. -/
inductive Item (K V : Type) where
  | row (e : Event K V)
  | define (next : View K V)

def View.step (v : View K V) : Item K V → View K V
  | .row e => { v with held := set v.held e }
  | .define next => next

def View.after (v : View K V) (items : List (Item K V)) : View K V := items.foldl View.step v

def viewAt (first : View K V) (log : List (Nat × Item K V)) (c : Nat) : View K V := first.after (upTo log c)

/-- The selected row, if any. -/
def kept (S : V → Bool) : Option V → Option V
  | some v => if S v then some v else none
  | none => none

def View.answer (v : View K V) (k : K) : Option V := kept v.admits (v.held k)

def Told.speaks : Told V → Bool
  | .nothing => false
  | _ => true

/-- The feed gives a definition to every reader. -/
def says : View K V × Item K V → Bool
  | (v, .row e) => (told v.admits v.whole e (v.held e.key)).speaks
  | (_, .define _) => true

/-- The reader is told of hidden images, and no put is born expired, which the judge refuses. -/
def Clear : View K V × Item K V → Prop
  | (v, .row e) => (e.masked = true → v.whole = true) ∧ ∀ x, e.after = some x → v.admits x = true → e.live x = true
  | (_, .define _) => True

/-- Each event with the view that it meets. -/
def traces : View K V → List (Item K V) → List (View K V × Item K V)
  | _, [] => []
  | v, i :: rest => (v, i) :: traces (v.step i) rest

def lined : View K V → List (Nat × Item K V) → List (Nat × (View K V × Item K V))
  | _, [] => []
  | v, x :: rest => (x.1, (v, x.2)) :: lined (v.step x.2) rest

theorem not_kept {S : V → Bool} {x : Option V} (out : ¬ x.any S = true) : kept S x = none := by
  cases x with
  | none => rfl
  | some v =>
    have denied : ¬ S v = true := by simpa using out
    simp [kept, denied]

theorem speaks_of {t : Told V} (said : t ≠ .nothing) : t.speaks = true := by
  cases t with
  | nothing => exact absurd rfl said
  | put => rfl
  | gone => rfl
  | hidden => rfl

/-! ## The answers as decisions over what is seen

`told_of_put` and `told_of_end` of `rtdb_typed_model::changes` decide by these (`RTDB.Link.feed_told`). -/

/-- A put that shows no new row ends one that the selection held. -/
def deleted (shown ended : Bool) : Bool := !shown && ended

/-- A put shows no row and ends none that can be seen, and an erase hides an image that it replaced. -/
def erased (shown ended masked : Bool) : Bool := !shown && !ended && masked

/-- An event without a new image is told. -/
def endTold (visible ended whole : Bool) : Bool := ended || (visible && whole)

omit [DecidableEq K] in
theorem a_put_is_told_by_its_decision {S : V → Bool} {whole : Bool} {e : Event K V} {held : Option V} {v : V}
    (after : e.after = some v) : told S whole e held =
      if S v && e.live v then .put v (shown S e held)
      else if deleted (S v && e.live v) ((readable e held).any S) then .gone (shown S e held)
      else if erased (S v && e.live v) ((readable e held).any S) (e.masked && whole) then .hidden
      else .nothing := by
  cases new : (S v && e.live v) <;> cases old : (readable e held).any S <;> cases hides : (e.masked && whole) <;>
    simp only [told, leaving, after, new, old, hides, deleted, erased, Option.isNone] <;> rfl

omit [DecidableEq K] in
theorem an_end_is_told_by_its_decision {S : V → Bool} {whole : Bool} {e : Event K V} {held : Option V}
    (after : e.after = none) : (told S whole e held).speaks = endTold true ((readable e held).any S) whole := by
  cases old : (readable e held).any S <;> cases every : whole <;> cases hides : e.masked <;>
    simp only [told, leaving, after, old, hides, endTold, Option.isNone] <;> rfl

/-- Events that move the answer at a key tell something. -/
theorem a_moved_answer_is_told {k : K} : ∀ (items : List (Item K V)) (v : View K V),
    (∀ g, g ∈ traces v items → Clear g) → (v.after items).answer k ≠ v.answer k →
    ∃ g, g ∈ traces v items ∧ says g = true := by
  intro items
  induction items with
  | nil => intro v _ moved; exact absurd rfl moved
  | cons i rest ih =>
    intro v clear moved
    cases i with
    | define next => exact ⟨(v, .define next), List.mem_cons_self, rfl⟩
    | row e =>
      by_cases here : (v.step (.row e)).answer k = v.answer k
      · have onward : ((v.step (.row e)).after rest).answer k ≠ (v.step (.row e)).answer k := by
          rw [here]; exact moved
        obtain ⟨g, mem, said⟩ := ih (v.step (.row e)) (fun g mem => clear g (List.mem_cons_of_mem _ mem)) onward
        exact ⟨g, List.mem_cons_of_mem _ mem, said⟩
      · have own : k = e.key := by
          by_cases own : k = e.key
          · exact own
          · exact absurd (by simp [View.answer, View.step, set, own]) here
        subst own
        obtain ⟨reads, alive⟩ : (e.masked = true → v.whole = true) ∧
            ∀ x, e.after = some x → v.admits x = true → e.live x = true := clear (v, .row e) List.mem_cons_self
        have said : told v.admits v.whole e (v.held e.key) ≠ .nothing := by
          by_cases was : (v.held e.key).any v.admits = true
          · obtain ⟨x, there, admits⟩ := any_held was
            rw [there]
            exact a_replaced_row_is_told admits reads
          · have now : (v.step (.row e)).answer e.key = kept v.admits e.after := by simp [View.answer, View.step, set]
            have gone : v.answer e.key = none := not_kept was
            by_cases enters : e.after.any v.admits = true
            · obtain ⟨x, after, admits⟩ := any_held enters
              exact an_entering_row_is_told after admits (alive x after admits)
            · exact absurd (by rw [now, gone, not_kept enters]) here
        exact ⟨(v, .row e), List.mem_cons_self, speaks_of said⟩

theorem at_here {G : Type} {q p : Nat} {g : G} {rest : List (Nat × G)} (same : q = p) :
    atPosition ((q, g) :: rest) p = g :: atPosition rest p := by simp [atPosition, same]

theorem at_other {G : Type} {q p : Nat} {g : G} {rest : List (Nat × G)} (other : ¬ q = p) :
    atPosition ((q, g) :: rest) p = atPosition rest p := by simp [atPosition, other]

theorem after_nil (v : View K V) : v.after [] = v := rfl
theorem after_cons (v : View K V) (i : Item K V) (rest : List (Item K V)) :
    v.after (i :: rest) = (v.step i).after rest := rfl
theorem traces_nil (v : View K V) : traces v [] = [] := rfl
theorem traces_cons (v : View K V) (i : Item K V) (rest : List (Item K V)) :
    traces v (i :: rest) = (v, i) :: traces (v.step i) rest := rfl

/-- The deliveries of one commit are its events, each with the view that it meets. -/
theorem own_lined {p : Nat} : ∀ {log : List (Nat × Item K V)} (v : View K V), (log.Pairwise fun a b => a.1 ≤ b.1) →
    atPosition (lined v log) (p + 1) = traces (v.after (upTo log p)) (own log (p + 1))
  | [], _, _ => rfl
  | x :: rest, v, sorted => by
    obtain ⟨least, sorted⟩ := List.pairwise_cons.1 sorted
    have tail := own_lined (p := p) (v.step x.2) sorted
    show atPosition ((x.1, (v, x.2)) :: lined (v.step x.2) rest) (p + 1) = _
    by_cases low : x.1 ≤ p
    · have other : ¬ x.1 = p + 1 := by omega
      have before : upTo (x :: rest) p = x.2 :: upTo rest p := by rw [upTo, ite_eq_left_of_eq_true _ _ (eq_true low)]
      have here : own (x :: rest) (p + 1) = own rest (p + 1) := by rw [own, ite_eq_right_of_eq_false _ _ (eq_false other)]
      rw [at_other other, before, here, after_cons, tail]
    · have none_ : upTo rest p = [] := none_yet fun y mem => by have := least y mem; omega
      have before : upTo (x :: rest) p = [] := by rw [upTo, ite_eq_right_of_eq_false _ _ (eq_false low), none_]
      rw [none_, after_nil] at tail
      by_cases same : x.1 = p + 1
      · have here : own (x :: rest) (p + 1) = x.2 :: own rest (p + 1) := by
          rw [own, ite_eq_left_of_eq_true _ _ (eq_true same)]
        rw [at_here same, before, here, after_nil, traces_cons, tail]
      · have empty : own rest (p + 1) = [] := none_own fun y mem => by have := least y mem; omega
        have here : own (x :: rest) (p + 1) = [] := by rw [own, ite_eq_right_of_eq_false _ _ (eq_false same), empty]
        rw [empty, traces_nil] at tail
        rw [at_other same, before, here, traces_nil, tail]

/-- Every commit of a page that moves an answer has a group in it, over any definitions in the window: a commit changes
what the selection reads by its rows or by its definition, and the feed tells either. The groups are those of
`FeedPage.batches`, so the page ends with a whole commit. -/
theorem fed {first : View K V} {log : List (Nat × Item K V)} {after through c : Nat} {k : K}
    (sorted : log.Pairwise fun a b => a.1 ≤ b.1) (clear : ∀ x, x ∈ lined first log → Clear x.2)
    (later : after < c) (ends : c ≤ through)
    (moved : (viewAt first log c).answer k ≠ (viewAt first log (c - 1)).answer k) :
    c ∈ (batches (lined first log) (fun _ g => says g) after (through - after)).map Prod.fst := by
  obtain ⟨p, rfl⟩ : ∃ p, c = p + 1 := ⟨c - 1, by omega⟩
  have next : viewAt first log (p + 1) = (viewAt first log p).after (own log (p + 1)) := by
    simp only [viewAt, View.after, next_commit p sorted, List.foldl_append]
  rw [Nat.add_sub_cancel, next] at moved
  have here : atPosition (lined first log) (p + 1) = traces (viewAt first log p) (own log (p + 1)) :=
    own_lined first sorted
  obtain ⟨g, mem, said⟩ := a_moved_answer_is_told (own log (p + 1)) (viewAt first log p) (fun g mem => by
    rw [← here] at mem
    obtain ⟨x, there, rfl⟩ := List.mem_map.1 mem
    exact clear x (List.mem_filter.1 there).1) moved
  rw [← here] at mem
  refine (mem_batches _ _ _ _).2 ⟨⟨later, by omega⟩, Bool.eq_false_iff.2 fun none_ => ?_⟩
  have empty : (atPosition (lined first log) (p + 1)).filter (fun g => says g) = [] := List.isEmpty_iff.mp none_
  have shown_ : g ∈ (atPosition (lined first log) (p + 1)).filter (fun g => says g) := List.mem_filter.2 ⟨mem, said⟩
  rw [empty] at shown_
  cases shown_

/-- `fed` of what `changes` answers, which is what RTDB serves (`FeedPage.a_served_page_is_changes`). -/
theorem a_served_page_is_fed {first : View K V} {log : List (Nat × Item K V)}
    {classify : Basis → View K V × Item K V → GroupAdmission} {trimmed floor after through seen c : Nat} {k : K}
    {bs : List (Nat × List (View K V × Item K V))}
    (answers : ∀ p g, groupVisible ⟨through, seen⟩ p (classify ⟨through, seen⟩ g) = .ok (says g))
    (retained : max trimmed floor ≤ after) (applied : through ≤ seen)
    (served : changes (slots (lined first log) trimmed (seen - trimmed)) trimmed floor after through seen classify =
      .ok (⟨through, seen⟩, bs))
    (sorted : log.Pairwise fun a b => a.1 ≤ b.1) (clear : ∀ x, x ∈ lined first log → Clear x.2)
    (later : after < c) (ends : c ≤ through)
    (moved : (viewAt first log c).answer k ≠ (viewAt first log (c - 1)).answer k) : c ∈ bs.map Prod.fst := by
  rw [a_served_page_is_changes (shows := fun _ g => says g) _ answers retained (by omega) applied] at served
  cases served
  exact fed sorted clear later ends moved

/-! ## The size of an answer -/

def count (S : V → Bool) : Option V → Int
  | some v => if S v then 1 else 0
  | none => 0

/-- The selected rows among `keys`. -/
def size (S : V → Bool) (held : K → Option V) : List K → Int
  | [] => 0
  | k :: rest => count S (held k) + size S held rest

/-- What one told event adds to a count: the row that enters, less the images that leave. -/
def step (n : Int) : Told V → Int
  | .put _ before => n + 1 - before.length
  | .gone before => n - before.length
  | _ => n

def rowsAfter (events : List (Told V)) (n : Int) : Int := events.foldl step n

omit [DecidableEq K] in
theorem shown_count {S : V → Bool} {e : Event K V} (held : Option V) (clear : e.masked = false)
    (live : ∀ v, S v = true → e.live v = true) : ((shown S e held).length : Int) = count S held := by
  cases held with
  | none => simp [shown, readable, clear, count]
  | some v =>
    by_cases admits : S v = true
    · simp [shown, readable, clear, count, admits, live v admits]
    · simp [shown, readable, clear, count, admits]

omit [DecidableEq K] in
theorem leaving_count {S : V → Bool} {whole : Bool} {e : Event K V} (held : Option V) (clear : e.masked = false)
    (live : ∀ v, S v = true → e.live v = true) (n : Int) : step n (leaving S whole e held) = n - count S held := by
  have images := shown_count held clear live
  by_cases was : (readable e held).any S = true
  · rw [leaving, ite_eq_left_of_eq_true _ _ (eq_true was), step, images]
  · have none_ : count S held = 0 := by
      cases held with
      | none => rfl
      | some v =>
        have denied : ¬ S v = true := by simpa [readable, clear] using was
        simp [count, denied]
    rw [leaving, ite_eq_right_of_eq_false _ _ (eq_false was), none_]
    cases e.after <;> cases whole <;> simp [clear, step]

omit [DecidableEq K] in
theorem told_count {S : V → Bool} {whole : Bool} {e : Event K V} (held : Option V) (clear : e.masked = false)
    (live : ∀ v, S v = true → e.live v = true) (n : Int) :
    step n (told S whole e held) = n - count S held + count S e.after := by
  have left := leaving_count (whole := whole) held clear live n
  cases after : e.after with
  | none => simp only [told, after, left, count]; omega
  | some w =>
    by_cases admits : S w = true
    · have images := shown_count held clear live
      have entered : told S whole e held = .put w (shown S e held) := by simp [told, after, admits, live w admits]
      have one : count S (some w) = 1 := by simp [count, admits]
      rw [entered, step, images, one]
      omega
    · have stayed : told S whole e held = leaving S whole e held := by simp [told, after, admits]
      have none_ : count S (some w) = 0 := by simp [count, admits]
      rw [stayed, left, none_]
      omega

theorem size_elsewhere {S : V → Bool} {held : K → Option V} {e : Event K V} :
    ∀ {keys : List K}, e.key ∉ keys → size S (set held e) keys = size S held keys
  | [], _ => rfl
  | k :: rest, absent => by
    have other : ¬ k = e.key := fun same => absent (by rw [← same]; exact List.mem_cons_self)
    have tail := size_elsewhere (S := S) (held := held) fun mem => absent (List.mem_cons_of_mem _ mem)
    have same : set held e k = held k := by simp [set, other]
    rw [size, size, same, tail]

theorem size_set {S : V → Bool} {held : K → Option V} {e : Event K V} :
    ∀ {keys : List K}, keys.Nodup → e.key ∈ keys →
      size S (set held e) keys = size S held keys - count S (held e.key) + count S e.after
  | [], _, mem => by cases mem
  | k :: rest, distinct, mem => by
    obtain ⟨fresh, distinct⟩ := List.nodup_cons.1 distinct
    rw [size, size]
    by_cases own : k = e.key
    · have now : set held e k = e.after := by simp [set, own]
      rw [now, size_elsewhere (by rw [← own]; exact fresh), own]
      omega
    · have there : e.key ∈ rest := (List.mem_cons.1 mem).resolve_left fun same => own same.symm
      have same : set held e k = held k := by simp [set, own]
      rw [same, size_set distinct there]
      omega

/-- The groups count the selected rows of `keys` from one commit to the next, where no erase hides a replaced image and
no selected row expires. -/
theorem sizes {S : V → Bool} {whole : Bool} {keys : List K} (distinct : keys.Nodup) :
    ∀ (events : List (Event K V)) (held : K → Option V),
    (∀ e, e ∈ events → e.key ∈ keys ∧ e.masked = false ∧ ∀ v, S v = true → e.live v = true) →
    size S (rows held events) keys = rowsAfter (tells S whole held events) (size S held keys)
  | [], _, _ => rfl
  | e :: rest, held, clear => by
    obtain ⟨mem, unmasked, live⟩ := clear e List.mem_cons_self
    change size S (rows (set held e) rest) keys =
      rowsAfter (tells S whole (set held e) rest) (step (size S held keys) (told S whole e (held e.key)))
    rw [told_count (held e.key) unmasked live, ← size_set distinct mem]
    exact sizes distinct rest (set held e) fun x there => clear x (List.mem_cons_of_mem _ there)

/-- `sizes` between two commits of a line. -/
theorem sizes_at {S : V → Bool} {whole : Bool} {keys : List K} (distinct : keys.Nodup) {log : List (Nat × Event K V)}
    (sorted : log.Pairwise fun a b => a.1 ≤ b.1) {c : Nat} (first : 0 < c)
    (clear : ∀ e, e ∈ own log c → e.key ∈ keys ∧ e.masked = false ∧ ∀ v, S v = true → e.live v = true) :
    size S (rowsAt log c) keys =
      rowsAfter (tells S whole (rowsAt log (c - 1)) (own log c)) (size S (rowsAt log (c - 1)) keys) := by
  rw [rows_step sorted first]
  exact sizes distinct (own log c) (rowsAt log (c - 1)) clear

/-! ## A selection of the whole page -/

/-- What a selection is told, made from what a reader of every row is told. -/
def narrow (S : V → Bool) (whole : Bool) : Told V → Told V
  | .put v before =>
    if S v then .put v (before.filter S) else if before.any S then .gone (before.filter S) else .nothing
  | .gone before => if before.any S || whole then .gone (before.filter S) else .nothing
  | other => other

omit [DecidableEq K] in
theorem a_selection_narrows_the_whole_event {S : V → Bool} {whole : Bool} {e : Event K V} {held : Option V}
    (clear : e.masked = false) (live : ∀ v, e.live v = true) :
    told S whole e held = narrow S whole (told (fun _ => true) true e held) := by
  obtain ⟨key, after, masked, alive⟩ := e
  change masked = false at clear
  have lives : alive = fun _ => true := funext live
  subst clear
  subst lives
  cases after with
  | none =>
    cases held with
    | none => cases whole <;> rfl
    | some v => cases admits : S v <;> cases whole <;> simp [told, leaving, shown, readable, narrow, admits]
  | some w =>
    cases held with
    | none => cases entering : S w <;> cases whole <;> simp [told, leaving, shown, readable, narrow, entering]
    | some v =>
      cases entering : S w <;> cases admits : S v <;> cases whole <;>
        simp [told, leaving, shown, readable, narrow, entering, admits]

theorem a_selection_narrows_the_whole_page {S : V → Bool} {whole : Bool} :
    ∀ (events : List (Event K V)) (held : K → Option V),
    (∀ e, e ∈ events → e.masked = false ∧ ∀ v, e.live v = true) →
    tells S whole held events = (tells (fun _ => true) true held events).map (narrow S whole)
  | [], _, _ => rfl
  | e :: rest, held, clear => by
    obtain ⟨unmasked, live⟩ := clear e List.mem_cons_self
    rw [tells, tells, List.map_cons, ← a_selection_narrows_the_whole_event unmasked live,
      a_selection_narrows_the_whole_page rest (set held e) fun x there => clear x (List.mem_cons_of_mem _ there)]

/-! ## An event over valid time -/

/-- The replaced images of an event, one for each instant that it covers, where the feed can still read them. -/
def seen (e : Event K V) (before : List V) : List V := if e.masked then [] else before

def leavingOver (S : V → Bool) (whole : Bool) (e : Event K V) (before : List V) : Told V :=
  if (seen e before).any S then .gone ((seen e before).filter fun v => S v && e.live v)
  else if e.masked && whole then .hidden
  else if e.after.isNone && whole then .gone []
  else .nothing

/-- `told` for an event that replaces an image at each of several instants. -/
def toldOver (S : V → Bool) (whole : Bool) (e : Event K V) (before : List V) : Told V :=
  match e.after with
  | some v =>
    if S v && e.live v then .put v ((seen e before).filter fun v => S v && e.live v) else leavingOver S whole e before
  | none => leavingOver S whole e before

omit [DecidableEq K] in
theorem leaving_speaks {S : V → Bool} {whole : Bool} {e : Event K V} {held : Option V} :
    (leaving S whole e held).speaks =
      ((readable e held).any S || ((e.masked && whole) || (e.after.isNone && whole))) := by
  unfold leaving
  cases (readable e held).any S <;> cases (e.masked && whole) <;> cases (e.after.isNone && whole) <;> rfl

omit [DecidableEq K] in
theorem leaving_over_speaks {S : V → Bool} {whole : Bool} {e : Event K V} {before : List V} :
    (leavingOver S whole e before).speaks =
      ((seen e before).any S || ((e.masked && whole) || (e.after.isNone && whole))) := by
  unfold leavingOver
  cases (seen e before).any S <;> cases (e.masked && whole) <;> cases (e.after.isNone && whole) <;> rfl

omit [DecidableEq K] in
theorem ended_iff_at_some_instant {I : Type} {S : V → Bool} {whole : Bool} {e : Event K V} {instants : List I}
    (held : I → Option V) (covers : instants ≠ []) :
    (leavingOver S whole e (instants.filterMap held)).speaks = true ↔
      ∃ i, i ∈ instants ∧ (leaving S whole e (held i)).speaks = true := by
  obtain ⟨first, mem⟩ := List.exists_mem_of_ne_nil _ covers
  simp only [leaving_over_speaks, leaving_speaks, Bool.or_eq_true]
  constructor
  · intro said
    rcases said with some_ | always
    · have unmasked : e.masked = false := by
        cases masked : e.masked with
        | false => rfl
        | true => simp [seen, masked] at some_
      have all : seen e (instants.filterMap held) = instants.filterMap held := by simp [seen, unmasked]
      rw [all] at some_
      obtain ⟨v, inside, selected⟩ := List.any_eq_true.1 some_
      obtain ⟨i, at_, gives⟩ := List.mem_filterMap.1 inside
      have one : readable e (held i) = some v := by simp [readable, unmasked, gives]
      exact ⟨i, at_, Or.inl (by rw [one]; exact selected)⟩
    · exact ⟨first, mem, Or.inr always⟩
  · intro said
    obtain ⟨i, at_, some_ | always⟩ := said
    · have unmasked : e.masked = false := by
        cases masked : e.masked with
        | false => rfl
        | true => simp [readable, masked] at some_
      have all : seen e (instants.filterMap held) = instants.filterMap held := by simp [seen, unmasked]
      have one : readable e (held i) = held i := by simp [readable, unmasked]
      rw [one] at some_
      obtain ⟨v, gives, selects⟩ := any_held some_
      exact Or.inl (by rw [all]; exact List.any_eq_true.2 ⟨v, List.mem_filterMap.2 ⟨i, at_, gives⟩, selects⟩)
    · exact Or.inr always

omit [DecidableEq K] in
/-- An event of a table with valid time replaces the image of each instant that it covers. A reader is told of it exactly
if a reader of one of those instants is, so a page that a copy of each instant can use gives no event less. -/
theorem an_event_is_told_iff_some_instant_is {I : Type} {S : V → Bool} {whole : Bool} {e : Event K V}
    {instants : List I} (held : I → Option V) (covers : instants ≠ []) :
    (toldOver S whole e (instants.filterMap held)).speaks = true ↔
      ∃ i, i ∈ instants ∧ (told S whole e (held i)).speaks = true := by
  have ended := ended_iff_at_some_instant (S := S) (whole := whole) (e := e) held covers
  obtain ⟨first, mem⟩ := List.exists_mem_of_ne_nil _ covers
  cases after : e.after with
  | none => simpa only [toldOver, told, after] using ended
  | some v =>
    by_cases enters : (S v && e.live v) = true
    · constructor
      · intro _
        exact ⟨first, mem, by simp only [told, after, enters, ite_true, Told.speaks]⟩
      · intro _
        simp only [toldOver, after, enters, ite_true, Told.speaks]
    · simpa [toldOver, told, after, enters] using ended

/-- Control: a definition hides the only row, and no event of a row says so. -/
theorem a_silent_definition_moves_an_answer :
    (View.after ⟨fun _ => some 1, fun _ => true, true⟩ [.define ⟨fun _ => some 1, fun _ => false, false⟩] :
        View Nat Nat).answer 0 = none ∧
      (⟨fun _ => some 1, fun _ => true, true⟩ : View Nat Nat).answer 0 = some 1 := ⟨rfl, rfl⟩

/-! ## What a group does not say -/

/-- A put of row 0 that writes `1`, and whether the row that it replaces is masked and which rows have not expired. -/
def write (masked : Bool) (live : Nat → Bool) : Event Nat Nat := { key := 0, after := some 1, masked, live }

theorem a_group_can_change_nothing :
    rows (fun _ => some 1) [write false fun _ => true] = (fun _ => some 1) ∧
      told (fun _ => true) true (write false fun _ => true) (some 1) = .put 1 [1] := by
  refine ⟨funext fun k => ?_, rfl⟩
  change (if k = 0 then some 1 else some 1) = some 1
  split <;> rfl

/-- Row `0` expired and `1` replaces it: one row before, one after, and a reader who counts images finds two. -/
theorem an_expired_row_is_not_counted :
    told (fun _ => true) true (write false fun v => v == 1) (some 0) = .put 1 [] ∧
      step 1 (told (fun _ => true) true (write false fun v => v == 1) (some 0)) = 2 := ⟨rfl, rfl⟩

/-- Rows `0` and `2` have expired and `1` replaces either. The page of every row is the same, and the selection of row `0`
alone is told of its end in one case and of nothing in the other. -/
theorem the_whole_page_does_not_give_a_selection :
    told (fun _ => true) true (write false fun v => v == 1) (some 0) =
        told (fun _ => true) true (write false fun v => v == 1) (some 2) ∧
      told (fun v => v == 0) true (write false fun v => v == 1) (some 0) = .gone [] ∧
      told (fun v => v == 0) true (write false fun v => v == 1) (some 2) = .nothing := ⟨rfl, rfl, rfl⟩

theorem a_masked_row_is_not_counted :
    told (fun _ => true) true (write true fun _ => true) (some 0) = .put 1 [] ∧
      step 1 (told (fun _ => true) true (write true fun _ => true) (some 0)) = 2 := ⟨rfl, rfl⟩

/-- The selection admits row `0` alone, and `1` replaces it. A reader of every row is told that something ended. -/
theorem a_restricted_reader_is_told_later :
    told (fun v => v == 0) false (write true fun _ => true) (some 0) = .nothing ∧
      told (fun v => v == 0) true (write true fun _ => true) (some 0) = .hidden := ⟨rfl, rfl⟩

end RTDB.Read.FeedTold
