import RTDB.Read.FeedPage

set_option autoImplicit false

/-!
# RTDB.Read.FeedTold

What a page of the change feed tells of one selection.

`Read.FeedPage` says that a page reaches every stored event between its cursor and its end. This file says what an
interest is told of each, and what the groups of a page are then complete for. `told` is the rule of
`RowChange::matching` (`rtdb_typed::changes`) for a row without valid time, with the masked deletes that
`project_row_touches` and `StoredChange::masked` settle before it. The selection `S` includes what the reader's label
admits. `Event.masked` says that an erase hides the image which the event replaced.

* `a_selected_change_is_told`: a commit that changes a row which `S` admits before or after it tells something.
* `fed`: so it has a group in the page.
* `sizes`: the images of the groups count the selected rows from one commit to the next.

What does not hold, each with an example.

* `a_group_can_change_nothing`: a put that writes the same row again is a group. A group says that its commit wrote
  something here, not that an answer moved.
* `an_expired_row_is_not_counted` and `a_masked_row_is_not_counted`: a put can replace a row whose image the page does
  not show. The count is then wrong, and nothing on the event says so but the absent transition.
* `a_restricted_reader_is_told_later`: a label-restricted reader is not told at the commit that a row left if an erase
  hides its image, since that would disclose the erase. The erase itself comes later, and the feed shows it or ends
  (`Read.EraseNotice`).
-/

namespace RTDB.Read.FeedTold

variable {K V : Type}

/-- One stored event of a row: what the row is after it, whether an erase hides the image that it replaced, and which
rows have not expired at its time. -/
structure Event (K V : Type) where
  key : K
  after : Option V
  masked : Bool
  live : V → Bool

/-- What an interest is told of one event. `hidden` is the event with no address and no image. -/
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

/-- A commit that changes a row which the selection admits before or after it tells something.
`reads`: the reader is told of hidden images. `alive`: no put is born expired, which the judge refuses. -/
theorem a_selected_change_is_told {S : V → Bool} {whole : Bool} {k : K} :
    ∀ (events : List (Event K V)) (held : K → Option V),
    (∀ e, e ∈ events → e.masked = true → whole = true) →
    (∀ e, e ∈ events → ∀ v, e.after = some v → S v = true → e.live v = true) →
    rows held events k ≠ held k →
    ((held k).any S = true ∨ (rows held events k).any S = true) →
    ∃ t, t ∈ tells S whole held events ∧ t ≠ .nothing := by
  intro events
  induction events with
  | nil => intro held _ _ differs _; exact absurd rfl differs
  | cons e rest ih =>
    intro held reads alive differs selected
    have onward := ih (set held e) (fun x mem => reads x (List.mem_cons_of_mem _ mem))
      (fun x mem => alive x (List.mem_cons_of_mem _ mem))
    have later : (∃ t, t ∈ tells S whole (set held e) rest ∧ t ≠ .nothing) →
        ∃ t, t ∈ tells S whole held (e :: rest) ∧ t ≠ .nothing :=
      fun ⟨t, mem, said⟩ => ⟨t, List.mem_cons_of_mem _ mem, said⟩
    have first : told S whole e (held e.key) ≠ .nothing →
        ∃ t, t ∈ tells S whole held (e :: rest) ∧ t ≠ .nothing :=
      fun said => ⟨_, List.mem_cons_self, said⟩
    change rows (set held e) rest k ≠ held k at differs
    change (held k).any S = true ∨ (rows (set held e) rest k).any S = true at selected
    by_cases own : k = e.key
    · subst own
      by_cases was : (held e.key).any S = true
      · obtain ⟨v, there, admits⟩ := any_held was
        exact first (by rw [there]; exact a_replaced_row_is_told admits (reads e List.mem_cons_self))
      · have ends := selected.resolve_left was
        have now : set held e e.key = e.after := by simp [set]
        by_cases still : rows (set held e) rest e.key = set held e e.key
        · rw [still, now] at ends
          obtain ⟨v, after, admits⟩ := any_held ends
          exact first (an_entering_row_is_told after admits (alive e List.mem_cons_self v after admits))
        · exact later (onward still (Or.inr ends))
    · have same : set held e k = held k := by simp [set, own]
      exact later (onward (by rw [same]; exact differs) (by rw [same]; exact selected))

/-! ## The commits of a page -/

/-- The events of the line through `c`. -/
def upTo : List (Nat × Event K V) → Nat → List (Event K V)
  | [], _ => []
  | x :: rest, c => if x.1 ≤ c then x.2 :: upTo rest c else upTo rest c

/-- The events of commit `c`. -/
def own : List (Nat × Event K V) → Nat → List (Event K V)
  | [], _ => []
  | x :: rest, c => if x.1 = c then x.2 :: own rest c else own rest c

def rowsAt (log : List (Nat × Event K V)) (c : Nat) : K → Option V := rows (fun _ => none) (upTo log c)

omit [DecidableEq K] in
theorem none_yet {c : Nat} : ∀ {log : List (Nat × Event K V)}, (∀ y, y ∈ log → c < y.1) → upTo log c = []
  | [], _ => rfl
  | x :: rest, late => by
    have high : ¬ x.1 ≤ c := Nat.not_le.2 (late x List.mem_cons_self)
    simp [upTo, high, none_yet fun y mem => late y (List.mem_cons_of_mem _ mem)]

omit [DecidableEq K] in
theorem next_commit (c : Nat) : ∀ {log : List (Nat × Event K V)}, (log.Pairwise fun a b => a.1 ≤ b.1) →
    upTo log (c + 1) = upTo log c ++ own log (c + 1)
  | [], _ => rfl
  | x :: rest, sorted => by
    obtain ⟨least, sorted⟩ := List.pairwise_cons.1 sorted
    have tail := next_commit c sorted
    by_cases low : x.1 ≤ c
    · have reached : x.1 ≤ c + 1 := by omega
      have other : ¬ x.1 = c + 1 := by omega
      rw [upTo, upTo, own, ite_cond_eq_true _ _ (eq_true reached), ite_cond_eq_true _ _ (eq_true low),
        ite_cond_eq_false _ _ (eq_false other), tail, List.cons_append]
    · have none_ : upTo rest c = [] := none_yet fun y mem => by have := least y mem; omega
      by_cases same : x.1 = c + 1
      · have reached : x.1 ≤ c + 1 := by omega
        rw [upTo, upTo, own, ite_cond_eq_true _ _ (eq_true reached), ite_cond_eq_false _ _ (eq_false low),
          ite_cond_eq_true _ _ (eq_true same), tail, none_, List.nil_append, List.nil_append]
      · have beyond : ¬ x.1 ≤ c + 1 := by omega
        rw [upTo, upTo, own, ite_cond_eq_false _ _ (eq_false beyond), ite_cond_eq_false _ _ (eq_false low),
          ite_cond_eq_false _ _ (eq_false same), tail]

theorem rows_step {log : List (Nat × Event K V)} (sorted : log.Pairwise fun a b => a.1 ≤ b.1) {c : Nat} (first : 0 < c) :
    rowsAt log c = rows (rowsAt log (c - 1)) (own log c) := by
  obtain ⟨p, rfl⟩ : ∃ p, c = p + 1 := ⟨c - 1, by omega⟩
  simp only [rowsAt, rows, Nat.add_sub_cancel, next_commit p sorted, List.foldl_append]

/-- The commit has a group in the page `(after, through]`. -/
def Grouped (S : V → Bool) (whole : Bool) (log : List (Nat × Event K V)) (after through c : Nat) : Prop :=
  after < c ∧ c ≤ through ∧ ∃ t, t ∈ tells S whole (rowsAt log (c - 1)) (own log c) ∧ t ≠ .nothing

/-- The commit changes a row that the selection admits before or after it. -/
def Selected (S : V → Bool) (log : List (Nat × Event K V)) (c : Nat) : Prop :=
  ∃ k, rowsAt log c k ≠ rowsAt log (c - 1) k ∧
    ((rowsAt log (c - 1) k).any S = true ∨ (rowsAt log c k).any S = true)

/-- Every selected commit of a page has a group in it. `page` is what `Read.FeedPage.a_page_gives_each_stored_version`
gives of the events, for a page that ends with a whole commit. -/
theorem fed {S : V → Bool} {whole : Bool} {log : List (Nat × Event K V)} {after through : Nat} {groups : List Nat}
    (sorted : log.Pairwise fun a b => a.1 ≤ b.1)
    (page : ∀ c, c ∈ groups ↔ Grouped S whole log after through c)
    (reads : ∀ x, x ∈ log → x.2.masked = true → whole = true)
    (alive : ∀ x, x ∈ log → ∀ v, x.2.after = some v → S v = true → x.2.live v = true) :
    ∀ c, Selected S log c → after < c → c ≤ through → c ∈ groups := by
  intro c ⟨k, differs, selected⟩ later ends
  have mem_own : ∀ {l : List (Nat × Event K V)} {e}, e ∈ own l c → ∃ x, x ∈ l ∧ x.2 = e := by
    intro l
    induction l with
    | nil => intro e mem; cases mem
    | cons x rest ih =>
      intro e mem
      rw [own] at mem
      split at mem
      · rcases List.mem_cons.1 mem with rfl | mem
        · exact ⟨x, List.mem_cons_self, rfl⟩
        · obtain ⟨y, there, same⟩ := ih mem
          exact ⟨y, List.mem_cons_of_mem _ there, same⟩
      · obtain ⟨y, there, same⟩ := ih mem
        exact ⟨y, List.mem_cons_of_mem _ there, same⟩
  rw [rows_step sorted (Nat.lt_of_le_of_lt (Nat.zero_le _) later)] at differs selected
  refine (page c).2 ⟨later, ends, a_selected_change_is_told (own log c) (rowsAt log (c - 1)) ?_ ?_ differs selected⟩
  · intro e mem masked
    obtain ⟨x, there, rfl⟩ := mem_own mem
    exact reads x there masked
  · intro e mem v after_ admits
    obtain ⟨x, there, rfl⟩ := mem_own mem
    exact alive x there v after_ admits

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
  · rw [leaving, ite_cond_eq_true _ _ (eq_true was), step, images]
  · have none_ : count S held = 0 := by
      cases held with
      | none => rfl
      | some v =>
        have denied : ¬ S v = true := by simpa [readable, clear] using was
        simp [count, denied]
    rw [leaving, ite_cond_eq_false _ _ (eq_false was), none_]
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

theorem a_masked_row_is_not_counted :
    told (fun _ => true) true (write true fun _ => true) (some 0) = .put 1 [] ∧
      step 1 (told (fun _ => true) true (write true fun _ => true) (some 0)) = 2 := ⟨rfl, rfl⟩

/-- The selection admits row `0` alone, and `1` replaces it. A reader of every row is told that something ended. -/
theorem a_restricted_reader_is_told_later :
    told (fun v => v == 0) false (write true fun _ => true) (some 0) = .nothing ∧
      told (fun v => v == 0) true (write true fun _ => true) (some 0) = .hidden := ⟨rfl, rfl⟩

end RTDB.Read.FeedTold
