import RTDB.Read.PageLaws

set_option autoImplicit false

/-!
# RTDB.Read.Removal

A merge removes rows on purpose: rows past a birth's cut, rows another file holds, rows an erase covers. The law is that
nothing else goes, and that what an erase took never comes back.

`gone` names the rows a merge drops before it compares versions, and `left` the ones it then keeps. `hide` names the rows a
reader passes over by the same rules, whether a file still holds them or not. An erase hides every older version of its row,
so the hidden versions are the older end of the history. Verus `compaction_step` proves the decisions:

* `a_merge_loses_only_what_an_erase_hides` concludes `KeepsShown`, for a cut before the erase as well.
* `a_masked_version_never_comes_back`: a version stored under one mask reads alike under every later one.
* `a_same_time_row_goes_only_where_a_newer_one_decides` concludes the premise of `parts_left_show`.

By reading: a reader applies to a row in a file the rule the merge applied to it, and its masks hold every erase the merge
applied.
-/

namespace RTDB.Read.Removal

open RTDB.Read.VisibleWindow RTDB.Read.ServedPage RTDB.Read.PageLaws

variable {V : Type}

/-- Of the first `shown` versions, the ones no erase hides, the newest of every instant is kept. -/
def KeepsShown (versions : List Span) (cut shown : Nat) (kept : Nat → Bool) (from_ to_ : Int) : Prop :=
  ∀ i t, i < shown → from_ ≤ t → t < to_ → Newest versions cut i t → kept i = true

/-- What the older end of a history does not change: the newest version of an instant in its newer end. -/
theorem newest_in_front {front back : List (Version V)} {cut i : Nat} {t : Int}
    (found : Newest (front.map spanOf) cut i t) :
    i < front.length ∧ Newest ((front ++ back).map spanOf) cut i t := by
  obtain ⟨⟨v, present, admitted, defined⟩, first⟩ := found
  obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp present
  have short : i < front.length := by simpa using inside
  have same : ∀ j, j ≤ i → ((front ++ back).map spanOf)[j]? = (front.map spanOf)[j]? := by
    intro j before
    have within : j < (front.map spanOf).length := Nat.lt_of_le_of_lt before inside
    rw [List.map_append, List.getElem?_append_left within]
  exact ⟨short, ⟨v, (same i (Nat.le_refl i)).trans present, admitted, defined⟩,
    fun j before w held low => first j before w ((same j (Nat.le_of_lt before)).symm.trans held) low⟩

/-- A reader passes over whatever a merge left of the hidden versions. -/
theorem hidden_shows_nothing {hide : Version V → Bool} (left : Nat → Bool) (cut : Nat) :
    ∀ (back : List (Version V)) (n : Nat), (∀ v, v ∈ back → hide v = true) →
      (keep left cut n back).filter (fun v => !hide v) = []
  | [], _, _ => rfl
  | v :: rest, n, all => by
    have later := hidden_shows_nothing left cut rest (n + 1) fun w member => all w (List.mem_cons_of_mem v member)
    have here : ¬ (fun v => !hide v) v = true := by simp [all v List.mem_cons_self]
    by_cases taken : v.at_ ≤ cut ∧ left n = true
    · simp only [keep, ite_eq_left taken]
      rw [List.filter_cons_of_neg (p := fun v => !hide v) here]
      exact later
    · simp only [keep, ite_eq_right taken]
      exact later

theorem reader_sees_the_front {hide : Version V → Bool} (left : Nat → Bool) (cut : Nat) (back : List (Version V))
    (hidden : ∀ v, v ∈ back → hide v = true) :
    ∀ (front : List (Version V)) (n : Nat), (∀ v, v ∈ front → hide v = false) →
      (keep left cut n (front ++ back)).filter (fun v => !hide v) = keep left cut n front
  | [], n, _ => hidden_shows_nothing left cut back n hidden
  | v :: rest, n, shown => by
    have later := reader_sees_the_front left cut back hidden rest (n + 1)
      fun w member => shown w (List.mem_cons_of_mem v member)
    have here : (fun v => !hide v) v = true := by simp [shown v List.mem_cons_self]
    show (keep left cut n (v :: (rest ++ back))).filter (fun v => !hide v) = keep left cut n (v :: rest)
    by_cases taken : v.at_ ≤ cut ∧ left n = true
    · simp only [keep, ite_eq_left taken]
      rw [List.filter_cons_of_pos (p := fun v => !hide v) here, later]
    · simp only [keep, ite_eq_right taken]
      exact later

/-- Only what was meant to go is gone. The merge drops the rows `gone`, keeps `left` of the rest, and a reader that hides
at least `gone` reads the same at the cut from its output as from the whole history. -/
theorem only_what_was_meant_to_go {log front back : List (Version V)} {gone hide : Version V → Bool} {left : Nat → Bool}
    {cut : Nat} {from_ to_ t : Int}
    (meant : ∀ v, gone v = true → hide v = true)
    (met : log.filter (fun v => !gone v) = front ++ back)
    (shown : ∀ v, v ∈ front → hide v = false) (hidden : ∀ v, v ∈ back → hide v = true)
    (newest : KeepsShown ((front ++ back).map spanOf) cut front.length left from_ to_) (after : from_ ≤ t) (before : t < to_) :
    show_ ((keep left cut 0 (log.filter (fun v => !gone v))).filter (fun v => !hide v)) t =
      show_ ((log.filter (fun v => !hide v)).filter (fun v => decide (v.at_ ≤ cut))) t := by
  have twice : log.filter (fun v => !hide v) = (log.filter (fun v => !gone v)).filter (fun v => !hide v) := by
    rw [List.filter_filter]
    apply List.filter_congr
    intro v _
    cases dropped : gone v with
    | false => simp
    | true => simp [meant v dropped]
  have whole : front.filter (fun v => !hide v) = front :=
    List.filter_eq_self.mpr fun v member => by simp [shown v member]
  have empty : back.filter (fun v => !hide v) = [] :=
    List.filter_eq_nil_iff.mpr fun v member => by simp [hidden v member]
  have read : log.filter (fun v => !hide v) = front := by
    rw [twice, met, List.filter_append, whole, empty, List.append_nil]
  rw [read, met, reader_sees_the_front left cut back hidden front 0 shown]
  exact kept_shows left cut t front 0 fun i found => by
    obtain ⟨short, still⟩ := newest_in_front (back := back) found
    rw [Nat.zero_add]
    exact newest i t short after before still

/-- An erased row never comes back: a reader whose masks hide a version never shows it, whatever a file still holds. -/
theorem a_hidden_version_is_never_shown {stored : List (Version V)} {hide : Version V → Bool} {t : Int} {v : Version V}
    (found : show_ (stored.filter (fun v => !hide v)) t = some v) : hide v = false := by
  have held := (List.mem_filter.mp (shown_member _ t v found)).2
  simpa using held

/-- The rows of one time, each cut down to the parts no newer row of that time covers. `left i t` says that a part of row `i`
covers the instant, and the rows show there what the whole rows show. -/
theorem parts_left_show {log : List (Version V)} {left : Nat → Int → Bool} {cut : Nat} {t : Int}
    (parts : ∀ i, Newest (log.map spanOf) cut i t → left i t = true) :
    show_ (keep (fun i => left i t) cut 0 log) t = show_ (log.filter (fun v => decide (v.at_ ≤ cut))) t :=
  kept_shows (fun i => left i t) cut t log 0 fun i found => by
    rw [Nat.zero_add]
    exact parts i found

/-- Control: a merge that drops a version no reader hides brings the older one back. -/
theorem a_row_dropped_for_no_reason_revives_another :
    let log : List (Version Nat) := [⟨0, 10, false, 2, 8⟩, ⟨0, 10, false, 1, 7⟩]
    (show_ (log.filter (fun v => !decide (v.at_ = 2))) 5).map Version.value ≠ (show_ log 5).map Version.value := by decide

/-- Control: a reader that hides one version and not the older ones behind it shows a row the erase took. -/
theorem an_erase_that_stops_at_one_version_revives_another :
    let log : List (Version Nat) := [⟨0, 10, false, 2, 8⟩, ⟨0, 10, false, 1, 7⟩]
    (show_ (log.filter (fun v => !decide (v.at_ = 2))) 5).map Version.value = some 7 := by decide

#print axioms only_what_was_meant_to_go
#print axioms a_hidden_version_is_never_shown
#print axioms parts_left_show

end RTDB.Read.Removal
