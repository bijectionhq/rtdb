set_option autoImplicit false

/-!
# RTDB.Repr.Account

A rewrite that accounts for every row it read loses none without a recorded reason.

A rewrite retires its inputs, so what it does not write is gone. The merge says of
each row what became of it: kept, or left out for one of seven reasons. It
publishes only counts, and the publication checks three things on them (`account.rs`):

* what was read, with the rows a split added, is what was kept and what was left
  out (`balanced`);
* each reason that left a row out was granted by the job, before a row was read;
* the outputs hold as many rows as were kept, over every input.

`nothing_lost` says what that gives. The outputs hold rows the merge kept, in the
order of the merge, so when the counts agree they hold all of them. One function decides
and counts each fate (`row_fate.rs`), and Verus proves that the counts are those of the
fates (`the_counts_are_those_of_the_fates`), which is the premise `count` here. A row read is
then in the output, or a granted reason leaves it out.

The premise `held` comes from the same proof. Verus states the outputs by the places of
their rows (`merge_order.rs`), and `inMergeOrder` and `keptCount` are its two definitions.
`every_place_is_written_or_left` is `nothing_lost` for them, and the link
(`RTDB.Link.compaction_step.a_rewrite_loses_nothing`) states it for the Rust source.

What each reason means for a reader is the caller's: a recorded erase covers the
row, or no retained read can ask for it. The merge step's theorems
(`RTDB.Repr.Merge`) say when the merge gives each reason.
-/

namespace RTDB.Repr.Account

inductive Reason where
  | capped | overwritten | expired | masked | marked | superseded | dropped
deriving DecidableEq

/-- What a merge does with one row it read. -/
inductive Fate where
  | kept
  | left (why : Reason)
deriving DecidableEq

/-- The count `account.rs` checks. The Rust spec `balanced` has the same body. -/
def balanced (read split kept capped overwritten expired masked marked superseded dropped : Int) : Prop :=
  read + split = kept + capped + overwritten + expired + masked + marked + superseded + dropped

variable {α : Type}

/-- Empty groups have no output. A nonempty group keeps its slot even after a gap. -/
def outputNumber (slot count : Nat) : Option Nat :=
  if count = 0 then none else some slot

theorem outputNumber_iff (slot number : Nat) (rows : List α) :
    outputNumber slot rows.length = some number ↔ rows ≠ [] ∧ slot = number := by
  cases rows <;> simp [outputNumber]

/-- Skipping empty groups preserves all rows in output order. -/
theorem skipping_empty_preserves_rows (groups : List (Nat × List α)) :
    ((groups.filter fun g => (outputNumber g.1 g.2.length).isSome).map Prod.snd).flatten =
      (groups.map Prod.snd).flatten := by
  induction groups with
  | nil => rfl
  | cons group rest ih =>
    rcases group with ⟨slot, rows⟩
    cases rows <;> simp [outputNumber] at ih ⊢ <;> rw [ih]

def keptOf (rows : List (α × Fate)) : List α :=
  (rows.filter (fun row => decide (row.2 = .kept))).map (fun row => row.1)

def leftOf (rows : List (α × Fate)) (why : Reason) : List α :=
  (rows.filter (fun row => decide (row.2 = .left why))).map (fun row => row.1)

theorem mem_keptOf {rows : List (α × Fate)} {x : α} (member : (x, Fate.kept) ∈ rows) : x ∈ keptOf rows :=
  List.mem_map.mpr ⟨(x, .kept), List.mem_filter.mpr ⟨member, decide_eq_true rfl⟩, rfl⟩

theorem mem_leftOf {rows : List (α × Fate)} {x : α} {why : Reason} (member : (x, Fate.left why) ∈ rows) :
    x ∈ leftOf rows why :=
  List.mem_map.mpr ⟨(x, .left why), List.mem_filter.mpr ⟨member, decide_eq_true rfl⟩, rfl⟩

/-- **Nothing is lost.** `counted` is the number of rows the merge says it kept. The outputs hold kept rows in merge
order, and as many as were counted, and each reason that left a row out was granted. Then the outputs are the kept rows,
and each row read is in them or has a granted reason. -/
theorem nothing_lost {rows : List (α × Fate)} {written : List α} {granted : Reason → Prop} {counted : Nat}
    (held : written.Sublist (keptOf rows)) (count : counted = (keptOf rows).length)
    (covers : written.length = counted) (grants : ∀ why, leftOf rows why ≠ [] → granted why) :
    written = keptOf rows ∧ ∀ row ∈ rows, row.1 ∈ written ∨ ∃ why, row.2 = .left why ∧ granted why := by
  have same : written = keptOf rows := held.eq_of_length (covers.trans count)
  refine ⟨same, ?_⟩
  intro row member
  obtain ⟨x, fate⟩ := row
  cases fate with
  | kept =>
    refine Or.inl ?_
    rw [same]
    exact mem_keptOf member
  | left why =>
    exact Or.inr ⟨why, rfl, grants why (List.ne_nil_of_mem (mem_leftOf member))⟩

def Fate.isKept : Fate → Bool
  | .kept => true
  | .left _ => false

/-- The fates of the rows from `place` on, each with the place of its row in merge order. -/
def placed (place : Nat) : List Fate → List (Nat × Fate)
  | [] => []
  | fate :: rest => (place, fate) :: placed (place + 1) rest

/-- `written` holds places of kept rows only, each at most once and in merge order. `kept` tells of the rows from `place`
on. The Rust spec `in_merge_order` has the same body. -/
def inMergeOrder : List Nat → List Bool → Nat → Prop
  | written, [], _ => written = []
  | written, kept :: rest, place =>
      if written.head? = some place then kept = true ∧ inMergeOrder written.tail rest (place + 1)
      else inMergeOrder written rest (place + 1)

/-- How many rows are kept, as the Rust spec `kept_count` counts them. -/
def keptCount : List Bool → Nat
  | [] => 0
  | kept :: rest => if kept = true then 1 + keptCount rest else keptCount rest

theorem keptOf_kept (x : α) (rows : List (α × Fate)) : keptOf ((x, .kept) :: rows) = x :: keptOf rows := by
  simp [keptOf]

theorem keptOf_left (x : α) (why : Reason) (rows : List (α × Fate)) :
    keptOf ((x, .left why) :: rows) = keptOf rows := by
  simp [keptOf]

theorem sublist_of_order {fates : List Fate} {written : List Nat} {place : Nat}
    (order : inMergeOrder written (fates.map Fate.isKept) place) :
    written.Sublist (keptOf (placed place fates)) := by
  induction fates generalizing written place with
  | nil =>
    have empty : written = [] := by simpa [inMergeOrder] using order
    rw [empty]
    exact List.nil_sublist _
  | cons fate rest ih =>
    rw [List.map_cons, inMergeOrder] at order
    by_cases here : written.head? = some place
    · rw [ite_eq_left here] at order
      obtain ⟨isKept, later⟩ := order
      cases written with
      | nil => simp at here
      | cons first others =>
        have same : first = place := by simpa using here
        cases fate with
        | left why => simp [Fate.isKept] at isKept
        | kept =>
          rw [placed, keptOf_kept, same]
          exact List.cons_sublist_cons.mpr (ih later)
    · rw [ite_eq_right here] at order
      cases fate with
      | left why =>
        rw [placed, keptOf_left]
        exact ih order
      | kept =>
        rw [placed, keptOf_kept]
        exact List.Sublist.cons _ (ih order)

theorem keptOf_length (place : Nat) (fates : List Fate) :
    (keptOf (placed place fates)).length = keptCount (fates.map Fate.isKept) := by
  induction fates generalizing place with
  | nil => simp [placed, keptOf, keptCount]
  | cons fate rest ih =>
    cases fate with
    | left why =>
      rw [placed, keptOf_left, ih]
      simp [Fate.isKept, keptCount]
    | kept =>
      rw [placed, keptOf_kept, List.length_cons, ih]
      simp [Fate.isKept, keptCount] <;> omega

theorem mem_placed {fates : List Fate} {place row : Nat} {fate : Fate} (found : fates[row]? = some fate) :
    (place + row, fate) ∈ placed place fates := by
  induction fates generalizing place row with
  | nil => simp at found
  | cons first rest ih =>
    cases row with
    | zero =>
      have same : first = fate := by simpa using found
      simp [placed, same]
    | succ row =>
      rw [List.getElem?_cons_succ] at found
      have later := ih (place := place + 1) found
      have moved : place + (row + 1) = place + 1 + row := by omega
      rw [moved, placed]
      exact List.mem_cons_of_mem _ later

theorem fate_of_placed {fates : List Fate} {place : Nat} {row : Nat × Fate} (member : row ∈ placed place fates) :
    row.2 ∈ fates := by
  induction fates generalizing place with
  | nil => simp [placed] at member
  | cons first rest ih =>
    rw [placed] at member
    rcases List.mem_cons.mp member with same | later
    · rw [same]
      exact List.mem_cons.mpr (Or.inl rfl)
    · exact List.mem_cons_of_mem _ (ih later)

theorem left_of_placed {fates : List Fate} {place : Nat} {why : Reason}
    (present : leftOf (placed place fates) why ≠ []) : Fate.left why ∈ fates := by
  obtain ⟨x, member⟩ := List.exists_mem_of_ne_nil _ present
  obtain ⟨row, held, _⟩ := List.mem_map.mp member
  obtain ⟨inside, same⟩ := List.mem_filter.mp held
  have why_left : row.2 = .left why := by simpa using same
  rw [← why_left]
  exact fate_of_placed inside

/-- `nothing_lost` for outputs given by the places of their rows: outputs in merge order that hold as many rows as were
kept hold each kept row, and any other row was left out for a granted reason. -/
theorem every_place_is_written_or_left {fates : List Fate} {written : List Nat} {granted : Reason → Prop}
    (order : inMergeOrder written (fates.map Fate.isKept) 0)
    (count : written.length = keptCount (fates.map Fate.isKept))
    (grants : ∀ why, Fate.left why ∈ fates → granted why) :
    written = keptOf (placed 0 fates) ∧
      ∀ (place : Nat) (fate : Fate), fates[place]? = some fate →
        place ∈ written ∨ ∃ why, fate = .left why ∧ granted why := by
  have lost := nothing_lost (granted := granted) (sublist_of_order order) (keptOf_length 0 fates).symm count
    (fun why present => grants why (left_of_placed present))
  refine ⟨lost.1, fun place fate found => ?_⟩
  have member := mem_placed (place := 0) found
  rw [Nat.zero_add] at member
  exact lost.2 _ member

/-- A merge that drops its second row and counts it as kept writes one row for two, and is refused. -/
theorem a_lost_row_is_seen :
    ([1] : List Nat).Sublist (keptOf [(1, .kept), (2, .kept)]) ∧
      ([1] : List Nat).length ≠ (keptOf [((1 : Nat), Fate.kept), (2, .kept)]).length := by
  decide

/-- Without its reason a row left out does not balance. -/
theorem an_unexplained_row_is_seen : ¬ balanced 2 0 1 0 0 0 0 0 0 0 := by
  unfold balanced
  omega

#print axioms nothing_lost
#print axioms outputNumber_iff
#print axioms skipping_empty_preserves_rows
#print axioms every_place_is_written_or_left

end RTDB.Repr.Account
