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

What each reason means for a reader is the caller's: a recorded erase covers the
row, or no retained read can ask for it. The merge step's theorems
(`RTDB.Repr.Merge`) say when the merge gives each reason.
-/

namespace RTDB.Repr.Account

inductive Reason where
  | capped | unowned | overwritten | expired | masked | marked | superseded
deriving DecidableEq

/-- What a merge does with one row it read. -/
inductive Fate where
  | kept
  | left (why : Reason)
deriving DecidableEq

/-- The count `account.rs` checks. The Rust spec `balanced` has the same body. -/
def balanced (read split kept capped unowned overwritten expired masked marked superseded : Int) : Prop :=
  read + split = kept + capped + unowned + overwritten + expired + masked + marked + superseded

variable {α : Type}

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

end RTDB.Repr.Account
