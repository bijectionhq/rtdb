import Std

set_option autoImplicit false

/-!
# RTDB.Read.CutCensus

Which events the census of a cut counts.

A filtered fork counts the rows it copies, and a capped fork, a restore and a
register edit rebuild the count from the retained history, which by then can hold
commits from after the cut. The census of a cut must not see them
(`later_commits_change_no_count`), and must not count an image of an earlier
generation of the table (`an_earlier_generation_is_not_counted`). An erase is the
exception: the row it removed is gone at every cut (`an_erase_always_counts`).

`stale` and `counted` are those of `rtdb_fold_persisted::census::counted`, linked
by the area `cut_census`.
-/

namespace RTDB.Read.CutCensus

/-- The image was written before the table's present generation began. -/
def stale (generation : Nat) (written : Option Nat) : Bool :=
  decide (0 < generation) && match written with
    | some at_ => decide (at_ < generation)
    | none => true

def counted (erase put afterCut stale : Bool) : Bool := (erase || !afterCut) && !(put && stale)

structure Event where
  position : Nat
  erase : Bool
  put : Bool
  written : Option Nat

def counts (cut generation : Nat) (e : Event) : Bool :=
  counted e.erase e.put (decide (cut < e.position)) (stale generation e.written)

/-- The events a census of `cut` folds. -/
def census (cut generation : Nat) (history : List Event) : List Event := history.filter (counts cut generation)

/-- A census rebuilt later, over a history that has grown, folds the events it would have folded at the cut. -/
theorem later_commits_change_no_count (cut generation : Nat) (history later : List Event)
    (after : ∀ e ∈ later, cut < e.position) (keeps : ∀ e ∈ later, e.erase = false) :
    census cut generation (history ++ later) = census cut generation history := by
  have none_counted : later.filter (counts cut generation) = [] := by
    rw [List.filter_eq_nil_iff]
    intro e member
    simp [counts, counted, after e member, keeps e member]
  simp [census, List.filter_append, none_counted]

theorem an_earlier_generation_is_not_counted (cut generation written : Nat) (e : Event)
    (put : e.put = true) (at_ : e.written = some written) (older : written < generation) :
    counts cut generation e = false := by
  have positive : 0 < generation := Nat.lt_of_le_of_lt (Nat.zero_le _) older
  simp [counts, counted, stale, put, at_, older, positive]

theorem an_erase_always_counts (cut generation : Nat) (e : Event) (erase : e.erase = true) (put : e.put = false) :
    counts cut generation e = true := by
  simp [counts, counted, erase, put]

inductive Image where
  | held | lost | ended
  deriving DecidableEq

/-- Only an emptied image whose count has yet to be settled is a loss. -/
def latest (emptied ended : Bool) : Image :=
  if !emptied then .held else if ended then .ended else .lost

inductive Return where
  | out | whole | removal
  deriving DecidableEq

/-- A fork omits every post-cut event, even an erase which affects an ordinary rebuild. -/
def takeBack (put afterCut prior rowEnded eventEnded : Bool) : Return :=
  if afterCut then .out
  else if !put then .whole
  else if rowEnded || prior then .out
  else if eventEnded then .removal else .whole

theorem loss_requires_unsettled_content (emptied ended : Bool) :
    latest emptied ended = .lost ↔ emptied = true ∧ ended = false := by
  cases emptied <;> cases ended <;> simp [latest]

theorem removal_iff (put afterCut prior rowEnded eventEnded : Bool) :
    takeBack put afterCut prior rowEnded eventEnded = .removal ↔
      put = true ∧ afterCut = false ∧ prior = false ∧ rowEnded = false ∧ eventEnded = true := by
  cases put <;> cases afterCut <;> cases prior <;> cases rowEnded <;> cases eventEnded <;> simp [takeBack]

theorem settled_put_never_returns (cut generation : Nat) (e : Event) (put : e.put = true) (ended : Bool) :
    takeBack e.put (decide (cut < e.position)) (stale generation e.written) true ended = .out := by
  simp [takeBack, put]

theorem later_erase_changes_only_rebuild (cut generation : Nat) (e : Event)
    (erase : e.erase = true) (put : e.put = false) (later : cut < e.position) (rowEnded eventEnded : Bool) :
    counts cut generation e = true ∧
      takeBack e.put (decide (cut < e.position)) (stale generation e.written) rowEnded eventEnded = .out := by
  exact ⟨an_erase_always_counts cut generation e erase put, by simp [takeBack, later]⟩

end RTDB.Read.CutCensus
