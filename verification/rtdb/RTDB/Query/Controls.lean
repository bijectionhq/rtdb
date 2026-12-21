import RTDB.Query.MemoryAdmission
import RTDB.Query.SearchVisibility
import RTDB.Read.Visibility

namespace RTDB.Query.Controls

open RTDB.Read.Visibility

private def allows (label : Nat) : Bool := label == 1

private def visibleSample : List (Winner Nat Nat) := [.put 1 7]

private def mixedSample : List (Winner Nat Nat) := [.put 1 7, .put 2 9]

theorem identical_visible_rows_have_identical_rank_inputs :
    projectHistory allows [visibleSample] = projectHistory allows [mixedSample] := by
  decide

theorem evaluation_before_label_projection_changes_the_count :
    visibleSample.length ≠ mixedSample.length := by
  decide

theorem filtering_labels_before_winner_selection_can_resurrect_a_row :
    projectState allows [Winner.put 2 9] = [] ∧
      projectState allows [Winner.put 1 7, Winner.put 2 9] = [7] := by
  decide

open RTDB.Query.MemoryAdmission RTDB.Query.SearchVisibility

/-- Resource projection for a successful scan prefix at CandidateIids::build.
    Parent occupancy includes borrowed pages. The candidate grant is temporary.
    Polls are the measured suffix in the same window, through the final pull.
    Delivery here tests only the independent exclusive response cutoff. -/
def pageFits (p c parent child capacity allowance used : Nat) (polls : List Nat)
    (send cutoff : Nat) : Bool :=
  (reserveOrdinary p c parent child (256 + capacity * 16)).1 &&
    pollsFit allowance used polls && decide (send < cutoff)

/-- For an offer built from the supplied sorted unique IIDs, the request
    comes from the allocation length, even when fewer rows survive the residual. -/
theorem page_exact_iff {α : Type} (rows : List α) (key : α → Nat) (keep : α → Bool)
    (ids : List Nat) (p c parent child allowance used send cutoff : Nat) (polls : List Nat) :
    (if pageFits p c parent child ids.length allowance used polls send cutoff then
      some ((rows.filter (fun row => ids.contains (key row))).filter keep) else none) =
      some (rows.filter keep) ↔
    pageFits p c parent child ids.length allowance used polls send cutoff = true ∧
      Covers rows keep (fun row => ids.contains (key row)) := by
  cases h : pageFits p c parent child ids.length allowance used polls send cutoff <;>
    simp [-List.filter_filter, filter_exact_iff]

/-- A funded covering offer can replace a full residual traversal for the page observer.
    This does not equate physical CPU, peak counters, or transport acknowledgement. -/
theorem funded_cover {α : Type} (rows : List α) (keep nominate : α → Bool)
    (coverage : Covers rows keep nominate)
    (p c parent child capacity allowance used send cutoff : Nat) (polls : List Nat)
    (rootRoom : parent + (256 + capacity * 16) ≤ p)
    (scopeRoom : child + (256 + capacity * 16) ≤ c)
    (work : used + polls.sum < allowance) (live : send < cutoff) :
    (if pageFits p c parent child capacity allowance used polls send cutoff then
      some ((rows.filter nominate).filter keep) else none) = some (rows.filter keep) := by
  rw [(filter_exact_iff rows keep nominate).mpr coverage]
  simp [pageFits, ordinary_charge, rootRoom, scopeRoom, cheaper_polls_fit _ _ _ work, live]

/-- Temporary work may differ. After the candidate drops, a retained page still
    consumes room for the next reservation until its final reference drops. -/
theorem borrowed_page_distinguishes (held spare : Nat) (positive : 0 < held) :
    let limit := held + spare
    reserveOrdinary limit limit held 0 limit = (false, held) ∧
    reserveOrdinary limit limit 0 0 limit = (true, limit) := by
  have full : ¬ held + (held + spare) ≤ held + spare := by omega
  simp [ordinary_charge, full]

theorem one_budget_short :
    pageFits 272 272 0 0 1 2 0 [1] 3 4 = true ∧
    pageFits 272 272 1 0 1 2 0 [1] 3 4 = false ∧
    pageFits 272 272 0 0 1 2 0 [2, 0] 3 4 = false ∧
    pageFits 272 272 0 0 1 2 0 [1] 4 4 = false := by
  decide

#print axioms page_exact_iff
#print axioms funded_cover
#print axioms borrowed_page_distinguishes
#print axioms one_budget_short
#print axioms identical_visible_rows_have_identical_rank_inputs
#print axioms evaluation_before_label_projection_changes_the_count
#print axioms filtering_labels_before_winner_selection_can_resurrect_a_row

end RTDB.Query.Controls
