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

#print axioms identical_visible_rows_have_identical_rank_inputs
#print axioms evaluation_before_label_projection_changes_the_count
#print axioms filtering_labels_before_winner_selection_can_resurrect_a_row

end RTDB.Query.Controls
