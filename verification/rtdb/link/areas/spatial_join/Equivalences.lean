import RTDB.Link.Generated
import RTDB.Read.JoinPages

namespace RTDB.Link.spatial_join

open RTDB.Read

def rankOf : LeftRank → JoinPages.LeftRank
  | .Text => .text
  | .Spatial => .spatial
  | .ExactVector => .exactVector
  | .ApproximateVector => .approximateVector
  | .ImplicitVector => .implicitVector

def pageOf : LeftPage → JoinPages.LeftPage
  | .Unsupported => .unsupported
  | .EmbeddedCursor => .embeddedCursor
  | .Ranked limit => .ranked limit

def faultOf : LeftFault → JoinPages.LeftFault
  | .Unsupported => .unsupported
  | .EmbeddedCursor => .embeddedCursor
  | .Limit => .limit

theorem link_nearest_page_spec (rank : LeftRank) (limit : Nat) (embedded : Bool) :
    pageOf (nearest_page_spec rank limit embedded) = JoinPages.nearestPage (rankOf rank) limit embedded := by
  unfold nearest_page_spec rankOf JoinPages.nearestPage
  cases rank <;> cases embedded <;>
    simp only [pageOf, Bool.false_eq_true, or_self, or_true, or_false, ite_true, ite_false]

theorem link_left_issue (page : LeftPage) (rows : Nat) :
    (left_issue page rows).map faultOf = JoinPages.leftIssue (pageOf page) rows := by
  cases page with
  | Unsupported => rfl
  | EmbeddedCursor => rfl
  | Ranked limit =>
      by_cases fits : 0 < limit ∧ limit ≤ rows <;> simp [left_issue, pageOf, faultOf, JoinPages.leftIssue, fits]

theorem nearest_rank_is_exact (rank : LeftRank) (limit rows : Nat) (embedded : Bool) :
    left_issue (nearest_page_spec rank limit embedded) rows = none ↔
      (rankOf rank = .text ∨ rankOf rank = .spatial ∨ rankOf rank = .exactVector) ∧
        embedded = false ∧ 0 < limit ∧ limit ≤ rows := by
  rw [← JoinPages.nearest_source_iff, ← link_nearest_page_spec, ← link_left_issue]
  simp

#print axioms link_nearest_page_spec
#print axioms link_left_issue
#print axioms nearest_rank_is_exact

theorem link_cursor_room (skip : Option Nat) (rows : Nat) :
    cursor_room skip rows ↔ JoinPages.cursorRoom skip rows := by
  cases skip with
  | none => simp [cursor_room, JoinPages.cursorRoom]
  | some done =>
      change done < rows ↔ ∃ rest, rows = done + 1 + rest
      constructor
      · intro fits
        exact ⟨rows - (done + 1), by omega⟩
      · rintro ⟨rest, length⟩
        omega

theorem resumes_a_full_page {L : Type} (page : List L) (done : Nat) :
    cursor_room (some done) page.length ↔ 0 < (page.drop done).length :=
  (link_cursor_room _ _).trans (JoinPages.a_cursor_leaves_a_row page done)

#print axioms link_cursor_room
#print axioms resumes_a_full_page

end RTDB.Link.spatial_join
