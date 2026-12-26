import RTDB.Link.Generated
import RTDB.Read.JoinPages

namespace RTDB.Link.spatial_join

open RTDB.Read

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
