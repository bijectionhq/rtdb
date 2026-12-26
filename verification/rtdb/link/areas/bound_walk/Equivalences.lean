import RTDB.Link.Generated
import RTDB.Writer.BoundWalk

namespace RTDB.Link.bound_walk

open RTDB.Writer

theorem link_must_read_spec (resident flushed : Bool) :
    must_read_spec resident flushed ↔ BoundWalk.mustRead resident flushed := by
  simp [must_read_spec, BoundWalk.mustRead]

theorem link_allowed (armed writer : Bool) :
    allowed armed writer ↔ BoundWalk.allowed armed writer := by
  simp [allowed, BoundWalk.allowed]

theorem link_room (read limit : Nat) : room read limit ↔ BoundWalk.room read limit := by
  simp [room, BoundWalk.room] <;> omega

theorem link_cursor {K : Type} [Nonempty K] (last : Option K) (rows requested : Nat) :
    cursor last rows requested = BoundWalk.cursor last rows requested := by
  simp [cursor, BoundWalk.cursor]

theorem link_complete (visited ledgers : Nat) :
    complete visited ledgers ↔ BoundWalk.complete visited ledgers := by
  simp [complete, BoundWalk.complete]

#print axioms link_must_read_spec
#print axioms link_allowed
#print axioms link_room
#print axioms link_cursor
#print axioms link_complete

end RTDB.Link.bound_walk
