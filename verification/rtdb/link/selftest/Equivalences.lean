import RTDB.Link.Generated

namespace RTDB.Link.Reference

def atOrBefore (a b : Nat) : Prop := a ≤ b

def hasRoom (used limit : Nat) : Prop := used < limit

end RTDB.Link.Reference

namespace RTDB.Link.precedence

theorem link_at_or_before (a b : Nat) : at_or_before a b ↔ Reference.atOrBefore a b :=
  Nat.le_iff_lt_or_eq.symm

theorem link_has_room (used limit : Nat) : has_room used limit ↔ Reference.hasRoom used limit :=
  Iff.rfl

end RTDB.Link.precedence
