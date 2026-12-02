import RTDB.Core.History

namespace RTDB.Reclaim

abbrev Incarnation := RTDB.Core.Incarnation
abbrev Position := RTDB.Core.Pos
abbrev Epoch := RTDB.Core.Epoch
abbrev Digest := RTDB.Core.Digest
abbrev RootId := Nat

abbrev Src := RTDB.Core.Src
abbrev Name := RTDB.Core.Name

inductive Owner where
  | session (id : Incarnation)
  | hold (id : Nat)
  | fork (child : Incarnation)
  | recovery (checkpoint : Nat)
  deriving DecidableEq, Repr

inductive Reason where
  | released
  | sessionExpired
  | holdExpired
  | erased (position : Position)
  | disposed
  | floor
  deriving DecidableEq, Repr

structure Edge where
  child : Name
  digest : Digest
  deriving DecidableEq, Repr

abbrev Names := Name → Prop

def Subset (a b : Names) : Prop := ∀ x, a x → b x

def producer : Name → Option Incarnation
  | .obj object => some object.incarnation
  | _ => none

theorem fresh_name_injective {p q : Incarnation} {a b : Nat}
    (same : RTDB.Core.Name.obj ⟨p, a⟩ = .obj ⟨q, b⟩) : p = q ∧ a = b := by
  cases same
  exact ⟨rfl, rfl⟩

end RTDB.Reclaim
