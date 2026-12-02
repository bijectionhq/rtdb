import Std

namespace RTDB.Reclaim

abbrev Incarnation := Nat
abbrev Position := Nat
abbrev Epoch := Nat
abbrev Digest := Nat
abbrev RootId := Nat

inductive Src where
  | source
  | external (id : Nat)
  deriving DecidableEq, BEq, Repr

inductive Name where
  | obj (producer : Incarnation) (sequence : Nat)
  | pos (position : Position)
  | src (stream : Src) (coordinate : Nat)
  | cut (position : Position)
  | key (domain : Incarnation) (generation : Nat)
  deriving DecidableEq, BEq, Repr

inductive Owner where
  | session (id : Incarnation)
  | hold (id : Nat)
  | fork (child : Incarnation)
  | recovery (checkpoint : Nat)
  deriving DecidableEq, BEq, Repr

inductive Reason where
  | released
  | sessionExpired
  | holdExpired
  | erased (position : Position)
  | disposed
  | floor
  deriving DecidableEq, BEq, Repr

structure Edge where
  child : Name
  digest : Digest
  deriving DecidableEq, BEq, Repr

abbrev Names := Name → Prop

def Subset (a b : Names) : Prop := ∀ x, a x → b x

def producer : Name → Option Incarnation
  | .obj p _ => some p
  | _ => none

theorem fresh_name_injective {p q : Incarnation} {a b : Nat}
    (same : Name.obj p a = Name.obj q b) : p = q ∧ a = b := by
  cases same
  exact ⟨rfl, rfl⟩

end RTDB.Reclaim
