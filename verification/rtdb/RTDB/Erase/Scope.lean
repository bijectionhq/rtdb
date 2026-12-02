import Std

namespace RTDB.Erase.Scope

structure Event (Table Iid : Type) where
  table : Table
  iid : Iid
  position : Nat

structure Erase (Table Iid : Type) where
  meets : Table → Iid → Prop
  bound : Nat

def Erase.material (x : Erase Table Iid) (event : Event Table Iid) : Prop :=
  x.meets event.table event.iid ∧ event.position < x.bound

inductive Summary (Table Iid : Type) where
  | unknown
  | known (tables : Table → Prop) (iids : Iid → Prop) (lo : Nat)

def Summary.covers (summary : Summary Table Iid) (event : Event Table Iid) : Prop :=
  match summary with
  | .unknown => True
  | .known tables iids lo => tables event.table ∧ iids event.iid ∧ lo ≤ event.position

def Summary.tainted (summary : Summary Table Iid) (x : Erase Table Iid) : Prop :=
  match summary with
  | .unknown => True
  | .known tables iids lo =>
      (∃ table iid, tables table ∧ iids iid ∧ x.meets table iid) ∧ lo < x.bound

theorem material_implies_tainted {x : Erase Table Iid} {summary : Summary Table Iid}
    {event : Event Table Iid} (covers : summary.covers event) (material : x.material event) :
    summary.tainted x := by
  cases summary with
  | unknown => trivial
  | known tables iids lo =>
      rcases covers with ⟨table, iid, position⟩
      rcases material with ⟨meets, before⟩
      exact ⟨⟨event.table, event.iid, table, iid, meets⟩, Nat.lt_of_le_of_lt position before⟩

theorem derived_material_implies_tainted {x : Erase Table Iid} {derived : Summary Table Iid}
    {inputs : List (Summary Table Iid)} {input : Summary Table Iid} (member : input ∈ inputs)
    {event : Event Table Iid} (covers : input.covers event) (material : x.material event)
    (coversAll : ∀ s ∈ inputs, ∀ e, s.covers e → derived.covers e) : derived.tainted x :=
  material_implies_tainted (coversAll input member event covers) material

end RTDB.Erase.Scope
