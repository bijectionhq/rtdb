import Std

namespace RTDB.Erase.Scope

/-- An absent place inventory supplies no exclusion.
A row inventory must supply a witness for this table. -/
def placePossible (recorded : Option Bool) : Prop := recorded.getD true = true

def rowNamed (found : Option Bool) : Prop := found.getD false = true

def rowMatches (home placed : Bool) : Prop := home = true ∨ placed = true

theorem absence_excludes_no_place_and_names_no_row :
    placePossible none ∧ ¬rowNamed none := by
  simp [placePossible, rowNamed]

theorem evidence_for_a_known_table_agrees (home placed : Bool) :
    (placePossible (some (home || placed)) ↔ rowMatches home placed) ∧
      (rowNamed (some (home || placed)) ↔ rowMatches home placed) := by
  simp [placePossible, rowNamed, rowMatches]

structure Event (Table Iid : Type) where
  table : Table
  iid : Iid
  position : Nat

structure Erase (Table Iid : Type) where
  meets : Table → Iid → Prop
  bound : Nat

def Erase.material (x : Erase Table Iid) (event : Event Table Iid) : Prop :=
  x.meets event.table event.iid ∧ event.position < x.bound

def greatestBound (bounds : List Nat) : Nat := bounds.foldr max 0

theorem below_greatest_bound (bounds : List Nat) (position : Nat) :
    position < greatestBound bounds ↔ ∃ bound ∈ bounds, position < bound := by
  induction bounds with
  | nil => simp [greatestBound]
  | cons bound tail ih =>
    change position < max bound (greatestBound tail) ↔ _
    have beforeMax : position < max bound (greatestBound tail) ↔
        position < bound ∨ position < greatestBound tail := by omega
    rw [beforeMax, ih]
    constructor
    · rintro (before | ⟨prior, member, earlier⟩)
      · exact ⟨bound, List.mem_cons.mpr (.inl rfl), before⟩
      · exact ⟨prior, List.mem_cons.mpr (.inr member), earlier⟩
    · rintro ⟨other, member, before⟩
      rcases List.mem_cons.mp member with rfl | inTail
      · exact .inl before
      · exact .inr ⟨other, inTail, before⟩

def retainRow (marker : Bool) (bound : Nat) (position : Option Nat) : Option Bool :=
  if marker || bound == 0 then some true else position.map fun committed => decide (bound ≤ committed)

theorem retain_marker (bound : Nat) (position : Option Nat) :
    retainRow true bound position = some true := by simp [retainRow]

theorem unresolved_material_refuses_rewrite (bound : Nat) (affected : 0 < bound) :
    retainRow false bound none = none := by
  simp [retainRow, Nat.ne_of_gt affected]

private theorem retain_known_row_drops_iff (bound position : Nat) :
    retainRow false bound (some position) = some false ↔ position < bound := by
  by_cases retained : bound ≤ position
  · have outside : ¬position < bound := by omega
    simp [retainRow, retained, outside]
  · have nonzero : bound ≠ 0 := by omega
    have before : position < bound := by omega
    simp [retainRow, nonzero, retained, before]

theorem drop_row_iff_material (erasures : List (Erase Table Iid)) (event : Event Table Iid)
    (touches : Erase Table Iid → Bool)
    (exactScope : ∀ erase, touches erase = true ↔ erase.meets event.table event.iid) :
    retainRow false (greatestBound ((erasures.filter touches).map Erase.bound))
        (some event.position) = some false ↔ ∃ erase ∈ erasures, erase.material event := by
  rw [retain_known_row_drops_iff, below_greatest_bound]
  constructor
  · rintro ⟨bound, inBounds, before⟩
    obtain ⟨erase, inScope, rfl⟩ := List.mem_map.mp inBounds
    obtain ⟨member, matchScope⟩ := List.mem_filter.mp inScope
    exact ⟨erase, member, (exactScope erase).mp matchScope, before⟩
  · rintro ⟨erase, member, matchScope, before⟩
    have inScope : erase ∈ erasures.filter touches :=
      List.mem_filter.mpr ⟨member, (exactScope erase).mpr matchScope⟩
    exact ⟨erase.bound, List.mem_map.mpr ⟨erase, inScope, rfl⟩, before⟩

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
