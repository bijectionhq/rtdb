import Std

/-! A selection takes the rows of one holder at every place whose label flows to the reader's.

The reader guards what it read with two guards. One says that the rows at the places that it returned rows from stand as they
were. The other says that no other place that the reader may see has a row of the selection.
A write at a place that the reader may not see changes neither guard. A write that changes the selection at a place that it may
see breaks one of them. -/

set_option autoImplicit false

namespace RTDB.Read.ClearedPlaces

section Labels

variable {Tag : Type}

/-- A tag flows to itself and to its stem. -/
def tagFlows (stem : Tag → Option Tag) (tag held : Tag) : Prop := tag = held ∨ stem tag = some held

/-- A clause holds alternatives, so it flows to another when each alternative of the other covers one of its own. -/
def clauseFlows (stem : Tag → Option Tag) (clause held : List Tag) : Prop :=
  ∀ want ∈ held, ∃ tag ∈ clause, tagFlows stem tag want

/-- Each clause of the label flows to a clause of the reader. -/
def flows (stem : Tag → Option Tag) (label reader : List (List Tag)) : Prop :=
  ∀ clause ∈ label, ∃ held ∈ reader, clauseFlows stem clause held

theorem public_flows (stem : Tag → Option Tag) (reader : List (List Tag)) : flows stem [] reader := by
  intro clause member
  cases member

theorem flows_refl (stem : Tag → Option Tag) (label : List (List Tag)) : flows stem label label :=
  fun clause member => ⟨clause, member, fun tag inClause => ⟨tag, inClause, Or.inl rfl⟩⟩

/-- A stem has no stem of its own, because it ends before the first separator. -/
theorem flows_trans (stem : Tag → Option Tag) (rooted : ∀ tag root, stem tag = some root → stem root = none)
    {label middle reader : List (List Tag)} (first : flows stem label middle) (second : flows stem middle reader) :
    flows stem label reader := by
  intro clause member
  obtain ⟨between, inMiddle, toBetween⟩ := first clause member
  obtain ⟨held, inReader, toHeld⟩ := second between inMiddle
  refine ⟨held, inReader, fun want inHeld => ?_⟩
  obtain ⟨tag, inBetween, toWant⟩ := toHeld want inHeld
  obtain ⟨source, inClause, toTag⟩ := toBetween tag inBetween
  refine ⟨source, inClause, ?_⟩
  cases toTag with
  | inl same => rw [same]; exact toWant
  | inr root =>
    cases toWant with
    | inl same => exact Or.inr (root.trans (congrArg some same))
    | inr again =>
      rw [rooted source tag root] at again
      cases again

/-- A reader with more clauses sees every place that one with fewer sees. -/
theorem flows_mono (stem : Tag → Option Tag) {label reader wider : List (List Tag)} (within : ∀ clause ∈ reader, clause ∈ wider)
    (seen : flows stem label reader) : flows stem label wider := by
  intro clause member
  obtain ⟨held, inReader, covered⟩ := seen clause member
  exact ⟨held, within held inReader, covered⟩

end Labels

section Guard

variable {Place Key Row : Type}

/-- The table as one cut shows it. -/
abbrev Shown (Key Row : Type) := Key → Option Row

/-- The rows that the reader may see and that the residual filter wants. -/
def selected (placeOf : Key → Place) (sees : Place → Prop) (wants : Row → Prop) (shown : Shown Key Row) (key : Key) (row : Row) : Prop :=
  shown key = some row ∧ sees (placeOf key) ∧ wants row

/-- The wanted rows at the named places are the same at both cuts. RTDB asks more: that no commit between them changed one. -/
def unchanged (placeOf : Key → Place) (named : Place → Prop) (wants : Row → Prop) (before now : Shown Key Row) : Prop :=
  ∀ key row, named (placeOf key) → wants row → (before key = some row ↔ now key = some row)

/-- No other place that the reader may see has a wanted row. -/
def absent (placeOf : Key → Place) (sees named : Place → Prop) (wants : Row → Prop) (now : Shown Key Row) : Prop :=
  ∀ key row, now key = some row → sees (placeOf key) → ¬ named (placeOf key) → ¬ wants row

def holds (placeOf : Key → Place) (sees named : Place → Prop) (wants : Row → Prop) (before now : Shown Key Row) : Prop :=
  unchanged placeOf named wants before now ∧ absent placeOf sees named wants now

/-- The answer says nothing of the places that the reader may not see. -/
theorem read_ignores_hidden (placeOf : Key → Place) (sees : Place → Prop) (wants : Row → Prop) {one other : Shown Key Row}
    (agree : ∀ key, sees (placeOf key) → one key = other key) (key : Key) (row : Row) :
    selected placeOf sees wants one key row ↔ selected placeOf sees wants other key row := by
  constructor
  · rintro ⟨shown, seen, wanted⟩
    exact ⟨(agree key seen).symm.trans shown, seen, wanted⟩
  · rintro ⟨shown, seen, wanted⟩
    exact ⟨(agree key seen).trans shown, seen, wanted⟩

/-- Whatever a commit writes at places that the reader may not see, the guards judge as if it had not. -/
theorem guard_ignores_hidden (placeOf : Key → Place) (sees named : Place → Prop) (wants : Row → Prop)
    (visible : ∀ place, named place → sees place) {before now other : Shown Key Row}
    (agree : ∀ key, sees (placeOf key) → now key = other key) :
    holds placeOf sees named wants before now ↔ holds placeOf sees named wants before other := by
  constructor
  · rintro ⟨same, none⟩
    refine ⟨fun key row at_ wanted => ?_, fun key row shown seen other_ => ?_⟩
    · rw [← agree key (visible _ at_)]; exact same key row at_ wanted
    · exact none key row ((agree key seen).trans shown) seen other_
  · rintro ⟨same, none⟩
    refine ⟨fun key row at_ wanted => ?_, fun key row shown seen other_ => ?_⟩
    · rw [agree key (visible _ at_)]; exact same key row at_ wanted
    · exact none key row ((agree key seen).symm.trans shown) seen other_

/-- Where the reader names each place that it returned a row from, guards that hold leave the whole selection as it was read. -/
theorem guard_is_complete (placeOf : Key → Place) (sees named : Place → Prop) (wants : Row → Prop) {before now : Shown Key Row}
    (returned : ∀ key row, selected placeOf sees wants before key row → named (placeOf key))
    (held : holds placeOf sees named wants before now) (key : Key) (row : Row) :
    selected placeOf sees wants before key row ↔ selected placeOf sees wants now key row := by
  obtain ⟨same, none⟩ := held
  constructor
  · intro read
    exact ⟨(same key row (returned key row read) read.2.2).mp read.1, read.2⟩
  · rintro ⟨shown, seen, wanted⟩
    by_cases at_ : named (placeOf key)
    · exact ⟨(same key row at_ wanted).mpr shown, seen, wanted⟩
    · exact absurd wanted (none key row shown seen at_)

/-- A grant that a commit adds, changes or takes at a place that the reader may see breaks the guards. -/
theorem visible_change_breaks (placeOf : Key → Place) (sees named : Place → Prop) (wants : Row → Prop) {before now : Shown Key Row}
    (returned : ∀ key row, selected placeOf sees wants before key row → named (placeOf key)) (key : Key) (row : Row)
    (changed : ¬ (selected placeOf sees wants before key row ↔ selected placeOf sees wants now key row)) :
    ¬ holds placeOf sees named wants before now :=
  fun held => changed (guard_is_complete placeOf sees named wants returned held key row)

end Guard

#print axioms flows_trans
#print axioms flows_mono
#print axioms read_ignores_hidden
#print axioms guard_ignores_hidden
#print axioms guard_is_complete
#print axioms visible_change_breaks

end RTDB.Read.ClearedPlaces
