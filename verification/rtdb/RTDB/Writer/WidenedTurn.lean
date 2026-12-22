import Std

/-!
# A widened turn holds back every commit its original would

A dedicated turn keeps the footprint of the attempt that lost. A later commit that changes something the footprint reads
yields to the turn. A conflict decided below an erase is redeemed for a widened footprint, which names tables and index
sections and nothing else. If the widened footprint missed one change that the original sees, that commit and the
holder's could both pass.

The definitions follow `reservation.rs`: `Footprint.changed` is `Footprint::changed`, with `Part.recheck` the rule of
`DerivedMatcher::commit` for a guard, and `widen` is `Footprint::widened`. What a predicate, a key range, a place or an
instant admits is an arbitrary test, so the law holds for any of them. These facts of the code are premises:

* The statistics of a text answer and the member counts of a registry range move only by the weights of the entries they
  are given. Without an entry they stand.
* A census interval stands alone in its footprint. `DerivedFootprint::place_census_range` is its only constructor, and
  no caller combines its result. A combined one would answer every commit.
* `widened` keeps one section entry per section, for the first footprint that names it. Here every one is kept. The
  table of that entry adds nothing, since each table has an entry of its own.
-/

namespace RTDB.Writer.WidenedTurn

variable {Table Section Entry Row : Type}

/-- What a commit changes: tables it changes as a whole, row images by table, and signed index entries by section. -/
structure Candidate (Table Section Entry Row : Type) where
  wholesale : Table → Prop
  images : Table → List Row
  entries : Section → List Entry

/-- One projection of a signed dependency. -/
inductive Part (Section Entry Row : Type) where
  /-- Rows judged from their history, by place and valid time. -/
  | rows (asks : Row → Bool)
  /-- Entries of the sections, each under its own test, judged by candidate or by a sum. `registry` marks a membership
  range, whose section belongs to another table. -/
  | signed (registry : Bool) (sections : List (Section × (Entry → Bool))) (candidate : Entry → Bool)
      (weight : Nat → Entry → Int)

/-- The entries of a commit that a projection over `sections` reads. -/
def selected (c : Candidate Table Section Entry Row) (sections : List (Section × (Entry → Bool))) : List Entry :=
  sections.flatMap fun one => (c.entries one.1).filter one.2

def Part.recheck (c : Candidate Table Section Entry Row) : Part Section Entry Row → Prop
  | .rows _ => False
  | .signed _ sections candidate weight =>
      (∃ entry ∈ selected c sections, candidate entry = true) ∨ ∃ i, ((selected c sections).map (weight i)).sum ≠ 0

/-- The sections a projection depends on. -/
def Part.indexes : Part Section Entry Row → List Section
  | .rows _ => []
  | .signed _ sections _ _ => sections.map Prod.fst

/-- The sections of other tables whose members it selects. -/
def Part.registries : Part Section Entry Row → List Section
  | .signed true sections _ _ => sections.map Prod.fst
  | _ => []

/-- One guard of an attempt. -/
inductive Footprint (Table Section Entry Row : Type) where
  | predicate (table : Table) (asks : Row → Bool)
  /-- One interval of a place census. `asks` includes that the place was unoccupied before the commit. -/
  | census (table : Table) (index : Section) (asks : Entry → Bool)
  | signed (table : Table) (asks : Row → Bool) (parts : List (Part Section Entry Row))

/-- Whether the commit changes what the guard reads. `tableOf` is the table a section indexes. -/
def Footprint.changed (tableOf : Section → Table) (c : Candidate Table Section Entry Row) :
    Footprint Table Section Entry Row → Prop
  | .predicate table asks => c.wholesale table ∨ ∃ row ∈ c.images table, asks row = true
  | .census _ index asks => c.wholesale (tableOf index) ∨ ∃ entry ∈ c.entries index, asks entry = true
  | .signed table asks parts =>
      c.wholesale table ∨
      (∃ index ∈ parts.flatMap Part.registries, c.wholesale (tableOf index)) ∨
      (parts.flatMap Part.registries = [] ∧ ∃ row ∈ c.images table, asks row = true) ∨
      (∃ places, Part.rows places ∈ parts ∧ ∃ row ∈ c.images table, places row = true) ∨
      ∃ part ∈ parts, part.recheck c

def Footprint.tables (tableOf : Section → Table) : Footprint Table Section Entry Row → List Table
  | .predicate table _ => [table]
  | .census table index _ => [table, tableOf index]
  | .signed table _ parts => table :: (parts.flatMap Part.indexes).map tableOf

/-- Each section with the table of the predicate that names it. -/
def Footprint.sections : Footprint Table Section Entry Row → List (Table × Section)
  | .predicate _ _ => []
  | .census table index _ => [(table, index)]
  | .signed table _ parts => (parts.flatMap Part.indexes).map fun index => (table, index)

/-- Every row of a table. -/
def every (table : Table) : Footprint Table Section Entry Row := .predicate table fun _ => true

/-- Every entry of a section. -/
def wholePart (index : Section) : Part Section Entry Row :=
  .signed false [(index, fun _ => true)] (fun _ => true) fun _ _ => 0

def whole (named : Table × Section) : Footprint Table Section Entry Row :=
  .signed named.1 (fun _ => true) [wholePart named.2]

def widen (tableOf : Section → Table) (held : List (Footprint Table Section Entry Row)) :
    List (Footprint Table Section Entry Row) :=
  (held.flatMap (Footprint.tables tableOf)).map every ++ (held.flatMap Footprint.sections).map whole

/-- A projection answers only for an entry of a section it names. -/
theorem Part.touched {c : Candidate Table Section Entry Row} {part : Part Section Entry Row} (moved : part.recheck c) :
    ∃ index ∈ part.indexes, ∃ entry, entry ∈ c.entries index := by
  cases part with
  | rows _ => exact moved.elim
  | signed registry sections candidate weight =>
      have filled : selected c sections ≠ [] := by
        intro empty
        rcases moved with ⟨entry, present, _⟩ | ⟨i, moved⟩
        · rw [empty] at present
          exact absurd present (by simp)
        · rw [empty] at moved
          exact moved (by simp)
      obtain ⟨entry, present⟩ := List.exists_mem_of_ne_nil _ filled
      obtain ⟨one, listed, kept⟩ := List.mem_flatMap.mp present
      exact ⟨one.1, List.mem_map.mpr ⟨one, listed, rfl⟩, entry, (List.mem_filter.mp kept).1⟩

theorem registry_is_an_index {parts : List (Part Section Entry Row)} {index : Section}
    (named : index ∈ parts.flatMap Part.registries) : index ∈ parts.flatMap Part.indexes := by
  obtain ⟨part, listed, inside⟩ := List.mem_flatMap.mp named
  refine List.mem_flatMap.mpr ⟨part, listed, ?_⟩
  cases part with
  | rows _ => simp [Part.registries] at inside
  | signed registry sections _ _ =>
      cases registry with
      | false => simp [Part.registries] at inside
      | true => exact inside

theorem every_table {tableOf : Section → Table} {c : Candidate Table Section Entry Row}
    {held : List (Footprint Table Section Entry Row)} {one : Footprint Table Section Entry Row} {table : Table}
    (known : one ∈ held) (named : table ∈ one.tables tableOf)
    (touched : c.wholesale table ∨ ∃ row, row ∈ c.images table) :
    ∃ wide ∈ widen tableOf held, wide.changed tableOf c := by
  refine ⟨every table, List.mem_append.mpr (Or.inl (List.mem_map.mpr
    ⟨table, List.mem_flatMap.mpr ⟨one, known, named⟩, rfl⟩)), ?_⟩
  rcases touched with all | ⟨row, present⟩
  · exact Or.inl all
  · exact Or.inr ⟨row, present, rfl⟩

theorem every_entry {tableOf : Section → Table} {c : Candidate Table Section Entry Row}
    {held : List (Footprint Table Section Entry Row)} {one : Footprint Table Section Entry Row} {named : Table × Section}
    {entry : Entry} (known : one ∈ held) (inside : named ∈ one.sections) (present : entry ∈ c.entries named.2) :
    ∃ wide ∈ widen tableOf held, wide.changed tableOf c := by
  refine ⟨whole named, List.mem_append.mpr (Or.inr (List.mem_map.mpr
    ⟨named, List.mem_flatMap.mpr ⟨one, known, inside⟩, rfl⟩)), ?_⟩
  have read : entry ∈ selected c [(named.2, fun _ => true)] :=
    List.mem_flatMap.mpr ⟨(named.2, fun _ => true), List.mem_singleton.mpr rfl, List.mem_filter.mpr ⟨present, rfl⟩⟩
  have moved : (wholePart (Row := Row) named.2).recheck c := Or.inl ⟨entry, read, rfl⟩
  exact Or.inr (Or.inr (Or.inr (Or.inr ⟨wholePart named.2, List.mem_singleton.mpr rfl, moved⟩)))

/-- Every commit that changes one guard of the original changes one of the widened footprint. -/
theorem a_widened_footprint_covers_the_original {tableOf : Section → Table} {c : Candidate Table Section Entry Row}
    {held : List (Footprint Table Section Entry Row)} {one : Footprint Table Section Entry Row}
    (known : one ∈ held) (hit : one.changed tableOf c) : ∃ wide ∈ widen tableOf held, wide.changed tableOf c := by
  cases one with
  | predicate table asks =>
      refine every_table (table := table) known (List.mem_singleton.mpr rfl) ?_
      rcases hit with all | ⟨row, present, _⟩
      · exact Or.inl all
      · exact Or.inr ⟨row, present⟩
  | census table index asks =>
      rcases hit with all | ⟨entry, present, _⟩
      · exact every_table (table := tableOf index) known
          (List.mem_cons.mpr (Or.inr (List.mem_singleton.mpr rfl))) (Or.inl all)
      · exact every_entry (named := (table, index)) known (List.mem_singleton.mpr rfl) present
  | signed table asks parts =>
      have own : table ∈ (Footprint.signed table asks parts).tables tableOf := List.mem_cons.mpr (Or.inl rfl)
      rcases hit with all | ⟨index, named, all⟩ | ⟨_, row, present, _⟩ | ⟨_, _, row, present, _⟩ | ⟨part, inside, moved⟩
      · exact every_table known own (Or.inl all)
      · exact every_table (table := tableOf index) known
          (List.mem_cons.mpr (Or.inr (List.mem_map.mpr ⟨index, registry_is_an_index named, rfl⟩))) (Or.inl all)
      · exact every_table known own (Or.inr ⟨row, present⟩)
      · exact every_table known own (Or.inr ⟨row, present⟩)
      · obtain ⟨index, listed, entry, present⟩ := Part.touched moved
        exact every_entry (named := (table, index)) known
          (List.mem_map.mpr ⟨index, List.mem_flatMap.mpr ⟨part, inside, listed⟩, rfl⟩) present

/-- `Check::defer`: a commit yields where it changes a footprint of an earlier turn. -/
def Deferred (tableOf : Section → Table) (c : Candidate Table Section Entry Row)
    (rivals : List (List (Footprint Table Section Entry Row))) : Prop :=
  ∃ turn ∈ rivals, ∃ one ∈ turn, one.changed tableOf c

/-- A commit that would yield still yields when any one of the earlier turns was widened. -/
theorem a_widened_turn_defers_what_the_original_would {tableOf : Section → Table}
    {c : Candidate Table Section Entry Row} {before after : List (List (Footprint Table Section Entry Row))}
    {held : List (Footprint Table Section Entry Row)} (yields : Deferred tableOf c (before ++ held :: after)) :
    Deferred tableOf c (before ++ widen tableOf held :: after) := by
  obtain ⟨turn, listed, one, known, hit⟩ := yields
  rcases List.mem_append.mp listed with left | right
  · exact ⟨turn, List.mem_append.mpr (Or.inl left), one, known, hit⟩
  · rcases List.mem_cons.mp right with same | later
    · rw [same] at known
      exact ⟨widen tableOf held, List.mem_append.mpr (Or.inr (List.mem_cons.mpr (Or.inl rfl))),
        a_widened_footprint_covers_the_original known hit⟩
    · exact ⟨turn, List.mem_append.mpr (Or.inr (List.mem_cons.mpr (Or.inr later))), one, known, hit⟩

/-- The sections are needed: a commit can change an index entry the guard read and no row image of its table, and a
footprint of tables alone would let it pass. -/
theorem tables_alone_miss_an_entry :
    ∃ (c : Candidate Nat Nat Nat Nat) (one : Footprint Nat Nat Nat Nat),
      one.changed id c ∧ ¬ ∃ wide ∈ (one.tables id).map every, wide.changed id c := by
  refine ⟨⟨fun _ => False, fun _ => [], fun _ => [7]⟩, whole (0, 0), ?_, ?_⟩
  · have moved : (wholePart (Row := Nat) 0).recheck
        (⟨fun _ => False, fun _ => [], fun _ => [7]⟩ : Candidate Nat Nat Nat Nat) :=
      Or.inl ⟨7, by simp [selected], rfl⟩
    exact Or.inr (Or.inr (Or.inr (Or.inr ⟨wholePart 0, List.mem_singleton.mpr rfl, moved⟩)))
  · rintro ⟨wide, listed, hit⟩
    obtain ⟨table, _, rfl⟩ := List.mem_map.mp listed
    rcases hit with all | ⟨row, present, _⟩
    · exact all
    · exact absurd present (by simp)

end RTDB.Writer.WidenedTurn
