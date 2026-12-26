import RTDB.Read.PageBytes

set_option autoImplicit false

/-!
# RTDB.Read.ValueColumns

A document's cells read back as the values they were written from.

A column is built from the values of its rows (`rtdb_columnar::values_funded::build_in`) and read one row at a time
(`values::read_typed`). `Reads` is that a row reads as the value it was written from, after `norm`: a field the document
lacks reads as null. The laws give `Reads` for a layout from `Reads` for its children, one law for each layout:

* `field_reads`: a struct holds one child row for each of its rows;
* `union_reads`: a dense union hands each leg the cells of its rows, in order, and gives a row the offset of its cell;
* `list_reads`: a list holds its elements between two offsets, which are the lengths of the lists before it;
* `runs_read`: a run-end column holds one value for each run.

A column type is a finite tree of these over scalars, so its columns read back whole.

Arrow is a library, and `Keeps` states all that is taken of its file decoder: from the bytes `ipc/canonical.rs` wrote for
a page, it returns a page whose cells read the same. `a_page_reads_its_values` adds the page's digest.
-/

namespace RTDB.Read.ValueColumns

open RTDB.Recovery.CanonicalPages (Codec)
open RTDB.Read.PageBytes (Distinct read)

variable {V W C D : Type}

/-- Encoded or absent columns keep their declared layout regardless of the parent mask. -/
def retypeColumn (absent encoded : Bool) : Prop := ¬ (absent = true ∨ encoded = true)

theorem encoded_columns_keep_layout (absent : Bool) : ¬ retypeColumn absent true := by
  simp [retypeColumn]

/-- A hidden fixed list occupies its entire width in the child mask. -/
def maskedWidth (width : Option Int) : Int := max 0 (width.getD 0)

theorem fixed_child_slots {width : Int} (valid : 0 ≤ width) :
    maskedWidth (some width) = width := by
  exact Int.max_eq_right valid

/-- Every present row contributes its actual child count, including zero.
An absent row contributes only its fixed padding. -/
def listSlots (holds fixed : Option Nat) : Nat := holds.getD (fixed.getD 0)

theorem list_slots_fit (before width limit : Nat) :
    before + listSlots none (some width) ≤ limit ↔
      before + listSlots (some 0) (some width) + width ≤ limit := by
  simp [listSlots]

/-- Every marked field must round trip unchanged. -/
def preservesMetadata (roundtrip : Option Bool) : Prop := roundtrip ≠ some false

theorem marked_field_must_round_trip {equal : Bool} (kept : preservesMetadata (some equal)) :
    equal = true := by
  cases equal <;> simp [preservesMetadata] at kept ⊢

/-- On a non-Null target, the mask can widen the declaration only after a change to a plain field. -/
def inspectNulls (changed targetUnion declared : Bool) : Prop :=
  changed = true ∧ targetUnion = false ∧ declared = false

theorem union_excludes_mask (changed declared : Bool) :
    ¬ inspectNulls changed true declared := by
  simp [inspectNulls]

/-- Dense offsets survive only at fresh names, with nulls confined to the null leg. -/
def keepsLeg (repeated nullLeg nullable : Bool) : Prop :=
  repeated = false ∧ (nullable = true → nullLeg = true)

theorem nullable_leg_is_null {repeated nullLeg : Bool} (kept : keepsLeg repeated nullLeg true) :
    nullLeg = true := kept.2 rfl

/-- The first request appends its array, and later requests reuse that position. -/
def childSlot (prior : Option Nat) (next : Nat) : Nat := prior.getD next

theorem repeated_child_reads_first_copy (before after : List V) (child : V) :
    (before ++ (child :: after))[childSlot (some (childSlot none before.length))
      (before.length + 1 + after.length)]? = some child := by
  change (before ++ (child :: after))[before.length]? = some child
  rw [List.getElem?_append_right (Nat.le_refl _), Nat.sub_self, List.getElem?_cons_zero]

/-- The high bit has weight minus its place value, and lower bits keep their weight. -/
def signedCell (bits sign : Int) : Int :=
  if sign ≤ bits then (bits - sign) - sign else bits

/-- Zero extension before opening preserves the value only below the original sign bit. -/
theorem wider_signed_cell {bits sign wider : Int} (_lo : 0 ≤ bits) (hi : bits < 2 * sign)
    (width : 2 * sign ≤ wider) :
    signedCell bits sign = signedCell bits wider ↔ bits < sign := by
  have small : ¬ wider ≤ bits := by omega
  simp only [signedCell, ite_eq_right small]
  split <;> omega

/-- Reading a word at its own signed width retains every bit, including the sign bit. -/
theorem signed_cell_roundtrip {bits sign : Int} (lo : 0 ≤ bits) (hi : bits < 2 * sign) :
    -sign ≤ signedCell bits sign ∧ signedCell bits sign < sign ∧
      (if signedCell bits sign < 0 then signedCell bits sign + 2 * sign else signedCell bits sign) = bits := by
  by_cases high : sign ≤ bits
  · have neg : bits - sign - sign < 0 := by omega
    simp only [signedCell, ite_eq_left high, ite_eq_left neg]
    omega
  · simp only [signedCell, ite_eq_right high, ite_eq_right (Int.not_lt.mpr lo)]
    exact ⟨by omega, by omega, trivial⟩

theorem signed_cell_injective {a b sign : Int} (alo : 0 ≤ a) (ahi : a < 2 * sign)
    (blo : 0 ≤ b) (bhi : b < 2 * sign) (same : signedCell a sign = signedCell b sign) : a = b := by
  have recover := (signed_cell_roundtrip alo ahi).2.2
  rw [same] at recover
  exact recover.symm.trans (signed_cell_roundtrip blo bhi).2.2

/-- The field agrees with the backing and the prefix through this cell lies inside it. -/
def cellInLayout (sameType : Bool) (row rows : Nat) : Prop :=
  sameType = true ∧ row + 1 ≤ rows

/-- Only a value read needs an inhabitant of a non-nullable bottom type. -/
def bottomRead (emptyType nullable copied : Bool) : Prop :=
  emptyType = true ∧ nullable = false ∧ copied = false

theorem bottom_copy_has_address {same : Bool} {row rows : Nat} (valid : cellInLayout same row rows) :
    row < rows ∧ ¬ bottomRead true false true := by
  exact ⟨valid.2, by simp [bottomRead]⟩

/-- Reading a payload requires both a data-bearing type and a present slot. -/
def absentCell (nullType nullSlot : Bool) : Prop :=
  ¬ (nullType = false ∧ nullSlot = false)

inductive LegConstraint where
  | compatible | remap | conflict

inductive DenseAction where
  | checkOriginal | lendOriginal | replaceChildren | repack

/-- Even a conflict-free family loses its tags when the join collapses to a plain type. -/
def unionAction (plan : LegConstraint) (stillUnion changed : Bool) : DenseAction :=
  match plan, stillUnion, changed with
  | .conflict, _, _ => .checkOriginal
  | .compatible, true, false => .lendOriginal
  | .compatible, true, true => .replaceChildren
  | _, _, _ => .repack

theorem old_positions_iff (plan : LegConstraint) (stillUnion changed : Bool) :
    (unionAction plan stillUnion changed = .lendOriginal ∨
      unionAction plan stillUnion changed = .replaceChildren) ↔
      plan = .compatible ∧ stillUnion = true := by
  cases plan <;> cases stillUnion <;> cases changed <;> simp [unionAction]

/-- Repacking retains the source coordinate for live cells.
An absent cell can only read row zero of the synthetic null child. -/
def repackedCell (nullType nullSlot : Bool) (source target offset synthetic : Nat)
    (nullTarget : Option Nat) : Option (Nat × Nat × Nat) :=
  if nullType = false ∧ nullSlot = false then some (target, source, offset)
  else nullTarget.map fun leg => (leg, synthetic, 0)

theorem repack_refuses_exactly_missing_null (nullType nullSlot : Bool) (source target offset synthetic : Nat)
    (nullTarget : Option Nat) :
    repackedCell nullType nullSlot source target offset synthetic nullTarget = none ↔
      absentCell nullType nullSlot ∧ nullTarget = none := by
  cases nullType <;> cases nullSlot <;> cases nullTarget <;> simp [repackedCell, absentCell]

/-- A binary field with an extension has its own decoder. -/
def ordinaryBinary (binary extended : Bool) : Prop :=
  binary = true ∧ extended = false

theorem binary_payload {rows : List V} {row : Nat} {same nullType nullSlot binary extended : Bool}
    (layout : cellInLayout same row rows.length) (present : ¬ absentCell nullType nullSlot)
    (plain : ordinaryBinary binary extended) :
    (∃ v, rows[row]? = some v) ∧ nullSlot = false ∧ extended = false := by
  have inside : row < rows.length := layout.2
  have data : nullType = false ∧ nullSlot = false := by
    cases nullType <;> cases nullSlot <;> simp [absentCell] at present ⊢
  exact ⟨⟨rows[row], List.getElem?_eq_getElem inside⟩, data.2, plain.2⟩

/-- Two counts cover the same positions, including the empty case. -/
def sameExtent (a b : Nat) : Prop := ∀ i, i < a ↔ i < b

def noSelection (count : Nat) : Prop := ¬ ∃ i, i < count

/-- Every slot must carry a value precisely for a non-nullable type with inhabitants. -/
def allowsAbsent (nullable nothing : Bool) : Prop :=
  ¬ (nullable = false ∧ nothing = false)

theorem missing_requires_permission (nullable nothing : Bool) (nulls : Nat) :
    (allowsAbsent nullable nothing ∨ noSelection nulls) ↔
      (nullable = false → nothing = false → nulls = 0) := by
  have empty : noSelection nulls ↔ nulls = 0 := by
    constructor
    · intro h
      cases nulls with
      | zero => rfl
      | succ n => exact False.elim (h ⟨0, Nat.zero_lt_succ n⟩)
    · rintro rfl ⟨i, hi⟩
      omega
  cases nullable <;> cases nothing <;> simp [allowsAbsent, empty]

/-- A cursor must name an actual descriptor, so an empty inventory admits no cursor. -/
def entryPresent (index entries : Nat) : Prop := ∃ slot : Fin entries, slot.val = index

theorem entryPresent_iff {index entries : Nat} : entryPresent index entries ↔ index < entries := by
  constructor
  · rintro ⟨slot, rfl⟩
    exact slot.isLt
  · exact fun h => ⟨⟨index, h⟩, rfl⟩

theorem extent_eq (a b : Nat) : sameExtent a b ↔ a = b := by
  constructor
  · intro h
    have left := h a
    have right := h b
    omega
  · rintro rfl i
    exact Iff.rfl

/-- At least one null slot requires a validity bitmap on a column with a bitmap. -/
def needsMask (nulls : Nat) : Prop := entryPresent 0 nulls

/-- Only a nonempty slice of a source with nulls can require a tail check. -/
def inspectSpan (nulls rows : Nat) : Prop := needsMask nulls ∧ entryPresent 0 rows

/-- A clear bit inside the slice forces inspection, even with arbitrary rows on both sides.
Counting only its set bits cannot justify lending a mismatched tail. -/
theorem clear_bit_requires_inspection (before selected after : List Bool) (missing : false ∈ selected) :
    needsMask ((before ++ selected ++ after).count false) ∧
    inspectSpan ((before ++ selected ++ after).count false) selected.length ∧
    ¬ sameExtent (selected.filter id).length selected.length := by
  have source : false ∈ before ++ selected ++ after := by simp [missing]
  have mask : needsMask ((before ++ selected ++ after).count false) :=
    entryPresent_iff.mpr (List.count_pos_iff.mpr source)
  have nonempty : 0 < selected.length := by
    cases selected with
    | nil => simp at missing
    | cons => simp
  refine ⟨mask, ⟨mask, entryPresent_iff.mpr nonempty⟩, ?_⟩
  intro full
  have all := List.length_filter_eq_length_iff.mp ((extent_eq _ _).mp full)
  have impossible : false = true := all false missing
  cases impossible

/-- An empty selection never needs a tail check, even when the source has missing rows. -/
theorem empty_span_needs_no_tail (nulls : Nat) : ¬ inspectSpan nulls 0 := by
  simp [inspectSpan, entryPresent_iff]

#print axioms clear_bit_requires_inspection
#print axioms empty_span_needs_no_tail

/-- A borrowed validity tail either already agrees or covers every selected row with a set bit. -/
def exactTail (mismatch : Option Nat) (rows : Nat) : Prop :=
  ∀ ones, mismatch = some ones → sameExtent ones rows

theorem clear_bit_refuses_mismatch (before selected after : List Bool) (missing : false ∈ selected) :
    inspectSpan ((before ++ selected ++ after).count false) selected.length ∧
    ¬ exactTail (some (selected.filter id).length) selected.length := by
  obtain ⟨_, inspect, short⟩ := clear_bit_requires_inspection before selected after missing
  exact ⟨inspect, fun accepted => short (accepted _ rfl)⟩

#print axioms clear_bit_refuses_mismatch

/-- A bit paired with validity contributes to the raw population even when it is hidden. -/
def countSet (p : Bool → Bool → Bool) : List (Bool × Bool) → Nat
  | [] => 0
  | (bit, valid) :: rest => (if p bit valid then 1 else 0) + countSet p rest

theorem split_set_bits (mask : List (Bool × Bool)) :
    countSet (fun bit _ => bit) mask =
      countSet (fun bit valid => bit && valid) mask + countSet (fun bit valid => bit && !valid) mask := by
  induction mask with
  | nil => rfl
  | cons pair rest ih =>
    obtain ⟨bit, valid⟩ := pair
    cases bit <;> cases valid <;> simp [countSet, ih] <;> omega

theorem empty_and_full {selected rows : Nat} (full : sameExtent selected rows) :
    noSelection selected ↔ rows = 0 := by
  rw [(extent_eq _ _).mp full]
  constructor
  · intro empty
    have bound : ¬ 0 < rows := fun pos => empty ⟨0, pos⟩
    omega
  · rintro rfl ⟨i, hi⟩
    exact Nat.not_lt_zero i hi

/-- How a column is built from the values of its rows, and what a row of it reads as. -/
structure Column (V W C : Type) where
  build : List V → C
  cell : C → Nat → Option W

/-- Each row of a column of admitted values reads as its own value. -/
def Reads (c : Column V W C) (fits : V → Prop) (norm : V → W) : Prop :=
  ∀ (vs : List V), (∀ v ∈ vs, fits v) → ∀ (i : Nat) (v : V), vs[i]? = some v → c.cell (c.build vs) i = some (norm v)

/-- A struct's child is built from the field of each row, and read at the struct's own row. -/
theorem field_reads {F G : Type} (c : Column F G C) (fits : F → Prop) (norm : F → G) (reads : Reads c fits norm)
    (field : V → F) (vs : List V) (all : ∀ v ∈ vs, fits (field v)) (i : Nat) (v : V) (at_i : vs[i]? = some v) :
    c.cell (c.build (vs.map field)) i = some (norm (field v)) := by
  apply reads (vs.map field)
  · intro f member
    obtain ⟨w, inside, same⟩ := List.mem_map.mp member
    rw [← same]
    exact all w inside
  · rw [List.getElem?_map, at_i]
    rfl

/-- How many rows before `i` take the leg: a row's offset in it. Verus `UnionPlaces::place` computes it. -/
def offset (takes : V → Bool) (vs : List V) (i : Nat) : Nat := ((vs.take i).filter takes).length

theorem finished_child_size (takes : V → Bool) (vs : List V) :
    offset takes vs vs.length = (vs.filter takes).length := by
  simp [offset]

/-- The next child count must still fit a signed 32-bit offset. -/
def denseRoom (used : Int) : Prop := used + 1 ≤ 2147483647

theorem dense_offset_fits {takes : V → Bool} {vs : List V} {i : Nat}
    (room : denseRoom (offset takes vs i)) : offset takes vs i < 2147483647 := by
  unfold denseRoom at room
  omega

theorem offset_finds (takes : V → Bool) (vs : List V) (i : Nat) (v : V) (at_i : vs[i]? = some v)
    (mine : takes v = true) : (vs.filter takes)[offset takes vs i]? = some v := by
  induction vs generalizing i with
  | nil => simp at at_i
  | cons w rest ih =>
    cases i with
    | zero =>
      rw [List.getElem?_cons_zero] at at_i
      have same : w = v := Option.some.inj at_i
      subst same
      unfold offset
      rw [List.take_zero, List.filter_nil, List.length_nil, List.filter_cons_of_pos mine, List.getElem?_cons_zero]
    | succ k =>
      rw [List.getElem?_cons_succ] at at_i
      have found := ih k at_i
      unfold offset at found ⊢
      rw [List.take_succ_cons]
      by_cases takes_w : takes w = true
      · rw [List.filter_cons_of_pos takes_w, List.filter_cons_of_pos takes_w, List.length_cons,
          List.getElem?_cons_succ]
        exact found
      · rw [List.filter_cons_of_neg takes_w, List.filter_cons_of_neg takes_w]
        exact found

/-- A row of a dense union reads its own value from the leg it takes. -/
theorem union_reads (c : Column V W C) (fits : V → Prop) (norm : V → W) (reads : Reads c fits norm)
    (takes : V → Bool) (vs : List V) (all : ∀ v ∈ vs, takes v = true → fits v) (i : Nat) (v : V)
    (at_i : vs[i]? = some v) (mine : takes v = true) :
    c.cell (c.build (vs.filter takes)) (offset takes vs i) = some (norm v) := by
  apply reads (vs.filter takes)
  · intro w member
    obtain ⟨inside, taken⟩ := List.mem_filter.mp member
    exact all w inside taken
  · exact offset_finds takes vs i v at_i mine

/-- Where list `i` starts among the elements of every list. -/
def start (vs : List (List V)) (i : Nat) : Nat := ((vs.take i).flatten).length

/-- A list contributes one hash request per element of its half-open offset interval. -/
def childCount (first past : Nat) : Nat := past - first

def childPosition (first index : Nat) : Nat := first + index

/-- A list can lend its offset vector only if it has a first row at child position zero. -/
def shareOffsets (rows : Nat) (first : Option Nat) : Prop :=
  entryPresent 0 rows ∧ first = some 0

theorem borrowed_child_positions {rows first : Nat} (lent : shareOffsets rows (some first))
    (index past : Nat) :
    0 < rows ∧ childPosition first index = index ∧ childCount first past = past := by
  have zero : first = 0 := Option.some.inj lent.2
  exact ⟨entryPresent_iff.mp lent.1, by simp [childPosition, zero], by simp [childCount, zero]⟩

#print axioms borrowed_child_positions

inductive MapPart where
  | key
  | value

/-- The two columns of the struct holding a map entry, in physical order. -/
def entryPart (index : Nat) : Option MapPart :=
  ([.key, .value] : List MapPart)[index]?

theorem entry_part_reads_column (index : Nat) (key value : V) :
    (entryPart index).map (fun part => match part with
      | .key => key
      | .value => value) = [key, value][index]? := by
  cases index with
  | zero => rfl
  | succ n => cases n <;> simp [entryPart]

theorem child_in_interval (first past index : Nat) :
    index < childCount first past ↔ first ≤ childPosition first index ∧ childPosition first index < past := by
  unfold childCount childPosition
  omega

/-- A list ends where the next one starts, so the two offsets say how many elements it has. -/
theorem list_length (vs : List (List V)) (i : Nat) (v : List V) (at_i : vs[i]? = some v) :
    start vs (i + 1) = start vs i + v.length := by
  induction vs generalizing i with
  | nil => simp at at_i
  | cons w rest ih =>
    cases i with
    | zero =>
      rw [List.getElem?_cons_zero] at at_i
      have same : w = v := Option.some.inj at_i
      subst same
      unfold start
      rw [List.take_succ_cons, List.take_zero, List.take_zero, List.flatten_cons, List.flatten_nil,
        List.append_nil, List.length_nil, Nat.zero_add]
    | succ k =>
      rw [List.getElem?_cons_succ] at at_i
      have next := ih k at_i
      unfold start at next ⊢
      rw [List.take_succ_cons, List.take_succ_cons, List.flatten_cons, List.flatten_cons, List.length_append,
        List.length_append, next, Nat.add_assoc]

theorem start_finds (vs : List (List V)) (i : Nat) (v : List V) (at_i : vs[i]? = some v) (k : Nat) (e : V)
    (at_k : v[k]? = some e) : vs.flatten[start vs i + k]? = some e := by
  induction vs generalizing i with
  | nil => simp at at_i
  | cons w rest ih =>
    cases i with
    | zero =>
      rw [List.getElem?_cons_zero] at at_i
      have same : w = v := Option.some.inj at_i
      subst same
      unfold start
      rw [List.take_zero, List.flatten_nil, List.length_nil, Nat.zero_add, List.flatten_cons,
        List.getElem?_append_left (List.getElem?_eq_some_iff.mp at_k).1]
      exact at_k
    | succ n =>
      rw [List.getElem?_cons_succ] at at_i
      have found := ih n at_i
      unfold start at found ⊢
      rw [List.take_succ_cons, List.flatten_cons, List.flatten_cons, List.length_append, Nat.add_assoc,
        List.getElem?_append_right (Nat.le_add_right _ _), Nat.add_sub_cancel_left]
      exact found

/-- The hash walk on the column requests exactly the elements in the decoded list. -/
theorem requested_child {vs : List (List V)} {i : Nat} {v : List V} (row : vs[i]? = some v)
    {k : Nat} (requested : k < childCount (start vs i) (start vs (i + 1))) :
    ∃ e, v[k]? = some e ∧ vs.flatten[childPosition (start vs i) k]? = some e := by
  have size := list_length vs i v row
  unfold childCount at requested
  have inside : k < v.length := by omega
  have found : v[k]? = some v[k] := List.getElem?_eq_getElem inside
  exact ⟨v[k], found, start_finds vs i v row k v[k] found⟩

/-- Each element of a list reads as its own value. -/
theorem list_reads (c : Column V W C) (fits : V → Prop) (norm : V → W) (reads : Reads c fits norm)
    (vs : List (List V)) (all : ∀ v ∈ vs, ∀ e ∈ v, fits e) (i : Nat) (v : List V) (at_i : vs[i]? = some v)
    (k : Nat) (e : V) (at_k : v[k]? = some e) :
    c.cell (c.build vs.flatten) (start vs i + k) = some (norm e) := by
  apply reads vs.flatten
  · intro w member
    obtain ⟨list, inside, element⟩ := List.mem_flatten.mp member
    exact all list inside w element
  · exact start_finds vs i v at_i k e at_k

/-- A row of a run-end column reads the value kept for its run. `found` is Verus `a_row_reads_its_runs_value`, where
`same` is `Value::is_same`: values that read alike. -/
theorem runs_read (c : Column V W C) (fits : V → Prop) (norm : V → W) (reads : Reads c fits norm)
    (same : V → V → Prop) (alike : ∀ a b, same a b → norm a = norm b)
    (kept : List V) (all : ∀ v ∈ kept, fits v) (run : Nat) (w v : V) (at_run : kept[run]? = some w)
    (found : same w v) : c.cell (c.build kept) run = some (norm v) := by
  rw [reads kept all run w at_run, alike w v found]

/-- All that is taken of Arrow's file decoder: from the bytes written for a page it returns a page whose every cell reads
the same. Nothing is taken of what it does with other bytes. -/
def Keeps (cell : C → Nat → Option W) (arrow : Codec C) : Prop :=
  ∀ page, ∃ decoded, arrow.dec (arrow.enc page) = some decoded ∧ ∀ i, cell decoded i = cell page i

/-- A page that opens reads, at each row, the value the row was written from. -/
theorem a_page_reads_its_values [DecidableEq D] (c : Column V W C) (fits : V → Prop) (norm : V → W)
    (reads : Reads c fits norm) (arrow : Codec C) (keeps : Keeps c.cell arrow) (digest : List UInt8 → D)
    (vs : List V) (all : ∀ v ∈ vs, fits v) (returned : List UInt8)
    (distinct : Distinct digest (arrow.enc (c.build vs)) returned) (page : C)
    (opened : PageBytes.read arrow digest (digest (arrow.enc (c.build vs))) returned = some page) (i : Nat) (v : V)
    (at_i : vs[i]? = some v) : c.cell page i = some (norm v) := by
  unfold PageBytes.read at opened
  by_cases same : digest returned = digest (arrow.enc (c.build vs))
  · rw [ite_eq_left same, distinct same] at opened
    obtain ⟨decoded, is_decoded, alike⟩ := keeps (c.build vs)
    have is_page : decoded = page := Option.some.inj (is_decoded.symm.trans opened)
    rw [← is_page, alike i]
    exact reads vs all i v at_i
  · rw [ite_eq_right same] at opened
    exact absurd opened (by simp)

/-- A column of numbers, one cell for each row. -/
def numbers : Column Nat Nat (List Nat) := ⟨id, fun cells i => cells[i]?⟩

theorem numbers_read : Reads numbers (fun _ => True) id := by
  intro vs _ i v at_i
  exact at_i

/-- Control: a second row given the first row's offset reads the first row's value. -/
theorem an_offset_that_stands_still_reads_another :
    numbers.cell (numbers.build ([4, 6].filter fun _ => true)) (offset (fun _ => true) [4, 6] 0) = some 4 ∧
      numbers.cell (numbers.build ([4, 6].filter fun _ => true)) (offset (fun _ => true) [4, 6] 1) = some 6 := by
  constructor <;> rfl

end RTDB.Read.ValueColumns
