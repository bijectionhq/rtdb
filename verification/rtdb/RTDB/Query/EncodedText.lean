import RTDB.Query.SearchVisibility

namespace RTDB.Query.EncodedText

abbrev Bytes := List UInt8
abbrev Table := UInt8 → Option Bytes

/-- 255 quotes precisely the next byte, even another 255. -/
def decode (table : Table) : Bytes → Option Bytes
  | [] => some []
  | code :: tail =>
    if code = 255 then
      match tail with
      | [] => none
      | b :: rest => (decode table rest).map (b :: ·)
    else (table code).bind fun chunk => (decode table tail).map (chunk ++ ·)

private def step (isPrefix : Bool) : Option Bytes → UInt8 → Option Bytes
  | none, _ => none
  | some [], _ => if isPrefix then some [] else none
  | some (x :: xs), b => if x == b then some xs else none

private def done (remaining : Option Bytes) : Bool := remaining == some []

/-- A mismatch is a state of the comparison. A malformed stream has no result. -/
private def scan (table : Table) (isPrefix : Bool) : Bytes → Option Bytes → Option Bool
  | [], state => some (done state)
  | code :: tail, state =>
    if code = 255 then
      match tail with
      | [] => none
      | b :: rest => scan table isPrefix rest (step isPrefix state b)
    else (table code).bind fun chunk => scan table isPrefix tail (chunk.foldl (step isPrefix) state)

def compareStream (table : Table) (stream literal : Bytes) (isPrefix : Bool) : Option Bool :=
  scan table isPrefix stream (some literal)

private theorem scan_fold (table : Table) (isPrefix : Bool) (stream : Bytes) (state : Option Bytes) :
    scan table isPrefix stream state =
      (decode table stream).map (fun bytes => done (bytes.foldl (step isPrefix) state)) := by
  cases stream with
  | nil => rfl
  | cons code tail =>
    by_cases esc : code = 255
    · cases tail with
      | nil => simp [scan, decode, esc]
      | cons b rest =>
        have ih := scan_fold table isPrefix rest (step isPrefix state b)
        cases decoded : decode table rest <;>
          simp [scan, decode, esc, ih, decoded]
    · rw [scan.eq_def, decode.eq_def]
      cases entry : table code with
      | none => simp [esc, entry]
      | some chunk =>
        have ih := scan_fold table isPrefix tail (chunk.foldl (step isPrefix) state)
        cases decoded : decode table tail <;> simp [esc, entry, ih, decoded, List.foldl_append]
termination_by stream.length

private theorem settled (isPrefix : Bool) (bytes : Bytes) (state : Option Bytes)
    (fixed : ∀ b, step isPrefix state b = state) :
    bytes.foldl (step isPrefix) state = state := by
  induction bytes with
  | nil => rfl
  | cons b rest ih => simpa only [List.foldl_cons, fixed] using ih

private theorem compare_bytes (bytes literal : Bytes) (isPrefix : Bool) :
    done (bytes.foldl (step isPrefix) (some literal)) =
      (if isPrefix then literal.isPrefixOf bytes else bytes == literal) := by
  induction bytes generalizing literal with
  | nil => cases literal <;> cases isPrefix <;> rfl
  | cons b rest ih =>
    cases literal with
    | nil =>
      cases isPrefix
      · change done (rest.foldl (step false) none) = false
        rw [settled false rest none (fun _ => rfl)]
        rfl
      · change done (rest.foldl (step true) (some [])) = true
        rw [settled true rest (some []) (fun _ => rfl)]
        rfl
    | cons x xs =>
      by_cases same : x = b
      · subst x
        rw [List.foldl_cons, show step isPrefix (some (b :: xs)) b = some xs by simp [step], ih]
        cases isPrefix <;> apply Bool.eq_iff_iff.mpr <;> simp [List.isPrefixOf]
      · rw [List.foldl_cons, show step isPrefix (some (x :: xs)) b = none by simp [step, same],
          settled isPrefix rest none (fun _ => rfl)]
        cases isPrefix <;> apply Bool.eq_iff_iff.mpr <;> simp [done, List.isPrefixOf, same, Ne.symm same]

theorem compare_decoded (table : UInt8 → Option (List UInt8)) (stream literal : List UInt8) (isPrefix : Bool) :
    compareStream table stream literal isPrefix =
      (decode table stream).map (fun bytes => if isPrefix then literal.isPrefixOf bytes else bytes == literal) := by
  simp only [compareStream, scan_fold, compare_bytes]

/-- Every occurrence keeps its own source dictionary. Only successful decodes can
    discharge this premise, including in the last, possibly short, group. -/
theorem grouped_comparison {H : Type} (source : H → Nat) (pages : List Nat) (resolved : List H)
    (unique : pages.Nodup) (covered : ∀ row ∈ resolved, source row ∈ pages)
    (table : Nat → Table) (stream value : H → Bytes) (literal : Bytes) (isPrefix : Bool)
    (stored : ∀ h ∈ resolved, decode (table (source h)) (stream h) = some (value h)) :
    let keep := fun h => if isPrefix then literal.isPrefixOf (value h) else value h == literal
    let selected := fun h => compareStream (table (source h)) (stream h) literal isPrefix == some true
    (SearchVisibility.byPage source pages resolved).filter selected =
      SearchVisibility.byPage source pages (resolved.filter keep) := by
  intro keep selected
  rw [(SearchVisibility.grouped_filter source pages resolved unique covered selected).1]
  have equal : resolved.filter selected = resolved.filter keep := by
    apply List.filter_congr
    intro h member
    apply Bool.eq_iff_iff.mpr
    simp [selected, compare_decoded, stored h member, keep]
  rw [equal]

theorem dictionary_and_tail_controls :
    let a : Table := fun _ => some [195, 169, 33]
    let b : Table := fun _ => some [120]
    compareStream a [0] [195, 169] true = some true ∧
    compareStream b [0] [195, 169] true = some false ∧
    compareStream a [255, 195, 255, 169] [195, 169] false = some true ∧
    compareStream a [] [] false = some true ∧
    compareStream a [0, 255] [] true = none ∧
    compareStream (fun _ => none) [255, 1, 0] [2] false = none := by decide

#print axioms compare_decoded
#print axioms grouped_comparison
#print axioms dictionary_and_tail_controls

/-- TextPredicate::select has already checked the batch handle and put tag.
Each resolved union value offset addresses one stream. Keep one bit per
occurrence in visible order, including repeated physical offsets. -/
def selectionBits (table : Table) (column : List Bytes)
    (literal : Bytes) (isPrefix : Bool) (offsets : List Nat) : Option (List Bool) :=
  offsets.mapM fun i => (column[i]?).bind fun stream => compareStream table stream literal isPrefix

/-- Loading the entire requested window before filtering yields exactly the same
optional selection. Missing offsets and malformed streams lose the whole fast
path even after earlier matches. No global well-formedness premise is needed. -/
theorem selection_loaded (table : Table) (column : List Bytes)
    (literal : Bytes) (isPrefix : Bool) (offsets : List Nat) :
    selectionBits table column literal isPrefix offsets =
      (offsets.mapM fun i => (column[i]?).bind (decode table)).map
        (fun cells => cells.map fun bytes => if isPrefix then literal.isPrefixOf bytes else bytes == literal) := by
  unfold selectionBits
  induction offsets with
  | nil => rfl
  | cons i rest ih =>
    simp only [List.mapM_cons, ih]
    cases found : column[i]? with
    | none => simp
    | some stream =>
      cases opened : decode table stream <;>
        cases tail : rest.mapM (fun j => (column[j]?).bind (decode table)) <;>
        simp [compare_decoded, opened]

/-- The mask determines its own count. Every selected occurrence contributes
one logical bit, independent of word padding, repeated offsets and disclosure. -/
theorem selection_cardinality (table : Table) (column : List Bytes)
    (literal : Bytes) (isPrefix : Bool) (offsets : List Nat) (bits : List Bool)
    (selected : selectionBits table column literal isPrefix offsets = some bits) :
    bits.length = offsets.length ∧ ∃ cells,
      offsets.mapM (fun i => (column[i]?).bind (decode table)) = some cells ∧
      bits.countP id = (cells.filter fun bytes =>
        if isPrefix then literal.isPrefixOf bytes else bytes == literal).length := by
  constructor
  · unfold selectionBits at selected
    induction offsets generalizing bits with
    | nil => simp at selected; subst bits; rfl
    | cons i rest ih =>
      let read := fun j : Nat => (column[j]?).bind fun stream =>
        compareStream table stream literal isPrefix
      change (i :: rest).mapM read = some bits at selected
      cases h : read i with
      | none => simp [List.mapM_cons, h] at selected
      | some b =>
        cases more : rest.mapM read with
        | none => simp [List.mapM_cons, h, more] at selected
        | some bs =>
          simp [List.mapM_cons, h, more] at selected
          subst bits
          simp only [List.length_cons, ih bs more]
  · rw [selection_loaded] at selected
    cases opened : offsets.mapM (fun i => (column[i]?).bind (decode table)) with
    | none => simp [opened] at selected
    | some cells =>
      simp only [opened, Option.map_some, Option.some.injEq] at selected
      subst bits
      refine ⟨cells, rfl, ?_⟩
      simp [List.countP_eq_length_filter, List.filter_map]

theorem selection_controls :
    let table := fun _ : UInt8 => (none : Option Bytes)
    selectionBits table [[]] [] false [0, 0] = some [true, true] ∧
    selectionBits table [[]] [] false [0, 1] = none ∧
    selectionBits table [[], [0]] [] true [0, 1] = none ∧
    selectionBits table [[], [0]] [] true [0] = some [true] ∧
    selectionBits table [] [] false [] = some [] := by
  decide

#print axioms selection_cardinality
#print axioms selection_loaded
#print axioms selection_controls

end RTDB.Query.EncodedText
