import RTDB.Writer.PlacedDelete

set_option linter.unusedVariables false

/-!
A placed row moves as a delete at its old place and a put at its new one (SHARD-v1 §7 iid row, §6.1, V6). The spec is
silent on a row's identity across a move, so a move is a delete at the old iid plus a put at a new one.

Source, bound in `shells/placed-row-keys.json`:
- `tx/src/transact/db_writer.rs` `Reads::note_keyed` (`PlacedDelete.noteKeyed`), `PlacedWrite`, `PlacedRow` and
  `vacated_iid`: within one decision a row is keyed at one iid, except that a put at a new iid is admitted once, only
  after a delete at the keyed iid, after which the row lies at the new iid with the old one vacated (`keyAll`).
- `tx/src/transact/candidate.rs` `key_placed` (a put keys as `PlacedWrite::Put`), `key_placed_delete` (a delete as
  `PlacedWrite::Delete`) and `Rows::count` (`tally`, link area `counted_row` over `candidate/counted_row.rs`): the row a decision moved away counts as present before where its
  vacated place held it.
- `resolve/src/resolver/mutation_encoding.rs` `stage_put` and `stage_moves` (`stageBatch`): for a table placed by a
  column, an update's put first stages, for each row whose new iid (`_iid`) differs from the iid it was read at
  (the column at the put's typed `RowKind::Put { read_at }` field), a delete at the old iid over the put's valid
  interval, then the puts; a put naming no `read_at` field (an insert) or whose rows keep their iid stages only its
  puts, as before.
- `resolve/src/resolver/transaction_sql/sql_argument_table.rs` `try_argument_table` sends such an update down the
  row-by-row path, `resolve/src/lower/dml.rs` `update_put` keeps an update's read iid as its `read_at` field, and
  `resolve/src/resolver/transaction_sql.rs` `execute_lowered` passes that field's column to `stage_put`.

Ids, iids and valid intervals are opaque.
-/

namespace RTDB.Writer.PlacedMove

open RTDB.Writer.PlacedKeys RTDB.Writer.PlacedDelete

variable {Iid V : Type}

/-! ## Keying within one decision -/

/-- The decision's writes of one row, in order, each at its iid, folded through a keying step; `none` is a refusal,
`some none` a row no write keyed. -/
def keyAllBy (note : Option (PlacedRow Iid) → Iid → PlacedWrite → Option (PlacedRow Iid)) :
    Option (PlacedRow Iid) → List (Iid × PlacedWrite) → Option (Option (PlacedRow Iid))
  | row, [] => some row
  | row, (iid, write) :: rest =>
    match note row iid write with
    | none => none
    | some keyed => keyAllBy note (some keyed) rest

/-- `note_keyed` over the decision's writes. -/
def keyAll [DecidableEq Iid] : Option (PlacedRow Iid) → List (Iid × PlacedWrite) → Option (Option (PlacedRow Iid)) :=
  keyAllBy noteKeyed

/-- An iid the keying accounts for: where the row lies, or the one place it was moved away from. -/
def Covers (row : PlacedRow Iid) (iid : Iid) : Prop :=
  row.iid = iid ∨ row.vacated = some iid

/-- A put at an iid other than the keyed one is admitted only after a delete at the keyed iid and before any move,
and it leaves the row at the new iid with the old one vacated. -/
theorem a_put_at_a_new_iid_moves_only_after_a_delete [DecidableEq Iid] {held keyed : PlacedRow Iid} {iid : Iid}
    {write : PlacedWrite} (other : held.iid ≠ iid) (h : noteKeyed (some held) iid write = some keyed) :
    write = .put ∧ held.deleted = true ∧ held.vacated = none ∧
      keyed = { iid, deleted := false, vacated := some held.iid } := by
  simp only [noteKeyed, ite_eq_right other] at h
  cases write with
  | delete => simp at h
  | other => simp at h
  | put =>
    cases hd : held.deleted with
    | false => cases hv : held.vacated <;> simp [hd, hv] at h
    | true =>
      cases hv : held.vacated with
      | some moved => simp [hd, hv] at h
      | none =>
        simp [hd, hv] at h
        subst h
        exact ⟨rfl, rfl, rfl, rfl⟩

/-- A row once moved is never keyed at a third iid: a second move is refused. -/
theorem a_second_move_is_refused [DecidableEq Iid] {held : PlacedRow Iid} {iid moved : Iid} {write : PlacedWrite}
    (other : held.iid ≠ iid) (vacated : held.vacated = some moved) : noteKeyed (some held) iid write = none := by
  cases h : noteKeyed (some held) iid write with
  | none => rfl
  | some keyed =>
    have := (a_put_at_a_new_iid_moves_only_after_a_delete other h).2.2.1
    rw [vacated] at this
    cases this

/-- One keying step keeps every iid it accounted for and accounts for the iid it was given. -/
theorem noteKeyed_covers [DecidableEq Iid] {row : Option (PlacedRow Iid)} {iid : Iid} {write : PlacedWrite}
    {keyed : PlacedRow Iid} (h : noteKeyed row iid write = some keyed) :
    Covers keyed iid ∧ ∀ held, row = some held → ∀ i, Covers held i → Covers keyed i := by
  refine ⟨Or.inl (noteKeyed_iid h), ?_⟩
  intro held hrow i covered
  subst hrow
  simp only [Covers] at covered ⊢
  by_cases same : held.iid = iid
  · simp only [noteKeyed, ite_eq_left same] at h
    cases write <;> (cases h; exact covered)
  · obtain ⟨_, _, fresh, rfl⟩ := a_put_at_a_new_iid_moves_only_after_a_delete same h
    rcases covered with wasHere | away
    · refine Or.inr ?_
      show some held.iid = some i
      rw [wasHere]
    · rw [fresh] at away
      cases away

/-- Within one decision a row is keyed at one iid, except for one move: every iid an admitted sequence of writes names
is the iid the row lies at in the end, or the one iid it was moved away from. -/
theorem a_decision_keys_a_row_at_one_iid_except_one_move [DecidableEq Iid] (writes : List (Iid × PlacedWrite)) :
    ∀ (row : Option (PlacedRow Iid)) (final : PlacedRow Iid), keyAll row writes = some (some final) →
      (∀ held, row = some held → ∀ i, Covers held i → Covers final i) ∧ ∀ w ∈ writes, Covers final w.1 := by
  induction writes with
  | nil =>
    intro row final h
    simp only [keyAll, keyAllBy] at h
    cases h
    exact ⟨fun held hrow i covered => by cases hrow; exact covered, fun w hw => by cases hw⟩
  | cons w rest ih =>
    intro row final h
    obtain ⟨iid, write⟩ := w
    simp only [keyAll, keyAllBy] at h
    cases step : noteKeyed row iid write with
    | none => simp [step] at h
    | some keyed =>
      rw [step] at h
      obtain ⟨keeps, later⟩ := ih (some keyed) final h
      obtain ⟨here, carried⟩ := noteKeyed_covers step
      refine ⟨fun held hrow i covered => keeps keyed rfl i (carried held hrow i covered), ?_⟩
      intro w' hw'
      rcases List.mem_cons.mp hw' with rfl | hrest
      · exact keeps keyed rfl iid here
      · exact later w' hrest

/-- A move is a delete at the old iid and then a put at the new one; the row then lies at the new iid, live, with the
old one vacated. -/
theorem a_delete_then_a_put_moves_the_row [DecidableEq Iid] {old new : Iid} (other : old ≠ new) :
    keyAll none [(old, .delete), (new, .put)] = some (some { iid := new, deleted := false, vacated := some old }) := by
  simp [keyAll, keyAllBy, noteKeyed, other]

/-- The put staged before the delete is refused: no decision holds the row live at two iids. -/
theorem a_put_before_the_delete_is_refused [DecidableEq Iid] {old new : Iid} (other : old ≠ new) :
    keyAll none [(new, .put), (old, .delete)] = none := by
  simp [keyAll, keyAllBy, noteKeyed, Ne.symm other]

/-- A put at a new iid with no delete at the keyed one is refused. -/
theorem a_put_at_a_new_iid_without_a_delete_is_refused [DecidableEq Iid] {old new : Iid} (other : old ≠ new) :
    keyAll none [(old, .put), (new, .put)] = none := by
  simp [keyAll, keyAllBy, noteKeyed, other]

/-! ## Staging an update's moves -/

/-- One row of an update's put page: the iid it was read at (its `read_at` column, absent for an insert), the iid its new
locality value keys it at (`_iid`), and its valid interval. -/
structure PutRow (Iid V : Type) where
  previous : Option Iid
  new : Iid
  valid : V

/-- A staged event of the buffer. -/
inductive Event (Iid V : Type) where
  | put (iid : Iid) (valid : V)
  | delete (iid : Iid) (valid : V)

/-- `stage_moves` for one row: a delete at the iid it was read at, over its put's valid interval, if that is not its
new iid. -/
def moveDelete [DecidableEq Iid] (row : PutRow Iid V) : List (Event Iid V) :=
  match row.previous with
  | some previous => if previous = row.new then [] else [.delete previous row.valid]
  | none => []

def stageMoves [DecidableEq Iid] : List (PutRow Iid V) → List (Event Iid V)
  | [] => []
  | row :: rest => moveDelete row ++ stageMoves rest

def stagePuts (rows : List (PutRow Iid V)) : List (Event Iid V) :=
  rows.map fun row => .put row.new row.valid

/-- `stage_put` for a table placed by a column: the moves' deletes, then the puts. -/
def stageBatch [DecidableEq Iid] (rows : List (PutRow Iid V)) : List (Event Iid V) :=
  stageMoves rows ++ stagePuts rows

theorem stageMoves_of_unmoved [DecidableEq Iid] :
    ∀ rows : List (PutRow Iid V), (∀ row ∈ rows, row.previous = none ∨ row.previous = some row.new) →
      stageMoves rows = []
  | [], _ => rfl
  | row :: rest, kept => by
    have rest' := stageMoves_of_unmoved rest fun other mem => kept other (by simp [mem])
    rcases kept row (by simp) with fresh | same
    · simp [stageMoves, moveDelete, fresh, rest']
    · simp [stageMoves, moveDelete, same, rest']

/-- An insert, and an update every row of which keeps its locality value, stages exactly its puts, as before. -/
theorem a_put_that_moves_nothing_stages_as_before [DecidableEq Iid] (rows : List (PutRow Iid V))
    (kept : ∀ row ∈ rows, row.previous = none ∨ row.previous = some row.new) : stageBatch rows = stagePuts rows := by
  simp [stageBatch, stageMoves_of_unmoved rows kept]

theorem mem_stageMoves [DecidableEq Iid] {row : PutRow Iid V} {event : Event Iid V} (here : event ∈ moveDelete row)
    (rows : List (PutRow Iid V)) (mem : row ∈ rows) : event ∈ stageMoves rows := by
  induction rows with
  | nil => cases mem
  | cons other rest ih =>
    simp only [stageMoves, List.mem_append]
    rcases List.mem_cons.mp mem with rfl | later
    · exact Or.inl here
    · exact Or.inr (ih later)

/-- An update that keys a row at an iid other than the one it was read at stages a delete at the old iid, over the
update's valid interval, before the row's put at the new iid. -/
theorem a_moved_row_is_deleted_at_its_old_iid_before_its_put [DecidableEq Iid] {rows : List (PutRow Iid V)}
    {row : PutRow Iid V} {previous : Iid} (mem : row ∈ rows) (read : row.previous = some previous)
    (moved : previous ≠ row.new) :
    ∃ before after, stageBatch rows = before ++ .delete previous row.valid :: after ∧
      Event.put row.new row.valid ∈ after := by
  have here : Event.delete previous row.valid ∈ moveDelete row := by
    simp [moveDelete, read, moved]
  obtain ⟨before, rest, split⟩ := List.append_of_mem (mem_stageMoves here rows mem)
  refine ⟨before, rest ++ stagePuts rows, ?_, ?_⟩
  · simp [stageBatch, split]
  · exact List.mem_append.mpr (Or.inr (List.mem_map.mpr ⟨row, mem, rfl⟩))

/-- Which iids hold the row live after the staged events. -/
def liveAfter [DecidableEq Iid] (live : Iid → Bool) : List (Event Iid V) → Iid → Bool
  | [] => live
  | .put iid _ :: rest => liveAfter (fun other => if other = iid then true else live other) rest
  | .delete iid _ :: rest => liveAfter (fun other => if other = iid then false else live other) rest

/-- A row live only at the iid it was read at, moved by an update, is afterwards live only at its new iid: the update
leaves one row. -/
theorem a_moved_row_lies_only_at_its_new_iid [DecidableEq Iid] {row : PutRow Iid V} {previous : Iid}
    (read : row.previous = some previous) (moved : previous ≠ row.new) :
    liveAfter (fun iid => decide (iid = previous)) (stageBatch [row]) = fun iid => decide (iid = row.new) := by
  funext iid
  by_cases atNew : iid = row.new
  · simp [stageBatch, stageMoves, moveDelete, stagePuts, read, moved, liveAfter, atNew]
  · by_cases atOld : iid = previous
    · simp [stageBatch, stageMoves, moveDelete, stagePuts, read, moved, liveAfter, atOld]
    · simp [stageBatch, stageMoves, moveDelete, stagePuts, read, moved, liveAfter, atOld]

/-! ## The decision's tallies -/

/-- `Rows::count` for one row the decision wrote: present before if its vacated place held it in range or the head
held it in range where it lies now, present after if the decision's history holds it in range. -/
def tally (count : Nat) (vacated head after : Bool) : Nat :=
  match vacated || head, after with
  | false, true => count + 1
  | true, false => count - 1
  | _, _ => count

/-- A moved row counts as present before at the place it left, not at its new place, which held nothing: moved and
still in range it leaves the count as it was, moved out of range it is counted out. -/
theorem a_moved_row_counts_where_it_was (count : Nat) :
    tally count true false true = count ∧ tally count true false false = count - 1 :=
  ⟨rfl, rfl⟩

/-- A row the decision did not move tallies as before. -/
theorem an_unmoved_row_tallies_as_before (count : Nat) (head after : Bool) :
    tally count false head after =
      match head, after with
      | false, true => count + 1
      | true, false => count - 1
      | _, _ => count := by
  cases head <;> cases after <;> rfl

/-- A fixed valid-time count reads at that instant even when the decision runs later. -/
def rangeTime (fixed : Option Int) (assigned : Int) : Int :=
  fixed.getD assigned

def rangeFits (count limit : Nat) : Prop := count ≤ limit

theorem a_range_reads_its_fixed_time_or_the_assigned_time (atTime assigned : Int) :
    rangeTime (some atTime) assigned = atTime ∧ rangeTime none assigned = assigned := ⟨rfl, rfl⟩

theorem entering_at_capacity_crosses_the_limit (limit : Nat) :
    rangeFits limit limit ∧ ¬ rangeFits (tally limit false false true) limit := by
  simp [rangeFits, tally]

#print axioms a_range_reads_its_fixed_time_or_the_assigned_time
#print axioms entering_at_capacity_crosses_the_limit

/-! ## Controls

Each control is the source with one guard ablated; the theorem exhibits the law it breaks. -/

namespace Controls

/-- Mutation: `note_keyed` admits a put at a new iid without a delete at the keyed one. -/
def noteWithoutDelete (row : Option (PlacedRow Nat)) (iid : Nat) (write : PlacedWrite) : Option (PlacedRow Nat) :=
  match row, write with
  | some held, .put => if held.iid = iid then noteKeyed row iid write else some { iid, deleted := false, vacated := some held.iid }
  | _, _ => noteKeyed row iid write

/-- Two puts, at two iids, with no delete between: the ablated keying holds the row live at both. -/
theorem a_put_without_a_delete_leaves_two_live_rows :
    keyAllBy noteWithoutDelete none [(1, .put), (2, .put)] = some (some { iid := 2, deleted := false, vacated := some 1 }) ∧
      keyAll none [((1 : Nat), PlacedWrite.put), (2, .put)] = none := by
  constructor
  · simp [keyAllBy, noteWithoutDelete, noteKeyed]
  · simp [keyAll, keyAllBy, noteKeyed]

/-- Mutation: `note_keyed` forgets that the row already moved. -/
def noteRepeatedMoves (row : Option (PlacedRow Nat)) (iid : Nat) (write : PlacedWrite) : Option (PlacedRow Nat) :=
  match row, write with
  | some held, .put =>
    if held.iid = iid then noteKeyed row iid write
    else if held.deleted then some { iid, deleted := false, vacated := some held.iid } else none
  | _, _ => noteKeyed row iid write

/-- Two moves in one decision: the ablated keying admits a third iid, leaving the first one unaccounted for. -/
theorem a_second_move_is_admitted_by_the_ablation :
    keyAllBy noteRepeatedMoves none [(1, .delete), (2, .put), (2, .delete), (3, .put)] =
        some (some { iid := 3, deleted := false, vacated := some 2 }) ∧
      keyAll none [((1 : Nat), PlacedWrite.delete), (2, .put), (2, .delete), (3, .put)] = none := by
  constructor
  · simp [keyAllBy, noteRepeatedMoves, noteKeyed]
  · simp [keyAll, keyAllBy, noteKeyed]

def moved : PutRow Nat Nat := { previous := some 1, new := 2, valid := 0 }

/-- Mutation: the move's put staged before its delete; the decision then refuses the update. -/
theorem a_put_staged_before_its_delete_is_refused :
    keyAll none [((2 : Nat), PlacedWrite.put), (1, .delete)] = none ∧
      keyAll none [((1 : Nat), PlacedWrite.delete), (2, .put)] = some (some { iid := 2, deleted := false, vacated := some 1 }) := by
  constructor <;> simp [keyAll, keyAllBy, noteKeyed]

/-- Mutation: `stage_moves` dropped; the moved row stays live at its old iid as well as its new one. -/
theorem without_stage_moves_the_old_row_stays_live :
    liveAfter (fun iid => decide (iid = 1)) (stagePuts [moved]) 1 = true ∧
      liveAfter (fun iid => decide (iid = 1)) (stagePuts [moved]) 2 = true ∧
      liveAfter (fun iid => decide (iid = 1)) (stageBatch [moved]) 1 = false := by
  refine ⟨?_, ?_, ?_⟩ <;> simp [liveAfter, stagePuts, stageBatch, stageMoves, moveDelete, moved]

/-- Mutation: the vacated row counted as absent before the move; a moved row is then counted twice. -/
def tallyWithoutVacated (count : Nat) (vacated head after : Bool) : Nat := tally count false head after

theorem a_moved_row_counted_absent_before_is_counted_twice :
    tallyWithoutVacated 1 true false true = 2 ∧ tally 1 true false true = 1 :=
  ⟨rfl, rfl⟩

end Controls

end RTDB.Writer.PlacedMove
