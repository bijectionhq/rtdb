import RTDB.Read.KeyLog

set_option autoImplicit false

/-!
# RTDB.Read.LiveFold

What the fold leaves in the live index is the journal's writes, and a key's rows there are the key's log.

A write reaches a reader in five steps, and each has its part here.

* A transaction keeps rows and runs of rows as they come, and stages them as one batch. The batch holds them in the order
  they came (`a_row_is_last`, `a_run_is_last`: `PendingTable::assemble_since`).
* A table appends the batch and gives its rows the next row numbers. A key's rows from the highest number down are its
  writes newest first (`newest_row_first`).
* The trie places a row under its key, and a search for the key reaches it (`a_row_is_found_by_its_key`: `insert_rows`,
  `insert_row` and `LiveTable::iid_rows`).
* The index keeps the rows of each table apart. Verus `install::install` says what every table shows after a group of
  records, and that is the group appended to the records of the active segment (`a_group_is_appended_to_each_table`,
  `with_applied_is_the_step`: `Snapshot::with_applied_group`).
* The live index is a list of segments. Applying a record, sealing a segment and absorbing one leave the log of what is
  above the flushed cut (`segments_are_the_log`, `applied`, `files_and_live`).

The program meets the premises as follows. Verus `rows_of_iid` returns exactly the rows of a key in the leaf, newest
first. Verus `split_subtree`, `merge_pending_rows` and `merge_overflow_rows` keep every row of a leaf that grows or
splits, under its own path, which is `Grows` below. Verus `insert_rows` is `insertRows` on the shipped tree. Verus `later_events_take_later_ordinals` gives the rows of a batch
rising ordinals. Verus `BatchClock::advance` and `group` give the records rising positions.
-/

namespace RTDB.Read.LiveFold

open RTDB.Read.KeyLog RTDB.Read.VisibleWindow

/-! ## The staged batch of a transaction -/

section Staged

variable {E : Type}

/-- A table's pending writes: its rows, and each run of rows with how many rows came before it. -/
structure Pending (E : Type) where
  events : List E
  runs : List (Nat × List E)

def Pending.row (p : Pending E) (event : E) : Pending E := ⟨p.events ++ [event], p.runs⟩

def Pending.run (p : Pending E) (rows : List E) : Pending E := ⟨p.events, p.runs ++ [(p.events.length, rows)]⟩

/-- The batch assembled from row `next` on: before each run, the rows that came before it. -/
def assemble (events : List E) : Nat → List (Nat × List E) → List E
  | next, [] => events.drop next
  | next, (upto, rows) :: rest => (events.take upto).drop next ++ (rows ++ assemble events upto rest)

/-- Each run was put after rows the table still holds. -/
def Bounded (events : List E) (next : Nat) (runs : List (Nat × List E)) : Prop :=
  next ≤ events.length ∧ ∀ run, run ∈ runs → run.1 ≤ events.length

theorem a_run_is_last (events rows : List E) : ∀ (runs : List (Nat × List E)) (next : Nat),
    assemble events next (runs ++ [(events.length, rows)]) = assemble events next runs ++ rows
  | [], next => by simp [assemble]
  | (upto, first) :: rest, next => by
    simp only [List.cons_append, assemble, a_run_is_last events rows rest upto, List.append_assoc]

theorem a_row_is_last (events : List E) (event : E) : ∀ (runs : List (Nat × List E)) (next : Nat),
    Bounded events next runs → assemble (events ++ [event]) next runs = assemble events next runs ++ [event]
  | [], next, bounded => by
    simp only [assemble]
    exact List.drop_append_of_le_length bounded.1
  | (upto, rows) :: rest, next, bounded => by
    have within : upto ≤ events.length := bounded.2 (upto, rows) List.mem_cons_self
    have later := a_row_is_last events event rest upto
      ⟨within, fun run member => bounded.2 run (List.mem_cons_of_mem _ member)⟩
    simp only [assemble, later, List.take_append_of_le_length within, List.append_assoc]

theorem bounded_row {events : List E} {runs : List (Nat × List E)} {next : Nat} (event : E)
    (bounded : Bounded events next runs) : Bounded (events ++ [event]) next runs := by
  have grown : events.length ≤ (events ++ [event]).length := by simp
  exact ⟨Nat.le_trans bounded.1 grown, fun run member => Nat.le_trans (bounded.2 run member) grown⟩

theorem bounded_run {events : List E} {runs : List (Nat × List E)} {next : Nat} (rows : List E)
    (bounded : Bounded events next runs) : Bounded events next (runs ++ [(events.length, rows)]) :=
  ⟨bounded.1, fun run member => by
    rcases List.mem_append.mp member with older | last
    · exact bounded.2 run older
    · rw [List.mem_singleton.mp last]
      exact Nat.le_refl _⟩

/-- Control: a batch that put its rows before its runs would make an earlier run the newer version. -/
theorem rows_before_runs_change_the_order :
    assemble [1, (2 : Nat)] 0 [(1, [9])] = [1, 9, 2] ∧ [1, (2 : Nat)] ++ [9] ≠ [1, 9, 2] := by decide

end Staged

/-! ## The trie -/

section Trie

variable {K R : Type}

/-- A child that is absent holds no row, as an empty leaf does. -/
inductive Node (R : Type) where
  | leaf (rows : List R)
  | branch (children : Fin 4 → Node R)

/-- The leaf reached by following the digits of a key from a depth. -/
def reached (digit : K → Nat → Fin 4) (k : K) : Nat → Node R → List R
  | _, .leaf rows => rows
  | depth, .branch children => reached digit k (depth + 1) (children (digit k depth))

/-- Each row goes to the child its key's digit names, and a leaf grows by `grow`, which may split it. -/
def insertRows (key : R → K) (digit : K → Nat → Fin 4) (grow : Nat → List R → List R → Node R) :
    Nat → Node R → List R → Node R
  | depth, .leaf held, rows => grow depth held rows
  | depth, .branch children, rows => .branch fun bucket =>
      insertRows key digit grow (depth + 1) (children bucket)
        (rows.filter fun row => decide (digit (key row) depth = bucket))

/-- A leaf that grows keeps its rows and takes the new ones, each where its own key leads. -/
def Grows (key : R → K) (digit : K → Nat → Fin 4) (grow : Nat → List R → List R → Node R) : Prop :=
  ∀ (depth : Nat) (held rows : List R) (row : R),
    row ∈ reached digit (key row) depth (grow depth held rows) ↔ row ∈ held ∨ row ∈ rows

/-- After an insert, a search for a row's key reaches the row when it was there before or was just added, and at no
other time. -/
theorem a_row_is_found_by_its_key {key : R → K} {digit : K → Nat → Fin 4} {grow : Nat → List R → List R → Node R}
    (grows : Grows key digit grow) (row : R) : ∀ (node : Node R) (depth : Nat) (rows : List R),
    row ∈ reached digit (key row) depth (insertRows key digit grow depth node rows) ↔
      row ∈ reached digit (key row) depth node ∨ row ∈ rows
  | .leaf held, depth, rows => grows depth held rows row
  | .branch children, depth, rows => by
    have below := a_row_is_found_by_its_key grows row (children (digit (key row) depth)) (depth + 1)
      (rows.filter fun other => decide (digit (key other) depth = digit (key row) depth))
    have mine : row ∈ (rows.filter fun other => decide (digit (key other) depth = digit (key row) depth)) ↔ row ∈ rows := by
      simp [List.mem_filter]
    rw [mine] at below
    exact below

end Trie

/-! ## Segments -/

section Segments

variable {K V : Type}

/-- A table's rows, by row number: the records' writes in the order they were appended, the first record at `n + 1`. -/
def rowsOf : Nat → List (List (Write K V)) → List (K × Version V)
  | _, [] => []
  | n, record :: rest => record.map (fun write => (write.key, write.version (n + 1))) ++ rowsOf (n + 1) rest

/-- A key's rows from the highest row number down are its log. -/
theorem newest_row_first [DecidableEq K] (k : K) : ∀ (records : List (List (Write K V))) (n : Nat),
    (((rowsOf n records).filter fun row => decide (row.1 = k)).map Prod.snd).reverse = keyLog n records k
  | [], _ => rfl
  | record :: rest, n => by
    have own : ((record.map fun write => (write.key, write.version (n + 1))).filter fun row => decide (row.1 = k)).map
        Prod.snd = (record.filter fun write => decide (write.key = k)).map (Write.version (n + 1)) := by
      rw [List.filter_map, List.map_map]
      rfl
    simp only [rowsOf, List.filter_append, List.map_append, List.reverse_append, own, newest_row_first k rest (n + 1)]
    rfl

theorem keyLog_append [DecidableEq K] (k : K) : ∀ (older newer : List (List (Write K V))) (n : Nat),
    keyLog n (older ++ newer) k = keyLog (n + older.length) newer k ++ keyLog n older k
  | [], newer, n => by simp [keyLog]
  | record :: rest, newer, n => by
    have moved : n + 1 + rest.length = n + (rest.length + 1) := by omega
    rw [List.cons_append, keyLog_cons, keyLog_append k rest newer (n + 1), keyLog_cons, List.length_cons, moved,
      List.append_assoc]

/-- A read of the live index: the key's rows of each segment, the newest segment first. Segments are given oldest first,
and the first record of the first one is at `n + 1`. -/
def live [DecidableEq K] (k : K) : Nat → List (List (List (Write K V))) → List (Version V)
  | _, [] => []
  | n, segment :: rest => live k (n + segment.length) rest ++ keyLog n segment k

theorem segments_are_the_log [DecidableEq K] (k : K) : ∀ (segments : List (List (List (Write K V)))) (n : Nat),
    live k n segments = keyLog n segments.flatten k
  | [], _ => rfl
  | segment :: rest, n => by
    rw [live, segments_are_the_log k rest (n + segment.length), List.flatten_cons, keyLog_append]

/-- Applying a record to the active segment adds exactly the record. Sealing puts an empty segment last. -/
theorem applied [DecidableEq K] (k : K) (n : Nat) (sealed_ : List (List (List (Write K V))))
    (active : List (List (Write K V))) (record : List (Write K V)) :
    live k n (sealed_ ++ [active ++ [record]]) = keyLog n ((sealed_ ++ [active]).flatten ++ [record]) k := by
  rw [segments_are_the_log]
  simp

theorem a_seal_changes_nothing [DecidableEq K] (k : K) (n : Nat) (segments : List (List (List (Write K V)))) :
    live k n (segments ++ [[]]) = live k n segments := by
  rw [segments_are_the_log, segments_are_the_log]
  simp

/-- An absorbed segment moves to files. The files' versions follow those of the segments that stay, and together they
are the log. -/
theorem files_and_live [DecidableEq K] (k : K) (flushed : List (List (Write K V)))
    (segments : List (List (List (Write K V)))) :
    live k flushed.length segments ++ keyLog 0 flushed k = keyLog 0 (flushed ++ segments.flatten) k := by
  rw [segments_are_the_log, keyLog_append, Nat.zero_add]

/-! ## Tables

The rows of the active segment lie in one list for each table, and `table` gives the table of a key. -/

theorem rowsOf_append : ∀ (older newer : List (List (Write K V))) (n : Nat),
    rowsOf n (older ++ newer) = rowsOf n older ++ rowsOf (n + older.length) newer
  | [], newer, n => by simp [rowsOf]
  | record :: rest, newer, n => by
    have moved : n + 1 + rest.length = n + (rest.length + 1) := by omega
    simp only [List.cons_append, rowsOf, rowsOf_append rest newer (n + 1), List.length_cons, moved, List.append_assoc]

variable {T : Type}

/-- What a table shows when the segment holds `records`, the first of them at `n + 1`. -/
def shown [DecidableEq T] (table : K → T) (n : Nat) (records : List (List (Write K V))) (t : T) : List (K × Version V) :=
  (rowsOf n records).filter fun row => decide (table row.1 = t)

/-- `installs` is the contract of `install::install`: each table shows the rows it had and then those the group holds for
it. So the tables hold the records of the segment followed by those of the group. -/
theorem a_group_is_appended_to_each_table [DecidableEq T] (table : K → T) (n : Nat)
    (active group : List (List (Write K V))) (before after : T → List (K × Version V))
    (held : ∀ t, before t = shown table n active t)
    (installs : ∀ t, after t = before t ++ shown table (n + active.length) group t) (t : T) :
    after t = shown table n (active ++ group) t := by
  rw [installs, held]
  simp only [shown, rowsOf_append, List.filter_append]

/-- A key's rows in its own table, from the highest row number down, are its log. -/
theorem a_read_of_its_table [DecidableEq K] [DecidableEq T] (table : K → T) (n : Nat) (records : List (List (Write K V)))
    (k : K) : (((shown table n records (table k)).filter fun row => decide (row.1 = k)).map Prod.snd).reverse
      = keyLog n records k := by
  have own : (shown table n records (table k)).filter (fun row => decide (row.1 = k))
      = (rowsOf n records).filter fun row => decide (row.1 = k) := by
    rw [shown, List.filter_filter]
    apply List.filter_congr
    intro row _
    by_cases at_key : row.1 = k <;> simp [at_key]
  rw [own, newest_row_first]

/-- `Snapshot::with_applied_group` is the step of this file. It leaves the sealed segments, and after it a read of the
active tables above a read of the sealed ones is the read of the index whose active segment took the group. -/
theorem with_applied_is_the_step [DecidableEq K] [DecidableEq T] (table : K → T) (k : K) (n : Nat)
    (sealed_ : List (List (List (Write K V)))) (active group : List (List (Write K V)))
    (before after : T → List (K × Version V))
    (held : ∀ t, before t = shown table (n + sealed_.flatten.length) active t)
    (installs : ∀ t, after t = before t ++ shown table (n + sealed_.flatten.length + active.length) group t) :
    (((after (table k)).filter fun row => decide (row.1 = k)).map Prod.snd).reverse ++ live k n sealed_
      = live k n (sealed_ ++ [active ++ group]) := by
  have joined : (sealed_ ++ [active ++ group]).flatten = sealed_.flatten ++ (active ++ group) := by simp
  rw [a_group_is_appended_to_each_table table _ active group before after held installs, a_read_of_its_table,
    segments_are_the_log, segments_are_the_log, joined, keyLog_append k sealed_.flatten (active ++ group) n]

/-- Control: a step that put a group below the rows that a table had would show the older write as the newer. -/
theorem rows_below_change_the_read :
    ([1] ++ [(2 : Nat)]).reverse ≠ ([(2 : Nat)] ++ [1]).reverse := by decide

/-! ## Receipts

The receipts are the rows of one table, and a retry slot is a key of it. A snapshot shows the newest row of a slot, so
the facts below say what it shows after a record: the slot's rows are unchanged unless the record writes that slot,
and no older row is lost in either case. -/

/-- After a record, a key's rows are the record's writes of it above the rows from before. -/
theorem a_record_adds_its_writes [DecidableEq K] (k : K) (n : Nat) (sealed_ : List (List (List (Write K V))))
    (active : List (List (Write K V))) (record : List (Write K V)) :
    live k n (sealed_ ++ [active ++ [record]]) =
      recordLog (n + (sealed_ ++ [active]).flatten.length + 1) record k ++ live k n (sealed_ ++ [active]) := by
  rw [applied, keyLog_append, segments_are_the_log, keyLog_cons]
  rfl

/-- A record that writes no receipt of `k` leaves what a snapshot shows of `k`. -/
theorem other_receipts_stay [DecidableEq K] (k : K) (n : Nat) (sealed_ : List (List (List (Write K V))))
    (active : List (List (Write K V))) (record : List (Write K V)) (elsewhere : ∀ write ∈ record, write.key ≠ k) :
    live k n (sealed_ ++ [active ++ [record]]) = live k n (sealed_ ++ [active]) := by
  have none_here : record.filter (fun write => decide (write.key = k)) = [] := by
    rw [List.filter_eq_nil_iff]
    intro write member
    simpa using elsewhere write member
  rw [a_record_adds_its_writes, recordLog, none_here]
  rfl

/-- Every row of a slot survives a record, also a record that writes the same slot. -/
theorem earlier_receipts_are_kept [DecidableEq K] (k : K) (n : Nat) (sealed_ : List (List (List (Write K V))))
    (active : List (List (Write K V))) (record : List (Write K V)) (v : Version V)
    (held : v ∈ live k n (sealed_ ++ [active])) : v ∈ live k n (sealed_ ++ [active ++ [record]]) := by
  rw [a_record_adds_its_writes]
  exact List.mem_append_right _ held

/-- The receipt that a record writes is the newest row of its slot. -/
theorem its_receipt_is_newest [DecidableEq K] (n : Nat) (sealed_ : List (List (List (Write K V))))
    (active : List (List (Write K V))) (record : List (Write K V)) (receipt : Write K V)
    (only : record.filter (fun write => decide (write.key = receipt.key)) = [receipt]) :
    live receipt.key n (sealed_ ++ [active ++ [record]]) =
      receipt.version (n + (sealed_ ++ [active]).flatten.length + 1) :: live receipt.key n (sealed_ ++ [active]) := by
  rw [a_record_adds_its_writes, recordLog, only]
  rfl

end Segments

#print axioms a_row_is_last
#print axioms a_row_is_found_by_its_key
#print axioms newest_row_first
#print axioms files_and_live
#print axioms with_applied_is_the_step
#print axioms earlier_receipts_are_kept
#print axioms its_receipt_is_newest

end RTDB.Read.LiveFold
