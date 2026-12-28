import Std
import RTDB.Core.Relational
import RTDB.Read.PairedEntries
import RTDB.Read.SectionStatus

set_option autoImplicit false

/-!
# A row that a filter selects is found through its ordered index

Where an index lacks the entry of a row, a read through it leaves the row out and reports no error. This file joins the
facts that rule that out for an ordered index, at one cut and one valid instant.

* A write posts. A version's own put asserts its entry, and the first later edit that covers the instant retracts it
  (`PairedEntries.every_write_keeps_the_pair`).
* A run carries what its events derive, or the read refuses. A run without the section answers only where its last write
  lies before the generation of the table, and then it holds no entry of it (`a_served_read_holds_every_entry`).
* So the entries of a version add one in a served read while the version stands, and nothing otherwise
  (`a_standing_row_is_posted_once`).
* A seek reads the keys that the comparisons on a column leave, and those hold the key of each row the filter selects
  (`a_window_holds_every_selected_value`). An absent value satisfies no comparison and lies outside a window that cuts.
* Therefore the seek finds each standing row that the filter selects, and no row that does not stand
  (`a_seek_loses_no_row`, `a_seek_finds_no_ended_row`).

`leaves` is what one comparison leaves of a column. Verus `seek_window` proves that the byte range that
`typed/src/seek/window.rs` `of` makes holds exactly the keys that every comparison leaves, and link area
`ordered_postings` proves its `leaves` equal to the one here.

The row test and the keys are one order. Verus `values_compare_as_their_entries_sort` (READ-KEY-7) proves that
`compare_scalars`, by which a row test compares two values that an index holds, is the order of their encoded keys, and
link area `lex_order` proves that order of bytes equal to `Relational.bytesBefore`. `a_seek_by_keys_loses_no_row` takes
the row test and the keys apart and needs of each only that it is the byte order of the keys.

That each run's section holds what `derive_event` writes for the run's events is `RunDerivation`.

The premises are facts of the code that are read and not proved here. One function, `rtdb_storage_encoding::index_key`, gives the
key of an entry and the key of a seek. A merge that drops versions drops them from `rows` as well
(`PairedEntries.a_merge_keeps_every_count`).

The pattern for another kind of index is the same four facts with that kind's keys in the place of the window.
-/

namespace RTDB.Read.OrderedPostings

open RTDB.Read.SignedCount
open RTDB.Read.PairedEntries
open RTDB.Query.Relational

/-! ## What the writes derive -/

/-- A version of a row that held the instant when it was written, and the later edits of its row. -/
structure History (Version : Type) where
  version : Version
  born : Nat
  edits : List Edit

variable {Version : Type}

/-- The entries that the writes derive for the version. -/
def History.entries (row : History Version) : List (Entry Version) :=
  ⟨row.version, row.born, true⟩ :: derived row.version true row.edits

def History.life (row : History Version) : Life := ⟨row.born, ended row.edits⟩

theorem its_entries_are_its_own (row : History Version) : ∀ entry ∈ row.entries, entry.version = row.version := by
  intro entry held
  unfold History.entries at held
  rw [a_version_is_retracted_once] at held
  rcases List.mem_cons.mp held with first | later
  · rw [first]
  · cases ends : ended row.edits with
    | none => simp [ends] at later
    | some gone =>
      simp [ends] at later
      rw [later]

/-! ## What a read opens -/

/-- One run of the table: what its descriptor says of the section, the entries that its events derive, and the entries
that its section holds. -/
structure Run (Version : Type) where
  advertised : Bool
  lastWritten : Option Nat
  derives : List (Entry Version)
  carries : List (Entry Version)

/-- What the maintenance of sections keeps of a run, for a table whose generation starts at a position. -/
structure Run.Kept (generation : Nat) (run : Run Version) : Prop where
  carried : run.advertised = true → run.carries.Perm run.derives
  since : ∀ entry ∈ run.derives, generation ≤ entry.written
  bounded : ∀ last, run.lastWritten = some last → ∀ entry ∈ run.derives, entry.written ≤ last

/-- The entries that a read takes from the runs, or none where it refuses for a missing section. -/
def read (generation : Nat) : List (Run Version) → Option (List (Entry Version))
  | [] => some []
  | run :: rest =>
    match SectionStatus.status run.advertised run.lastWritten generation with
    | .missing => none
    | .predates => read generation rest
    | .advertised => (read generation rest).map fun later => run.carries ++ later

theorem only_a_run_with_the_section_is_advertised {advertised : Bool} {lastWritten : Option Nat} {generation : Nat}
    (is : SectionStatus.status advertised lastWritten generation = .advertised) : advertised = true := by
  cases advertised with
  | true => rfl
  | false =>
    cases lastWritten with
    | none => simp [SectionStatus.status] at is
    | some last => by_cases below : last < generation <;> simp [SectionStatus.status, below] at is

theorem a_run_that_predates_has_an_earlier_bound {advertised : Bool} {lastWritten : Option Nat} {generation : Nat}
    (is : SectionStatus.status advertised lastWritten generation = .predates) :
    ∃ last, lastWritten = some last ∧ last < generation := by
  cases advertised with
  | true => simp [SectionStatus.status] at is
  | false =>
    cases lastWritten with
    | none => simp [SectionStatus.status] at is
    | some last =>
      by_cases below : last < generation
      · exact ⟨last, rfl, below⟩
      · simp [SectionStatus.status, below] at is

theorem a_run_that_predates_derives_nothing {generation : Nat} {run : Run Version} (kept : run.Kept generation)
    (is : SectionStatus.status run.advertised run.lastWritten generation = .predates) : run.derives = [] := by
  obtain ⟨last, known, below⟩ := a_run_that_predates_has_an_earlier_bound is
  apply List.eq_nil_iff_forall_not_mem.mpr
  intro entry held
  have low := kept.since entry held
  have high := kept.bounded last known entry held
  omega

/-- A read that does not refuse holds every entry that the events of the runs derive, and no other. -/
theorem a_served_read_holds_every_entry {generation : Nat} :
    ∀ (runs : List (Run Version)), (∀ run ∈ runs, run.Kept generation) →
      ∀ served, read generation runs = some served → served.Perm (runs.flatMap Run.derives)
  | [], _, served, answer => by
    have same : ([] : List (Entry Version)) = served := by simpa [read] using answer
    rw [← same]
    exact List.Perm.refl _
  | run :: rest, kept, served, answer => by
    have here := kept run (List.mem_cons_self ..)
    have later := a_served_read_holds_every_entry rest (fun other held => kept other (List.mem_cons_of_mem run held))
    rw [List.flatMap_cons]
    cases is : SectionStatus.status run.advertised run.lastWritten generation with
    | missing => simp [read, is] at answer
    | predates =>
      have rested : read generation rest = some served := by simpa [read, is] using answer
      rw [a_run_that_predates_derives_nothing here is, List.nil_append]
      exact later served rested
    | advertised =>
      have joined : (read generation rest).map (fun later => run.carries ++ later) = some served := by
        simpa [read, is] using answer
      obtain ⟨others, found, whole⟩ := Option.map_eq_some_iff.mp joined
      rw [← whole]
      exact (here.carried (only_a_run_with_the_section_is_advertised is)).append (later others found)

/-! ## A standing row is posted once -/

variable [DecidableEq Version]

theorem net_append (cut : Nat) (version : Version) (first second : List (Entry Version)) :
    net cut version (first ++ second) = net cut version first + net cut version second := by
  induction first with
  | nil => simp [net]
  | cons entry rest ih =>
    simp only [List.cons_append, net, ih]
    exact (Int.add_assoc _ _ _).symm

theorem net_perm (cut : Nat) (version : Version) {first second : List (Entry Version)} (same : first.Perm second) :
    net cut version first = net cut version second := by
  induction same with
  | nil => rfl
  | cons entry _ ih => simp only [net, ih]
  | swap one other rest =>
    simp only [net]
    exact Int.add_left_comm _ _ _
  | trans _ _ one two => exact one.trans two

theorem net_apart (cut : Nat) (version : Version) (entries : List (Entry Version))
    (apart : ∀ entry ∈ entries, entry.version ≠ version) : net cut version entries = 0 := by
  induction entries with
  | nil => rfl
  | cons entry rest ih =>
    have other := apart entry (List.mem_cons_self ..)
    have later := ih fun next held => apart next (List.mem_cons_of_mem entry held)
    simp [net, other, later]

theorem a_row_adds_its_own_entries (cut : Nat) (row : History Version) :
    ∀ rows : List (History Version), (rows.map History.version).Nodup → row ∈ rows →
      net cut row.version (rows.flatMap History.entries) = net cut row.version row.entries
  | [], _, held => nomatch held
  | first :: rest, once, held => by
    simp only [List.map_cons, List.nodup_cons] at once
    rw [List.flatMap_cons, net_append]
    rcases List.mem_cons.mp held with here | later
    · have apart := net_apart cut row.version (rest.flatMap History.entries) (by
        intro entry among same
        obtain ⟨other, inside, its⟩ := List.mem_flatMap.mp among
        exact once.1 (List.mem_map.mpr ⟨other, inside,
          (its_entries_are_its_own other entry its).symm.trans (same.trans (congrArg History.version here))⟩))
      rw [apart, Int.add_zero, ← here]
    · have apart := net_apart cut row.version first.entries (by
        intro entry its same
        exact once.1 (List.mem_map.mpr ⟨row, later, same.symm.trans (its_entries_are_its_own first entry its)⟩))
      rw [apart, Int.zero_add]
      exact a_row_adds_its_own_entries cut row rest once.2 later

/-- A table at one instant: its rows' versions, its runs, and that the runs together derive the entries of the rows. -/
structure Table (generation : Nat) (rows : List (History Version)) (runs : List (Run Version)) : Prop where
  once : (rows.map History.version).Nodup
  later : ∀ row ∈ rows, ∀ edit ∈ row.edits, row.born < edit.written
  kept : ∀ run ∈ runs, run.Kept generation
  whole : (runs.flatMap Run.derives).Perm (rows.flatMap History.entries)

/-- In a served read the entries of a version add one while it stands at the cut, and nothing otherwise. -/
theorem a_standing_row_is_posted_once {generation : Nat} {rows : List (History Version)} {runs : List (Run Version)}
    (table : Table generation rows runs) {served : List (Entry Version)} (answer : read generation runs = some served)
    (cut : Nat) (row : History Version) (held : row ∈ rows) :
    net cut row.version served = if row.life.stands cut then 1 else 0 := by
  have all := (a_served_read_holds_every_entry runs table.kept served answer).trans table.whole
  rw [net_perm cut row.version all, a_row_adds_its_own_entries cut row rows table.once held]
  exact a_version_adds_one_while_it_stands cut row.entries row.version row.life
    (every_write_keeps_the_pair cut row.version row.born row.edits (table.later row held))

/-! ## What a seek reads -/

/-- What a comparison leaves of a column, from the order of the held value to the bound. `<>` cuts nothing and stays a
test on the row. Verus `seek/window.rs` `leaves`. -/
def leaves : Comparison → Ordering → Bool
  | .ne, _ => true
  | op, order => op.holds order

theorem a_comparison_leaves_what_it_holds_for (op : Comparison) (order : Ordering) (holds : op.holds order = true) :
    leaves op order = true := by
  cases op <;> first | rfl | exact holds

/-- The values of a column that a seek reads for the comparisons on it. One that cuts leaves no absent value. -/
def window {κ : Type} (cmp : κ → κ → Ordering) (terms : List (Comparison × κ)) : Option κ → Bool
  | some value => terms.all fun term => leaves term.1 (cmp value term.2)
  | none => terms.all fun term => decide (term.1 = .ne)

/-- The window holds each value that satisfies every comparison. -/
theorem a_window_holds_every_selected_value {κ : Type} (cmp : κ → κ → Ordering) (terms : List (Comparison × κ))
    (value : Option κ) (selected : ∀ term ∈ terms, admits (compared cmp term.1 value (some term.2)) = true) :
    window cmp terms value = true := by
  cases value with
  | none =>
    cases terms with
    | nil => rfl
    | cons term rest => exact absurd (show false = true from selected term (List.mem_cons_self ..)) Bool.false_ne_true
  | some value =>
    exact List.all_eq_true.mpr fun term held =>
      a_comparison_leaves_what_it_holds_for term.1 (cmp value term.2) (selected term held)

/-- A seek returns a version whose key it reads and whose entries add up. -/
def finds (reads : Version → Bool) (cut : Nat) (served : List (Entry Version)) (version : Version) : Bool :=
  reads version && decide (0 < net cut version served)

/-- A served seek finds each version that stands at the cut and satisfies the comparisons on the column. -/
theorem a_seek_loses_no_row {κ : Type} (cmp : κ → κ → Ordering) (terms : List (Comparison × κ))
    (value : Version → Option κ) {generation : Nat} {rows : List (History Version)} {runs : List (Run Version)}
    (table : Table generation rows runs) {served : List (Entry Version)} (answer : read generation runs = some served)
    (cut : Nat) (row : History Version) (held : row ∈ rows) (stands : row.life.stands cut = true)
    (selected : ∀ term ∈ terms, admits (compared cmp term.1 (value row.version) (some term.2)) = true) :
    finds (fun version => window cmp terms (value version)) cut served row.version = true := by
  have reads := a_window_holds_every_selected_value cmp terms (value row.version) selected
  have posted := a_standing_row_is_posted_once table answer cut row held
  rw [stands] at posted
  simp [finds, reads, posted]

/-- An order of values that is the byte order of their keys. READ-KEY-7 says it of `compare_scalars`. -/
structure ByKeys {κ : Type} (code : κ → List UInt8) (order : κ → κ → Ordering) : Prop where
  lt : ∀ a b, order a b = .lt ↔ bytesBefore (code a) (code b)
  gt : ∀ a b, order a b = .gt ↔ bytesBefore (code b) (code a)
  eq : ∀ a b, order a b = .eq ↔ code a = code b

theorem orders_by_one_key_are_one {κ : Type} {code : κ → List UInt8} {test keys : κ → κ → Ordering}
    (tested : ByKeys code test) (sought : ByKeys code keys) : test = keys := by
  funext a b
  cases is : keys a b with
  | lt => exact (tested.lt a b).mpr ((sought.lt a b).mp is)
  | eq => exact (tested.eq a b).mpr ((sought.eq a b).mp is)
  | gt => exact (tested.gt a b).mpr ((sought.gt a b).mp is)

/-- A seek whose window follows the bytes of the keys finds each standing row that the row test selects. -/
theorem a_seek_by_keys_loses_no_row {κ : Type} {code : κ → List UInt8} {test keys : κ → κ → Ordering}
    (tested : ByKeys code test) (sought : ByKeys code keys) (terms : List (Comparison × κ))
    (value : Version → Option κ) {generation : Nat} {rows : List (History Version)} {runs : List (Run Version)}
    (table : Table generation rows runs) {served : List (Entry Version)} (answer : read generation runs = some served)
    (cut : Nat) (row : History Version) (held : row ∈ rows) (stands : row.life.stands cut = true)
    (selected : ∀ term ∈ terms, admits (compared test term.1 (value row.version) (some term.2)) = true) :
    finds (fun version => window keys terms (value version)) cut served row.version = true := by
  rw [orders_by_one_key_are_one tested sought] at selected
  exact a_seek_loses_no_row keys terms value table answer cut row held stands selected

/-- A seek finds no version that does not stand at the cut, whatever keys it reads. -/
theorem a_seek_finds_no_ended_row (reads : Version → Bool) {generation : Nat} {rows : List (History Version)}
    {runs : List (Run Version)} (table : Table generation rows runs) {served : List (Entry Version)}
    (answer : read generation runs = some served) (cut : Nat) (row : History Version) (held : row ∈ rows)
    (gone : row.life.stands cut = false) : finds reads cut served row.version = false := by
  have posted := a_standing_row_is_posted_once table answer cut row held
  rw [gone] at posted
  simp [finds, posted]

/-! ## Controls -/

/-- A run that owes its section refuses the read. Read as a run without rows, it would hide the row it holds. -/
theorem an_owed_section_read_as_empty_hides_a_row :
    read 5 [(⟨false, some 6, [⟨1, 6, true⟩], []⟩ : Run Nat)] = none ∧
      finds (fun _ => true) 6 [(⟨1, 6, true⟩ : Entry Nat)] 1 = true ∧
      finds (fun _ => true) 6 ([] : List (Entry Nat)) 1 = false := by
  exact ⟨rfl, by decide, by decide⟩

/-- Keys in another order than the row test's lose a row: 1 is below 2, but not in the reversed order. -/
theorem a_window_in_another_order_loses_a_row :
    admits (compared (fun a b : Nat => compare a b) .lt (some 1) (some 2)) = true ∧
      window (fun a b : Nat => compare b a) [(.lt, 2)] (some 1) = false := by
  decide

/-- A window that reads `<>` as a cut before its bound loses the values above it. -/
theorem an_unequal_bound_that_cuts_loses_a_row :
    Comparison.holds .ne (compare 3 2) = true ∧ leaves .ne (compare 3 2) = true ∧
      Comparison.holds .lt (compare 3 2) = false := by
  decide

#print axioms a_served_read_holds_every_entry
#print axioms a_standing_row_is_posted_once
#print axioms a_window_holds_every_selected_value
#print axioms a_seek_loses_no_row
#print axioms a_seek_by_keys_loses_no_row
#print axioms a_seek_finds_no_ended_row

end RTDB.Read.OrderedPostings
