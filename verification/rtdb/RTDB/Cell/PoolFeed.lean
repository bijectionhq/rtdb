import Std

/-!
The pool feed (`rust/crates/pool-feed/src/{commits,position}.rs`): a reader pulls from each keeper the commits that the
keeper's write-ahead log holds, and reads the head of every database they name.

The obligation is that no commit is passed over silently. Every row that the reader passed names a database whose head
was read afterwards, or whose head is still owed. Laws:
- a page and a page of owed heads keep it (`a_page_passes_no_commit`, `a_ring_page_passes_no_commit`), so every run of the
  reader does (`no_run_passes_a_commit`);
- a page that does not go on from where the reader stands leaves every head to read (`a_gap_owes_every_head`);
- a reader that owes no head has read every database that a passed row names
  (`a_reader_that_owes_nothing_has_read_every_passed_commit`), and one keeper of a commit's quorum is enough for that
  (`one_keeper_of_a_commit_is_enough`).

Production correspondence (`shells/pool-feed.json`): `FeedPosition::take` and `KeeperCursor::is_continued_by` (`take`,
`Continues`), `PoolFeed::read_ring` (`readOwed`), `PoolFeed::read_page` (`Step`). A page whose reads fail returns no
position, so it is no step. Which databases a ring still owes is proved over `ring_step.rs` in Verus, and `owed` is that
set here.

Modelling choices: a row number is a natural and rows begin at 1. A keeper that joined and was not read stands at 0.
A page from 0 goes on from everywhere, because it holds every row. The code owes every head there too, unless the keeper
had just joined. A keeper's store is the function from its rows to the databases they name, so another store is another
function.
-/

namespace RTDB.Cell.PoolFeed

abbrev Keeper := Nat
abbrev Db := Nat

/-- The database that each row of one store names. -/
abbrev Rows := Nat → Option Db

/-- `FeedPosition`, with what the reader did so far. -/
structure Reader where
  /-- The store of each keeper, as the reader last saw it. -/
  rows : Keeper → Rows
  /-- The last row that the reader passed. -/
  place : Keeper → Nat
  /-- The databases whose heads a gap left to read. -/
  owed : Db → Prop
  /-- The head of the row's database was read when the row was held. -/
  read : Keeper → Nat → Prop

/-- `CommitPage`: the rows after `start` up to `next`. -/
structure Page where
  rows : Rows
  start : Nat
  next : Nat
  names : Db → Prop

/-- A keeper names the database of each row on its page. -/
def Honest (p : Page) : Prop :=
  ∀ s db, p.start < s → s ≤ p.next → p.rows s = some db → p.names db

/-- `KeeperCursor::is_continued_by`. -/
def Continues (r : Reader) (k : Keeper) (p : Page) : Prop :=
  p.start = 0 ∨ (p.rows = r.rows k ∧ p.start = r.place k)

/-- Takes page `p` of keeper `k` and reads the head of each database it names. -/
def take (r : Reader) (k : Keeper) (p : Page) : Reader where
  rows := fun j => if j = k then p.rows else r.rows j
  place := fun j => if j = k then p.next else r.place j
  owed := fun db => r.owed db ∨ ¬ Continues r k p
  read := fun j s =>
    (∃ db, (if j = k then p.rows else r.rows j) s = some db ∧ p.names db ∧ s ≤ (if j = k then p.next else r.place j))
      ∨ ((j ≠ k ∨ p.rows = r.rows k) ∧ r.read j s)

/-- Reads the heads of `some` of the owed databases. -/
def readOwed (r : Reader) (some' : Db → Prop) : Reader where
  rows := r.rows
  place := r.place
  owed := fun db => r.owed db ∧ ¬ some' db
  read := fun j s => r.read j s ∨ ∃ db, r.rows j s = some db ∧ some' db ∧ s ≤ r.place j

/-- No passed row is forgotten. -/
def Whole (r : Reader) : Prop :=
  ∀ j s db, 0 < s → s ≤ r.place j → r.rows j s = some db → r.read j s ∨ r.owed db

/-- The advancing branch of `page_step::wait_page` has a continuous page and a
negative selection result.
No newly passed row on an honest page can name a selected database. -/
theorem wait_passes_no_selected_row {r : Reader} {k : Keeper} {p : Page} {selected : Db → Prop}
    (honest : Honest p) (continued : Continues r k p)
    (quiet : ∀ db, p.names db → ¬ selected db)
    {s : Nat} {db : Db} (after : r.place k < s) (passed : s ≤ p.next)
    (row : p.rows s = some db) : ¬ selected db := by
  have withinPage : p.start < s := by
    rcases continued with start | ⟨_, start⟩ <;> omega
  exact quiet db (honest s db withinPage passed row)

theorem a_gap_owes_every_head {r : Reader} {k : Keeper} {p : Page} (gap : ¬ Continues r k p) (db : Db) :
    (take r k p).owed db := Or.inr gap

theorem a_page_passes_no_commit {r : Reader} {k : Keeper} {p : Page} (honest : Honest p) (whole : Whole r) :
    Whole (take r k p) := by
  intro j s db pos le row
  by_cases cont : Continues r k p
  · by_cases same : j = k
    · have row' : p.rows s = some db := by simpa [take, same] using row
      have le' : s ≤ p.next := by simpa [take, same] using le
      rcases cont with start | ⟨rows, start⟩
      · exact Or.inl (Or.inl ⟨db, row, honest s db (by omega) le' row', le⟩)
      · by_cases old : s ≤ r.place k
        · have before : r.rows k s = some db := by rw [← rows]; exact row'
          rcases whole k s db pos old before with h | h
          · exact Or.inl (Or.inr ⟨Or.inr rows, by rw [same]; exact h⟩)
          · exact Or.inr (Or.inl h)
        · exact Or.inl (Or.inl ⟨db, row, honest s db (by omega) le' row', le⟩)
    · have row' : r.rows j s = some db := by simpa [take, same] using row
      have le' : s ≤ r.place j := by simpa [take, same] using le
      rcases whole j s db pos le' row' with h | h
      · exact Or.inl (Or.inr ⟨Or.inl same, h⟩)
      · exact Or.inr (Or.inl h)
  · exact Or.inr (Or.inr cont)

theorem a_ring_page_passes_no_commit {r : Reader} {some' : Db → Prop} (whole : Whole r) : Whole (readOwed r some') := by
  intro j s db pos le row
  rcases whole j s db pos le row with h | h
  · exact Or.inl (Or.inl h)
  · by_cases now : some' db
    · exact Or.inl (Or.inr ⟨db, row, now, le⟩)
    · exact Or.inr ⟨h, now⟩

/-- `PoolFeed::lookup`: the reader begins after what the keepers hold, and owes nothing before it. -/
def begin' (rows : Keeper → Rows) (place : Keeper → Nat) : Reader where
  rows := rows
  place := place
  owed := fun _ => False
  read := fun j s => s ≤ place j

/-- One page of the feed. -/
inductive Step : Reader → Reader → Prop where
  | page {r : Reader} (k : Keeper) (p : Page) (honest : Honest p) : Step r (take r k p)
  | ring {r : Reader} (some' : Db → Prop) : Step r (readOwed r some')

inductive Run (first : Reader) : Reader → Prop where
  | start : Run first first
  | step {r r' : Reader} (run : Run first r) (next : Step r r') : Run first r'

theorem no_run_passes_a_commit {rows : Keeper → Rows} {place : Keeper → Nat} {r : Reader}
    (run : Run (begin' rows place) r) : Whole r := by
  induction run with
  | start => intro j s db _ le _; exact Or.inl le
  | step _ next whole =>
    cases next with
    | page k p honest => exact a_page_passes_no_commit honest whole
    | ring some' => exact a_ring_page_passes_no_commit whole

theorem a_reader_that_owes_nothing_has_read_every_passed_commit {r : Reader} (whole : Whole r)
    (none_owed : ∀ db, ¬ r.owed db) {j : Keeper} {s : Nat} {db : Db} (pos : 0 < s) (le : s ≤ r.place j)
    (row : r.rows j s = some db) : r.read j s :=
  (whole j s db pos le row).resolve_right (none_owed db)

/-- A commit of `db` stands at row `at' k` of each keeper of `quorum`. The reader has read it once it passed that row of any
one of them and owes no head. -/
theorem one_keeper_of_a_commit_is_enough {r : Reader} (whole : Whole r) (none_owed : ∀ db, ¬ r.owed db)
    {quorum : List Keeper} {at' : Keeper → Nat} {db : Db}
    (held : ∀ k ∈ quorum, 0 < at' k ∧ r.rows k (at' k) = some db)
    (passed : ∃ k ∈ quorum, at' k ≤ r.place k) : ∃ k ∈ quorum, r.read k (at' k) := by
  obtain ⟨k, mem, le⟩ := passed
  obtain ⟨pos, row⟩ := held k mem
  exact ⟨k, mem, a_reader_that_owes_nothing_has_read_every_passed_commit whole none_owed pos le row⟩

/-! ## Controls

Each planted error breaks the law it stands against. -/

namespace Controls

/-- Row 1 names database 7. The reader passed nothing. -/
def fresh : Reader where
  rows := fun _ s => if s = 1 then some 7 else none
  place := fun _ => 0
  owed := fun _ => False
  read := fun _ _ => False

/-- The keeper dropped row 1 before the reader came. -/
def trimmed : Page where
  rows := fun s => if s = 1 then some 7 else none
  start := 1
  next := 2
  names := fun _ => False

/-- Takes a page without asking whether it goes on from where the reader stands. -/
def takeSilently (r : Reader) (k : Keeper) (p : Page) : Reader := { take r k p with owed := r.owed }

theorem a_gap_taken_silently_loses_a_commit : ¬ Whole (takeSilently fresh 0 trimmed) := by
  intro whole
  have lost := whole 0 1 7 (by decide) (by simp [takeSilently, take, trimmed]) (by simp [takeSilently, take, trimmed])
  simp [takeSilently, take, fresh, trimmed] at lost

/-- Forgets the owed heads and reads none. -/
def forgetOwed (r : Reader) : Reader := { r with owed := fun _ => False }

theorem forgetting_owed_heads_loses_a_commit : ¬ Whole (forgetOwed (take fresh 0 trimmed)) := by
  intro whole
  have lost := whole 0 1 7 (by decide) (by simp [forgetOwed, take, trimmed]) (by simp [forgetOwed, take, trimmed])
  simp [forgetOwed, take, fresh, trimmed] at lost

end Controls

end RTDB.Cell.PoolFeed
