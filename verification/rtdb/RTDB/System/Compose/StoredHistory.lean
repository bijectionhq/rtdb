import RTDB.Core.ChangePosting
import RTDB.System.CommittedRead
import RTDB.Transaction.RowHistory

set_option autoImplicit false

/-!
# RTDB.Transaction.StoredHistory

Where the row histories of an `unchanged` guard come from. `sources` builds `RowHistory.Sources` from the log.

A table's rows and its change index are keys of one log. `row r` is the storage key of the row at address `r`, and
`entry r p` that of its change entry at position `p`. The versions of a key are those that the predecessor's store holds
(`CommittedRead.Store`), and a version's erases are folded over the same records (`slot`, `later`).

1. **One batch** (`Posts`). A record that writes or erases a row puts the row's change entry at its own position, and that
   entry only. Rust: `RowBatch::change` makes both steps, Verus `change_posting`, link `link_all_posted`.
2. **All batches** (`an_unposted_row_is_untouched`). By induction over the records after the basis: a row without an entry
   there has no later version and no later erase.
3. **The index** (`an_entry_is_read`). An entry is a key that one record writes and nothing takes away, so a store at the head
   shows it (`Store.own`, `Store.reads`), and the seek of its range finds it.
4. **The sources** (`sources`). A row that the index does not name therefore shows the same slices at both ends.

The versions that a store has dropped by then were superseded at or before the horizon of its merges. A guard below that
horizon is refused (`change_basis_time`), so what is held shows at both ends what the log shows there
(`both_ends_show_the_log`). A version that an erase took is hidden in both, and a purge leaves its bounds behind
(`StoredOperation::Redacted`), at which the guard conflicts.

## What `Reads` and `Seeks` take from the reads of the predecessor

`Reads` is asked only where no change of the whole table lies after the basis: a restore, a drop or a new generation there
makes the guard conflict (`TableChanges::wholesale`), and an erase of a row whose table is dropped posts no entry.
The record that first shows copies under a legal hold, stored at or below the basis, makes it conflict in the same way.

| Field | What supplies it |
| --- | --- |
| `stores` | The predecessor's store is one of `CommittedRead` for each key: row Q9 of the fact ledger. |
| `plain` | A restore after the basis gives `TableChanges::wholesale`. |
| `posts` | `KeysOfATable.a_batch_posts`, from the link of `every_row_posted`. |
| `keeps`, `fresh` | An entry is one put over all of valid time at a key with its batch's position, and typed erases name rows. |
| `sought` | Verus `change_reach`: `a_guards_ranges_hold_every_later_change`. |
| `seeks` | A seek returns each key of its range that shows a put: Verus `primary_walk`, row Q9. |
| `expires`, `selected` | `expires` asks for the rows that ended after the clock of the basis and by the commit, and `rows_that_expired` seeks that window and drops the entries outside it and the ids that the filter does not name. A version with an expiry has an entry in the expiry index, a unit in the units index, and the ranges sought hold it: Verus `change_reach`, `IndexPostings.selected_version_is_found`. |

Lean was not run on this file.
-/

namespace RTDB.System.Compose.StoredHistory

open RTDB.Read.VisibleWindow (Version show_)
open RTDB.Read.KeyLog (Write recordLog)
open RTDB.System.CommittedRead
open RTDB.Transaction.UnchangedAnswer RTDB.Transaction.GuardAnswers RTDB.Transaction.RowHistory

/-! ## One version, as production hands it over (`judge/row_history.rs`) -/

inductive Kind where
  | put (expires : Option Int)
  | blank
  | erase
  deriving DecidableEq

/-- What the erases after the basis left, and the first of them. -/
structure Hidden where
  left : Left
  at_ : Nat

structure Masks where
  basis : Left
  later : Option Hidden
  now : Left

structure Stored where
  lo : Int
  hi : Int
  kind : Kind
  masks : Masks
  at_ : Option Nat

/-- What two erases of one version leave together (link `link_joined`). -/
def joined (first second : Left) : Left :=
  if first = .nothing ∨ second = .nothing then .nothing
  else if first = .empty ∨ second = .empty then .empty
  else .whole

theorem joined_whole (left : Left) : joined left .whole = left := by cases left <;> decide

theorem joined_assoc (a b c : Left) : joined (joined a b) c = joined a (joined b c) := by
  cases a <;> cases b <;> cases c <;> decide

def leftLater (masks : Masks) : Left :=
  match masks.later with
  | none => .whole
  | some hidden => hidden.left

/-- Every erase of the version is told (link `link_explained`). -/
def Explained (stored : Stored) : Prop :=
  (∃ expires, stored.kind = .put expires) → stored.masks.now = joined stored.masks.basis (leftLater stored.masks)

/-- Neither end takes the version (link `link_gone`). -/
def gone (stored : Stored) : Bool :=
  decide (stored.kind ≠ .erase) && (decide (stored.masks.basis = .nothing) && decide (stored.masks.now = .nothing))

/-- Whether a row with this expiry is live at `clock`. -/
def live (expires : Option Int) (clock : Int) : Bool :=
  match expires with
  | none => true
  | some last => decide (clock < last)

/-- The row survived the cut. A later judgment can remove its withdrawal from the witness. -/
def witnessHeld (instant : Option Int) (expiry : Int) : Prop :=
  ∀ clock, instant = some clock → live (some expiry) clock = true

theorem withdrawal_disappears_iff (first last expiry : Int) :
    witnessHeld (some first) expiry ∧ ¬ witnessHeld (some last) expiry ↔
      first < expiry ∧ expiry ≤ last := by
  simp [witnessHeld, live]

theorem expired_at_read (expiry : Int) : ¬ witnessHeld (some expiry) expiry := by
  simp [witnessHeld, live]

def shows (clock : Int) (stored : Stored) : Bool :=
  decide (stored.masks.basis = .whole) && match stored.kind with
    | .put expires => live expires clock
    | .blank => false
    | .erase => false

/-- The version as the comparison reads it (link `link_past_of`). -/
def past (clock : Int) (stored : Stored) : Past :=
  ⟨stored.lo, stored.hi, shows clock stored, decide (stored.kind = .erase),
    if stored.kind = .erase then .whole else stored.masks.now⟩

/-- The versions that either end takes, oldest first (link `link_pasts`). -/
def pasts (clock : Int) : List Stored → List Past
  | [] => []
  | first :: rest => if gone first = true then pasts clock rest else past clock first :: pasts clock rest

/-- How many of them the basis holds (link `link_settled`). -/
def settled : List Stored → Nat
  | [] => 0
  | first :: rest => if (gone first || first.at_.isSome) = true then settled rest else settled rest + 1

/-- A version of the basis that no erase after it reached. -/
def Unreached (stored : Stored) : Prop :=
  stored.at_ = none ∧ (stored.kind = .erase ∨ stored.masks.now = stored.masks.basis)

theorem an_unreached_version_is_untouched {clock : Int} {stored : Stored} (still : Unreached stored)
    (kept : gone stored = false) : Untouched (past clock stored) := by
  by_cases erases : stored.kind = .erase
  · have whole : (past clock stored).left = .whole := ite_eq_left erases
    exact ⟨by rw [whole]; decide, fun _ => whole⟩
  · have left : (past clock stored).left = stored.masks.now := ite_eq_right erases
    have same : stored.masks.now = stored.masks.basis := still.2.resolve_left erases
    refine ⟨fun nothing => ?_, fun puts => ?_⟩
    · rw [left] at nothing
      have basis : stored.masks.basis = .nothing := same.symm.trans nothing
      have both : gone stored = true := by simp [gone, erases, basis, nothing]
      rw [both] at kept
      exact Bool.noConfusion kept
    · have shown : (decide (stored.masks.basis = .whole) && _) = true := puts.1
      rw [left, same]
      exact of_decide_eq_true (Bool.and_eq_true_iff.mp shown).1

/-- **A row whose versions are all of the basis, and unreached, is untouched.** -/
theorem unreached_versions_are_untouched (clock : Int) : ∀ versions : List Stored,
    (∀ stored, stored ∈ versions → Unreached stored) →
      (pasts clock versions).length = settled versions ∧ ∀ found, found ∈ pasts clock versions → Untouched found
  | [], _ => ⟨rfl, fun _ member => absurd member List.not_mem_nil⟩
  | first :: rest, still => by
    obtain ⟨size, untouched⟩ := unreached_versions_are_untouched clock rest
      fun stored member => still stored (List.mem_cons_of_mem _ member)
    have here := still first List.mem_cons_self
    cases taken : gone first with
    | true =>
      have skipped : pasts clock (first :: rest) = pasts clock rest := by simp [pasts, taken]
      have counted : settled (first :: rest) = settled rest := by simp [settled, taken]
      rw [skipped, counted]
      exact ⟨size, untouched⟩
    | false =>
      have added : pasts clock (first :: rest) = past clock first :: pasts clock rest := by simp [pasts, taken]
      have counted : settled (first :: rest) = settled rest + 1 := by simp [settled, taken, here.1]
      rw [added, counted]
      refine ⟨by rw [List.length_cons, size], fun found member => ?_⟩
      rcases List.mem_cons.mp member with same | inside
      · rw [same]
        exact an_unreached_version_is_untouched here taken
      · exact untouched found inside

/-! ## The log -/

section Log

variable {Rec K V R : Type}

/-- What a record of the log does to a key: the cap of a restore marker, the versions that it writes, and what it leaves of an
older version. `put` gives the expiry of the row that a version puts, and `none` for one that shows no row. -/
structure Meaning (Rec K V : Type) where
  undo : Rec → Option Nat
  rows : Rec → List (Write K V)
  takes : Rec → K → Version V → Left
  put : V → Option (Option Int)

variable (means : Meaning Rec K V)

/-- Whether a record hides a version from every read. -/
def hides (record : Rec) (k : K) (v : Version V) : Bool := decide (means.takes record k v ≠ .whole)

/-- What the erases of the first `n` records left of a version, behind those of the databases before this one. -/
def slot (old : Version V → Left) (f : Nat → Rec) (k : K) : Nat → Version V → Left
  | 0, v => old v
  | n + 1, v => joined (slot old f k n v) (means.takes (f (n + 1)) k v)

/-- What the erases of the `m` records after `basis` left of a version, and the first of them. -/
def later (f : Nat → Rec) (k : K) (basis : Nat) : Nat → Version V → Option Hidden
  | 0, _ => none
  | m + 1, v =>
    if means.takes (f (basis + m + 1)) k v = .whole then later f k basis m v
    else match later f k basis m v with
      | none => some ⟨means.takes (f (basis + m + 1)) k v, basis + m + 1⟩
      | some hidden => some ⟨joined hidden.left (means.takes (f (basis + m + 1)) k v), hidden.at_⟩

def kindOf (v : Version V) : Kind :=
  if v.erases = true then .erase
  else match means.put v.value with
    | some expires => .put expires
    | none => .blank

/-- A held version as a guard with this basis reads it at the predecessor, `m` records later. -/
def stored (old : Version V → Left) (f : Nat → Rec) (k : K) (basis m : Nat) (v : Version V) : Stored :=
  ⟨v.lo, v.hi, kindOf means v,
    ⟨slot means old f k basis v, later means f k basis m v, slot means old f k (basis + m) v⟩,
    if v.at_ ≤ basis then none else some v.at_⟩

/-- The erases of the ledger explain what every read takes of a version, so `told` refuses only a ledger that lacks one. -/
theorem every_mask_is_explained (old : Version V → Left) (f : Nat → Rec) (k : K) (basis : Nat) (v : Version V) :
    ∀ m : Nat, Explained (stored means old f k basis m v)
  | 0 => fun _ => (joined_whole _).symm
  | m + 1 => fun put => by
    have before : slot means old f k (basis + m) v =
        joined (slot means old f k basis v) (leftLater ⟨.whole, later means f k basis m v, .whole⟩) :=
      every_mask_is_explained old f k basis v m put
    show joined (slot means old f k (basis + m) v) (means.takes (f (basis + m + 1)) k v) =
      joined (slot means old f k basis v) (leftLater ⟨.whole, later means f k basis (m + 1) v, .whole⟩)
    rw [before, joined_assoc]
    congr 1
    by_cases none_ : means.takes (f (basis + m + 1)) k v = .whole
    · have same : later means f k basis (m + 1) v = later means f k basis m v := ite_eq_left none_
      rw [same, none_, joined_whole]
    · cases first : later means f k basis m v with
      | none =>
        have now : later means f k basis (m + 1) v = some ⟨means.takes (f (basis + m + 1)) k v, basis + m + 1⟩ := by
          simp only [later, ite_eq_right none_, first]
        rw [now]
        show joined .whole (means.takes (f (basis + m + 1)) k v) = means.takes (f (basis + m + 1)) k v
        cases means.takes (f (basis + m + 1)) k v <;> decide
      | some hidden =>
        have now : later means f k basis (m + 1) v =
            some ⟨joined hidden.left (means.takes (f (basis + m + 1)) k v), hidden.at_⟩ := by
          simp only [later, ite_eq_right none_, first]
        rw [now]
        rfl

/-- A change entry puts its row's address at every instant, and shows it. -/
def Entry (write : Write K V) : Prop := write.erases = false ∧ write.lo ≤ 0 ∧ 0 < write.hi

/-- What the batch at `p`, after the basis, keeps to. -/
structure Posts (row : R → K) (entry : R → Nat → K) (p : Nat) (record : Rec) : Prop where
  /-- A row that the batch writes has its change entry in the batch. -/
  written : ∀ r write, write ∈ means.rows record → write.key = row r →
    ∃ posted, posted ∈ means.rows record ∧ posted.key = entry r p
  /-- And so has a row that it takes something from. -/
  taken : ∀ r v, means.takes record (row r) v ≠ .whole → ∃ posted, posted ∈ means.rows record ∧ posted.key = entry r p

/-- What every batch keeps to about the change entries of the positions after the basis. -/
structure Keeps (entry : R → Nat → K) (basis : Nat) (record : Rec) : Prop where
  /-- It writes such a key only to put the entry. -/
  own : ∀ r q write, basis < q → write ∈ means.rows record → write.key = entry r q → Entry write
  /-- It takes no such entry away. -/
  stays : ∀ r q v, basis < q → means.takes record (entry r q) v = .whole

/-- The batch wrote the row's change entry. -/
def Posted (entry : R → Nat → K) (p : Nat) (record : Rec) (r : R) : Prop :=
  ∃ posted, posted ∈ means.rows record ∧ posted.key = entry r p

/-- **A row without a change entry after the basis was reached by nothing after it.** By induction over the batches. -/
theorem an_unposted_row_is_untouched {row : R → K} {entry : R → Nat → K} {f : Nat → Rec} {basis : Nat} {r : R}
    (old : Version V → Left) : ∀ m : Nat,
    (∀ p, basis < p → p ≤ basis + m → Posts means row entry p (f p)) →
    (∀ p, basis < p → p ≤ basis + m → ¬ Posted means entry p (f p) r) →
      (∀ p, basis < p → p ≤ basis + m → ∀ write, write ∈ means.rows (f p) → write.key ≠ row r) ∧
        ∀ v, later means f (row r) basis m v = none ∧
          slot means old f (row r) (basis + m) v = slot means old f (row r) basis v
  | 0, _, _ => ⟨fun p above within => absurd within (by omega), fun _ => ⟨rfl, rfl⟩⟩
  | m + 1, posts, silent => by
    obtain ⟨written, same⟩ := an_unposted_row_is_untouched old m
      (fun p above within => posts p above (by omega)) fun p above within => silent p above (by omega)
    have here := posts (basis + m + 1) (by omega) (Nat.le_refl _)
    have quiet := silent (basis + m + 1) (by omega) (Nat.le_refl _)
    refine ⟨fun p above within write member key => ?_, fun v => ?_⟩
    · by_cases last : p = basis + m + 1
      · subst last
        exact quiet (here.written r write member key)
      · exact written p above (by omega) write member key
    · have whole : means.takes (f (basis + m + 1)) (row r) v = .whole :=
        Decidable.byContradiction fun taken => quiet (here.taken r v taken)
      refine ⟨(ite_eq_left whole : later means f (row r) basis (m + 1) v = _).trans (same v).1, ?_⟩
      show joined (slot means old f (row r) (basis + m) v) (means.takes (f (basis + m + 1)) (row r) v) = _
      rw [whole, joined_whole]
      exact (same v).2

/-- A version of a record's log is one of its writes. -/
theorem wrote [DecidableEq K] {p : Nat} {record : List (Write K V)} {k : K} {v : Version V}
    (member : v ∈ recordLog p record k) : ∃ write, write ∈ record ∧ write.key = k ∧ v = write.version p := by
  obtain ⟨write, chosen, same⟩ := List.mem_map.mp (List.mem_reverse.mp member)
  have both := List.mem_filter.mp chosen
  exact ⟨write, both.1, of_decide_eq_true both.2, same.symm⟩

theorem is_written [DecidableEq K] {p : Nat} {record : List (Write K V)} {write : Write K V} (member : write ∈ record) :
    write.version p ∈ recordLog p record write.key :=
  List.mem_reverse.mpr (List.mem_map.mpr ⟨write, List.mem_filter.mpr ⟨member, decide_eq_true rfl⟩, rfl⟩)

/-- A version stays in the history until a restore undoes it. -/
theorem stays_committed [DecidableEq K] {f : Nat → Rec} {k : K} {p : Nat} {v : Version V}
    (here : v ∈ committed means.undo means.rows f k p) : ∀ m : Nat,
    (∀ q, p < q → q ≤ p + m → means.undo (f q) = none) → v ∈ committed means.undo means.rows f k (p + m)
  | 0, _ => here
  | m + 1, plain => by
    have before := stays_committed here m fun q above within => plain q above (by omega)
    have marker : means.undo (f (p + m + 1)) = none := plain (p + m + 1) (by omega) (Nat.le_refl _)
    show v ∈ committed means.undo means.rows f k (p + m + 1)
    rw [committed_record marker]
    exact List.mem_append.mpr (Or.inr before)

theorem erased_by_none {f : Nat → Rec} {k : K} {v : Version V} (stays : ∀ p, 0 < p → means.takes (f p) k v = .whole) :
    ∀ n : Nat, erased (hides means) f k n v = false
  | 0 => rfl
  | n + 1 => by
    have none_ : hides means (f (n + 1)) k v = false := decide_eq_false fun taken => taken (stays (n + 1) (Nat.succ_pos n))
    show (hides means (f (n + 1)) k v || erased (hides means) f k n v) = false
    rw [none_, erased_by_none stays n]
    rfl

/-- **An entry that a batch wrote is read at the head.** One record writes its key, nothing takes it, and no restore after
that record undid it, so every store that has folded the log so far shows it. -/
theorem an_entry_is_read [DecidableEq K] {entry : R → Nat → K} {f : Nat → Rec} {basis n mark : Nat} {r : R}
    {p floor through : Nat} {held : List (Version V)} {old : Version V → Bool}
    (keeps : ∀ q, 0 < q → Keeps means entry basis (f q)) (plain : ∀ q, basis < q → q ≤ n → means.undo (f q) = none)
    (above : basis < p) (within : p ≤ n) (posted : Posted means entry p (f p) r) (fresh : ∀ v, old v = false)
    (store : RTDB.System.CommittedRead.Store means.undo means.rows (hides means) old f (entry r p) n floor through held) (reached : through ≤ mark) :
    ∃ v, shown (hidden old (hides means) f (entry r p) mark) n held 0 = some v := by
  have only : ∀ v, v ∈ committed means.undo means.rows f (entry r p) n → v.erases = false ∧ v.lo ≤ 0 ∧ 0 < v.hi := by
    intro v member
    obtain ⟨q, pos, _, inside, _⟩ := committed_member member
    obtain ⟨write, own, key, same⟩ := wrote inside
    rw [same]
    exact (keeps q pos).own r p write above own key
  have some_ : ∃ v, v ∈ committed means.undo means.rows f (entry r p) n := by
    obtain ⟨write, own, key⟩ := posted
    cases p with
    | zero => exact absurd above (Nat.not_lt_zero basis)
    | succ last =>
      have here : write.version (last + 1) ∈ committed means.undo means.rows f (entry r (last + 1)) (last + 1) := by
        rw [committed_record (plain (last + 1) above within), ← key]
        exact List.mem_append.mpr (Or.inl (is_written own))
      obtain ⟨m, size⟩ := Nat.exists_eq_add_of_le within
      refine ⟨write.version (last + 1), ?_⟩
      rw [size]
      exact stays_committed means here m fun q later inside => plain q (Nat.lt_trans above later) (by omega)
  have found : ∃ v, show_ (committed means.undo means.rows f (entry r p) n) 0 = some v ∧ v.erases = false := by
    cases versions : committed means.undo means.rows f (entry r p) n with
    | nil =>
      obtain ⟨v, member⟩ := some_
      rw [versions] at member
      exact absurd member List.not_mem_nil
    | cons first rest =>
      obtain ⟨puts, low, high⟩ := only first (by rw [versions]; exact List.mem_cons_self)
      have defines : first.defines 0 = true := by simp [Version.defines, low, high]
      refine ⟨first, ?_, puts⟩
      show (if first.defines 0 = true then some first else show_ rest 0) = some first
      exact ite_eq_left defines
  obtain ⟨v, newest, puts⟩ := found
  refine ⟨v, ?_⟩
  obtain ⟨low, _, same⟩ := store.reads
  rw [same n low (Nat.le_refl n) mark reached 0]
  unfold RTDB.System.CommittedRead.shown
  rw [upto_committed (Nat.le_refl n), newest]
  have free : hidden old (hides means) f (entry r p) mark v = false := by
    show (old v || erased (hides means) f (entry r p) mark v) = false
    rw [fresh v, erased_by_none means (fun q pos => (keeps q pos).stays r p v above) mark]
    rfl
  show (if (v.erases || hidden old (hides means) f (entry r p) mark v) = true then none else some v) = some v
  rw [puts, free]
  rfl

/-! ## The reads of the predecessor -/

/-- What the ledgers of the databases before this one left of a version, as `CommittedRead` asks for it. -/
def oldHides (old : K → Version V → Left) (k : K) (v : Version V) : Bool := decide (old k v ≠ .whole)

/-- What the reads of the predecessor give a guard whose basis lies `m` records below it, where the table did not change as a
whole. `R` is the type of the row addresses at the guard's places. `held` is what the store holds of a key, `sought` says that
one of the guard's ranges of the change index holds a key, and `listed` that the seek returned it. -/
structure Reads [DecidableEq K] (row : R → K) (entry : R → Nat → K) (f : Nat → Rec) (basis m mark : Nat)
    (old : K → Version V → Left) (held : K → List (Version V)) (floor through : K → Nat) (sought listed : K → Prop) :
    Prop where
  stores : ∀ k, RTDB.System.CommittedRead.Store means.undo means.rows (hides means) (oldHides old k) f k (basis + m) (floor k) (through k) (held k)
  reached : ∀ k, through k ≤ mark
  posts : ∀ p, basis < p → p ≤ basis + m → Posts means row entry p (f p)
  keeps : ∀ p, 0 < p → Keeps means entry basis (f p)
  plain : ∀ p, basis < p → p ≤ basis + m → means.undo (f p) = none
  fresh : ∀ r p v, basis < p → old (entry r p) v = .whole
  soughtEntry : ∀ r p, basis < p → sought (entry r p)
  seeks : ∀ k, sought k →
    (∃ v, RTDB.System.CommittedRead.shown (hidden (oldHides old k) (hides means) f k mark) (basis + m) (held k) 0 = some v) → listed k

/-- The versions of a row as the guard reads them, oldest first. -/
def events (row : R → K) (f : Nat → Rec) (basis m : Nat) (old : K → Version V → Left) (held : K → List (Version V)) (r : R) :
    List Stored :=
  ((held (row r)).reverse).map (stored means (old (row r)) f (row r) basis m)

/-- **What is held of a key shows at the basis and at the head what the log shows there**, once no merge went past the
basis. `hide` is what the erases took by the head. -/
theorem both_ends_show_the_log [DecidableEq K] {row : R → K} {entry : R → Nat → K} {f : Nat → Rec} {basis m mark : Nat}
    {old : K → Version V → Left} {held : K → List (Version V)} {floor through : K → Nat} {sought listed : K → Prop}
    (reads : Reads means row entry f basis m mark old held floor through sought listed) {k : K} (above : floor k ≤ basis) (t : Int) :
    shown (hidden (oldHides old k) (hides means) f k mark) basis (held k) t =
        shown (hidden (oldHides old k) (hides means) f k mark) basis (committed means.undo means.rows f k (basis + m)) t ∧
      shown (hidden (oldHides old k) (hides means) f k mark) (basis + m) (held k) t =
        shown (hidden (oldHides old k) (hides means) f k mark) (basis + m)
          (committed means.undo means.rows f k (basis + m)) t := by
  obtain ⟨_, _, same⟩ := (reads.stores k).reads
  exact ⟨same basis above (Nat.le_add_right basis m) mark (reads.reached k) t,
    same (basis + m) (Nat.le_trans above (Nat.le_add_right basis m)) (Nat.le_refl _) mark (reads.reached k) t⟩

/-- What the seeks of the rows give. `expiries` and `looked` are the rows that the entries read by `rows_that_expired` and by
`Predecessor::visible` name. -/
structure Seeks (row : R → K) (f : Nat → Rec) (basis m : Nat) (old : K → Version V → Left) (held : K → List (Version V))
    (expiries looked : R → Prop) (reading : Reading (R × Slice)) (select : Select (R × Slice)) (read clock commit : Int) :
    Prop where
  expires : ∀ r slice, AtHead (pasts clock (events means row f basis m old held r)) slice →
    reading.holds select read (r, slice) → ¬ reading.dead clock (r, slice) → reading.dead commit (r, slice) → expiries r
  selected : ∀ instant, select = .present instant → ∀ r slice,
    AtHead (pasts clock (events means row f basis m old held r)) slice →
      reading.holds select read (r, slice) ∨ reading.holds select commit (r, slice) → looked r

/-- The change index names the row: a seek returned an entry of it above the basis. -/
def Named (entry : R → Nat → K) (basis m : Nat) (listed : K → Prop) (r : R) : Prop :=
  ∃ p, basis < p ∧ p ≤ basis + m ∧ listed (entry r p)

/-- **A row that the change index does not name is untouched.** -/
theorem an_unnamed_row_is_untouched [DecidableEq K] {row : R → K} {entry : R → Nat → K} {f : Nat → Rec} {basis m mark : Nat}
    {old : K → Version V → Left} {held : K → List (Version V)} {floor through : K → Nat} {sought listed : K → Prop}
    (reads : Reads means row entry f basis m mark old held floor through sought listed) (clock : Int) {r : R} (unnamed : ¬ Named entry basis m listed r) :
    (pasts clock (events means row f basis m old held r)).length = settled (events means row f basis m old held r) ∧
      ∀ found, found ∈ pasts clock (events means row f basis m old held r) → Untouched found := by
  have silent : ∀ p, basis < p → p ≤ basis + m → ¬ Posted means entry p (f p) r := fun p above within posted =>
    unnamed ⟨p, above, within, reads.seeks _ (reads.soughtEntry r p above)
      (an_entry_is_read means reads.keeps reads.plain above within posted
        (fun v => decide_eq_false fun taken => taken (reads.fresh r p v above)) (reads.stores _) (reads.reached _))⟩
  obtain ⟨written, same⟩ := an_unposted_row_is_untouched means (old (row r)) m
    reads.posts silent
  refine unreached_versions_are_untouched clock _ fun version member => ?_
  obtain ⟨v, inside, is⟩ := List.mem_map.mp member
  obtain ⟨p, _, within, own, at_⟩ := committed_member ((reads.stores (row r)).own v (List.mem_reverse.mp inside))
  have low : v.at_ ≤ basis := by
    rw [at_]
    refine Nat.le_of_not_lt fun above => ?_
    obtain ⟨write, mine, key, _⟩ := wrote own
    exact written p above within write mine key
  subst is
  exact ⟨ite_eq_left low, Or.inr (same v).2⟩

/-- **The sources of a guard's evidence**, from one contract of a batch, the induction over the log, and the reads of the
predecessor. `handed` is the contract of `changed_slices`: each slice that it answers goes to the judge at its change. -/
theorem sources [DecidableEq K] {row : R → K} {entry : R → Nat → K} {f : Nat → Rec} {basis m mark : Nat}
    {old : K → Version V → Left} {held : K → List (Version V)} {floor through : K → Nat} {sought listed : K → Prop}
    {expiries looked : R → Prop} {reading : Reading (R × Slice)} {select : Select (R × Slice)} {read clock commit : Int}
    {wholesale redacted : Option Nat} {pictured : R → Slice → Prop} {images : Nat × (R × Slice) → Prop}
    (reads : NoneAfter wholesale basis → Reads means row entry f basis m mark old held floor through sought listed)
    (seeks : Seeks means row f basis m old held expiries looked reading select read clock commit)
    (handed : ∀ r slice, Named entry basis m listed r → pictured r slice → ∃ at_, images (at_, (r, slice)) ∧ basis < at_) :
    Sources reading select read clock commit basis wholesale redacted
      (fun r => pasts clock (events means row f basis m old held r)) (fun r => settled (events means row f basis m old held r))
      (Named entry basis m listed) pictured images
      (fun at_ => expiries at_.1 ∧ AtHead (pasts clock (events means row f basis m old held at_.1)) at_.2 ∧
        reading.expires at_ ≠ none ∧ ¬ reading.dead clock at_)
      (fun at_ => looked at_.1 ∧ AtHead (pasts clock (events means row f basis m old held at_.1)) at_.2) where
  untouched := fun settled_ _ _ unnamed => an_unnamed_row_is_untouched means (reads settled_) clock unnamed
  given := handed
  expiring := fun ⟨r, slice⟩ shown_ holds lives gone => by
    obtain ⟨_, ends, _⟩ := id gone
    exact ⟨seeks.expires r slice shown_ holds lives gone, shown_, by simp [ends], lives⟩
  stored := fun instant is ⟨r, slice⟩ shown_ _ holds => ⟨seeks.selected instant is r slice shown_ holds, shown_⟩

end Log

/-! ## The keys of a table -/

namespace KeysOfATable

open RTDB.Core.ChangePosting (Bytes rowKey row_key_names_one_row EveryRowPosted)

/-- A key of the log: of a row of the table, of its change index, or any other. -/
inductive Key where
  | row (key : Bytes)
  | change (key : Bytes)
  | other (key : Nat)
  deriving DecidableEq

/-- The address of a row. Its place fits the two bytes that a storage key has for its length. -/
structure Address where
  place : Bytes
  id : Bytes
  fits : place.length ≤ 65535

def rowOf (address : Address) : Key := .row (rowKey address.place address.id)

def entryOf (address : Address) (p : Nat) : Key := .change (RTDB.Core.ChangePosting.key address.place p address.id)

variable {Rec V : Type}

/-- **A batch posts each row that it writes or takes from**, by the contract of its steps. `rows` and `puts` are what each
step changes and puts (`rows_of` and `puts_of`), and `contract` is the type invariant of `RowBatch`. What is asked of the
lowering is that a change of a row is one of the steps, and that each entry put is written. -/
theorem a_batch_posts {means : Meaning Rec Key V} {record : Rec} {p : Nat} {rows : List (Option Bytes)}
    {puts : List (Option (Bytes × Bytes))} (contract : EveryRowPosted rows puts p)
    (edits : ∀ key write, write ∈ means.rows record → write.key = .row key → some key ∈ rows)
    (erases : ∀ key v, means.takes record (.row key) v ≠ .whole → some key ∈ rows)
    (written : ∀ posted row, some (posted, row) ∈ puts → ∃ write, write ∈ means.rows record ∧ write.key = .change posted) :
    Posts means rowOf entryOf p record := by
  have post : ∀ address : Address, some (rowKey address.place address.id) ∈ rows →
      ∃ posted, posted ∈ means.rows record ∧ posted.key = entryOf address p := by
    intro address member
    obtain ⟨i, _, at_⟩ := List.getElem_of_mem member
    obtain ⟨j, posted, _, found, place, id, fits, same, key⟩ :=
      contract i (rowKey address.place address.id) (List.getElem?_eq_some_iff.mpr ⟨_, at_⟩)
    obtain ⟨samePlace, sameId⟩ := row_key_names_one_row address.fits fits same
    obtain ⟨write, inside, is⟩ := written posted _ (List.mem_of_getElem? found)
    refine ⟨write, inside, ?_⟩
    show write.key = Key.change (RTDB.Core.ChangePosting.key address.place p address.id)
    rw [is, key, ← samePlace, ← sameId]
  exact ⟨fun address write member key => post address (edits _ write member key), fun address v taken => post address (erases _ v taken)⟩

end KeysOfATable

/-- Control: the erase of a row that posts nothing leaves it unnamed and reached, so `Posts.taken` is needed. One version of
the basis, and one later record that empties it without an entry. -/
theorem an_erase_that_posts_nothing_is_missed :
    let means : Meaning Nat Nat Nat := ⟨fun _ => none, fun _ => [], fun record _ _ => if record = 2 then .empty else .whole, fun _ => some none⟩
    let version : Version Nat := ⟨0, 9, false, 1, 7⟩
    ¬ Posted means (fun _ p => p) 2 2 (0 : Nat) ∧
      pasts 0 [stored means (fun _ => .whole) id 0 1 1 version] = [⟨0, 9, true, false, .empty⟩] := by
  refine ⟨fun ⟨_, member, _⟩ => absurd member List.not_mem_nil, ?_⟩
  rfl

#print axioms unreached_versions_are_untouched
#print axioms every_mask_is_explained
#print axioms an_unposted_row_is_untouched
#print axioms an_entry_is_read
#print axioms an_unnamed_row_is_untouched
#print axioms both_ends_show_the_log
#print axioms sources
#print axioms KeysOfATable.a_batch_posts
#print axioms an_erase_that_posts_nothing_is_missed

end RTDB.System.Compose.StoredHistory
