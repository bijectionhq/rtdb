import RTDB.Read.Fresh
import RTDB.Read.PageLaws

set_option autoImplicit false

/-!
# RTDB.Read.KeyLog

The versions of a key are the writes of the journal at that key.

`keyLog` is that history: the journal's records in order, each giving its writes of the key at the record's position,
newest first. A read takes the versions a store holds and sorts them by precedence. `sorted_versions_are_the_key_log`
says that a sorted list with the versions of the journal is `keyLog`, so its order carries nothing more.

`key_log_of_writes` states it for a journal whose records write a key at most once, which is the shape a client uses,
and `served_client_log` carries it through a served page: the page serves the client's log of each key from the
statements the Verus laws conclude.

The premises are what the fold and the writer do:

* `same`: folding the journal through a cut holds each write of each record, and nothing else. `RTDB.Read.LiveFold`
  shows it of the live index, given that the fold takes the records in order without a gap (the Verus area `fold`).
* `sorted`: precedence rises with the position, and in one record with the ordinal
  (`Repr.HistoryTime.batch_time_at_or_before_cut_iff`, `EventHeader::precedence`).

The second half states how much of the journal a page's cut covers.
-/

namespace RTDB.Read.KeyLog

open RTDB.Read.VisibleWindow

variable {K V : Type}

/-- One write of a record: a row or its removal, over a valid time. -/
structure Write (K V : Type) where
  key : K
  lo : Int
  hi : Int
  erases : Bool
  value : V

def Write.version (position : Nat) (write : Write K V) : Version V :=
  ⟨write.lo, write.hi, write.erases, position, write.value⟩

/-- What one record at `position` writes at `k`, its last write first. -/
def recordLog [DecidableEq K] (position : Nat) (record : List (Write K V)) (k : K) : List (Version V) :=
  ((record.filter (fun write => decide (write.key = k))).map (Write.version position)).reverse

/-- The history of `k` in a journal whose first record has position `n + 1`, newest first. -/
def keyLog [DecidableEq K] : Nat → List (List (Write K V)) → K → List (Version V)
  | _, [], _ => []
  | n, record :: rest, k => keyLog (n + 1) rest k ++ recordLog (n + 1) record k

theorem keyLog_cons [DecidableEq K] (n : Nat) (record : List (Write K V)) (rest : List (List (Write K V))) (k : K) :
    keyLog n (record :: rest) k = keyLog (n + 1) rest k ++ recordLog (n + 1) record k := rfl

/-- Every version of a key was written by the record at its position. -/
theorem written_by_its_record [DecidableEq K] : ∀ (journal : List (List (Write K V))) (n : Nat) (k : K) (v : Version V),
    v ∈ keyLog n journal k →
      ∃ (i : Nat) (record : List (Write K V)) (write : Write K V), journal[i]? = some record ∧ write ∈ record ∧
        write.key = k ∧ v = write.version (n + 1 + i)
  | [], _, _, _, member => by simp [keyLog] at member
  | record :: rest, n, k, v, member => by
    rw [keyLog_cons] at member
    rcases List.mem_append.mp member with later | own
    · obtain ⟨i, found, write, place, inside, key, same⟩ := written_by_its_record rest (n + 1) k v later
      refine ⟨i + 1, found, write, by simpa using place, inside, key, ?_⟩
      have moved : n + 1 + (i + 1) = n + 1 + 1 + i := by omega
      rw [moved]
      exact same
    · obtain ⟨write, chosen, same⟩ := List.mem_map.mp (List.mem_reverse.mp own)
      have kept := List.mem_filter.mp chosen
      exact ⟨0, record, write, by simp, kept.1, of_decide_eq_true kept.2, same.symm⟩

/-- And every write of a record is a version of its key, at the record's position. -/
theorem every_write_is_a_version [DecidableEq K] : ∀ (journal : List (List (Write K V))) (n i : Nat)
    (record : List (Write K V)) (write : Write K V), journal[i]? = some record → write ∈ record →
      write.version (n + 1 + i) ∈ keyLog n journal write.key
  | [], _, _, _, _, place, _ => by simp at place
  | first :: rest, n, i, record, write, place, inside => by
    cases i with
    | zero =>
      have same : first = record := by simpa using place
      subst same
      rw [keyLog_cons]
      refine List.mem_append.mpr (.inr (List.mem_reverse.mpr (List.mem_map.mpr ⟨write, ?_, rfl⟩)))
      exact List.mem_filter.mpr ⟨inside, decide_eq_true rfl⟩
    | succ i =>
      have later := every_write_is_a_version rest (n + 1) i record write (by simpa using place) inside
      have moved : n + 1 + (i + 1) = n + 1 + 1 + i := by omega
      rw [moved, keyLog_cons]
      exact List.mem_append.mpr (.inl later)

/-- Two lists in one strict order with the same members are the same list. -/
theorem sorted_same {α : Type} {newer : α → α → Prop} (strict : ∀ a b, newer a b → ¬ newer b a) :
    ∀ (left right : List α), left.Pairwise newer → right.Pairwise newer → (∀ x, x ∈ left ↔ x ∈ right) → left = right
  | [], [], _, _, _ => rfl
  | [], b :: _, _, _, same => absurd ((same b).mpr List.mem_cons_self) List.not_mem_nil
  | a :: _, [], _, _, same => absurd ((same a).mp List.mem_cons_self) List.not_mem_nil
  | a :: left, b :: right, sortedLeft, sortedRight, same => by
    obtain ⟨aFirst, leftSorted⟩ := List.pairwise_cons.mp sortedLeft
    obtain ⟨bFirst, rightSorted⟩ := List.pairwise_cons.mp sortedRight
    have heads : a = b := by
      rcases List.mem_cons.mp ((same a).mp List.mem_cons_self) with equal | inRight
      · exact equal
      · rcases List.mem_cons.mp ((same b).mpr List.mem_cons_self) with equal | inLeft
        · exact equal.symm
        · exact absurd (aFirst b inLeft) (strict b a (bFirst a inRight))
    subst heads
    have tails : ∀ x, x ∈ left ↔ x ∈ right := fun x => by
      constructor
      · intro member
        rcases List.mem_cons.mp ((same x).mp (List.mem_cons_of_mem _ member)) with equal | inside
        · rw [equal] at member
          exact absurd (aFirst a member) (strict a a (aFirst a member))
        · exact inside
      · intro member
        rcases List.mem_cons.mp ((same x).mpr (List.mem_cons_of_mem _ member)) with equal | inside
        · rw [equal] at member
          exact absurd (bFirst a member) (strict a a (bFirst a member))
        · exact inside
    rw [sorted_same strict left right leftSorted rightSorted tails]

/-- The versions a reader sorts by precedence, when they are those of the journal, are the key's log. -/
theorem sorted_versions_are_the_key_log [DecidableEq K] {newer : Version V → Version V → Prop}
    (strict : ∀ a b, newer a b → ¬ newer b a) {journal : List (List (Write K V))} {k : K} {held : List (Version V)}
    (sorted : held.Pairwise newer) (ordered : (keyLog 0 journal k).Pairwise newer)
    (same : ∀ v, v ∈ held ↔ v ∈ keyLog 0 journal k) : held = keyLog 0 journal k :=
  sorted_same strict held _ sorted ordered same

/-- The history of a key whose records write it at most once: `write` reads a record's write of the key, and `version`
is that write at a position. A client's log of a key has this shape. -/
def logOf {E X : Type} (write : E → Option X) (version : Nat → X → Version V) : Nat → List E → List (Version V)
  | _, [] => []
  | n, entry :: rest => logOf write version (n + 1) rest ++ (write entry).toList.map (version (n + 1))

/-- A journal read as a client's entries gives the client's log of each key. `record` is what RTDB writes for an entry,
and `single` says that at `k` it writes what the client says it does. -/
theorem key_log_of_writes [DecidableEq K] {E X : Type} (record : E → List (Write K V)) (write : E → Option X)
    (version : Nat → X → Version V) (k : K) : ∀ (entries : List E) (n : Nat),
    (∀ entry, entry ∈ entries → ∀ p, recordLog p (record entry) k = (write entry).toList.map (version p)) →
      keyLog n (entries.map record) k = logOf write version n entries
  | [], _, _ => rfl
  | entry :: rest, n, single => by
    have later := key_log_of_writes record write version k rest (n + 1)
      fun other member => single other (List.mem_cons_of_mem _ member)
    show keyLog (n + 1) (rest.map record) k ++ recordLog (n + 1) (record entry) k =
      logOf write version (n + 1) rest ++ (write entry).toList.map (version (n + 1))
    rw [later, single entry List.mem_cons_self (n + 1)]

/-- **A page serves a client's log of each key** (Bijection B1, link gap 7, RTDB's half). Over a journal of a client's
entries, each writing a key at most once (`single`), a page that fits the Verus laws as `PageLaws.Seen` says serves at
each key the client's own log (`logOf`): the fields of `Served` come from the statements the laws conclude
(`PageLaws.served_by`, over the generated ones in link area `served_page`) and the log is the journal's writes
(`key_log_of_writes`). Bijection's `ServedRows.keyLog w lo hi log k` has the shape of
`logOf (fun x => w x k) (versionOf lo hi) 0 log`, so its `Served` premise is this theorem's conclusion. -/
theorem served_client_log [DecidableEq K] {E X : Type} (record : E → List (Write K V)) (write : K → E → Option X)
    (version : K → Nat → X → Version V) (entries : List E)
    (single : ∀ k, ∀ entry, entry ∈ entries → ∀ p,
      recordLog p (record entry) k = (write k entry).toList.map (version k p))
    {held : K → List (Version V)} {selected stored reported : K → Bool} {written : K → Nat → Bool}
    {kept : K → Nat → Bool} {from_ to_ : Int} {page : RTDB.Read.ServedPage.Page K V}
    (seen : PageLaws.Seen (keyLog 0 (entries.map record)) held reported written kept
      (fun t => from_ ≤ t ∧ t < to_) page)
    (only : PageLaws.ReportsOnly selected reported)
    (every : PageLaws.ReportsEvery selected stored reported)
    (stores : PageLaws.StoresEvery written stored page.cut)
    (newest : ∀ k, k ∈ page.keys →
      PageLaws.KeepsNewest ((held k).map PageLaws.spanOf) page.cut (kept k) from_ to_) :
    RTDB.Read.ServedPage.Served (fun k => logOf (write k) (version k) 0 entries) (fun k => selected k = true)
      (fun t => from_ ≤ t ∧ t < to_) page := by
  have same : (fun k => logOf (write k) (version k) 0 entries) = keyLog 0 (entries.map record) :=
    funext fun k => (key_log_of_writes record (write k) (version k) k entries 0 (single k)).symm
  rw [same]
  exact PageLaws.served_by seen only every stores newest

/-! ## How much of the journal a page covers -/

/-- At a position a page's cut covers, the journal through the cut holds the entry the whole journal holds. So a read of
that position needs only `position ≤ cut`, and not that the cut is the end of the journal. -/
theorem covered_position {E : Type} (journal : List E) {position cut : Nat} (first : 0 < position)
    (covered : position ≤ cut) : (journal.take cut)[position - 1]? = journal[position - 1]? :=
  List.getElem?_take_of_lt (by omega)

/-- A fresh page covers every position settled before its read was invoked. `settledAt` may name acknowledged commits,
and also the positions a writer recovered when it opened, whose acknowledgment was lost
(`HeadLease.Source.earlier`). -/
theorem fresh_page_covers {settledAt : Nat → Nat → Prop} {view : RTDB.Read.Fresh.HeadObservation} {cut : Nat}
    (covers : RTDB.Read.Fresh.CoversAcks settledAt view) (reached : view.head ≤ cut) {time position : Nat}
    (before : time < view.invoked) (settled : settledAt time position) : position ≤ cut :=
  Nat.le_trans (covers time position before settled) reached

/-- The cut is the end of the journal when every position of it was settled before the read was invoked, that is when no
append is in flight. With an append in flight it need not be, and `covered_position` is the law to use. -/
theorem the_cut_is_the_head {settledAt : Nat → Nat → Prop} {view : RTDB.Read.Fresh.HeadObservation} {cut head : Nat}
    (covers : RTDB.Read.Fresh.CoversAcks settledAt view) (reached : view.head ≤ cut) (applied : cut ≤ head)
    (quiet : ∃ time, time < view.invoked ∧ settledAt time head) : cut = head := by
  obtain ⟨time, before, settled⟩ := quiet
  exact Nat.le_antisymm applied (fresh_page_covers covers reached before settled)

/-- Control: with an append in flight, a fresh page's cut covers every settled position and is not the end of the
journal. -/
theorem an_append_in_flight_leaves_the_cut_behind :
    RTDB.Read.Fresh.CoversAcks (fun _ position => position ≤ 1) ⟨5, 1⟩ ∧ (1 : Nat) ≠ [0, 0].length :=
  ⟨fun _ _ _ settled => settled, by decide⟩

#print axioms sorted_versions_are_the_key_log
#print axioms key_log_of_writes
#print axioms served_client_log
#print axioms the_cut_is_the_head

end RTDB.Read.KeyLog
