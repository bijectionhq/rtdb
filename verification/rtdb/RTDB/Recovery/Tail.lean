import Logkeeper.Fold
import RTDB.Recovery.Cover

set_option autoImplicit false

/-!
# Native checkpoint and tail

A restored reader holds an admitted checkpoint at `through` and reads the tail
`through + 1 ..= target` from the retained log in pages.
`segment_log::scan::records_from` admits each record with
`replay_order::admits_page_position` against its own page's floor and commit
evidence, and asks `replay_order::after_page` for the next position.
`scan` is that loop over the records in the order the pages supply them.

The tail it accepts is exactly the authenticated entries at the consecutive
ordinals `through + 1 ..= target` (`scan_positions`, `scan_inOrder`).
Folding it onto the checkpoint is the fold of the requested prefix
(`restored`), so every positional answer, including a customer receipt, is
the original one at its original ordinal (`receipts_preserved`).
The checkpoint admission of the first page's floor is derived from a
successful scan (`admitted`), and an empty tail is never accepted
(`nonempty`): a target at the checkpoint reads nothing.

A missing position, a record beyond its page's commit evidence, a repeated
position, a raised floor and a stream that ends below the target each refuse
with the `ScanError` kind the Rust scan reports (`separating`).
-/

namespace RTDB.Recovery.Tail

open _root_.Logkeeper.Fold (Fold)
open _root_.Logkeeper.Fold.Fold (admitsPagePosition afterPage PageProgress Delivery Reader Holds replay inOrder)

/-- One record as `records_from` releases it: its position and entry, with the
retained floor and commit evidence of the page that supplied it. -/
structure Read (E : Type) where
  floor : Nat
  head : Nat
  position : Nat
  entry : E

/-- `segment_log::scan::ScanError`, with its `Read(Corrupted)` named `torn`. -/
inductive Refusal where
  | trimmed
  | gap
  | regressed
  | torn
  deriving DecidableEq, Repr

/-- The refusal `records_from` reports for a record its page check rejects:
a zero floor is corrupt, a floor above the next position is a trim, and
otherwise the position is compared with the expected one.
An expected position beyond the page's commit evidence is a torn page. -/
def refusal (floor expected position : Nat) : Refusal :=
  if floor = 0 then .torn
  else if expected < floor then .trimmed
  else if position < expected then .regressed
  else if expected < position then .gap
  else .torn

variable {E : Type}

/-- `records_from` over `expected ..= target`.
Input that ends while a position is still expected is the `Gap` of an empty page. -/
def scan (target : Nat) : Nat → List (Read E) → Except Refusal (List (Nat × E))
  | _, [] => .error .gap
  | expected, r :: rest =>
    if admitsPagePosition r.floor r.head target expected r.position then
      match afterPage expected r.position target with
      | .complete => .ok [(r.position, r.entry)]
      | .fetch next => (scan target next rest).map ((r.position, r.entry) :: ·)
      | .unavailable => .error .gap
    else .error (refusal r.floor expected r.position)

theorem admits_iff {floor head target expected position : Nat} :
    admitsPagePosition floor head target expected position = true ↔
      0 < floor ∧ floor ≤ position ∧ position ≤ head ∧ position ≤ target ∧ position = expected := by
  simp [admitsPagePosition, and_assoc]

/-- After an admitted record the page decision never stalls. -/
theorem afterPage_admitted {expected target : Nat} (le : expected ≤ target) :
    afterPage expected expected target =
      if expected = target then _root_.Logkeeper.Fold.Fold.PageProgress.complete
      else _root_.Logkeeper.Fold.Fold.PageProgress.fetch (expected + 1) := by
  unfold afterPage
  by_cases done : expected = target
  · simp [done]
  · have go : expected < target ∧ expected < expected + 1 := ⟨by omega, by omega⟩
    simp [done, go]

/-- Exact ordinals: an accepted tail names every position from `expected`
through `target` once, in order. -/
theorem scan_positions (target : Nat) :
    ∀ (reads : List (Read E)) (expected : Nat) (out : List (Nat × E)),
      scan target expected reads = .ok out →
      0 < expected ∧ expected ≤ target ∧
        out.map Prod.fst = List.range' expected (target + 1 - expected) := by
  intro reads
  induction reads with
  | nil => intro expected out h; simp [scan] at h
  | cons r rest ih =>
    intro expected out h
    simp only [scan] at h
    by_cases adm : admitsPagePosition r.floor r.head target expected r.position = true
    · obtain ⟨floor0, floorLe, _, upper, same⟩ := admits_iff.mp adm
      rw [if_pos adm, same, afterPage_admitted (by omega : expected ≤ target)] at h
      by_cases done : expected = target
      · rw [if_pos done] at h
        try simp only at h
        cases h
        refine ⟨by omega, by omega, ?_⟩
        rw [← done, Nat.add_sub_cancel_left] <;> rfl
      · rw [if_neg done] at h
        try simp only at h
        cases tail : scan target (expected + 1) rest with
        | error e => rw [tail] at h; cases h
        | ok more =>
          rw [tail] at h
          cases h
          obtain ⟨_, below, positions⟩ := ih (expected + 1) more tail
          refine ⟨by omega, by omega, ?_⟩
          have count : target + 1 - expected = (target + 1 - (expected + 1)) + 1 := by omega
          simp only [List.map_cons]
          rw [positions, count, List.range'_succ]
    · rw [if_neg adm] at h
      cases h

/-- Every record the keeper authenticated is the log's entry at its position. -/
def Authentic (log : List E) (reads : List (Read E)) : Prop :=
  ∀ r ∈ reads, log[r.position - 1]? = some r.entry

/-- An accepted position delivered to the fold reader at one epoch. -/
def deliver (epoch : Nat) (p : Nat × E) : Delivery E := ⟨p.1, epoch, p.2⟩

theorem inOrder_cons {log : List E} {epoch start : Nat} {e : E} (k : Nat)
    (found : log[start - 1]? = some e) :
    inOrder log epoch start (k + 1) = ⟨start, epoch, e⟩ :: inOrder log epoch (start + 1) k := by
  simp [inOrder, found]

/-- Exact entries: the accepted tail is the in-order delivery of the log
from `expected`, which the log therefore reaches. -/
theorem scan_inOrder (log : List E) (epoch target : Nat) :
    ∀ (reads : List (Read E)) (expected : Nat) (out : List (Nat × E)),
      Authentic log reads → scan target expected reads = .ok out →
      target ≤ log.length ∧
        out.map (deliver epoch) = inOrder log epoch expected (target + 1 - expected) := by
  intro reads
  induction reads with
  | nil => intro expected out _ h; simp [scan] at h
  | cons r rest ih =>
    intro expected out auth h
    simp only [scan] at h
    by_cases adm : admitsPagePosition r.floor r.head target expected r.position = true
    · obtain ⟨floor0, floorLe, _, upper, same⟩ := admits_iff.mp adm
      have found : log[expected - 1]? = some r.entry := by
        have stored := auth r (by simp)
        rwa [same] at stored
      rw [if_pos adm, same, afterPage_admitted (by omega : expected ≤ target)] at h
      by_cases done : expected = target
      · rw [if_pos done] at h
        try simp only at h
        cases h
        have within : expected - 1 < log.length := by
          rcases List.getElem?_eq_some_iff.mp found with ⟨lt, _⟩
          exact lt
        refine ⟨by omega, ?_⟩
        have one : target + 1 - expected = 0 + 1 := by omega
        rw [one, inOrder_cons 0 found] <;> rfl
      · rw [if_neg done] at h
        try simp only at h
        cases tail : scan target (expected + 1) rest with
        | error e => rw [tail] at h; cases h
        | ok more =>
          rw [tail] at h
          cases h
          obtain ⟨fits, delivered⟩ :=
            ih (expected + 1) more (fun r' m => auth r' (List.mem_cons_of_mem _ m)) tail
          obtain ⟨_, below, _⟩ := scan_positions target rest (expected + 1) more tail
          refine ⟨fits, ?_⟩
          have count : target + 1 - expected = (target + 1 - (expected + 1)) + 1 := by omega
          simp only [List.map_cons]
          rw [delivered, count, inOrder_cons _ found] <;> rfl
    · rw [if_neg adm] at h
      cases h

/-- A successful tail derives the admission of the checkpoint it continues:
the first page's retained floor reaches no further than `through + 1`.
`replay_order::admits_checkpoint` is therefore a consequence of the page
check at the first tail position, not an extra premise of the tail. -/
theorem admitted (target through : Nat) (first : Read E) (rest : List (Read E))
    (out : List (Nat × E)) (scanned : scan target (through + 1) (first :: rest) = .ok out) :
    Cover.admitsCheckpoint (first.floor - 1) through = true ∧ 0 < first.floor := by
  simp only [scan] at scanned
  by_cases adm : admitsPagePosition first.floor first.head target (through + 1) first.position = true
  · obtain ⟨floor0, floorLe, _, _, same⟩ := admits_iff.mp adm
    refine ⟨?_, floor0⟩
    simp only [Cover.admitsCheckpoint, decide_eq_true_eq]
    omega
  · rw [if_neg adm] at scanned
    cases scanned

/-- A target at the checkpoint reads no tail; an accepted tail is never empty. -/
theorem nonempty (target expected : Nat) (reads : List (Read E)) (out : List (Nat × E))
    (scanned : scan target expected reads = .ok out) : out ≠ [] := by
  obtain ⟨_, le, positions⟩ := scan_positions target reads expected out scanned
  intro empty
  subst empty
  have count := congrArg List.length positions
  simp only [List.map_nil, List.length_nil, List.length_range'] at count
  omega

/-- **Checkpoint and tail.** A reader holding the fold of the log through its
checkpoint, given an accepted tail of authenticated records, holds exactly the
fold of the log through the target. -/
theorem restored {M : Type} (F : Fold E M) (log : List E) (r : Reader M) (epoch target : Nat)
    (reads : List (Read E)) (out : List (Nat × E))
    (holds : Holds F log r) (fresh : r.epoch ≤ epoch) (auth : Authentic log reads)
    (scanned : scan target (r.applied + 1) reads = .ok out) :
    (replay F r (out.map (deliver epoch))).applied = target ∧
      Holds F log (replay F r (out.map (deliver epoch))) ∧
      (replay F r (out.map (deliver epoch))).summary = F.run (log.take target) := by
  obtain ⟨_, below, _⟩ := scan_positions target reads (r.applied + 1) out scanned
  obtain ⟨fits, same⟩ := scan_inOrder log epoch target reads (r.applied + 1) out auth scanned
  obtain ⟨reached, held⟩ :=
    _root_.Logkeeper.Fold.Fold.replay_complete F log r (target + 1 - (r.applied + 1)) epoch holds fresh (by omega)
  have reach : (replay F r (out.map (deliver epoch))).applied = target := by
    rw [same, reached]
    omega
  have holdsTail : Holds F log (replay F r (out.map (deliver epoch))) := by
    rw [same]
    exact held
  refine ⟨reach, holdsTail, ?_⟩
  rw [holdsTail.2, reach]

/-- The answers a positional decision gives over a tail: a customer receipt
is a function of the ordinal and the entry at it. -/
def receipts {R : Type} (answer : Nat → E → Option R) (tail : List (Nat × E)) : List R :=
  tail.filterMap (fun p => answer p.1 p.2)

/-- Receipts survive restoration at their original ordinals. -/
theorem receipts_preserved {R : Type} (answer : Nat → E → Option R) (log : List E)
    (epoch target expected : Nat) (reads : List (Read E)) (out : List (Nat × E))
    (auth : Authentic log reads) (scanned : scan target expected reads = .ok out) :
    receipts answer out =
      (inOrder log epoch expected (target + 1 - expected)).filterMap
        (fun d => answer d.position d.entry) := by
  rw [← (scan_inOrder log epoch target reads expected out auth scanned).2, List.filterMap_map] <;> rfl

/-! ## A tail with controls and customer decisions -/

/-- Controls and customer decisions as they occupy ordinals of one stream. -/
inductive Item where
  | settle
  | own
  | debit (amount : Nat)
  | decline (requested available : Nat)
  | publish
  deriving DecidableEq, Repr

/-- A accepted, B declined, the pending control settled at 3, then Own,
C accepted, D declined and a publication. -/
def history : List Item :=
  [.debit 7, .decline 6 3, .settle, .own, .debit 2, .decline 2 1, .publish]

/-- The receipt at an ordinal: accepted or declined, nothing for a control. -/
def outcome : Nat → Item → Option (Nat × Bool)
  | n, .debit _ => some (n, true)
  | n, .decline _ _ => some (n, false)
  | _, _ => none

/-- Two pages after the checkpoint at 3, with retained floor 3.
The first page's commit evidence stops at 5, below the target. -/
def pages : List (Read Item) :=
  [⟨3, 5, 4, .own⟩, ⟨3, 5, 5, .debit 2⟩, ⟨3, 7, 6, .decline 2 1⟩, ⟨3, 7, 7, .publish⟩]

theorem pages_authentic : Authentic history pages := by
  intro r member
  simp only [pages, List.mem_cons, List.not_mem_nil, or_false] at member
  rcases member with rfl | rfl | rfl | rfl <;> rfl

theorem restoredTail :
    scan 7 4 pages = .ok [(4, .own), (5, .debit 2), (6, .decline 2 1), (7, Item.publish)] ∧
      receipts outcome [(4, .own), (5, .debit 2), (6, .decline 2 1), (7, Item.publish)] =
        [(5, true), (6, false)] ∧
      Cover.admitsCheckpoint (3 - 1) 3 = true := by
  refine ⟨rfl, rfl, rfl⟩

/-- Restoring the checkpoint at 3 with this tail is the fold of all seven ordinals. -/
theorem exact_restores {M : Type} (F : Fold Item M) (r : Reader M) (epoch : Nat)
    (holds : Holds F history r) (at3 : r.applied = 3) (fresh : r.epoch ≤ epoch) :
    (replay F r (([(4, .own), (5, .debit 2), (6, .decline 2 1), (7, .publish)] : List (Nat × Item)).map
      (deliver epoch))).summary = F.run history := by
  have scanned : scan 7 (r.applied + 1) pages =
      .ok [(4, .own), (5, .debit 2), (6, .decline 2 1), (7, Item.publish)] := by
    rw [at3]
    exact restoredTail.1
  have := (restored F history r epoch 7 pages _ holds fresh pages_authentic scanned).2.2
  rw [this] <;> rfl

/-- A target at the checkpoint has no tail to accept: replay reads nothing there. -/
theorem at_checkpoint (target : Nat) (reads : List (Read E)) (out : List (Nat × E)) :
    scan target (target + 1) reads ≠ .ok out := by
  intro scanned
  have := (scan_positions target reads (target + 1) out scanned).2.1
  omega

/-- Separating histories over the same checkpoint and target. -/
theorem separating :
    -- position 6 is missing
    scan (E := Item) 7 4 [⟨3, 5, 4, .own⟩, ⟨3, 5, 5, .debit 2⟩, ⟨3, 7, 7, .publish⟩] = .error .gap ∧
    -- the second page presents 7 above its own commit evidence 6
    scan (E := Item) 7 4 [⟨3, 5, 4, .own⟩, ⟨3, 5, 5, .debit 2⟩, ⟨3, 6, 6, .decline 2 1⟩,
      ⟨3, 6, 7, .publish⟩] = .error .torn ∧
    -- the second page repeats 5
    scan (E := Item) 7 4 [⟨3, 5, 4, .own⟩, ⟨3, 5, 5, .debit 2⟩, ⟨3, 7, 5, .debit 2⟩] = .error .regressed ∧
    -- the floor overtook the scan before 6
    scan (E := Item) 7 4 [⟨3, 5, 4, .own⟩, ⟨3, 5, 5, .debit 2⟩, ⟨7, 7, 7, .publish⟩] = .error .trimmed ∧
    -- the reads end below the target
    scan (E := Item) 7 4 [⟨3, 5, 4, .own⟩, ⟨3, 5, 5, .debit 2⟩] = .error .gap ∧
    -- a floor above the checkpoint's successor is refused at the first record
    scan (E := Item) 7 4 [⟨5, 7, 5, .debit 2⟩] = .error .trimmed ∧
      Cover.admitsCheckpoint (5 - 1) 3 = false := by
  refine ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

end RTDB.Recovery.Tail
