import RTDB.Log.Contract
import Logkeeper.Fold

set_option autoImplicit false

universe u v

/-!
# The replay reader

The reader of `rtdb-log` `segment_log::replay_order` against Logkeeper's fold law (`Logkeeper.Fold`).
It holds the summary of positions `1..applied`.
It admits an entry at `position` only when that is the next position and the entry's epoch is not below the reader's
(`admits_entry`).

Whatever is delivered, in whatever order, the reader holds the fold of a prefix of the log (`replay_sound`).
Delivery in order from the next position reaches every later position (`replay_complete`).
When the log is trimmed under the reader, it serves exactly the reads that the cleaned log answers (`afterTrim_reads`).

The decisions `following`, `admits`, `admitsPagePosition`, `afterPage` and `afterTrim` are the Lean references of the
link area `fold`.
-/

namespace RTDB.Log.ReplayOrder

open _root_.Logkeeper.Fold (Fold)

variable {E : Type u} {M : Type v} (F : Fold E M)

/-- `replay_order::following`. -/
def following (head : Nat) : Option Nat := if head < 2 ^ 64 - 1 then some (head + 1) else none

/-- `replay_order::admits_entry`. -/
def admits (next position currentEpoch entryEpoch : Nat) : Bool :=
  position == next && decide (currentEpoch ≤ entryEpoch)

/-- `replay_order::admits_page_position`. -/
def admitsPagePosition (floor pageHead target expected position : Nat) : Bool :=
  decide (0 < floor) && decide (floor ≤ position) && decide (position ≤ pageHead) &&
    decide (position ≤ target) && position == expected

/-- `replay_order::PageProgress`. -/
inductive PageProgress where
  | complete
  | fetch (from_ : Nat)
  | unavailable
  deriving DecidableEq, Repr

/-- `replay_order::after_page`: done at the target; otherwise fetch from the
first unapplied position if the page made progress. -/
def afterPage (requestedFrom applied target : Nat) : PageProgress :=
  if applied = target then .complete
  else if applied < target ∧ requestedFrom < applied + 1 then .fetch (applied + 1)
  else .unavailable

/-- `replay_order::TrimProgress`. -/
inductive TrimProgress where
  | retainPrefix
  | restart
  | unavailable
  deriving DecidableEq, Repr

/-- `replay_order::after_trim`: the log was cleaned at `floor` while the reader
had read up to `requestedFrom` (verifying its anchor `verify`). Keep the
reader's prefix when it is exactly the checkpoint; restart from the
checkpoint when the reader's next position was cleaned and the target is at
or after the checkpoint `floor - 1`; otherwise the read is refused.

`afterTrim_reads` proves it serves exactly the reads `clean_reads` serves. A
decision that restarts only from `floor` on refuses the read at the checkpoint
itself; `trim_serves_the_checkpoint_read` is that case. -/
def afterTrim (requestedFrom : Nat) (verify : Option Nat) (target floor : Nat) : TrimProgress :=
  if verify = some requestedFrom ∧ requestedFrom ≤ target ∧ floor = requestedFrom + 1 then .retainPrefix
  else if requestedFrom < floor ∧ floor - 1 ≤ target then .restart
  else .unavailable

/-- One delivery: a position, its epoch and its entry. -/
structure Delivery (E : Type u) where
  position : Nat
  epoch : Nat
  entry : E

/-- The reader's state: the last applied position, its epoch and summary. -/
structure Reader (M : Type v) where
  applied : Nat
  epoch : Nat
  summary : M

def step (r : Reader M) (d : Delivery E) : Reader M :=
  if admits (r.applied + 1) d.position r.epoch d.epoch then
    { applied := r.applied + 1, epoch := d.epoch, summary := F.op r.summary (F.run [d.entry]) }
  else r

def replay (r : Reader M) (s : List (Delivery E)) : Reader M := s.foldl (step F) r

/-- A schedule is authentic for `log` when every delivered entry is the log's
entry at its position: the log's frame commitment, not the reader, owns that.
Any order, duplicates, gaps and stale epochs are allowed. -/
def Authentic (log : List E) (s : List (Delivery E)) : Prop :=
  ∀ d ∈ s, 0 < d.position ∧ log[d.position - 1]? = some d.entry

/-- The reader holds the fold of the log's first `applied` entries. -/
def Holds (log : List E) (r : Reader M) : Prop :=
  r.applied ≤ log.length ∧ r.summary = F.run (log.take r.applied)

/-- Soundness over every schedule: from a checkpoint, whatever is delivered
in whatever order, the reader holds the fold of a prefix of the log. -/
theorem replay_sound (log : List E) (s : List (Delivery E)) (auth : Authentic log s) :
    ∀ r : Reader M, Holds F log r → Holds F log (replay F r s) := by
  induction s with
  | nil => intro r h; exact h
  | cons d s ih =>
    intro r h
    unfold replay
    rw [List.foldl_cons]
    apply ih (fun d' m => auth d' (List.mem_cons_of_mem _ m))
    obtain ⟨pos, at_⟩ := auth d (List.mem_cons_self ..)
    unfold step
    split
    · rename_i adm
      simp [admits] at adm
      obtain ⟨hp, _⟩ := adm
      rw [hp] at at_
      simp only [Nat.add_sub_cancel] at at_
      have lt : r.applied < log.length := by
        rcases List.getElem?_eq_some_iff.mp at_ with ⟨lt, _⟩; exact lt
      refine ⟨lt, ?_⟩
      simp only
      rw [h.2, ← F.run_append]
      congr 1
      rw [List.take_add_one, at_]
      rfl
    · exact h

/-- The in-order delivery of positions `from_ .. from_ + k - 1` at one epoch. -/
def inOrder (log : List E) (epoch : Nat) : Nat → Nat → List (Delivery E)
  | _, 0 => []
  | from_, k + 1 => match log[from_ - 1]? with
    | some e => ⟨from_, epoch, e⟩ :: inOrder log epoch (from_ + 1) k
    | none => []

/-- Completeness: whatever schedule ran before, delivering the log in order
from the reader's next position reaches every later position. With
`afterPage` asking for exactly `applied + 1`, every legal history is
accepted. -/
theorem replay_complete (log : List E) (r : Reader M) (k : Nat) (epoch : Nat)
    (h : Holds F log r) (fresh : r.epoch ≤ epoch) (room : r.applied + k ≤ log.length) :
    (replay F r (inOrder log epoch (r.applied + 1) k)).applied = r.applied + k ∧
      Holds F log (replay F r (inOrder log epoch (r.applied + 1) k)) := by
  induction k generalizing r with
  | zero =>
    simp [inOrder, replay]
    exact h
  | succ k ih =>
    have lt : r.applied < log.length := by omega
    obtain ⟨e, he⟩ : ∃ e, log[r.applied]? = some e := ⟨_, List.getElem?_eq_getElem lt⟩
    have unfold1 : inOrder log epoch (r.applied + 1) (k + 1) =
        ⟨r.applied + 1, epoch, e⟩ :: inOrder log epoch (r.applied + 1 + 1) k := by
      simp [inOrder, he]
    let r' : Reader M := { applied := r.applied + 1, epoch := epoch, summary := F.op r.summary (F.run [e]) }
    have stepped : step F r ⟨r.applied + 1, epoch, e⟩ = r' := by
      simp [step, admits, fresh, r']
    have h' : Holds F log r' := by
      refine ⟨lt, ?_⟩
      simp only [r']
      rw [h.2, ← F.run_append, List.take_add_one, he]
      rfl
    have := ih r' h' (Nat.le_refl _) (by simp only [r']; omega)
    rw [unfold1]
    unfold replay at *
    rw [List.foldl_cons, stepped]
    simp only [r'] at this ⊢
    refine ⟨by rw [this.1]; omega, this.2⟩

/-- A page never asks again for what it already asked for, and stops exactly
at the target. -/
theorem afterPage_fetch_advances (requestedFrom applied target from_ : Nat)
    (h : afterPage requestedFrom applied target = .fetch from_) :
    from_ = applied + 1 ∧ requestedFrom < from_ ∧ from_ ≤ target := by
  unfold afterPage at h
  by_cases done : applied = target
  · simp [done] at h
  by_cases go : applied < target ∧ requestedFrom < applied + 1
  · simp [done, go] at h
    omega
  · simp [done, go] at h

theorem afterPage_complete_iff (requestedFrom applied target : Nat) :
    afterPage requestedFrom applied target = .complete ↔ applied = target := by
  unfold afterPage
  constructor
  · intro h
    by_cases done : applied = target
    · exact done
    · by_cases go : applied < target ∧ requestedFrom < applied + 1
      · simp [done, go] at h
      · simp [done, go] at h
  · intro h; simp [h]

/-- Trim soundness: the reader keeps its prefix exactly when its prefix is
the checkpoint of the cleaned log, so its reads continue as the cleaned log's
reads. -/
theorem afterTrim_retain_is_checkpoint (log : List E) (r : Reader M) (target floor : Nat)
    (h : Holds F log r)
    (retain : afterTrim r.applied (some r.applied) target floor = .retainPrefix) :
    r.summary = (F.clean log floor).summary ∧ (F.clean log floor).floor = r.applied + 1 := by
  unfold afterTrim at retain
  split at retain
  · rename_i c
    obtain ⟨_, _, f⟩ := c
    subst f
    refine ⟨?_, rfl⟩
    simp [_root_.Logkeeper.Fold.Fold.clean, h.2]
  · split at retain <;> cases retain

/-- Trim completeness: every target from the checkpoint `floor - 1` on is
still served once the reader's next position was cleaned. -/
theorem afterTrim_serves (requestedFrom : Nat) (verify : Option Nat) (target floor : Nat)
    (cleaned : requestedFrom < floor) (served : floor - 1 ≤ target) :
    afterTrim requestedFrom verify target floor ≠ .unavailable := by
  unfold afterTrim
  split
  · simp
  · simp [cleaned, served]

/-- Trim soundness: a restart or a kept prefix happens only when the reader's
next position was cleaned and the target is still served. -/
theorem afterTrim_sound (requestedFrom : Nat) (verify : Option Nat) (target floor : Nat)
    (h : afterTrim requestedFrom verify target floor ≠ .unavailable) :
    requestedFrom < floor ∧ floor - 1 ≤ target := by
  unfold afterTrim at h
  split at h
  · rename_i c
    obtain ⟨_, t, f⟩ := c
    omega
  · split at h
    · rename_i c; exact c
    · exact absurd rfl h

/-- Trim soundness and completeness against the law: once the reader's next
position was cleaned, the trim decision serves a target within the log
exactly when the cleaned log answers the read there. -/
theorem afterTrim_reads (log : List E) (requestedFrom : Nat) (verify : Option Nat) (target floor : Nat)
    (within : floor - 1 ≤ log.length) (cleaned : requestedFrom < floor) (fits : target ≤ log.length) :
    afterTrim requestedFrom verify target floor ≠ .unavailable ↔
      (F.readAt (F.clean log floor) target).isSome := by
  rw [F.clean_reads log floor target (by omega) within]
  unfold _root_.Logkeeper.Fold.Fold.readLog
  constructor
  · intro h
    simp [(afterTrim_sound requestedFrom verify target floor h).2, fits]
  · intro h
    apply afterTrim_serves requestedFrom verify target floor cleaned
    by_cases c : floor - 1 ≤ target
    · exact c
    · simp [c] at h

/-- The log `[1, 2, 3, 4, 5, 6]` summed, cleaned at floor 6, serves the read
through position 5 from its checkpoint, and a reader at 3 without an anchor
restarts for it. The read through 4, below the checkpoint, is refused by both. -/
theorem trim_serves_the_checkpoint_read :
    let sum := _root_.Logkeeper.Fold.signed (fun (x : Int) => x)
    sum.readAt (sum.clean [1, 2, 3, 4, 5, 6] 6) 5 = some 15 ∧
      afterTrim 3 none 5 6 = .restart ∧
      sum.readAt (sum.clean [1, 2, 3, 4, 5, 6] 6) 4 = none ∧
      afterTrim 3 none 4 6 = .unavailable := by
  decide

/-- `admits` needs both conjuncts: a skipped position and a stale epoch are
each refused. -/
example : admits 4 5 0 0 = false ∧ admits 4 4 2 1 = false ∧ admits 4 4 1 2 = true := by
  decide

end RTDB.Log.ReplayOrder
