import Std

/-!
Fork discard retirement fence (`cell/src/lifecycle/fork_discard.rs`, `log/src/ended.rs`
`LogEnded::retired_unborn`, `reclaim/src/collection/disposal.rs` and, in the pinned Logkeeper,
`HeadAuthority::{birth, retire_unborn}` and `RetireUnborn::receipt`).

Birth and unborn retirement both write the child's head key with a create-only condition, so of all writes
to one slot at most one lands: a retirement that lands excludes every birth and a birth that lands turns the
retirement into `Occupied`. The discard keeps the retirement's receipt only when it equals the receipt of the
retirement it derived from the child, its reserved feed key and the discard order, and the unborn end is
rebuilt from that same order and compared with the stored receipt. An unborn end then records its empty
resolutions before the same retirement and tombstone steps as any other end.
-/

namespace RTDB.Erase.ForkDiscardFence

variable {S : Type}

/-- A sequence of create-only writes to one slot: the final slot and the number of writes that landed. -/
def run : Option S → List S → Option S × Nat
  | slot, [] => (slot, 0)
  | none, value :: rest => ((run (some value) rest).1, (run (some value) rest).2 + 1)
  | some held, _ :: rest => run (some held) rest

theorem an_occupied_slot_takes_no_write (held : S) :
    ∀ writes : List S, run (some held) writes = (some held, 0) := by
  intro writes
  induction writes with
  | nil => rfl
  | cons _ rest more =>
    simp only [run]
    exact more

/-- At most one create-only write to a slot lands, whatever the interleaving. -/
theorem at_most_one_write_lands (slot : Option S) (writes : List S) : (run slot writes).2 ≤ 1 := by
  cases writes with
  | nil => exact Nat.zero_le 1
  | cons value rest =>
    cases slot with
    | none => simp [run, an_occupied_slot_takes_no_write]
    | some held => simp [run, an_occupied_slot_takes_no_write]

/-- What a head key holds: a head record or a retired unborn receipt. -/
inductive Slot (Head Receipt : Type) where
  | head (record : Head)
  | retired (receipt : Receipt)

/-- Birth and unborn retirement for one reservation never both land: in either order the second write finds
the slot occupied. -/
theorem birth_and_unborn_retirement_exclude_each_other {Head Receipt : Type} (record : Head) (receipt : Receipt) :
    (run (none : Option (Slot Head Receipt)) [.head record, .retired receipt]).2 = 1 ∧
      (run (none : Option (Slot Head Receipt)) [.retired receipt, .head record]).2 = 1 := by
  constructor <;> simp [run]

/-- The fields `RetireUnborn::receipt` copies, at head version one. -/
structure Receipt (Db Key : Type) where
  child : Db
  feedKey : Key
  reservation : Nat
  decision : Nat
  headVersion : Nat
  deriving DecidableEq

/-- `unborn_retirement` from the child, its reserved feed key and the discard order, then its `receipt()`. -/
def expectedReceipt {Db Key : Type} (child : Db) (feedKey : Key) (reservation decision : Nat) : Receipt Db Key :=
  { child, feedKey, reservation, decision, headVersion := 1 }

/-- `LogEnded::retired_unborn`: an unborn end only for the expected receipt. -/
def retiredUnborn {Db Key : Type} [DecidableEq Db] [DecidableEq Key] (child : Db) (feedKey : Key)
    (reservation decision : Nat) (stored : Receipt Db Key) : Option Db :=
  if stored = expectedReceipt child feedKey reservation decision then some child else none

theorem an_unborn_end_carries_the_expected_receipt {Db Key : Type} [DecidableEq Db] [DecidableEq Key]
    {child : Db} {feedKey : Key} {reservation decision : Nat} {stored : Receipt Db Key} {ended : Db}
    (unborn : retiredUnborn child feedKey reservation decision stored = some ended) :
    stored = expectedReceipt child feedKey reservation decision ∧ ended = child := by
  unfold retiredUnborn at unborn
  by_cases same : stored = expectedReceipt child feedKey reservation decision
  · rw [ite_eq_left same] at unborn
    simp only [Option.some.injEq] at unborn
    exact ⟨same, unborn.symm⟩
  · rw [ite_eq_right same] at unborn
    cases unborn

/-- The non-erased inputs of the v2 reservation. The requested feed precedes defaulting.
The filter has no surviving contents or digest. -/
structure Target where
  cell : Nat
  pool : Nat
  parent : Nat
  position : Nat
  time : Option Int
  filtered : Bool
  child : Nat
  requestedFeed : Option Nat
  retryKey : Nat
  deriving DecidableEq

/-- For the two commitments under consideration, assume equal commitments imply equal
targets. This is a premise about the encoding and digest, not a proof of hash injectivity. -/
theorem one_retirement_cannot_answer_crossed_targets
    (commit decide : Target → Nat) (feed : Target → Nat) (a b : Target) (stored : Receipt Nat Nat)
    (binding : commit a = commit b → a = b)
    (first : retiredUnborn a.child (feed a) (commit a) (decide a) stored = some a.child)
    (second : retiredUnborn b.child (feed b) (commit b) (decide b) stored = some b.child) :
    a = b := by
  have one := (an_unborn_end_carries_the_expected_receipt first).1
  have two := (an_unborn_end_carries_the_expected_receipt second).1
  exact binding (congrArg (fun r => r.reservation) (one.symm.trans two))

inductive Disposition where
  | neverAdmitted | discarded | spent
  deriving DecidableEq

def excludesPublication (expected actual : Target) (answer : Disposition) : Prop :=
  actual = expected ∧ (answer = .neverAdmitted ∨ answer = .discarded)

theorem a_spent_child_alone_never_excludes_publication (expected actual : Target) :
    ¬ excludesPublication expected actual .spent := by
  simp [excludesPublication]

theorem filter_presence_survives_resolution {expected actual : Target} {answer : Disposition}
    (excluded : excludesPublication expected actual answer) : actual.filtered = expected.filtered :=
  congrArg Target.filtered excluded.1

/-- The mutant that rebuilds the retirement from the decoded receipt alone. -/
def retiredUnbornFromReceipt {Db Key : Type} [DecidableEq Db] [DecidableEq Key] (stored : Receipt Db Key) :
    Option Db :=
  retiredUnborn stored.child stored.feedKey stored.reservation stored.decision stored

/-- A receipt for another reserved feed key is refused by the bound check but ends the child under the mutant. -/
theorem the_receipt_only_mutant_ends_a_child_of_another_reservation :
    retiredUnbornFromReceipt (expectedReceipt (Db := Nat) (Key := Nat) 7 2 3 4) = some 7 ∧
      retiredUnborn 7 1 3 4 (expectedReceipt (Db := Nat) (Key := Nat) 7 2 3 4) = none := by
  constructor <;> decide

/-- `dispose`'s effects for the work `authorize_disposal` selects. -/
inductive Effect where
  | resolve | parent | retire | tombstone | collect
  deriving DecidableEq

inductive Disposal where
  | undisposed | disposing | absent

inductive EndKind where
  | dropped | unborn | unsealedFork

def effects : Disposal → EndKind → Option (List Effect)
  | .absent, .dropped => none
  | .disposing, _ => some [.collect]
  | _, _ => some [.resolve, .parent, .retire, .tombstone, .collect]

/-- An unborn end that is not yet disposed resolves its predicates, then retires, then writes its tombstone,
exactly as a dropped end does. -/
theorem an_unborn_end_resolves_before_retirement_and_its_tombstone (disposal : Disposal)
    (undisposed : disposal = .undisposed ∨ disposal = .absent) :
    effects disposal .unborn = some [.resolve, .parent, .retire, .tombstone, .collect] ∧
      effects .undisposed .dropped = effects .undisposed .unborn := by
  rcases undisposed with same | same <;> subst same <;> exact ⟨rfl, rfl⟩

end RTDB.Erase.ForkDiscardFence
