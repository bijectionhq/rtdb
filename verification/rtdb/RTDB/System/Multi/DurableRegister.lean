import Logkeeper.MutationSettlement

set_option autoImplicit false
set_option linter.unusedSectionVars false

/-!
# Durable root-register write (`reclaim-ledger/src/collection.rs`)

The one durable root-register command, `CollectionRecords::edit_roots`, over a
single register key. Parameterized on Logkeeper's tagged-mutation contract
(`Logkeeper.MutationSettlement.settleTaggedMutation`, Rust
`logkeeper_law::settle_tagged_mutation` through `collection/readback.rs`).

| Model | Rust |
| --- | --- |
| `Stored` | `RootRegister::to_bytes` over `(write, register)` |
| `Pre` | `RootWrite::predecessor` (observed tag and bytes) |
| `Command` | `RootWrite` (scheduled bytes carrying a fixed `WriteId`) |
| `Command.send` | `RootWrite::send` over `UnitStore::{create, replace}` |
| `Command.settle` | `RootWrite::settle` (`readback::settle` on stored bytes) |
| `Next.of` | the `in_doubt` arm of `edit_roots` |

Three byte views are kept apart. Scheduled bytes are `Command.bytes`; persisted
bytes are the register cell after `Command.send`; observed bytes are what one
read-back of that same cell returns. A provider tag is modelled by the stored
bytes themselves: the content-derived (S3 MD5 ETag) worst case, where equal
bytes share a tag.

Premises, all explicit: every logical edit draws a write identity that no
earlier stored bytes carry (`WriteId::fresh`, retried against the observed
one); the provider applies a conditional write atomically; the register is
deleted only after a terminal decision, so stored bytes never recur while it
exists.
-/

namespace RTDB.System.Multi.DurableRegister

open Logkeeper.MutationSettlement (TaggedSettlement settleTaggedMutation tagged_landed_iff)

/-- The stored bytes of one root-register write. -/
structure Stored (V : Type) where
  write : Nat
  value : V
deriving DecidableEq

/-- A create on absence, or a replace under the observed bytes (their tag). -/
inductive Pre (V : Type) where
  | absent
  | holds (prior : Stored V)
deriving DecidableEq

/-- One scheduled durable write: fixed bytes under one precondition. -/
structure Command (V : Type) where
  pre : Pre V
  bytes : Stored V

variable {V : Type} [DecidableEq V]

def Pre.isCreate : Pre V → Bool
  | .absent => true
  | .holds _ => false

/-- Whether the exact predecessor bytes still stand. -/
def Pre.stands : Pre V → Option (Stored V) → Bool
  | .absent, _ => false
  | .holds p, s => decide (s = some p)

/-- One provider conditional write on the register cell: the persisted cell
after it, and whether this send applied. -/
def Command.send (c : Command V) (s : Option (Stored V)) : Option (Stored V) × Bool :=
  match c.pre, s with
  | .absent, none => (some c.bytes, true)
  | .holds p, some q => if q = p then (some c.bytes, true) else (s, false)
  | _, _ => (s, false)

/-- `RootWrite::settle`: the Logkeeper law with replace and delete both
allowed, keyed on the exact stored bytes. -/
def Command.settle (c : Command V) (observed : Option (Stored V)) : TaggedSettlement :=
  settleTaggedMutation c.pre.isCreate true true observed.isSome
    (decide (observed = some c.bytes)) (c.pre.stands observed)

/-- What `edit_roots` does after one read-back of a send whose reply was lost. -/
inductive Next where
  | answer
  | recompute
  | unknown
deriving DecidableEq

def Next.of : TaggedSettlement → Next
  | .landed => .answer
  | .resend => .unknown
  | .lost => .recompute
  | .superseded => .recompute

/-! ## Identity, not payload -/

theorem settle_landed_iff (c : Command V) (observed : Option (Stored V)) :
    c.settle observed = .landed ↔ observed = some c.bytes := by
  unfold Command.settle
  rw [tagged_landed_iff]
  cases observed with
  | none => simp
  | some q => simp

theorem answer_iff (c : Command V) (observed : Option (Stored V)) :
    Next.of (c.settle observed) = .answer ↔ observed = some c.bytes := by
  rw [← settle_landed_iff c observed]
  cases c.settle observed <;> simp [Next.of]

/-- Separating history for identity: a read-back holding exactly the scheduled
register under another write identity never credits the command, although a
payload-only comparison would. -/
theorem equal_register_not_landed (c : Command V) (w : Nat) (other : w ≠ c.bytes.write) :
    c.settle (some ⟨w, c.bytes.value⟩) ≠ .landed ∧
      (some (⟨w, c.bytes.value⟩ : Stored V)).map Stored.value = some c.bytes.value :=
  ⟨fun h => other (congrArg Stored.write (Option.some.inj ((settle_landed_iff c _).mp h))), rfl⟩

/-- Another register is never credited, even under the command's own identity. -/
theorem other_register_not_landed (c : Command V) (q : Stored V) (other : q.value ≠ c.bytes.value) :
    c.settle (some q) ≠ .landed :=
  fun h => other (congrArg Stored.value (Option.some.inj ((settle_landed_iff c _).mp h)))

/-! ## Crash points -/

/-- Crash before the send: the observed bytes stay persisted and, carrying
another identity, never credit the scheduled bytes. -/
theorem unsent_not_landed (c : Command V) (s : Option (Stored V))
    (fresh : s.map Stored.write ≠ some c.bytes.write) : c.settle s ≠ .landed :=
  fun h => fresh (by rw [(settle_landed_iff c s).mp h]; rfl)

/-- Crash after the send persisted and before its reply: the same cell holds
exactly the scheduled bytes and one read-back answers. -/
theorem persisted_landed (c : Command V) (s : Option (Stored V)) (applied : (c.send s).2 = true) :
    (c.send s).1 = some c.bytes ∧ Next.of (c.settle (c.send s).1) = .answer := by
  have stored : (c.send s).1 = some c.bytes := by
    obtain ⟨pre, bytes⟩ := c
    cases pre with
    | absent =>
      cases s with
      | none => rfl
      | some q => simp [Command.send] at applied
    | holds p =>
      cases s with
      | none => simp [Command.send] at applied
      | some q =>
        by_cases h : q = p
        · simp [Command.send, h]
        · simp [Command.send, h] at applied
  exact ⟨stored, (answer_iff c _).mpr (by simp [stored])⟩

/-- Crash after the send and before it persisted: the predecessor still stands,
the read-back cannot decide, and the same send can still land later. -/
theorem in_flight (p b : Stored V) (fresh : p.write ≠ b.write) :
    Next.of ((Command.mk (.holds p) b).settle (some p)) = .unknown ∧
      (Command.mk (.holds p) b).send (some p) = (some b, true) := by
  have ne : p ≠ b := fun h => fresh (congrArg Stored.write h)
  constructor
  · simp [Command.settle, settleTaggedMutation, Pre.isCreate, Pre.stands, Next.of, ne]
  · simp [Command.send]

/-! ## Recomputing after a lost reply -/

/-- Recompute is chosen for a replace only once its predecessor is gone. -/
theorem recompute_gone (p b : Stored V) (observed : Option (Stored V))
    (next : Next.of ((Command.mk (.holds p) b).settle observed) = .recompute) :
    observed ≠ some p := by
  intro h
  subst h
  by_cases same : p = b
  · simp [Command.settle, settleTaggedMutation, Next.of, same] at next
  · simp [Command.settle, settleTaggedMutation, Pre.isCreate, Pre.stands, Next.of, same] at next

/-- A replace whose predecessor was replaced never lands on later bytes, since
every later write carries another identity. -/
theorem replaced_dead (p b q : Stored V) (later : q.write ≠ p.write) :
    (Command.mk (.holds p) b).send (some q) = (some q, false) := by
  have ne : q ≠ p := fun h => later (congrArg Stored.write h)
  simp [Command.send, ne]

/-- A replace never lands on a deleted register. -/
theorem deleted_dead (p b : Stored V) : (Command.mk (.holds p) b).send none = (none, false) := rfl

/-- Absence after a create is not end evidence: the in-flight create can still
land. Recomputing from absence schedules another create, see `at_most_one`. -/
theorem create_absent_live (b : Stored V) :
    Next.of ((Command.mk .absent b).settle none) = .recompute ∧
      (Command.mk .absent b).send none = (some b, true) := by
  constructor
  · simp [Command.settle, settleTaggedMutation, Pre.isCreate, Next.of]
  · rfl

/-- Two writes scheduled under the same precondition, such as an in-flight send
and the caller's retry after `OUTCOME_UNKNOWN`: once one lands the other is
refused, in either order. -/
theorem at_most_one (pre : Pre V) (a b : Stored V) (s : Option (Stored V))
    (fresh : ∀ p, pre = .holds p → a.write ≠ p.write)
    (first : ((Command.mk pre a).send s).2 = true) :
    ((Command.mk pre b).send ((Command.mk pre a).send s).1).2 = false := by
  rw [(persisted_landed (Command.mk pre a) s first).1]
  cases pre with
  | absent => rfl
  | holds p =>
    have ne : a ≠ p := fun h => fresh p rfl (congrArg Stored.write h)
    simp [Command.send, ne]

/-! ## The first-split hold separating history

Values: `0` released, `1` held. With the format-2 envelope every write
carried the same identity (`0` here): a release scheduled against the first
hold lands on the rehold, dropping the scan's protection. With fresh
identities (`1` released, `2` held, `3` released, `4` reheld) the same
delayed release is refused. -/

theorem rehold_separates :
    (Command.mk (.holds (⟨0, 1⟩ : Stored Nat)) ⟨0, 0⟩).send (some ⟨0, 1⟩) = (some ⟨0, 0⟩, true) ∧
      (Command.mk (.holds (⟨2, 1⟩ : Stored Nat)) ⟨5, 0⟩).send (some ⟨4, 1⟩) = (some ⟨4, 1⟩, false) := by
  decide

end RTDB.System.Multi.DurableRegister
