import RTDB.Log.Contract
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
deleted only after a terminal decision. From the first two follows that a
register never returns to bytes it held while it exists:
`a_register_never_returns`. A register that is deleted can come back
(`create_absent_live`), and one whose writes carry no identity can return to
earlier bytes (`rehold_separates`).
-/

namespace RTDB.System.Multi.DurableRegister

open Logkeeper.MutationSettlement (TaggedSettlement settleTaggedMutation tagged_landed_iff)

/-! Conditional tagged deletion in `rtdb_store::register::answer_step`. -/

inductive DeleteProof
  | resend
  | absent
  | superseded
deriving DecidableEq

def settleTaggedDelete : Option Bool → DeleteProof
  | none => .absent
  | some true => .resend
  | some false => .superseded

theorem delete_resend_iff {p : Option Bool} :
    settleTaggedDelete p = .resend ↔ p = some true := by
  cases p with
  | none => decide
  | some b => cases b <;> decide

theorem delete_absent_iff {p : Option Bool} :
    settleTaggedDelete p = .absent ↔ p = none := by
  cases p with
  | none => decide
  | some b => cases b <;> decide

theorem delete_superseded_iff {p : Option Bool} :
    settleTaggedDelete p = .superseded ↔ p = some false := by
  cases p with
  | none => decide
  | some b => cases b <;> decide

/-- Each pair of successful read-back classes has a distinguishing
settlement, even when two present payloads have identical bytes. -/
theorem delete_projection_exact (p q : Option Bool) :
    settleTaggedDelete p = settleTaggedDelete q ↔ p = q := by
  constructor
  · intro h
    cases q with
    | none => exact delete_absent_iff.mp h
    | some b =>
      cases b with
      | false => exact delete_superseded_iff.mp h
      | true => exact delete_resend_iff.mp h
  · exact congrArg settleTaggedDelete

/-- The scalar verdict of a prepared delete after a successful read.
A present reading gives its write identity and whether its tag matches the target. -/
def deleteReadback (target : Nat) (shown : Option (Nat × Bool)) : DeleteProof :=
  settleTaggedDelete (shown.map fun (held, sameTag) => decide (held = target) && sameTag)

theorem delete_target_iff (target : Nat) (shown : Option (Nat × Bool)) :
    deleteReadback target shown = .resend ↔ shown = some (target, true) := by
  unfold deleteReadback
  rw [delete_resend_iff]
  cases shown with
  | none => simp
  | some pair =>
    rcases pair with ⟨held, sameTag⟩
    cases sameTag <;> simp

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

/-! ## A register never returns to bytes it held -/

/-- What a command must have observed to apply over the bytes held so far,
newest first. -/
def newest : List (Stored V) → Pre V
  | [] => .absent
  | p :: _ => .holds p

/-- The bytes that the register held, newest first, once `c` is sent. -/
def after (h : List (Stored V)) (c : Command V) : List (Stored V) :=
  if (c.send h.head?).2 = true then c.bytes :: h else h

/-- Every order of sends, each command any number of times: a late copy is
one more send. The register is never deleted. -/
inductive Run (issued : Command V → Prop) : List (Stored V) → Prop where
  | start : Run issued []
  | sent {h : List (Stored V)} (rest : Run issued h) (c : Command V) (asked : issued c) : Run issued (after h c)

/-- Each state was stored by an issued command that had observed the state
before it. -/
def Chain (issued : Command V → Prop) : List (Stored V) → Prop
  | [] => True
  | b :: rest => (∃ c, issued c ∧ c.bytes = b ∧ c.pre = newest rest) ∧ Chain issued rest

theorem applied_over_newest (c : Command V) (h : List (Stored V)) (applied : (c.send h.head?).2 = true) :
    c.pre = newest h := by
  obtain ⟨pre, bytes⟩ := c
  cases pre with
  | absent =>
    cases h with
    | nil => rfl
    | cons q t => simp [Command.send] at applied
  | holds p =>
    cases h with
    | nil => simp [Command.send] at applied
    | cons q t =>
      by_cases same : q = p
      · simp [newest, same]
      · simp [Command.send, same] at applied

theorem newest_mem {x : Stored V} {h : List (Stored V)} (top : newest h = .holds x) : x ∈ h := by
  cases h with
  | nil => simp [newest] at top
  | cons p t =>
    simp only [newest, Pre.holds.injEq] at top
    simp [top]

/-- The one command that stored given bytes observed the state just below them. -/
theorem stored_over {issued : Command V → Prop}
    (distinct : ∀ a b, issued a → issued b → a.bytes.write = b.bytes.write → a = b)
    {c : Command V} (asked : issued c) (h : List (Stored V)) (chain : Chain issued h) (held : c.bytes ∈ h) :
    ∃ front rest, h = front ++ c.bytes :: rest ∧ c.pre = newest rest := by
  induction h with
  | nil => simp at held
  | cons b rest ih =>
    simp only [Chain] at chain
    obtain ⟨⟨d, issuedD, bytesD, preD⟩, below⟩ := chain
    rcases List.mem_cons.mp held with top | deeper
    · have own : d = c := distinct d c issuedD asked (by rw [bytesD, top])
      exact ⟨[], rest, by simp [top], own ▸ preD⟩
    · obtain ⟨front, last, whole, pre⟩ := ih below deeper
      exact ⟨b :: front, last, by simp [whole], pre⟩

theorem run_chain {issued : Command V → Prop}
    (distinct : ∀ a b, issued a → issued b → a.bytes.write = b.bytes.write → a = b)
    {h : List (Stored V)} (run : Run issued h) : Chain issued h ∧ h.Nodup := by
  induction run with
  | start => exact ⟨by simp only [Chain], List.nodup_nil⟩
  | sent _ c asked ih =>
    rename_i h _
    obtain ⟨chain, nodup⟩ := ih
    by_cases applied : (c.send h.head?).2 = true
    · have over := applied_over_newest c h applied
      rw [after, ite_eq_left applied]
      refine ⟨by simp only [Chain]; exact ⟨⟨c, asked, rfl, over⟩, chain⟩, List.nodup_cons.mpr ⟨fun back => ?_, nodup⟩⟩
      obtain ⟨front, rest, whole, pre⟩ := stored_over distinct asked h chain back
      have same : newest rest = newest h := pre.symm.trans over
      rw [whole] at same nodup
      cases front with
      | nil =>
        simp only [List.nil_append] at same nodup
        exact (List.nodup_cons.mp nodup).1 (newest_mem same)
      | cons x f =>
        simp only [List.cons_append] at same nodup
        exact (List.nodup_cons.mp nodup).1 (by simp [newest_mem same])
    · rw [after, ite_eq_right applied]
      exact ⟨chain, nodup⟩

/-- A register whose every write carries an identity of its own, and that is
never deleted, holds no bytes twice, in whatever order and however often its
commands land. -/
theorem a_register_never_returns {issued : Command V → Prop}
    (distinct : ∀ a b, issued a → issued b → a.bytes.write = b.bytes.write → a = b)
    {h : List (Stored V)} (run : Run issued h) : h.Nodup :=
  (run_chain distinct run).2

/-- So a write that observed an earlier state changes nothing, however late it
lands. -/
theorem a_late_write_changes_nothing {issued : Command V → Prop}
    (distinct : ∀ a b, issued a → issued b → a.bytes.write = b.bytes.write → a = b)
    {b q : Stored V} {rest : List (Stored V)} (run : Run issued (b :: rest)) (c : Command V)
    (observed : c.pre = .holds q) (earlier : q ∈ rest) : after (b :: rest) c = b :: rest := by
  rw [after, ite_eq_right]
  intro applied
  have over := applied_over_newest c (b :: rest) applied
  rw [observed] at over
  simp only [newest, Pre.holds.injEq] at over
  exact (List.nodup_cons.mp (a_register_never_returns distinct run)).1 (over ▸ earlier)

end RTDB.System.Multi.DurableRegister
