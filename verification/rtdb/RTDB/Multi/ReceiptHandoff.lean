import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §9 step 2 (V8 restriction), §7 (receipts anchored at a place): a handoff moves each receipt with its anchor
place.

`ResolvedTransact::retaining_places(head, owns)` sets `receipt_elsewhere = self.receipt_elsewhere || !owns(anchor)`,
and `TransactState::publish` stages the receipt row only when `receipt_elsewhere` is false, and holds the
pending-erasure receipt key (`owed_erasure_key`) only then. The flag is `#[serde(skip)]`, so every record decoded from a
log carries `false`, and every constructor of a resolved transaction sets `false`.

Laws:
- a transaction decoded from a log, restricted by `owns`, writes its receipt row iff `owns(anchor)`;
- across the shards of a handoff, whose ownership predicates partition the places (each place owned by exactly one),
  exactly one shard writes each receipt row, and its pending-erasure receipt is held only there;
- with every place owned (N = 1, or no handoff) the receipt row is written exactly as before;
- a restriction never clears an earlier mark (`with_receipt_elsewhere` on a cross-shard share, a second handoff).

Production correspondence (`shells/receipt-handoff.json`):
- `rust/crates/tx/src/transact.rs`: the `#[serde(skip)] receipt_elsewhere` field, `ResolvedTransact::{anchor,
  retaining_places, with_receipt_elsewhere, receipt_elsewhere}`;
- `rust/crates/tx/src/transact/state.rs`: `TransactState::publish`'s receipt row and `owed_erasure_key`;
- `rust/crates/tx/src/replay.rs` (`Committed::fold_adopted`) and
  `rust/crates/writer/src/multi/shard/writer/adoption.rs`: the receiver restricts by home's placement map at the fold;
- no constructor under `rust/crates/tx/src` sets the flag.
-/

namespace RTDB.Multi.ReceiptHandoff

variable {Place : Type}

/-- `retaining_places`' flag: an earlier mark stays, and the receipt is elsewhere when `owns` does not hold the anchor. -/
def retain (elsewhere : Bool) (owns : Place → Bool) (anchor : Place) : Bool := elsewhere || !owns anchor

/-- `publish` stages `Some(stored.row(..))` iff the flag is clear. -/
def writesReceipt (elsewhere : Bool) : Bool := !elsewhere

/-- `owed_erasure_key` after `publish`: held when the transaction owes an erasure notice, its receipt has no namespace and
its receipt is not elsewhere. -/
def holdsOwedKey (owed noNamespace elsewhere : Bool) : Bool := owed && noNamespace && !elsewhere

/-- A field `#[serde(skip)]` decodes as its default. -/
def decoded (logged : Bool) : Bool := false

theorem a_decoded_record_carries_no_mark (logged : Bool) : decoded logged = false := rfl

theorem a_restricted_record_writes_its_receipt_iff_its_shard_owns_the_anchor (logged : Bool) (owns : Place → Bool)
    (anchor : Place) : writesReceipt (retain (decoded logged) owns anchor) = owns anchor := by
  cases h : owns anchor <;> simp [writesReceipt, retain, decoded, h]

theorem the_owed_key_is_held_only_where_the_receipt_is_written (owed noNamespace elsewhere : Bool) :
    holdsOwedKey owed noNamespace elsewhere = true → writesReceipt elsewhere = true := by
  cases elsewhere <;> simp [holdsOwedKey, writesReceipt]

theorem a_restriction_keeps_an_earlier_mark (owns : Place → Bool) (anchor : Place) :
    retain true owns anchor = true := by
  simp [retain]

theorem two_restrictions_mark_unless_both_own (o₁ o₂ : Place → Bool) (anchor : Place) :
    retain (retain false o₁ anchor) o₂ anchor = !(o₁ anchor && o₂ anchor) := by
  cases h₁ : o₁ anchor <;> cases h₂ : o₂ anchor <;> simp [retain, h₁, h₂]

/-- At N = 1, or for a shard owning every place it applies, a record writes its receipt as before. -/
theorem owning_every_place_writes_the_receipt_as_before (logged : Bool) (anchor : Place) :
    writesReceipt (retain (decoded logged) (fun _ => true) anchor) = true := by
  simp [writesReceipt, retain, decoded]

/-! ## Across the shards of a handoff -/

/-- The shards applying one transaction after a handoff, each restricting it by its own ownership predicate. -/
def writers (shards : List (Place → Bool)) (logged : Bool) (anchor : Place) : List (Place → Bool) :=
  shards.filter (fun owns => writesReceipt (retain (decoded logged) owns anchor))

theorem writers_are_the_owners (shards : List (Place → Bool)) (logged : Bool) (anchor : Place) :
    writers shards logged anchor = shards.filter (fun owns => owns anchor) := by
  unfold writers
  congr 1
  funext owns
  exact a_restricted_record_writes_its_receipt_iff_its_shard_owns_the_anchor logged owns anchor

/-- The handoff's predicates partition the places: each place has exactly one owner among the shards. -/
def Partitions (shards : List (Place → Bool)) : Prop :=
  ∀ p : Place, (shards.filter (fun owns => owns p)).length = 1

theorem exactly_one_shard_writes_each_receipt (shards : List (Place → Bool)) (part : Partitions shards)
    (logged : Bool) (anchor : Place) : (writers shards logged anchor).length = 1 := by
  rw [writers_are_the_owners]
  exact part anchor

theorem the_one_writer_is_the_anchor_s_owner (shards : List (Place → Bool)) (logged : Bool) (anchor : Place)
    (owns : Place → Bool) (hw : owns ∈ writers shards logged anchor) : owns anchor = true := by
  rw [writers_are_the_owners] at hw
  exact (List.mem_filter.mp hw).2

/-- Only the shard writing the receipt row can hold its pending-erasure receipt. -/
theorem the_owed_key_is_held_only_by_the_anchor_s_owner (logged owed noNamespace : Bool) (owns : Place → Bool)
    (anchor : Place) (held : holdsOwedKey owed noNamespace (retain (decoded logged) owns anchor) = true) :
    owns anchor = true := by
  have := the_owed_key_is_held_only_where_the_receipt_is_written owed noNamespace _ held
  rw [a_restricted_record_writes_its_receipt_iff_its_shard_owns_the_anchor] at this
  exact this

/-! ## Controls -/

namespace Controls

/-- Home owns `Home` (0), the receiver owns the moved place (1). -/
def home (p : Nat) : Bool := p == 0
def receiver (p : Nat) : Bool := p == 1
def handoff : List (Nat → Bool) := [home, receiver]

theorem the_handoff_partitions_its_places : (handoff.filter (fun owns => owns 0)).length = 1 ∧
    (handoff.filter (fun owns => owns 1)).length = 1 := by
  decide

theorem the_handoff_writes_each_receipt_once :
    (writers handoff false 0).length = 1 ∧ (writers handoff false 1).length = 1 := by
  decide

/-- Mutation: the receipt row is written at every receiver (the anchor is not consulted); a home-anchored receipt is
then written by the receiver too, which does not own `Home`. -/
def retainIgnoringAnchor (elsewhere : Bool) (owns : Nat → Bool) (anchor : Nat) : Bool := elsewhere

theorem writing_at_every_receiver_writes_a_home_receipt_twice :
    (handoff.filter (fun owns => writesReceipt (retainIgnoringAnchor false owns 0))).length = 2 := by
  decide

/-- Mutation: the receipt is dropped at the receiver owning its anchor; the moved place's owner then holds no receipt
row, and a retried request is admitted again after the handoff. -/
def retainDroppingOwned (elsewhere : Bool) (owns : Nat → Bool) (anchor : Nat) : Bool := elsewhere || owns anchor

theorem dropping_the_owner_s_receipt_leaves_the_owner_without_it :
    (handoff.filter (fun owns => owns 1 && writesReceipt (retainDroppingOwned false owns 1))).length = 0 ∧
      (handoff.filter (fun owns => owns 1 && writesReceipt (retain false owns 1))).length = 1 := by
  decide

/-- Mutation: the flag is serialized. A record logged by a receiver not owning the anchor then decodes marked, and an
N = 1 replay of the log, which owns every place, loses its receipt. -/
def decodedSerialized (logged : Bool) : Bool := logged

theorem serializing_the_flag_loses_the_receipt_at_one_shard :
    writesReceipt (retain (decodedSerialized (retain false receiver 0)) (fun _ => true) 0) = false ∧
      writesReceipt (retain (decoded (retain false receiver 0)) (fun _ => true) 0) = true := by
  decide

end Controls

end RTDB.Multi.ReceiptHandoff
