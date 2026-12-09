import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §6 participant hold (§6.3 steps 2 and 6, §13 A2): the placed cross-shard move's premise, half (a) (coordinator
ruling 2026-12-08, under "SHARD-v1 §6: the coordinator, its reads at v − 1 and its shares").

A move of a placed row from a place shard `A` owns to one shard `B` owns is one cross-shard transaction whose
participants include `A`: `cross_participants` takes the owners of every row place the request writes (`row_places`),
and the move's placed delete names the old place. While the move's slot is open and `A` has not ended it, home grants
`A` no version (`SlotLedger::holds` in `Home::{grant_for, grant_slot_for}`). So a one-shard write at the old place is
granted either before the slot opened, and the move's coordinator reads it at `v − 1` (`RTDB.Multi.ClaimCut`), or
after `A`'s ending of the slot landed; then home pushes that ending with `A`'s grant (`pushed_frames`) and `A` folds it
(`take_granted`) before it decides. The write never decides against the row as it stood before the move, so it cannot
resurrect the row at the old place.

Production correspondence (`shells/xact-hold.json`; the grant wait and `take_granted`'s order are also bound in
`shells/global-gate.json`):
- `rust/crates/writer/src/multi/shard/writer/cross.rs`: `ShardWriter::cross_participants`.
- `rust/crates/writer/src/multi/shard/xacts.rs`: `XactLedger::holds`.
- `rust/crates/writer/src/multi/shard/home.rs`: `Home::ack_holds` (X1, the participant acknowledges the hold).
- `rust/crates/writer/src/multi/shard/home.rs`: `Home::grant_for`'s `held`, `pushed_frames`.

Shards and versions are naturals; a slot is its participants and those that ended it.
-/

namespace RTDB.Multi.SlotHold

/-- An open slot: its participants (`holds`) and those whose ending landed (`ended`). -/
structure Slot where
  participants : List Nat
  ended : List Nat

/-- `SlotLedger::holds`: some open slot names the shard and it has not ended it. -/
def holds (slots : List Slot) (shard : Nat) : Bool :=
  slots.any (fun s => decide (shard ∈ s.participants) && decide (shard ∉ s.ended))

/-- `grant_for`'s `!held && (gate == Owner || armed.is_empty())`. -/
def grantable (slots : List Slot) (shard : Nat) (gateOpen : Bool) : Bool := !holds slots shard && gateOpen

/-- `cross_participants`: the owners of the request's row places, with the deciding shard. -/
def participants (owner : Nat → Nat) (places : List Nat) (own : Nat) : List Nat := own :: places.map owner

theorem the_old_place_s_owner_is_a_participant {owner : Nat → Nat} {places : List Nat} {own old : Nat}
    (named : old ∈ places) : owner old ∈ participants owner places own :=
  List.mem_cons.mpr (Or.inr (List.mem_map.mpr ⟨old, named, rfl⟩))

/-- While the move's slot is open on the old place's shard and that shard has not ended it, the shard is granted no
version, whatever the gate. -/
theorem a_held_participant_is_granted_nothing {slots : List Slot} {slot : Slot} {shard : Nat} (gateOpen : Bool)
    (opened : slot ∈ slots) (participant : shard ∈ slot.participants) (pending : shard ∉ slot.ended) :
    grantable slots shard gateOpen = false := by
  have held : holds slots shard = true := by
    unfold holds
    rw [List.any_eq_true]
    exact ⟨slot, opened, by simp [participant, pending]⟩
  unfold grantable
  simp [held]

/-- `pushed_frames`: the frames home appended on the shard's behalf above its applied version, which it folds before it
decides at the grant. -/
def pushed (forwarded : List Nat) (applied : Nat) : List Nat := forwarded.filter (fun v => decide (applied < v))

/-- Once the hold is released by the shard's ending landing at `e`, the next grant carries that ending and the shard
folds it before deciding: the one-shard write decides against the row as the move left it. -/
theorem the_ending_folds_before_the_next_decision {forwarded : List Nat} {applied e : Nat} (landed : e ∈ forwarded)
    (unfolded : applied < e) : e ∈ pushed forwarded applied :=
  List.mem_filter.mpr ⟨landed, decide_eq_true unfolded⟩

/-- A grant to the old place's shard is handed out only when no open slot holds it: a write there is serialised before
the move's slot or after its ending. -/
theorem a_one_shard_write_at_the_old_place_is_serialised_against_the_move {slots : List Slot} {slot : Slot}
    {shard : Nat} {gateOpen : Bool} (opened : slot ∈ slots) (participant : shard ∈ slot.participants)
    (granted : grantable slots shard gateOpen = true) : shard ∈ slot.ended := by
  apply Classical.byContradiction
  intro pending
  rw [a_held_participant_is_granted_nothing gateOpen opened participant pending] at granted
  cases granted

/-! ## Controls -/

namespace Controls

/-- Mutation: a grant ignoring the participant hold. -/
def grantableIgnoringHolds (slots : List Slot) (shard : Nat) (gateOpen : Bool) : Bool := gateOpen

theorem ignoring_the_hold_grants_a_write_inside_the_move :
    grantableIgnoringHolds [⟨[1, 2], []⟩] 1 true = true ∧ grantable [⟨[1, 2], []⟩] 1 true = false := by
  decide

/-- Mutation: participants from the deciding shard only; the old place's shard is never held. -/
def participantsOfOwn (owner : Nat → Nat) (places : List Nat) (own : Nat) : List Nat := [own]

theorem leaving_out_the_old_place_s_owner_never_holds_it :
    (1 ∉ participantsOfOwn (fun p => p) [1] 2) ∧ (1 ∈ participants (fun p => p) [1] 2) := by
  decide

/-- Mutation: the pushed ending dropped; the shard decides before folding the move's delete. -/
theorem dropping_the_pushed_ending_misses_the_delete :
    ([] : List Nat).filter (fun v => decide (3 < v)) = [] ∧ pushed [5] 3 = [5] := by
  decide

end Controls

end RTDB.Multi.SlotHold
